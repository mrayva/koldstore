//! Follower hot-heap prune against segments adopted from a leader.
//!
//! A follower shares the leader's cold tier but keeps its own heap (Spock still replicates hot
//! rows to it). Once the leader flushes a row, the follower's hot copy is redundant. A hot row is
//! deleted only when it equals the segment's copy exactly (primary key and whole-row JSON), so a
//! row edited after the leader's flush stays hot. Any doubt leaves the row in place.

use std::collections::{HashMap, HashSet};

use serde_json::{json, Value};

const BATCH_ROWS: usize = 500;

fn quote_ident(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

/// Prunes hot rows covered by the table's active table-wide segments.
///
/// `only` restricts the work to segments whose `(min_seq, max_seq)` is listed (the segments a sync
/// just adopted); `None` covers every active segment. `pre` holds segment rows read before the
/// table lock (see [`Prefetched`]); a segment it lacks is read here, under the lock. Returns
/// `{segments, rows_read, hot_pruned, reads_under_lock}` (segment reads the read-ahead did not
/// cover).
pub(crate) fn prune_covered(
    table_oid: pgrx::pg_sys::Oid,
    only: Option<&[(i64, i64)]>,
    mut pre: Prefetched,
) -> Result<Value, String> {
    let snapshot = crate::catalog::cache::managed_table_snapshot(table_oid)
        .map_err(|error| error.to_string())?
        .ok_or("table is not managed")?;
    if snapshot.scope_column.is_some() {
        return Err("peer prune does not support user-scoped tables".into());
    }
    crate::sql::published::require_unpublished(table_oid, "prune hot rows")?;
    // Hold off writers and row lockers while hot copies are deleted, or a READ COMMITTED one that
    // reached a deleted copy would skip the row once this commits (see sync_from_leader_inner,
    // which already holds this lock when it calls here).
    super::spi::lock_source_table_for_prune(table_oid)?;
    let Some(manifest) = crate::catalog::cache::cached_manifest_scan_context(table_oid, &[])?
    else {
        return Ok(json!({ "segments": 0, "rows_read": 0, "hot_pruned": 0 }));
    };

    let table = crate::catalog::resolve::qualified_relation_name(table_oid)?;
    let mirror = koldstore_common::QualifiedTableName::from_table_name(&snapshot.mirror_relation)
        .quoted();
    let pk: Vec<String> = snapshot
        .primary_key_columns
        .iter()
        .map(|column| quote_ident(&column.name))
        .collect();
    let hot_match = pk
        .iter()
        .map(|c| format!("hot.{c} = cold.{c}"))
        .collect::<Vec<_>>()
        .join(" AND ");
    let mirror_match = pk
        .iter()
        .map(|c| format!("m.{c} = d.{c}"))
        .collect::<Vec<_>>()
        .join(" AND ");
    let returning = pk
        .iter()
        .map(|c| format!("hot.{c}"))
        .collect::<Vec<_>>()
        .join(", ");
    let sql = format!(
        "WITH cold AS (SELECT * FROM jsonb_populate_recordset(NULL::{table}, $1)), \
         del AS (DELETE FROM ONLY {table} hot USING cold \
                 WHERE {hot_match} AND to_jsonb(hot) = to_jsonb(cold) RETURNING {returning}), \
         mir AS (DELETE FROM {mirror} m USING del d WHERE {mirror_match} RETURNING 1) \
         SELECT (SELECT count(*) FROM del)::bigint AS hot_pruned, \
                (SELECT count(*) FROM mir)::bigint AS mirror_pruned"
    );

    let run_batches = |images: &[Value]| -> Result<(i64, i64), String> {
        let (mut hot_pruned, mut mirror_pruned) = (0_i64, 0_i64);
        for batch in images.chunks(BATCH_ROWS) {
            let payload = pgrx::JsonB(Value::Array(batch.to_vec()));
            let (hot, mir) = super::spi::with_prune_session(|client| {
                let result = client
                    .update(&sql, None, &[pgrx::datum::DatumWithOid::from(payload)])
                    .map_err(|error| error.to_string())?;
                let row = result.first();
                let hot = row
                    .get_by_name::<i64, &str>("hot_pruned")
                    .map_err(|error| error.to_string())?
                    .unwrap_or(0);
                let mir = row
                    .get_by_name::<i64, &str>("mirror_pruned")
                    .map_err(|error| error.to_string())?
                    .unwrap_or(0);
                Ok((hot, mir))
            })?;
            hot_pruned += hot;
            mirror_pruned += mir;
        }
        Ok((hot_pruned, mirror_pruned))
    };
    let read_images = |segment: &koldstore_merge::scan::SegmentStatsHint| {
        crate::sql::events::read_cold_segment_page(table_oid, &snapshot, segment, 0, usize::MAX, None)
    };
    let to_image = |image: Value, pk: Value| -> Option<Value> {
        let Value::Object(mut image) = image else {
            return None;
        };
        if let Value::Object(pk) = pk {
            image.extend(pk);
        }
        Some(Value::Object(image))
    };

    let mut segments = 0_i64;
    let mut rows_read = 0_i64;
    let mut reads_under_lock = 0_i64;
    let (mut hot_pruned, mut mirror_pruned) = (0_i64, 0_i64);
    let mut marker_keys: HashSet<String> = HashSet::new();
    for segment in &manifest.segments {
        if segment.scope_id.is_some() {
            continue;
        }
        if let Some(only) = only {
            let range = (segment.min_seq.get(), segment.max_seq.get());
            if !only.contains(&range) {
                continue;
            }
        }
        segments += 1;
        let changes = match pre.whole.remove(&segment_key(segment)) {
            Some(changes) => changes,
            None => {
                reads_under_lock += 1;
                read_images(segment)?
            }
        };
        let mut images: Vec<Value> = Vec::new();
        for change in changes {
            if change.deleted {
                marker_keys.insert(change.pk_json.to_string());
            } else if let Some(image) = change.row_image_json.and_then(|image| to_image(image, change.pk_json)) {
                images.push(image);
            }
        }
        rows_read += images.len() as i64;
        let (hot, mir) = run_batches(&images)?;
        hot_pruned += hot;
        mirror_pruned += mir;
    }

    // Keys the leader deleted: a follower hot copy is dropped when it equals an older cold version
    // of the key, provided the key's newest cold change (by the leader's seq) is the delete marker.
    // A re-insert after the delete, or a hot row that differs from every cold version, stays put.
    if !marker_keys.is_empty() {
        let mut newest: HashMap<String, (i64, bool)> = HashMap::new();
        let mut versions: HashMap<String, Vec<Value>> = HashMap::new();
        for segment in &manifest.segments {
            if segment.scope_id.is_some() {
                continue;
            }
            // Rows read ahead were filtered by the marker keys of that read; usable only when they
            // cover every key needed here.
            let cached = match &pre.marker_keys {
                Some(keys) if marker_keys.is_subset(keys) => pre.marker_rows.remove(&segment_key(segment)),
                _ => None,
            };
            let changes = match cached {
                Some(changes) => changes,
                None => {
                    reads_under_lock += 1;
                    read_images(segment)?
                }
            };
            for change in changes {
                let key = change.pk_json.to_string();
                if !marker_keys.contains(&key) {
                    continue;
                }
                let seq = change.seq.get();
                let entry = newest.entry(key.clone()).or_insert((seq, change.deleted));
                if seq >= entry.0 {
                    *entry = (seq, change.deleted);
                }
                if let Some(image) = change.row_image_json.and_then(|image| to_image(image, change.pk_json)) {
                    versions.entry(key).or_default().push(image);
                }
            }
        }
        let stale: Vec<Value> = newest
            .iter()
            .filter(|(_, (_, deleted))| *deleted)
            .flat_map(|(key, _)| versions.remove(key).unwrap_or_default())
            .collect();
        let (hot, mir) = run_batches(&stale)?;
        hot_pruned += hot;
        mirror_pruned += mir;
    }
    if hot_pruned > 0 || mirror_pruned > 0 {
        super::execute::apply_flush_row_count_deltas(table_oid, mirror_pruned, hot_pruned, 0)?;
    }
    Ok(json!({
        "segments": segments,
        "rows_read": rows_read,
        "hot_pruned": hot_pruned,
        "reads_under_lock": reads_under_lock,
    }))
}

/// Identity of a segment's contents: object path, seq range and schema version.
type SegmentKey = (String, i64, i64, i32);

fn segment_key(segment: &koldstore_merge::scan::SegmentStatsHint) -> SegmentKey {
    (segment.object_path.clone(), segment.min_seq.get(), segment.max_seq.get(), segment.schema_version)
}

/// Segment rows a follower prune read before taking its table lock.
///
/// The prune deletes under an `EXCLUSIVE` table lock, and reading segments from object storage
/// inside it would hold writers for the whole read. Rows read ahead are matched to the segments the
/// prune covers by [`SegmentKey`]; segment objects are immutable, so a match is the same data. A
/// segment with no match is read under the lock as before.
#[derive(Default)]
pub(crate) struct Prefetched {
    whole: HashMap<SegmentKey, Vec<koldstore_common::MirrorChange>>,
    /// Keys deleted in the segments read whole; `marker_rows` hold only changes of these keys.
    marker_keys: Option<HashSet<String>>,
    marker_rows: HashMap<SegmentKey, Vec<koldstore_common::MirrorChange>>,
}

/// Reads `candidates` whole and, when they hold delete markers, the marker keys' changes in
/// `candidates` and `others` (the rest of the active segments the marker pass scans).
fn prefetch_segments(
    table_oid: pgrx::pg_sys::Oid,
    candidates: &[koldstore_merge::scan::SegmentStatsHint],
    others: &[koldstore_merge::scan::SegmentStatsHint],
) -> Result<Prefetched, String> {
    // Storage from the table's registered storage, not its manifest: a follower with no segments
    // yet has no in-sync manifest to take it from.
    let target = crate::sql::backup::table_target(table_oid)?;
    let client = crate::sql::backup::storage_client(&target.storage.storage_id)?;
    let snapshot = crate::catalog::cache::managed_table_snapshot(table_oid)
        .map_err(|error| error.to_string())?
        .ok_or("table is not managed")?;
    if snapshot.scope_column.is_some() {
        return Ok(Prefetched::default());
    }
    let read = |segment: &koldstore_merge::scan::SegmentStatsHint| {
        crate::sql::events::read_cold_segment_page_with_client(
            table_oid,
            &snapshot,
            segment,
            0,
            usize::MAX,
            None,
            &client,
        )
    };
    let mut pre = Prefetched::default();
    let mut markers: HashSet<String> = HashSet::new();
    for segment in candidates.iter().filter(|segment| segment.scope_id.is_none()) {
        let changes = read(segment)?;
        markers.extend(changes.iter().filter(|change| change.deleted).map(|change| change.pk_json.to_string()));
        pre.whole.insert(segment_key(segment), changes);
    }
    if !markers.is_empty() {
        let mut seen: HashSet<SegmentKey> = HashSet::new();
        for segment in candidates.iter().chain(others).filter(|segment| segment.scope_id.is_none()) {
            let key = segment_key(segment);
            if !seen.insert(key.clone()) {
                continue;
            }
            let changes = match pre.whole.get(&key) {
                Some(changes) => changes.clone(),
                None => read(segment)?,
            };
            let kept = changes
                .into_iter()
                .filter(|change| markers.contains(&change.pk_json.to_string()))
                .collect();
            pre.marker_rows.insert(key, kept);
        }
    }
    pre.marker_keys = Some(markers);
    Ok(pre)
}

/// Reads ahead the active segments a `prune_covered(table_oid, only, ..)` will cover.
pub(crate) fn prefetch_active(
    table_oid: pgrx::pg_sys::Oid,
    only: Option<&[(i64, i64)]>,
) -> Result<Prefetched, String> {
    let Some(manifest) = crate::catalog::cache::cached_manifest_scan_context(table_oid, &[])? else {
        return Ok(Prefetched::default());
    };
    let candidates: Vec<_> = manifest
        .segments
        .iter()
        .filter(|segment| only.is_none_or(|only| only.contains(&(segment.min_seq.get(), segment.max_seq.get()))))
        .cloned()
        .collect();
    prefetch_segments(table_oid, &candidates, &manifest.segments)
}

/// Reads ahead the segments a sync of `metadata` (a leader catalog) would adopt and then prune.
///
/// Before adoption, so the hints are built from the leader's segment rows with this node's table
/// prefix and storage. A segment written under a schema version this node does not hold yet is
/// left for the read under the lock, which runs after the sync adopts that version.
pub(crate) fn prefetch_leader_catalog(table_oid: pgrx::pg_sys::Oid, metadata: &Value) -> Result<Prefetched, String> {
    let Some(rows) = metadata["segments"].as_array() else {
        return Ok(Prefetched::default());
    };
    // The leader's object prefix: the follower adopted it (pinned when its own would differ).
    let Some(prefix) = metadata["prefix"].as_str() else {
        return Ok(Prefetched::default());
    };
    let local_segments = crate::catalog::cache::cached_manifest_scan_context(table_oid, &[])?
        .map(|manifest| manifest.segments.clone())
        .unwrap_or_default();
    let local: HashSet<(i64, i64)> =
        local_segments.iter().map(|segment| (segment.min_seq.get(), segment.max_seq.get())).collect();
    let versions: HashSet<i32> = pgrx::Spi::connect(|client| -> Result<HashSet<i32>, String> {
        let rows = client
            .select(
                "SELECT version FROM koldstore.schemas WHERE table_oid = $1",
                None,
                &[pgrx::datum::DatumWithOid::from(table_oid)],
            )
            .map_err(|error| error.to_string())?;
        let mut out = HashSet::new();
        for row in rows {
            if let Some(version) = row.get::<i32>(1).map_err(|error| error.to_string())? {
                out.insert(version);
            }
        }
        Ok(out)
    })?;
    let mut candidates = Vec::new();
    for row in rows {
        let (Some(path), Some(min_seq), Some(max_seq), Some(schema_version)) = (
            row["path"].as_str(),
            row["min_seq"].as_i64(),
            row["max_seq"].as_i64(),
            row["schema_version"].as_i64().and_then(|version| i32::try_from(version).ok()),
        ) else {
            continue;
        };
        let table_wide = row["scope_key"].as_str().unwrap_or("").is_empty() && row["scope_id"].is_null();
        if row["status"].as_str() != Some("active")
            || !table_wide
            || local.contains(&(min_seq, max_seq))
            || !versions.contains(&schema_version)
        {
            continue;
        }
        let (Ok(min), Ok(max)) = (koldstore_common::SeqId::new(min_seq), koldstore_common::SeqId::new(max_seq)) else {
            continue;
        };
        candidates.push(koldstore_merge::scan::SegmentStatsHint {
            object_path: koldstore_common::join_object_key(prefix, path),
            schema_version,
            physical_names: Default::default(),
            byte_size: row["byte_size"].as_i64().and_then(|size| u64::try_from(size).ok()),
            min_seq: min,
            max_seq: max,
            selected_row_groups: None,
            scope_id: None,
            shadow_only: false,
        });
    }
    if candidates.is_empty() {
        return Ok(Prefetched::default());
    }
    prefetch_segments(table_oid, &candidates, &local_segments)
}

struct MirrorParts {
    table: String,
    mirror: String,
    pk: Vec<String>,
    pk_names: Vec<String>,
}

fn mirror_parts(table_oid: pgrx::pg_sys::Oid) -> Result<MirrorParts, String> {
    let snapshot = crate::catalog::cache::managed_table_snapshot(table_oid)
        .map_err(|error| error.to_string())?
        .ok_or("table is not managed")?;
    if snapshot.scope_column.is_some() {
        return Err("tombstone sync does not support user-scoped tables".into());
    }
    Ok(MirrorParts {
        table: crate::catalog::resolve::qualified_relation_name(table_oid)?,
        mirror: koldstore_common::QualifiedTableName::from_table_name(&snapshot.mirror_relation).quoted(),
        pk: snapshot.primary_key_columns.iter().map(|c| quote_ident(&c.name)).collect(),
        pk_names: snapshot.primary_key_columns.iter().map(|c| c.name.clone()).collect(),
    })
}

/// Cheap change detector for the leader's unflushed delete markers (count and seq range).
pub(crate) fn tombstone_fingerprint(table_oid: pgrx::pg_sys::Oid) -> Result<String, String> {
    let parts = mirror_parts(table_oid)?;
    let deletes = pgrx::Spi::get_one::<String>(&format!(
        "SELECT count(*) || ':' || coalesce(min(\"seq\"), 0) || ':' || coalesce(max(\"seq\"), 0) \
         FROM {} WHERE \"op\" = 3 AND \"seq\" > 0",
        parts.mirror
    ))
    .map(Option::unwrap_or_default)
    .map_err(|error| error.to_string())?;
    let reinserts = pgrx::Spi::get_one_with_args::<String>(
        &format!(
            "SELECT count(*) || ':' || coalesce(max(m.\"seq\"), 0) FROM {}",
            reinserted_join(&parts)
        ),
        &[pgrx::datum::DatumWithOid::from(table_oid)],
    )
    .map(Option::unwrap_or_default)
    .map_err(|error| error.to_string())?;
    Ok(format!("{deletes}/{reinserts}"))
}

/// The recorded re-inserted keys that are still unflushed, joined to their mirror rows (`m`).
/// Takes the table oid as `$1`.
fn reinserted_join(parts: &MirrorParts) -> String {
    let same = parts.pk.iter().map(|c| format!("m.{c} = k.{c}")).collect::<Vec<_>>().join(" AND ");
    format!(
        "koldstore.reinserted_keys r \
         CROSS JOIN LATERAL jsonb_populate_record(NULL::{table}, r.key) k \
         JOIN {mirror} m ON {same} \
         WHERE r.table_oid = $1 AND m.\"op\" <> 3 AND m.\"seq\" > 0",
        table = parts.table,
        mirror = parts.mirror,
    )
}

/// Whether `table_oid` is a tombstone-sync leader, read once per statement. `record_reinsert` runs
/// for every newly inserted key (the INSERT guard calls it per row), and only a leader records
/// anything; on every other table the check used to cost a planned `INSERT ... SELECT` per row.
/// The flag lives in `koldstore.schemas.options` and changes without a relcache invalidation, so it
/// is cached for the current statement only (transaction and statement start time).
fn is_leader_this_statement(table_oid: pgrx::pg_sys::Oid) -> Result<bool, String> {
    thread_local! {
        static LEADER: std::cell::Cell<Option<(u32, i64, i64, bool)>> = const { std::cell::Cell::new(None) };
    }
    let (xact_start, statement_start) = unsafe {
        (
            pgrx::pg_sys::GetCurrentTransactionStartTimestamp(),
            pgrx::pg_sys::GetCurrentStatementStartTimestamp(),
        )
    };
    let key = table_oid.to_u32();
    if let Some((oid, xact, statement, leader)) = LEADER.with(std::cell::Cell::get) {
        if oid == key && xact == xact_start && statement == statement_start {
            return Ok(leader);
        }
    }
    let leader = pgrx::Spi::get_one_with_args::<bool>(
        "SELECT coalesce((SELECT (options->>'leader')::boolean FROM koldstore.schemas \
                          WHERE table_oid = $1 AND active), false)",
        &[pgrx::datum::DatumWithOid::from(table_oid)],
    )
    .map_err(|error| error.to_string())?
    .unwrap_or(false);
    LEADER.with(|cell| cell.set(Some((key, xact_start, statement_start, leader))));
    Ok(leader)
}

/// Called by the insert guard on a leader: an INSERT of a key the mirror holds a delete marker for
/// is a re-insert of a deleted key, and the cold row it deleted is still in the segments. The
/// delete marker is about to be overwritten by the insert's mirror row, so the key is recorded
/// here and published as a marker until the leader flushes the new row; without it a follower that
/// does not replicate the leader's hot rows (no Spock) would return the old, deleted version.
pub(crate) fn record_reinsert(table_oid: pgrx::pg_sys::Oid, row: &Value) -> Result<(), String> {
    // User-scoped tables have no tombstone sync, so no follower would ever read the record.
    let scoped = crate::catalog::cache::managed_table_snapshot(table_oid)
        .map_err(|error| error.to_string())?
        .is_some_and(|snapshot| snapshot.scope_column.is_some());
    if scoped || !is_leader_this_statement(table_oid)? {
        return Ok(());
    }
    let parts = mirror_parts(table_oid)?;
    let object = parts
        .pk
        .iter()
        .zip(&parts.pk_names)
        .map(|(quoted, name)| format!("'{}', k.{quoted}", name.replace('\'', "''")))
        .collect::<Vec<_>>()
        .join(", ");
    let same = parts.pk.iter().map(|c| format!("x.{c} = k.{c}")).collect::<Vec<_>>().join(" AND ");
    pgrx::Spi::run_with_args(
        &format!(
            "INSERT INTO koldstore.reinserted_keys (table_oid, key) \
             SELECT $1, jsonb_build_object({object}) FROM jsonb_populate_record(NULL::{table}, $2) k \
             WHERE coalesce((SELECT (options->>'leader')::boolean FROM koldstore.schemas \
                             WHERE table_oid = $1 AND active), false) \
               AND EXISTS (SELECT 1 FROM {mirror} x WHERE {same} AND x.\"op\" = 3) \
             ON CONFLICT DO NOTHING",
            table = parts.table,
            mirror = parts.mirror,
        ),
        &[pgrx::datum::DatumWithOid::from(table_oid), pgrx::datum::DatumWithOid::from(pgrx::JsonB(row.clone()))],
    )
    .map_err(|error| error.to_string())
}

/// Forgets recorded keys whose mirror row is gone (the leader flushed them): the new row is in a
/// segment followers get with the catalog, so the marker must stop masking it.
pub(crate) fn prune_reinserted(table_oid: pgrx::pg_sys::Oid) -> Result<(), String> {
    let parts = mirror_parts(table_oid)?;
    let same = parts.pk.iter().map(|c| format!("m.{c} = k.{c}")).collect::<Vec<_>>().join(" AND ");
    pgrx::Spi::run_with_args(
        &format!(
            "DELETE FROM koldstore.reinserted_keys r WHERE r.table_oid = $1 AND NOT EXISTS \
             (SELECT 1 FROM jsonb_populate_record(NULL::{table}, r.key) k \
              JOIN {mirror} m ON {same} WHERE m.\"seq\" > 0)",
            table = parts.table,
            mirror = parts.mirror,
        ),
        &[pgrx::datum::DatumWithOid::from(table_oid)],
    )
    .map_err(|error| error.to_string())
}

/// Most unflushed delete markers a leader publishes at all: the inline limit times this many
/// sidecar chunks. Beyond it the rest are hidden on followers only after the next flush.
pub(crate) const TOMBSTONE_CHUNKS_MAX: usize = 100;

/// The leader's unflushed delete markers as `[{pk column: value}]` (oldest first), capped at
/// `koldstore.published_tombstone_limit` times `TOMBSTONE_CHUNKS_MAX`, with a truncation flag.
pub(crate) fn leader_tombstones(table_oid: pgrx::pg_sys::Oid) -> Result<(Vec<Value>, bool), String> {
    let parts = mirror_parts(table_oid)?;
    let limit = crate::guc::published_tombstone_limit().saturating_mul(TOMBSTONE_CHUNKS_MAX);
    let object = parts
        .pk
        .iter()
        .zip(&parts.pk_names)
        .map(|(quoted, name)| format!("'{}', m.{quoted}", name.replace('\'', "''")))
        .collect::<Vec<_>>()
        .join(", ");
    // Deletes first, then re-inserted keys (see `record_reinsert`), each oldest first.
    let pgrx::JsonB(Value::Array(mut keys)) = pgrx::Spi::get_one_with_args::<pgrx::JsonB>(
        &format!(
            "SELECT coalesce(jsonb_agg(j ORDER BY grp, ord), '[]'::jsonb) FROM \
             (SELECT j, grp, ord FROM \
               (SELECT jsonb_build_object({object}) AS j, 0 AS grp, m.\"seq\" AS ord FROM {mirror} m \
                 WHERE m.\"op\" = 3 AND m.\"seq\" > 0 \
                UNION ALL \
                SELECT r.key AS j, 1 AS grp, m.\"seq\" AS ord FROM {reinserted}) u \
              ORDER BY grp, ord LIMIT {limit1}) x",
            mirror = parts.mirror,
            reinserted = reinserted_join(&parts),
            limit1 = limit + 1,
        ),
        &[pgrx::datum::DatumWithOid::from(table_oid)],
    )
    .map_err(|error| error.to_string())?
    .ok_or("no tombstone result")?
    else {
        return Err("unexpected tombstone result".into());
    };
    let truncated = keys.len() > limit;
    keys.truncate(limit);
    Ok((keys, truncated))
}

/// Replaces this follower's synthetic delete markers (mirror rows with `op = 3` and a negative
/// `seq`) with the leader's published unflushed ones. The merge scan treats them like any mirror
/// tombstone, so the keys stop returning their cold rows at once; a key that already has a mirror
/// row (the follower holds or deleted it itself) is left alone, and flush never reads them
/// because a follower does not flush.
pub(crate) fn apply_leader_tombstones(
    table_oid: pgrx::pg_sys::Oid,
    keys: &Value,
) -> Result<Value, String> {
    let parts = mirror_parts(table_oid)?;
    let empty = keys.as_array().map_or(true, Vec::is_empty);
    let existing = pgrx::Spi::get_one::<i64>(&format!(
        "SELECT count(*) FROM {} WHERE \"op\" = 3 AND \"seq\" < 0",
        parts.mirror
    ))
    .map_err(|error| error.to_string())?
    .unwrap_or(0);
    if empty && existing == 0 {
        return Ok(json!({ "tombstones_added": 0, "tombstones_removed": 0 }));
    }
    let cols = parts.pk.join(", ");
    let same = parts
        .pk
        .iter()
        .map(|c| format!("m.{c} = w.{c}"))
        .collect::<Vec<_>>()
        .join(" AND ");
    let payload = pgrx::JsonB(if empty { Value::Array(Vec::new()) } else { keys.clone() });
    let sql = format!(
        "WITH want AS (SELECT {cols} FROM jsonb_populate_recordset(NULL::{table}, $1)), \
         del AS (DELETE FROM {mirror} m WHERE m.\"op\" = 3 AND m.\"seq\" < 0 \
                 AND NOT EXISTS (SELECT 1 FROM want w WHERE {same}) RETURNING 1), \
         ins AS (INSERT INTO {mirror} ({cols}, \"seq\", \"op\") SELECT {cols}, -1, 3 FROM want \
                 ON CONFLICT DO NOTHING RETURNING 1) \
         SELECT (SELECT count(*) FROM ins)::bigint AS added, (SELECT count(*) FROM del)::bigint AS removed",
        table = parts.table,
        mirror = parts.mirror,
    );
    let (added, removed) = super::spi::with_prune_session(|client| {
        let result = client
            .update(&sql, None, &[pgrx::datum::DatumWithOid::from(payload)])
            .map_err(|error| error.to_string())?;
        let row = result.first();
        let get = |name: &str| {
            row.get_by_name::<i64, &str>(name)
                .map_err(|error| error.to_string())
                .map(|value| value.unwrap_or(0))
        };
        Ok((get("added")?, get("removed")?))
    })?;
    Ok(json!({ "tombstones_added": added, "tombstones_removed": removed }))
}

/// Drops every synthetic delete marker (the table stopped following a leader).
pub(crate) fn clear_synthetic_tombstones(table_oid: pgrx::pg_sys::Oid) -> Result<i64, String> {
    let parts = mirror_parts(table_oid)?;
    let sql = format!(
        "WITH d AS (DELETE FROM {} WHERE \"op\" = 3 AND \"seq\" < 0 RETURNING 1) SELECT count(*)::bigint AS n FROM d",
        parts.mirror
    );
    super::spi::with_prune_session(|client| {
        let result = client.update(&sql, None, &[]).map_err(|error| error.to_string())?;
        result
            .first()
            .get_by_name::<i64, &str>("n")
            .map_err(|error| error.to_string())
            .map(|value| value.unwrap_or(0))
    })
}
