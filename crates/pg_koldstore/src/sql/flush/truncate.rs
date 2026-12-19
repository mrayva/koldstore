//! `TRUNCATE` of a managed table.
//!
//! PostgreSQL empties the heap; this empties the rest of the table's state in the same transaction,
//! so a rollback undoes both and a commit leaves no row anywhere:
//!
//! 1. Before PostgreSQL truncates: refuse on a follower or without the leader lease, and take each
//!    table's job lock so no flush or compaction runs alongside.
//! 2. After: apply every change committed before the `TRUNCATE` to the async mirror and record that
//!    progress durably in this transaction. Otherwise the background applier would decode those
//!    changes after the commit and write mirror rows that a later flush turns back into cold rows.
//! 3. Per table: delete its mirror rows, publish a manifest with no segments, and retire every
//!    active and history segment exactly as compaction retires replaced ones (`compacted`, with the
//!    new generation). The reaper deletes the objects once followers and the retention period allow.

use koldstore_manifest::write_manifest_with_client;
use koldstore_storage::manifest_object_key;
use pgrx::datum::DatumWithOid;

use super::execute::load_flush_prepared_context;
use super::spi::manifest_from_publishable_cold_segments_excluding;

/// Before PostgreSQL truncates `table_oid`: the checks compaction makes, then the table's job lock,
/// to be held until the cold state is cleared.
pub(crate) fn prepare(
    table_oid: pgrx::pg_sys::Oid,
) -> Result<crate::sql::job_lock::TableJobLockGuard, String> {
    crate::sql::table_metadata::refuse_on_follower(table_oid, "truncate")?;
    crate::sql::leader_lease::require_lease(table_oid, "truncate")?;
    crate::sql::job_lock::TableJobLockGuard::lock_bounded(
        table_oid,
        std::time::Duration::from_secs(10),
    )
    .map_err(|error| format!("a flush or compaction is still running for this table: {error}"))
}

/// Applies every committed change up to now to the async mirror, recording the progress in this
/// transaction (as `koldstore.wait_for_async_mirror()` does).
pub(crate) fn apply_pending_mirror_changes() -> Result<(), String> {
    let fence = crate::mirror::apply::capture_durable_wal_fence()?;
    loop {
        let outcome = crate::mirror::apply::apply_bounded(
            crate::mirror::apply::BoundedApplyRequest::upto_fence(fence),
        )?;
        if !outcome.budget_exhausted {
            return Ok(());
        }
        pgrx::check_for_interrupts();
    }
}

/// After PostgreSQL truncated `table_oid` and pending changes are applied: empties the mirror and
/// retires all cold data.
pub(crate) fn clear_cold_state(table_oid: pgrx::pg_sys::Oid) -> Result<(), String> {
    let ctx =
        load_flush_prepared_context(table_oid, false, uuid::Uuid::new_v4(), uuid::Uuid::new_v4())?;
    let ids: Vec<pgrx::Uuid> = crate::catalog::owner::with_extension_owner(|| {
        pgrx::Spi::connect(|client| -> pgrx::spi::Result<Vec<pgrx::Uuid>> {
            let mut out = Vec::new();
            for row in client.select(
                "SELECT segment_id FROM koldstore.cold_segments \
                 WHERE table_oid = $1 AND status IN ('active', 'history')",
                None,
                &[DatumWithOid::from(table_oid)],
            )? {
                if let Some(id) = row.get::<pgrx::Uuid>(1)? {
                    out.push(id);
                }
            }
            Ok(out)
        })
    })?
    .map_err(|error| error.to_string())?;
    let excluded: Vec<uuid::Uuid> = ids
        .iter()
        .map(|id| uuid::Uuid::from_bytes(*id.as_bytes()))
        .collect();

    if !excluded.is_empty() {
        // Like flush and compaction: the manifest object first (rebuildable from the catalog if
        // this transaction does not commit), then the catalog.
        let manifest = manifest_from_publishable_cold_segments_excluding(
            table_oid,
            &ctx.relation,
            &ctx.snapshot,
            ctx.storage.schema_version,
            &excluded,
        )?;
        let client = crate::object_store::open_managed_object_store_client(
            &ctx.storage.storage_type,
            &ctx.storage.base_path,
            &ctx.storage.credentials,
            &ctx.storage.config,
        )
        .map_err(|error| error.to_string())?;
        let prefix = crate::catalog::resolve::table_object_prefix(
            &ctx.storage,
            &ctx.relation.namespace,
            &ctx.relation.name,
        )?;
        write_manifest_with_client(&client, &manifest_object_key(&prefix), &manifest)?;
    }

    let mirror = crate::catalog::resolve::mirror_relation_by_table_oid(table_oid)?;
    crate::catalog::owner::with_extension_owner(|| -> Result<(), String> {
        let args = [DatumWithOid::from(table_oid)];
        // `changes_since` must refuse every cursor from before the TRUNCATE, a caught-up one included,
        // since the removed rows produce no delete events: the floor goes above every seq the table
        // has so far, cold (`max_seq`) or still in the mirror. The applier raises it again when it
        // reaches the TRUNCATE in the stream, past changes it had not applied yet.
        let mirror_max_seq = match &mirror {
            Some(mirror) => pgrx::Spi::get_one::<i64>(&format!(
                "SELECT COALESCE(max(seq), 0) FROM {}",
                mirror.quoted()
            ))
            .map_err(|error| error.to_string())?
            .unwrap_or(0),
            None => 0,
        };
        pgrx::Spi::run_with_args(
            "WITH m AS ( \
               UPDATE koldstore.manifest \
               SET generation = generation + 1, sync_state = 'in_sync', segment_count = 0, \
                   history_floor_seq = GREATEST(history_floor_seq, max_seq + 1, $2::bigint + 1), \
                   hot_row_count = 0, mirror_row_count = 0, cold_row_count = 0, \
                   last_error = NULL, updated_at = now() \
               WHERE table_oid = $1 \
               RETURNING generation) \
             UPDATE koldstore.cold_segments \
             SET status = 'compacted', retired_generation = (SELECT max(generation) FROM m), created_at = now() \
             WHERE table_oid = $1 AND status IN ('active', 'history')",
            &[DatumWithOid::from(table_oid), DatumWithOid::from(mirror_max_seq)],
        )
        .map_err(|error| error.to_string())?;
        pgrx::Spi::run_with_args(
            "DELETE FROM koldstore.reinserted_keys WHERE table_oid = $1",
            &args,
        )
        .map_err(|error| error.to_string())?;
        crate::cold_masks::forget_table(table_oid)?;
        if let Some(mirror) = &mirror {
            pgrx::Spi::run(&format!("DELETE FROM {}", mirror.quoted()))
                .map_err(|error| error.to_string())?;
        }
        Ok(())
    })??;
    crate::row_counter_cache::discard_pending_deltas(table_oid);
    crate::catalog::cache::invalidate_table_globally(table_oid);
    pgrx::log!(
        "koldstore: TRUNCATE of {} retired {} cold segment(s)",
        crate::txn_writes::relation_display_name(table_oid),
        excluded.len()
    );
    Ok(())
}
