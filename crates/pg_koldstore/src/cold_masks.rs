//! Masks for the stale cold copies of keys that were hydrated, until a flush supersedes them.
//!
//! A cold row is changed or deleted by hydrating it (copying it from cold storage back into the heap)
//! and then changing the heap copy. Its old cold copy stays in its segment until the key's newer
//! state is flushed. A reader normally hides that copy because the hot row wins, but once the hot row
//! is deleted, or updated so that it no longer matches a query's filter, nothing hid it until the
//! async mirror applied the change, a few hundred milliseconds after the commit: the deleted row, or
//! the old version, came back. That happened both for a key hydrated by the deleting transaction and
//! for one hydrated earlier and deleted later.
//!
//! The hydrating transaction therefore records each key in `koldstore.pending_cold_masks`, in the
//! same transaction: the mask becomes visible exactly when the hydration does, and disappears with it
//! on rollback. The merge scan hides cold versions of a masked key. When the applier has applied the
//! hydrating transaction it marks the masks applied (`source_xid = 0`); a flush deletes the applied
//! masks whose key has left the mirror (its newer state, or its tombstone, is cold now), in the
//! transaction that prunes the mirror.
//!
//! A mask carries a `seq` bound: the highest seq stored in the table's cold segments when the key was
//! hydrated. It hides only cold versions up to that bound -- versions the hydration superseded for
//! good -- so a mask that outlives its purpose never hides a newer version.
//!
//! Databases created before this table existed get it from `koldstore.sync_sql_objects()`; until
//! then the masks are skipped and reads behave as before.

use koldstore_common::{quote_ident, LogicalPk, PkColumn};
use pgrx::datum::DatumWithOid;
use pgrx::pg_sys;

/// Whether `koldstore.pending_cold_masks` exists in this database.
///
/// With it, the merged view stays exact inside a transaction that has already written a managed
/// table, so the same-transaction refusals (upstream #121) are not needed: a key the transaction
/// hydrated is masked by its own mask, a hot key with a stale cold copy keeps the mask of the
/// hydration that made it hot until a flush, a newly inserted key has no cold copy (the insert
/// guard refuses one that does), and `purge_where` writes its tombstones into the mirror within
/// the transaction.
pub(crate) fn available() -> bool {
    table_exists()
}

fn table_exists() -> bool {
    // SAFETY: catalog lookups by name; both return InvalidOid when missing.
    unsafe {
        let namespace = pg_sys::get_namespace_oid(c"koldstore".as_ptr(), true);
        namespace != pg_sys::InvalidOid
            && pg_sys::get_relname_relid(c"pending_cold_masks".as_ptr(), namespace)
                != pg_sys::InvalidOid
    }
}

/// `'col', alias."col", ...` for `jsonb_build_object`, the same rendering the mirror overlay uses.
fn pk_pairs(alias: &str, pk_columns: &[String]) -> String {
    pk_columns
        .iter()
        .map(|name| {
            format!(
                "'{}', {alias}.{}",
                name.replace('\'', "''"),
                quote_ident(name)
            )
        })
        .collect::<Vec<_>>()
        .join(", ")
}

/// Records masks for the keys of `rows` (full rows of `table_oid` as jsonb objects, just hydrated by
/// this transaction).
pub(crate) fn record(table_oid: pg_sys::Oid, rows: &[serde_json::Value]) -> Result<(), String> {
    if rows.is_empty() || !table_exists() {
        return Ok(());
    }
    let quoted = crate::sql::cold_dml::qualified_relation(table_oid)?.quoted();
    let pk_columns = crate::sql::cold_dml::primary_key_columns(table_oid)?;
    // SAFETY: the hydration that called this already wrote to the table, so the transaction has
    // an xid; this only reads it.
    let xid = unsafe { pg_sys::GetTopTransactionId() }.into_inner();
    let sql = format!(
        "INSERT INTO koldstore.pending_cold_masks (table_oid, key, source_xid, seq_bound) \
         SELECT $1, jsonb_build_object({pairs}), $2, \
                (SELECT coalesce(max(s.max_seq), 0) FROM koldstore.cold_segments s WHERE s.table_oid = $1) \
         FROM jsonb_populate_recordset(NULL::{quoted}, $3) AS r",
        pairs = pk_pairs("r", &pk_columns),
    );
    let args = [
        DatumWithOid::from(table_oid),
        DatumWithOid::from(i64::from(xid)),
        DatumWithOid::from(pgrx::JsonB(serde_json::Value::Array(rows.to_vec()))),
    ];
    // Keys are rendered in UTC, like the cold side's and the mirror overlay's.
    let zone_sensitive = crate::merge_scan::pg::zone_sensitive_relation(table_oid);
    crate::catalog::owner::with_extension_owner(|| {
        crate::merge_scan::pg::in_utc(zone_sensitive, || pgrx::Spi::run_with_args(&sql, &args))
    })?
    .map_err(|error| format!("record pending cold masks: {error}"))
}

/// The masks of `table_oid` visible to the current snapshot, as `(key, seq bound)`.
///
/// Read without SSI predicate locks (see `scan_masks`): masks are koldstore's bookkeeping, and a
/// locked read of them made any two serializable transactions that touch cold rows conflict, even
/// on unrelated keys or tables, because a hydration inserts a mask into the index pages every reader
/// had locked. A reader's real conflict with a hydrating writer is found on the table itself: the
/// writer's hydrated heap copy and its index entries are where the reader's own scan and locks are.
pub(crate) fn load(
    table_oid: pg_sys::Oid,
    pk_columns: &[PkColumn],
) -> Result<Vec<(LogicalPk, i64)>, String> {
    if !table_exists() {
        return Ok(Vec::new());
    }
    // SAFETY: see `scan_masks`.
    let rows = unsafe { scan_masks(table_oid) };
    rows.into_iter()
        .map(|(key, bound)| {
            let value: serde_json::Value = serde_json::from_str(&key)
                .map_err(|error| format!("pending cold mask key: {error}"))?;
            let pk = LogicalPk::from_json_object(&value, pk_columns)
                .map_err(|error| error.to_string())?;
            Ok((pk, bound))
        })
        .collect()
}

/// Marks the masks of transactions `xids` applied (`source_xid = 0`); the caller has just applied
/// those transactions to the mirror in the current transaction.
///
/// Each transaction is waited for until it has fully ended (logical decoding can return a commit a
/// moment before the committing backend leaves the process array), and the update runs with the
/// latest snapshot rather than the caller's, so a fence running inside a `REPEATABLE READ`
/// transaction still marks masks committed after that transaction's snapshot.
pub(crate) fn mark_applied(xids: &[u32]) -> Result<(), String> {
    if xids.is_empty() || !table_exists() {
        return Ok(());
    }
    for &xid in xids {
        let xid = pg_sys::TransactionId::from(xid);
        // SAFETY: plain lock wait on a transaction id; returns at once for a finished one.
        unsafe {
            if pg_sys::TransactionIdIsInProgress(xid) {
                pg_sys::XactLockTableWait(
                    xid,
                    std::ptr::null_mut(),
                    std::ptr::null_mut(),
                    pg_sys::XLTW_Oper::XLTW_None,
                );
            }
        }
    }
    let ids = xids.iter().map(|&xid| i64::from(xid)).collect::<Vec<_>>();
    crate::catalog::owner::with_extension_owner(|| unsafe { mark_with_latest_snapshot(&ids) })?
}

/// `UPDATE koldstore.pending_cold_masks SET source_xid = 0 WHERE source_xid = ANY($1)` under a
/// fresh snapshot.
unsafe fn mark_with_latest_snapshot(ids: &[i64]) -> Result<(), String> {
    unsafe {
        if pg_sys::SPI_connect() != pg_sys::SPI_OK_CONNECT as i32 {
            return Err("pending cold masks: SPI_connect failed".to_string());
        }
        let result = (|| {
            let mut argtypes = [pg_sys::INT8ARRAYOID];
            let plan = pg_sys::SPI_prepare(
                c"UPDATE koldstore.pending_cold_masks SET source_xid = 0 WHERE source_xid = ANY($1)".as_ptr(),
                1,
                argtypes.as_mut_ptr(),
            );
            if plan.is_null() {
                return Err("pending cold masks: SPI_prepare failed".to_string());
            }
            let datum = pgrx::IntoDatum::into_datum(ids.to_vec())
                .ok_or_else(|| "pending cold masks: xid array".to_string())?;
            let mut values = [datum];
            let nulls = [b' ' as std::ffi::c_char];
            pg_sys::CommandCounterIncrement();
            let snapshot = pg_sys::GetLatestSnapshot();
            let rc = pg_sys::SPI_execute_snapshot(
                plan,
                values.as_mut_ptr(),
                nulls.as_ptr(),
                snapshot,
                std::ptr::null_mut(),
                false,
                false,
                0,
            );
            if rc != pg_sys::SPI_OK_UPDATE as i32 {
                return Err(format!("pending cold masks: update returned {rc}"));
            }
            Ok(())
        })();
        pg_sys::SPI_finish();
        result
    }
}

/// Renames primary-key columns inside the stored keys of `table_oid` after `ALTER TABLE ... RENAME
/// COLUMN`, in the renaming transaction. Masks and re-inserted-key records store a key as a jsonb
/// object by column name, which the readers resolve against the current key columns: a key still
/// under the old name made every read of the table fail until a flush cleared the masks. `renamed`
/// is `(old name, new name)` per renamed key column; all are applied at once, so swapped names work.
pub(crate) fn rename_key_columns(
    table_oid: pg_sys::Oid,
    renamed: &[(String, String)],
) -> Result<(), String> {
    if renamed.is_empty() {
        return Ok(());
    }
    let old_names = renamed
        .iter()
        .map(|(old, _)| old.clone())
        .collect::<Vec<_>>();
    let new_names = renamed
        .iter()
        .map(|(_, new)| new.clone())
        .collect::<Vec<_>>();
    let mut tables = vec!["koldstore.reinserted_keys"];
    if table_exists() {
        tables.push("koldstore.pending_cold_masks");
    }
    for table in tables {
        let sql = format!(
            "UPDATE {table} SET key = ( \
               SELECT jsonb_object_agg(coalesce(m.new_name, e.k), e.v) \
               FROM jsonb_each(key) AS e(k, v) \
               LEFT JOIN unnest($2::text[], $3::text[]) AS m(old_name, new_name) ON m.old_name = e.k) \
             WHERE table_oid = $1 AND key ?| $2::text[]"
        );
        let args = [
            DatumWithOid::from(table_oid),
            DatumWithOid::from(old_names.clone()),
            DatumWithOid::from(new_names.clone()),
        ];
        crate::catalog::owner::with_extension_owner(|| pgrx::Spi::run_with_args(&sql, &args))?
            .map_err(|error| format!("rename key columns in {table}: {error}"))?;
    }
    Ok(())
}

/// Deletes every mask of `table_oid` (its cold data or the table itself is going away).
pub(crate) fn forget_table(table_oid: pg_sys::Oid) -> Result<(), String> {
    if !table_exists() {
        return Ok(());
    }
    crate::catalog::owner::with_extension_owner(|| {
        pgrx::Spi::run_with_args(
            "DELETE FROM koldstore.pending_cold_masks WHERE table_oid = $1",
            &[DatumWithOid::from(table_oid)],
        )
    })?
    .map_err(|error| format!("clear pending cold masks: {error}"))
}

/// Deletes the applied masks of `table_oid` whose key is no longer in `mirror` (the table's quoted
/// mirror relation). Called by flush in the transaction that prunes the mirror: a key that left the
/// mirror had its newer state or its tombstone written to cold storage, which supersedes the cold
/// copies the mask hides.
pub(crate) fn forget_flushed(
    table_oid: pg_sys::Oid,
    mirror: &str,
    pk_columns: &[String],
) -> Result<(), String> {
    if !table_exists() {
        return Ok(());
    }
    let sql = format!(
        "DELETE FROM koldstore.pending_cold_masks m \
         WHERE m.table_oid = $1 AND m.source_xid = 0 \
           AND NOT EXISTS (SELECT 1 FROM {mirror} c WHERE jsonb_build_object({pairs}) = m.key)",
        pairs = pk_pairs("c", pk_columns),
    );
    let args = [DatumWithOid::from(table_oid)];
    let zone_sensitive = crate::merge_scan::pg::zone_sensitive_relation(table_oid);
    crate::catalog::owner::with_extension_owner(|| {
        crate::merge_scan::pg::in_utc(zone_sensitive, || pgrx::Spi::run_with_args(&sql, &args))
    })?
    .map_err(|error| format!("clear flushed pending cold masks: {error}"))
}

/// `(key as json text, seq_bound)` of every mask of `table_oid` visible to the active snapshot.
///
/// Scans `pending_cold_masks_table_idx` with `SnapshotAny` and checks each tuple against the
/// active (MVCC) snapshot by hand: PostgreSQL takes SIREAD locks and checks for conflicts out only
/// for scans with an MVCC snapshot, so this read stays out of serializable conflict tracking while
/// returning the same rows a query with that snapshot would. With `SnapshotAny` the index scan
/// returns every version of a HOT chain, so each version is checked on its own.
///
/// # Safety
///
/// Must run inside a transaction with an active snapshot, and only after `table_exists()`.
unsafe fn scan_masks(table_oid: pg_sys::Oid) -> Vec<(String, i64)> {
    // SAFETY: the caller guarantees a transaction and an active snapshot. Relations are opened and
    // closed here with AccessShareLock (held to the end of the transaction, as for a query); the
    // scan and slot are ended before returning; a tuple is read only while its buffer is pinned by
    // the scan, and the visibility check runs under a share lock on that buffer, as heapam does.
    unsafe {
        let lock = pg_sys::AccessShareLock as pg_sys::LOCKMODE;
        let namespace = pg_sys::get_namespace_oid(c"koldstore".as_ptr(), false);
        let relid = pg_sys::get_relname_relid(c"pending_cold_masks".as_ptr(), namespace);
        let indexid = pg_sys::get_relname_relid(c"pending_cold_masks_table_idx".as_ptr(), namespace);
        let rel = pg_sys::table_open(relid, lock);
        let snapshot = pg_sys::GetActiveSnapshot();
        let mut key = pg_sys::ScanKeyData::default();
        pg_sys::ScanKeyInit(
            &mut key,
            1, // table_oid
            pg_sys::BTEqualStrategyNumber as pg_sys::StrategyNumber,
            pg_sys::Oid::from(pg_sys::F_OIDEQ),
            pg_sys::Datum::from(table_oid),
        );
        // Without the index (it is created with the table, so only a broken install) this is a
        // filtered heap scan, still with SnapshotAny.
        let scan = pg_sys::systable_beginscan(
            rel,
            indexid,
            indexid != pg_sys::InvalidOid,
            std::ptr::addr_of_mut!(pg_sys::SnapshotAnyData),
            1,
            &mut key,
        );
        let tupdesc = pgrx::PgTupleDesc::from_pg_unchecked((*rel).rd_att);
        let mut rows = Vec::new();
        loop {
            let tuple = pg_sys::systable_getnext(scan);
            if tuple.is_null() {
                break;
            }
            let buffer = (*((*scan).slot as *mut pg_sys::BufferHeapTupleTableSlot)).buffer;
            pg_sys::LockBuffer(buffer, pg_sys::BUFFER_LOCK_SHARE as i32);
            let visible = pg_sys::HeapTupleSatisfiesVisibility(tuple, snapshot, buffer);
            pg_sys::LockBuffer(buffer, pg_sys::BUFFER_LOCK_UNLOCK as i32);
            if !visible {
                continue;
            }
            let row = pgrx::heap_tuple::PgHeapTuple::from_heap_tuple(tupdesc.clone(), tuple);
            // Recheck the key: the fallback heap scan applies it, but be explicit.
            if row.get_by_name::<pg_sys::Oid>("table_oid").ok().flatten() != Some(table_oid) {
                continue;
            }
            let key = row.get_by_name::<pgrx::JsonB>("key").ok().flatten();
            let bound = row.get_by_name::<i64>("seq_bound").ok().flatten().unwrap_or(0);
            rows.push((key.map(|key| key.0.to_string()).unwrap_or_default(), bound));
        }
        pg_sys::systable_endscan(scan);
        pg_sys::table_close(rel, lock);
        rows
    }
}
