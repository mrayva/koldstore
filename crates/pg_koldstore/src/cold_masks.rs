//! Masks for keys a committed transaction hydrated, until the async mirror applies that transaction.
//!
//! A cold row is changed or deleted by hydrating it (copying it from cold storage back into the heap)
//! and then changing the heap copy. Readers hide the stale cold copy only once the mirror lists the
//! key, and the mirror is written by the async applier some time after the commit. In between, a
//! committed `DELETE` would still return the deleted row, and an `UPDATE` whose new value no longer
//! matches a query's filter would still return the old version.
//!
//! The hydrating transaction therefore records each key in `koldstore.pending_cold_masks`, in the
//! same transaction: the mask becomes visible exactly when the change does, and disappears with it
//! on rollback. The merge scan hides cold versions of a masked key, and the applier deletes the masks
//! of every transaction it applies, in the transaction that writes the mirror rows, so readers switch
//! from the mask to the mirror atomically.
//!
//! A mask carries a `seq` bound: the highest seq stored in the table's cold segments when the key was
//! hydrated. It hides only cold versions up to that bound, so a newer version flushed later is never
//! hidden by a mask the applier failed to remove.
//!
//! Databases created before this table existed get it from `koldstore.sync_sql_objects()`; until
//! then the masks are skipped and reads behave as before.

use koldstore_common::{quote_ident, LogicalPk, PkColumn};
use pgrx::datum::DatumWithOid;
use pgrx::pg_sys;

/// Whether `koldstore.pending_cold_masks` exists in this database.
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
pub(crate) fn load(
    table_oid: pg_sys::Oid,
    pk_columns: &[PkColumn],
) -> Result<Vec<(LogicalPk, i64)>, String> {
    if !table_exists() {
        return Ok(Vec::new());
    }
    let rows = crate::catalog::owner::with_extension_owner(|| {
        pgrx::Spi::connect(|client| {
            let table = client.select(
                "SELECT key::text, seq_bound FROM koldstore.pending_cold_masks WHERE table_oid = $1",
                None,
                &[DatumWithOid::from(table_oid)],
            )?;
            let mut rows = Vec::new();
            for row in table {
                let key = row.get::<String>(1)?.unwrap_or_default();
                let bound = row.get::<i64>(2)?.unwrap_or(0);
                rows.push((key, bound));
            }
            Ok::<_, pgrx::spi::SpiError>(rows)
        })
    })?
    .map_err(|error| format!("load pending cold masks: {error}"))?;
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

/// Deletes the masks of transactions `xids`, which the caller has just applied to the mirror in the
/// current transaction.
///
/// Each transaction is waited for until it has fully ended (logical decoding can return a commit a
/// moment before the committing backend leaves the process array), and the delete runs with the
/// latest snapshot rather than the caller's, so a fence running inside a `REPEATABLE READ`
/// transaction still removes masks committed after that transaction's snapshot.
pub(crate) fn forget_transactions(xids: &[u32]) -> Result<(), String> {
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
    crate::catalog::owner::with_extension_owner(|| unsafe { delete_with_latest_snapshot(&ids) })?
}

/// `DELETE FROM koldstore.pending_cold_masks WHERE source_xid = ANY($1)` under a fresh snapshot.
unsafe fn delete_with_latest_snapshot(ids: &[i64]) -> Result<(), String> {
    unsafe {
        if pg_sys::SPI_connect() != pg_sys::SPI_OK_CONNECT as i32 {
            return Err("pending cold masks: SPI_connect failed".to_string());
        }
        let result = (|| {
            let mut argtypes = [pg_sys::INT8ARRAYOID];
            let plan = pg_sys::SPI_prepare(
                c"DELETE FROM koldstore.pending_cold_masks WHERE source_xid = ANY($1)".as_ptr(),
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
            if rc != pg_sys::SPI_OK_DELETE as i32 {
                return Err(format!("pending cold masks: delete returned {rc}"));
            }
            Ok(())
        })();
        pg_sys::SPI_finish();
        result
    }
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
