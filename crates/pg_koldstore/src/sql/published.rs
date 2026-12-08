//! Keeps tables that move rows to cold storage out of logical publications.
//!
//! Logical replication carries the heap, not the table's contents: flush reaches
//! subscribers as `DELETE`s, hydration and unmanage as `INSERT`s of rows a subscriber
//! may still have, and purging cold rows not at all. `koldstore.allow_published_tables`
//! accepts that, for subscribers that read the same cold tier.

use pgrx::datum::DatumWithOid;

const ADVICE: &str = "its subscribers would receive flush as DELETE and rehydration as duplicate \
    INSERT, and would miss purges of cold rows. Set koldstore.allow_published_tables = on only if \
    the subscribers read the same cold storage (set it where background workers see it too)";

/// Publications other than KoldStore's own that carry `table_oid`, directly or through
/// a partition root.
fn publications_of(table_oid: pgrx::pg_sys::Oid) -> Result<Option<String>, String> {
    crate::catalog::owner::with_extension_owner(|| {
        crate::spi::select_one_sql::<String>(
            "SELECT pg_catalog.string_agg(p.pubname, ', ' ORDER BY p.pubname) \
             FROM pg_catalog.pg_publication p \
             WHERE p.pubname <> $2 AND EXISTS ( \
               SELECT 1 FROM pg_catalog.pg_get_publication_tables(p.pubname::text) g \
               WHERE g.relid = $1::oid \
                  OR g.relid IN (SELECT a.relid::oid FROM pg_catalog.pg_partition_ancestors($1::oid) a))",
            &[
                DatumWithOid::from(table_oid),
                DatumWithOid::from(koldstore_wal_mirror::wal::naming::PUBLICATION_NAME),
            ],
        )
        .map_err(|error| error.to_string())
    })?
}

/// Errors when `table_oid` is published and the opt-in is off.
pub(crate) fn require_unpublished(table_oid: pgrx::pg_sys::Oid, action: &str) -> Result<(), String> {
    if crate::guc::allow_published_tables() {
        return Ok(());
    }
    match publications_of(table_oid)? {
        Some(names) => Err(format!("cannot {action}: the table is in publication {names}; {ADVICE}")),
        None => Ok(()),
    }
}

/// Errors when publication `name` now carries a table that has a flush policy.
/// Runs after the `CREATE`/`ALTER PUBLICATION`, so the error rolls it back.
pub(crate) fn reject_publishing_tiered(name: &str) -> Result<(), String> {
    if crate::guc::allow_published_tables() || name == koldstore_wal_mirror::wal::naming::PUBLICATION_NAME {
        return Ok(());
    }
    let table = crate::catalog::owner::with_extension_owner(|| {
        crate::spi::select_one_sql::<String>(
            "SELECT pg_catalog.min(s.table_oid::oid::regclass::text) \
             FROM koldstore.schemas s \
             JOIN pg_catalog.pg_get_publication_tables($1) g \
               ON g.relid = s.table_oid::oid \
               OR g.relid IN (SELECT a.relid::oid FROM pg_catalog.pg_partition_ancestors(s.table_oid::oid) a) \
             WHERE s.active AND s.options ? 'flush_policy'",
            &[DatumWithOid::from(name)],
        )
        .map_err(|error| error.to_string())
    })??;
    match table {
        Some(table) => Err(format!(
            "cannot publish {table}, which moves rows to cold storage: {ADVICE}"
        )),
        None => Ok(()),
    }
}
