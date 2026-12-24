//! Cold-tier metadata carried inside a logical dump.
//!
//! `export_table_metadata` / `import_table_metadata` carry one table's cold tier across a hot-only
//! dump, but the `jsonb` has to be saved and replayed by hand. This module keeps it in the database
//! instead, where `pg_dump` picks it up:
//!
//! - [`prepare_dump_pg`] stores every managed table's metadata (and a fingerprint of its cold
//!   segment set) in `koldstore.dump_metadata`, a catalog table registered with
//!   `pg_extension_config_dump`. Its dump condition only matches while
//!   `koldstore.dump_cold_as_metadata` is on, so a dump carries the metadata exactly when it carries
//!   hot rows only; a default dump (all rows, merged) carries none and restores ordinary tables as
//!   before.
//! - [`check_copy_for_dump`] runs for each `COPY <managed table> TO` while
//!   `koldstore.dump_cold_as_metadata` is on, inside the dump's snapshot. It fails the dump when the
//!   stored metadata no longer describes the table (a flush, compaction or TRUNCATE since
//!   `prepare_dump`, or a cold row changed and not flushed yet): the hot rows plus that metadata
//!   would lose or resurrect rows.
//! - [`restore_from_dump_pg`] re-manages each restored table from its stored metadata and adopts
//!   the segments, then removes the row.

use pgrx::datum::DatumWithOid;
use serde_json::{json, Value};

/// `extcondition` of `koldstore.dump_metadata`: rows are dumped only by a hot-only dump.
pub(crate) const DUMP_CONDITION: &str =
    "WHERE pg_catalog.current_setting('koldstore.dump_cold_as_metadata', true) = 'on'";

fn spi_err(error: impl std::fmt::Display) -> String {
    error.to_string()
}

/// `schema.table`, quoted, as stored in `dump_metadata.table_name`.
fn table_key(table_oid: pgrx::pg_sys::Oid) -> Result<String, String> {
    pgrx::Spi::get_one_with_args::<String>(
        "SELECT format('%I.%I', n.nspname, c.relname) FROM pg_class c \
         JOIN pg_namespace n ON n.oid = c.relnamespace WHERE c.oid = $1",
        &[DatumWithOid::from(table_oid)],
    )
    .map_err(spi_err)?
    .ok_or_else(|| "table not found".to_string())
}

/// Digest of the table's published cold state: its segment set and manifest generations. Any
/// flush, compaction or TRUNCATE changes it.
fn fingerprint(table_oid: pgrx::pg_sys::Oid) -> Result<String, String> {
    pgrx::Spi::get_one_with_args::<String>(
        "SELECT md5(
           COALESCE((SELECT string_agg(segment_id::text || ':' || status, ',' ORDER BY segment_id)
                     FROM koldstore.cold_segments
                     WHERE table_oid = $1 AND status IN ('active', 'history')), '')
           || '|' ||
           COALESCE((SELECT string_agg(scope_key || ':' || generation, ',' ORDER BY scope_key)
                     FROM koldstore.manifest WHERE table_oid = $1), ''))",
        &[DatumWithOid::from(table_oid)],
    )
    .map_err(spi_err)?
    .ok_or_else(|| "could not fingerprint the cold tier".to_string())
}

fn dump_table_exists() -> Result<bool, String> {
    pgrx::Spi::get_one::<bool>("SELECT to_regclass('koldstore.dump_metadata') IS NOT NULL")
        .map_err(spi_err)
        .map(|exists| exists.unwrap_or(false))
}

/// Registers `koldstore.dump_metadata` for `pg_dump` when it is not yet. A fresh install and the
/// upgrade script do it with `pg_extension_config_dump`; a database that got the table from
/// `sync_sql_objects` cannot call that outside an extension script, so the registration is written
/// to `pg_extension` directly (superuser only, like this function's callers).
fn ensure_dump_registration() -> Result<(), String> {
    pgrx::Spi::run_with_args(
        "UPDATE pg_catalog.pg_extension
         SET extconfig = COALESCE(extconfig, '{}') || 'koldstore.dump_metadata'::regclass::oid,
             extcondition = COALESCE(extcondition, '{}') || $1
         WHERE extname = 'koldstore'
           AND NOT ('koldstore.dump_metadata'::regclass::oid = ANY (COALESCE(extconfig, '{}')))",
        &[DatumWithOid::from(DUMP_CONDITION)],
    )
    .map_err(spi_err)
}

/// OIDs of the named tables (`schema.table` text), each of which must be managed.
fn resolve_managed(names: &[String]) -> Result<Vec<pgrx::pg_sys::Oid>, String> {
    names
        .iter()
        .map(|name| {
            let oid = pgrx::Spi::get_one_with_args::<pgrx::pg_sys::Oid>(
                "SELECT to_regclass($1)::oid",
                &[DatumWithOid::from(name.as_str())],
            )
            .map_err(spi_err)?
            .filter(|oid| *oid != pgrx::pg_sys::InvalidOid)
            .ok_or_else(|| format!("table {name} does not exist"))?;
            super::backup::managed_table_oids(Some(oid))
                .map_err(|error| format!("{name}: {error}"))?;
            Ok(oid)
        })
        .collect()
}

fn prepare_value(only: Option<Vec<String>>) -> Result<Value, String> {
    if !dump_table_exists()? {
        return Err(
            "koldstore.dump_metadata does not exist in this database; run \
             SELECT koldstore.sync_sql_objects(dry_run => false) first"
                .to_string(),
        );
    }
    ensure_dump_registration()?;
    // Rows of tables that were dropped, renamed or unmanaged since an earlier call would make
    // restore_from_dump fail; they describe nothing a dump can carry.
    pgrx::Spi::run(
        "DELETE FROM koldstore.dump_metadata WHERE to_regclass(table_name) IS NULL \
         OR to_regclass(table_name)::oid NOT IN (SELECT table_oid FROM koldstore.schemas WHERE active)",
    )
    .map_err(spi_err)?;
    let oids = match &only {
        Some(names) => resolve_managed(names)?,
        None => {
            pgrx::Spi::run("DELETE FROM koldstore.dump_metadata").map_err(spi_err)?;
            super::backup::managed_table_oids(None)?
        }
    };
    let mut tables = Vec::new();
    for table_oid in oids {
        let key = table_key(table_oid)?;
        let before = fingerprint(table_oid)?;
        let metadata = super::table_metadata::export_value(table_oid, true)
            .map_err(|error| format!("{key}: {error}"))?;
        let after = fingerprint(table_oid)?;
        if before != after {
            return Err(format!(
                "{key}: a flush or compaction finished while its metadata was read; retry"
            ));
        }
        let segments = metadata["segments"].as_array().map_or(0, Vec::len);
        pgrx::Spi::run_with_args(
            "INSERT INTO koldstore.dump_metadata (table_name, metadata, fingerprint) VALUES ($1, $2, $3) \
             ON CONFLICT (table_name) DO UPDATE SET metadata = EXCLUDED.metadata, \
             fingerprint = EXCLUDED.fingerprint, prepared_at = now()",
            &[
                DatumWithOid::from(key.as_str()),
                DatumWithOid::from(pgrx::JsonB(metadata)),
                DatumWithOid::from(after.as_str()),
            ],
        )
        .map_err(spi_err)?;
        tables.push(json!({ "table": key, "segments": segments }));
    }
    Ok(json!({
        "tables": tables,
        "hint": "take the dump now, with koldstore.dump_cold_as_metadata = on \
                 (PGOPTIONS='-c koldstore.dump_cold_as_metadata=on' pg_dump ...); \
                 after restoring, run SELECT koldstore.restore_from_dump()",
    }))
}

/// Stores every managed table's cold-tier metadata in `koldstore.dump_metadata` for the next
/// hot-only `pg_dump`.
///
/// SQL contract: `koldstore.prepare_dump(tables text[] DEFAULT NULL) → jsonb`
/// (`{tables: [{table, segments}], hint}`).
///
/// Superuser only. Without `tables` it stores every managed table and drops whatever an earlier call
/// stored; with `tables` (`schema.table` names) it refreshes just those. Refuses, like
/// `export_table_metadata`, while a table has unflushed delete markers, pending segments or an
/// out-of-sync manifest. Take the dump right afterwards with `koldstore.dump_cold_as_metadata = on`;
/// a flush, compaction or cold-row change in between makes that dump fail instead of losing rows.
#[pgrx::pg_extern(name = "prepare_dump", schema = "koldstore", security_definer)]
pub fn prepare_dump_pg(tables: pgrx::default!(Option<Vec<String>>, "NULL")) -> pgrx::JsonB {
    crate::security::require_superuser("prepare a dump");
    prepare_value(tables)
        .map(pgrx::JsonB)
        .unwrap_or_else(|error| pgrx::error!("prepare_dump failed: {error}"))
}

/// Why a hot-only `COPY` of `table_oid` would not restore the table, if it would not.
///
/// Called for `COPY <managed table> TO` while `koldstore.dump_cold_as_metadata` is on, in the
/// dump's own snapshot (read only). With no stored metadata at all the caller is on the manual
/// `export_table_metadata` path and nothing is checked.
pub(crate) fn copy_for_dump_problem(
    table_oid: pgrx::pg_sys::Oid,
) -> Result<Option<String>, String> {
    if !dump_table_exists()? {
        return Ok(None);
    }
    let any = pgrx::Spi::get_one::<bool>("SELECT EXISTS (SELECT 1 FROM koldstore.dump_metadata)")
        .map_err(spi_err)?
        .unwrap_or(false);
    if !any {
        return Ok(None);
    }
    let key = table_key(table_oid)?;
    let stored = pgrx::Spi::get_one_with_args::<String>(
        "SELECT (SELECT fingerprint FROM koldstore.dump_metadata WHERE table_name = $1)",
        &[DatumWithOid::from(key.as_str())],
    )
    .map_err(spi_err)?;
    let Some(stored) = stored else {
        return Ok(Some(format!(
            "{key} has no stored cold-tier metadata (managed after koldstore.prepare_dump()?)"
        )));
    };
    if stored != fingerprint(table_oid)? {
        return Ok(Some(format!(
            "{key}'s cold tier changed (flush, compaction or TRUNCATE) since koldstore.prepare_dump()"
        )));
    }
    let masks = pgrx::Spi::get_one_with_args::<bool>(
        "SELECT to_regclass('koldstore.pending_cold_masks') IS NOT NULL AND EXISTS \
         (SELECT 1 FROM koldstore.pending_cold_masks WHERE table_oid = $1)",
        &[DatumWithOid::from(table_oid)],
    )
    .map_err(spi_err)?
    .unwrap_or(false);
    if masks {
        return Ok(Some(format!(
            "{key} has cold rows changed or deleted since its last flush"
        )));
    }
    let mirror = pgrx::Spi::get_one_with_args::<String>(
        "SELECT (SELECT mirror_relation::text FROM koldstore.schemas WHERE table_oid = $1 AND active)",
        &[DatumWithOid::from(table_oid)],
    )
    .map_err(spi_err)?;
    if let Some(mirror) = mirror {
        let tombstones = pgrx::Spi::get_one::<bool>(&format!(
            "SELECT EXISTS (SELECT 1 FROM {mirror} WHERE op = 3)"
        ))
        .map_err(spi_err)?
        .unwrap_or(false);
        if tombstones {
            return Ok(Some(format!(
                "{key} has delete markers that are not flushed yet"
            )));
        }
    }
    Ok(None)
}

/// Fails the statement when a hot-only `COPY` of `table_oid` would not restore the table.
pub(crate) fn check_copy_for_dump(table_oid: pgrx::pg_sys::Oid) {
    match copy_for_dump_problem(table_oid) {
        Ok(None) => {}
        Ok(Some(problem)) => pgrx::error!(
            "koldstore: hot-only dump refused: {problem}; run SELECT koldstore.prepare_dump() and \
             take the dump again (or dump with koldstore.dump_cold_as_metadata off to export all rows)"
        ),
        Err(error) => pgrx::error!("koldstore: cannot check the dump metadata: {error}"),
    }
}

fn restore_value(only: Option<Vec<String>>) -> Result<Value, String> {
    if !dump_table_exists()? {
        return Err("koldstore.dump_metadata does not exist in this database".to_string());
    }
    let rows: Vec<(String, Value)> = pgrx::Spi::connect(|client| {
        client
            .select(
                "SELECT table_name, metadata::text FROM koldstore.dump_metadata ORDER BY table_name",
                None,
                &[],
            )?
            .map(|row| {
                Ok((
                    row.get::<String>(1)?.unwrap_or_default(),
                    row.get::<String>(2)?.unwrap_or_default(),
                ))
            })
            .collect::<Result<Vec<_>, pgrx::spi::Error>>()
    })
    .map_err(spi_err)?
    .into_iter()
    .map(|(name, text)| Ok((name, serde_json::from_str(&text).map_err(spi_err)?)))
    .collect::<Result<_, String>>()?;
    let wanted = |name: &str| {
        only.as_ref()
            .is_none_or(|list| list.iter().any(|item| item == name))
    };
    let mut restored = Vec::new();
    for (name, metadata) in rows.iter().filter(|(name, _)| wanted(name)) {
        let oid = pgrx::Spi::get_one_with_args::<pgrx::pg_sys::Oid>(
            "SELECT to_regclass($1)::oid",
            &[DatumWithOid::from(name.as_str())],
        )
        .map_err(spi_err)?
        .filter(|oid| *oid != pgrx::pg_sys::InvalidOid)
        .ok_or_else(|| {
            format!("{name} was not restored; restore the table (with its rows) first")
        })?;
        let segments = super::table_metadata::import_value(oid, metadata)
            .map_err(|error| format!("{name}: {error}"))?;
        pgrx::Spi::run_with_args(
            "DELETE FROM koldstore.dump_metadata WHERE table_name = $1",
            &[DatumWithOid::from(name.as_str())],
        )
        .map_err(spi_err)?;
        restored.push(json!({ "table": name, "segments": segments }));
    }
    if let Some(list) = &only {
        if let Some(missing) = list
            .iter()
            .find(|item| !rows.iter().any(|(name, _)| name == *item))
        {
            return Err(format!("no stored metadata for {missing}"));
        }
    }
    Ok(json!({
        "tables": restored,
        "hint": "check each table with SELECT koldstore.validate_cold_storage(table, deep => true)",
    }))
}

/// Re-manages the tables a hot-only dump restored, from the metadata the dump carried.
///
/// SQL contract: `koldstore.restore_from_dump(tables text[] DEFAULT NULL) → jsonb`
/// (`{tables: [{table, segments}], hint}`).
///
/// Superuser only. For each row of `koldstore.dump_metadata` (or only the named `schema.table`
/// entries) the restored table is managed with its exported options and adopts its cold segments
/// under its new OID, exactly as `import_table_metadata`; the row is then removed. The storage the
/// metadata names must be registered and serve the same objects. One transaction: a failure
/// restores nothing.
#[pgrx::pg_extern(name = "restore_from_dump", schema = "koldstore", security_definer)]
pub fn restore_from_dump_pg(tables: pgrx::default!(Option<Vec<String>>, "NULL")) -> pgrx::JsonB {
    crate::security::require_superuser("restore tables from a dump");
    // Provision the async mirror slot before any SPI call (see import_table_metadata).
    crate::mirror::lifecycle::prepare_capture()
        .unwrap_or_else(|error| pgrx::error!("restore_from_dump failed: {error}"));
    restore_value(tables)
        .map(pgrx::JsonB)
        .unwrap_or_else(|error| pgrx::error!("restore_from_dump failed: {error}"))
}
