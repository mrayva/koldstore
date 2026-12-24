//! `koldstore.import_table`: loads a `koldstore.export_table` archive into a table.
//!
//! The target is an ordinary table: a new empty one (for example from `pg_dump --schema-only`),
//! one that already holds rows, or a managed table. The archive's rows are inserted in one
//! transaction, so a failure leaves the target as it was. Rows go into the heap; on a managed table
//! they are hot rows that the next flush moves to cold storage like any other insert.
//!
//! A key that is already present is handled by `on_conflict`:
//!
//! - `error` (default): the import fails with PostgreSQL's unique violation. On a managed table the
//!   insert guard raises the same error for a key that exists only in cold storage.
//! - `skip`: `ON CONFLICT DO NOTHING`; the existing row wins.
//! - `replace`: `ON CONFLICT (primary key) DO UPDATE`; the archive row wins. Needs a primary key.
//!
//! On a managed table `skip` and `replace` run with `koldstore.hydrate_on_write` on for the import's
//! statements only, so a conflicting cold row is hydrated first and native conflict handling sees it.

use koldstore_parquet::{read_export_file_rows, PgColumn, PgType};
use pgrx::datum::DatumWithOid;
use serde_json::{json, Value};

use super::export::{load_storage_client, validate_prefix};
use koldstore_storage::StorageClient;

/// Rows per `INSERT` statement.
const INSERT_ROWS: usize = 1000;

fn manifest_columns(manifest: &Value) -> Result<Vec<PgColumn>, String> {
    manifest["columns"]
        .as_array()
        .ok_or("export manifest has no columns")?
        .iter()
        .map(|column| {
            let name = column["name"]
                .as_str()
                .ok_or("export manifest column has no name")?;
            let type_name = column["type"]
                .as_str()
                .ok_or("export manifest column has no type")?;
            let pg_type = PgType::from_postgres_name(type_name)
                .map_err(|error| format!("column `{name}`: {error}"))?;
            Ok(PgColumn::new(
                name.to_string(),
                pg_type,
                column["nullable"].as_bool().unwrap_or(true),
            ))
        })
        .collect()
}

/// What to do with an archive row whose key is already in the target.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum OnConflict {
    Error,
    Skip,
    Replace,
}

impl OnConflict {
    pub(crate) fn parse(value: &str) -> Result<Self, String> {
        match value.trim().to_ascii_lowercase().as_str() {
            "error" => Ok(Self::Error),
            "skip" => Ok(Self::Skip),
            "replace" => Ok(Self::Replace),
            other => Err(format!(
                "on_conflict must be 'error', 'skip' or 'replace', not '{other}'"
            )),
        }
    }

    fn as_str(self) -> &'static str {
        match self {
            Self::Error => "error",
            Self::Skip => "skip",
            Self::Replace => "replace",
        }
    }
}

/// The `INSERT` statement for one batch of archive rows.
fn insert_statement(
    relation: &str,
    columns: &[String],
    primary_key: &[String],
    on_conflict: OnConflict,
) -> String {
    let column_list = columns.join(", ");
    let conflict = match on_conflict {
        OnConflict::Error => String::new(),
        OnConflict::Skip => " ON CONFLICT DO NOTHING".to_string(),
        OnConflict::Replace => {
            let set = columns
                .iter()
                .filter(|column| !primary_key.contains(column))
                .map(|column| format!("{column} = EXCLUDED.{column}"))
                .collect::<Vec<_>>();
            if set.is_empty() {
                // Every archive column is part of the key: the row is already exactly there.
                format!(" ON CONFLICT ({}) DO NOTHING", primary_key.join(", "))
            } else {
                format!(" ON CONFLICT ({}) DO UPDATE SET {}", primary_key.join(", "), set.join(", "))
            }
        }
    };
    format!(
        "INSERT INTO {relation} ({column_list}) OVERRIDING SYSTEM VALUE \
         SELECT {column_list} FROM jsonb_populate_recordset(NULL::{relation}, $1){conflict}"
    )
}

/// The target's primary-key columns, quoted like the archive columns, in key order.
fn primary_key_columns(table_oid: pgrx::pg_sys::Oid) -> Result<Vec<String>, String> {
    let names = pgrx::Spi::get_one_with_args::<Vec<String>>(
        "SELECT array_agg(a.attname::text ORDER BY k.ord) \
         FROM pg_index i CROSS JOIN LATERAL unnest(i.indkey) WITH ORDINALITY AS k(attnum, ord) \
         JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = k.attnum \
         WHERE i.indrelid = $1 AND i.indisprimary",
        &[DatumWithOid::from(table_oid)],
    )
    .map_err(|error| error.to_string())?;
    Ok(names
        .unwrap_or_default()
        .iter()
        .map(|name| koldstore_common::quote_ident(name))
        .collect())
}

/// Imports the archive under `prefix` of `storage_name` into `table_oid`.
pub(crate) fn import_table_value(
    table_oid: pgrx::pg_sys::Oid,
    storage_name: &str,
    prefix: &str,
    on_conflict: OnConflict,
) -> Result<Value, String> {
    let managed = crate::catalog::cache::is_managed_relation(table_oid);
    let args = [DatumWithOid::from(table_oid)];
    let relkind = pgrx::Spi::get_one_with_args::<String>(
        "SELECT relkind::text FROM pg_class WHERE oid = $1",
        &args,
    )
    .map_err(|error| error.to_string())?
    .unwrap_or_default();
    if relkind != "r" {
        return Err("the target must be an ordinary (non-partitioned) table".to_string());
    }
    let relation = pgrx::Spi::get_one_with_args::<String>(
        "SELECT format('%I.%I', n.nspname, c.relname) FROM pg_class c \
         JOIN pg_namespace n ON n.oid = c.relnamespace WHERE c.oid = $1",
        &args,
    )
    .map_err(|error| error.to_string())?
    .ok_or("target table not found")?;
    // Held to commit: nothing else may write while the archive loads (reads go on).
    pgrx::Spi::run(&format!("LOCK TABLE {relation} IN SHARE ROW EXCLUSIVE MODE"))
        .map_err(|error| error.to_string())?;
    let primary_key = primary_key_columns(table_oid)?;
    if on_conflict == OnConflict::Replace && primary_key.is_empty() {
        return Err("on_conflict => 'replace' needs a primary key on the target".to_string());
    }

    let client = load_storage_client(storage_name)?;
    let prefix = validate_prefix(prefix)?;
    let manifest_key = format!("{prefix}/export-manifest.json");
    let manifest: Value = serde_json::from_slice(
        &client
            .get(&manifest_key)
            .map_err(|error| format!("reading `{manifest_key}` failed: {error}"))?,
    )
    .map_err(|error| format!("`{manifest_key}` is not valid JSON: {error}"))?;
    if manifest["format"] != "koldstore-export-v1" {
        return Err(format!("unsupported export format {}", manifest["format"]));
    }
    let columns = manifest_columns(&manifest)?;
    for column in &columns {
        let present = pgrx::Spi::get_one_with_args::<bool>(
            "SELECT EXISTS (SELECT 1 FROM pg_attribute WHERE attrelid = $1 AND attname = $2 \
             AND attnum > 0 AND NOT attisdropped AND attgenerated = '')",
            &[
                DatumWithOid::from(table_oid),
                DatumWithOid::from(column.name.as_str()),
            ],
        )
        .map_err(|error| error.to_string())?
        .unwrap_or(false);
        if !present {
            return Err(format!(
                "the target table has no insertable column `{}`",
                column.name
            ));
        }
    }
    let quoted = columns
        .iter()
        .map(|column| koldstore_common::quote_ident(&column.name))
        .collect::<Vec<_>>();
    if on_conflict == OnConflict::Replace {
        // A key column the archive does not carry would be filled from defaults, never matched.
        if let Some(missing) = primary_key.iter().find(|column| !quoted.contains(column)) {
            return Err(format!(
                "on_conflict => 'replace': the archive has no primary-key column {missing}"
            ));
        }
    }
    let insert_sql = insert_statement(&relation, &quoted, &primary_key, on_conflict);

    // Archive text that can hold money (money columns, arrays, ranges, composites) was written
    // under `lc_monetary = C`, so it is parsed under it too, whatever the session uses.
    // A managed table's cold rows are invisible to native conflict handling until hydrated.
    let nest = unsafe { pgrx::pg_sys::NewGUCNestLevel() };
    let mut settings = vec!["pg_catalog.set_config('lc_monetary', 'C', true)"];
    if managed && on_conflict != OnConflict::Error {
        settings.push("pg_catalog.set_config('koldstore.hydrate_on_write', 'on', true)");
    }
    let set = pgrx::Spi::run(&format!("SELECT {}", settings.join(", ")))
        .map_err(|error| error.to_string());
    let loaded = set.and_then(|()| load_files(&client, &prefix, &manifest, &columns, &insert_sql));
    // On error the transaction aborts, which restores the settings anyway.
    unsafe { pgrx::pg_sys::AtEOXact_GUC(true, nest) };
    let (total, written, files) = loaded?;
    if manifest["row_count"]
        .as_u64()
        .is_some_and(|rows| rows != total)
    {
        return Err(format!(
            "imported {total} rows, the manifest says {}",
            manifest["row_count"]
        ));
    }
    Ok(json!({
        "storage": storage_name,
        "prefix": prefix,
        "rows": total,
        "written": written,
        "skipped": total - written,
        "on_conflict": on_conflict.as_str(),
        "managed": managed,
        "files": files,
    }))
}

/// Reads every archive file and inserts its rows; returns (rows read, rows written, files).
fn load_files(
    client: &impl StorageClient,
    prefix: &str,
    manifest: &Value,
    columns: &[PgColumn],
    insert_sql: &str,
) -> Result<(u64, u64, usize), String> {
    let mut total = 0_u64;
    let mut written = 0_u64;
    let files = manifest["files"]
        .as_array()
        .ok_or("export manifest has no file list")?;
    for file in files {
        let name = file["path"]
            .as_str()
            .ok_or("export manifest file has no path")?;
        let key = format!("{prefix}/{name}");
        let bytes = client
            .get(&key)
            .map_err(|error| format!("reading `{key}` failed: {error}"))?;
        // Archives written before checksums existed carry none; everything else must match.
        if let Some(want) = file["sha256"].as_str() {
            let have = koldstore_storage::content_checksum_sha256_hex(&bytes);
            if have != want {
                return Err(format!("`{key}` is corrupt: sha256 {have}, the manifest says {want}"));
            }
        }
        let expected = file["rows"].as_u64();
        let mut file_rows = 0_u64;
        read_export_file_rows(bytes, columns, |rows| {
            for chunk in rows.chunks(INSERT_ROWS) {
                let batch = [DatumWithOid::from(pgrx::JsonB(Value::Array(chunk.to_vec())))];
                written += pgrx::Spi::connect_mut(|client| {
                    client.update(insert_sql, None, &batch).map(|table| table.len() as u64)
                })
                .map_err(|error| error.to_string())?;
                file_rows += chunk.len() as u64;
            }
            Ok(())
        })
        .map_err(|error| format!("`{key}`: {error}"))?;
        if expected.is_some_and(|rows| rows != file_rows) {
            return Err(format!(
                "`{key}` holds {file_rows} rows, the manifest says {expected:?}"
            ));
        }
        total += file_rows;
    }
    Ok((total, written, files.len()))
}

/// Loads a `koldstore.export_table` archive into a table, which may already hold rows or be managed.
///
/// SQL contract: `koldstore.import_table(table_name regclass, storage text, prefix text,
/// on_conflict text DEFAULT 'error') → jsonb` (`{rows, written, skipped, ...}`).
///
/// Superuser only, because it reads through a registered storage's credentials. The archive's
/// columns must all exist in the target; the load is one transaction. `on_conflict` is `error`,
/// `skip` (keep the existing row) or `replace` (take the archive row; needs a primary key).
#[pgrx::pg_extern(name = "import_table", schema = "koldstore", security_definer)]
pub fn import_table_pg(
    table_name: pgrx::PgRelation,
    storage: &str,
    prefix: &str,
    on_conflict: pgrx::default!(&str, "'error'"),
) -> pgrx::JsonB {
    crate::security::require_superuser("import a table archive");
    OnConflict::parse(on_conflict)
        .and_then(|mode| import_table_value(table_name.oid(), storage, prefix, mode))
        .map(pgrx::JsonB)
        .unwrap_or_else(|error| pgrx::error!("import_table failed: {error}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cols(names: &[&str]) -> Vec<String> {
        names.iter().map(|name| (*name).to_string()).collect()
    }

    #[test]
    fn on_conflict_modes_parse_and_reject_unknown_values() {
        assert_eq!(OnConflict::parse("error"), Ok(OnConflict::Error));
        assert_eq!(OnConflict::parse(" Skip "), Ok(OnConflict::Skip));
        assert_eq!(OnConflict::parse("REPLACE"), Ok(OnConflict::Replace));
        assert!(OnConflict::parse("merge").is_err());
    }

    #[test]
    fn insert_statements_carry_the_conflict_clause() {
        let columns = cols(&["id", "body"]);
        let key = cols(&["id"]);
        let plain = insert_statement("s.t", &columns, &key, OnConflict::Error);
        assert!(!plain.contains("ON CONFLICT"), "{plain}");
        let skip = insert_statement("s.t", &columns, &key, OnConflict::Skip);
        assert!(skip.ends_with(" ON CONFLICT DO NOTHING"), "{skip}");
        let replace = insert_statement("s.t", &columns, &key, OnConflict::Replace);
        assert!(replace.ends_with(" ON CONFLICT (id) DO UPDATE SET body = EXCLUDED.body"), "{replace}");
        let key_only = insert_statement("s.t", &key, &key, OnConflict::Replace);
        assert!(key_only.ends_with(" ON CONFLICT (id) DO NOTHING"), "{key_only}");
    }
}
