//! `koldstore.export_table`: a merged hot+cold snapshot as plain Parquet plus a manifest.

use crate::common;

use anyhow::Result;
use arrow_array::{cast::AsArray, Array, Int64Array};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use tokio_postgres::error::SqlState;

#[tokio::test]
async fn export_table_writes_merged_snapshot() -> Result<()> {
    for target in common::scenario_pg_matrix() {
        let db = common::TestDb::start(target, "export_table").await?;
        let table = db.create_indexed_items_table("export_items", 50).await?;
        db.manage_shared(&table.relation, "id").await?;
        let rel = &table.relation;
        db.client
            .batch_execute("SET koldstore.min_max_rows_per_file = 1")
            .await?;
        db.flush_table_with_force(rel, true).await?;

        // Hot changes on top of cold: an update, deletes of cold rows, and new rows.
        db.client
            .batch_execute("SET koldstore.hydrate_on_write = on")
            .await?;
        for sql in [
            format!("UPDATE {rel} SET title = 'changed' WHERE id IN (10, 20, 30, 40, 50)"),
            format!("DELETE FROM {rel} WHERE id IN (7, 14, 21, 28, 35, 42, 49)"),
            format!(
                "INSERT INTO {rel} (id, account_id, title, qty, category)
                 SELECT g, 1, 'new-' || g, 5, 'odd' FROM generate_series(51, 60) g"
            ),
        ] {
            db.client.batch_execute(&sql).await?;
        }
        // Delete tombstones reach the merge scan through the async mirror.
        db.client
            .batch_execute("SELECT koldstore.wait_for_async_mirror()")
            .await?;

        let storage = &db.storage_name;
        let summary: String = db
            .client
            .query_one(
                &format!("SELECT koldstore.export_table('{rel}'::regclass, '{storage}', 'exp/run1', 20)::text"),
                &[],
            )
            .await
            .map_err(|e| anyhow::anyhow!("export_table: {:?}", e.as_db_error()))?
            .get(0);
        let summary: serde_json::Value = serde_json::from_str(&summary)?;
        let expected: i64 = db
            .client
            .query_one(&format!("SELECT count(*) FROM {rel}"), &[])
            .await?
            .get(0);
        assert_eq!(summary["rows"], expected, "{summary}");
        assert!(
            summary["files"].as_i64().unwrap() >= 2,
            "max_rows_per_file=20 must split: {summary}"
        );

        let manifest: serde_json::Value = serde_json::from_slice(&std::fs::read(
            db.storage_root.join("exp/run1/export-manifest.json"),
        )?)?;
        assert_eq!(manifest["format"], "koldstore-export-v1");
        assert_eq!(manifest["row_count"], expected);
        let names: Vec<&str> = manifest["columns"]
            .as_array()
            .unwrap()
            .iter()
            .map(|c| c["name"].as_str().unwrap())
            .collect();
        assert_eq!(
            names,
            ["id", "account_id", "title", "qty", "category", "created_at"]
        );

        // Read every file back: only the table's columns, ids ascending, matching the live table.
        let mut ids = Vec::new();
        let mut titles_changed = 0;
        for file in manifest["files"].as_array().unwrap() {
            let path = db
                .storage_root
                .join("exp/run1")
                .join(file["path"].as_str().unwrap());
            let builder = ParquetRecordBatchReaderBuilder::try_new(std::fs::File::open(path)?)?;
            let fields: Vec<String> = builder
                .schema()
                .fields()
                .iter()
                .map(|f| f.name().clone())
                .collect();
            assert_eq!(
                fields, names,
                "archive files carry only the table's columns"
            );
            for batch in builder.build()? {
                let batch = batch?;
                let id = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap();
                ids.extend((0..id.len()).map(|i| id.value(i)));
                let title = batch.column(2).as_string::<i32>();
                titles_changed += (0..title.len())
                    .filter(|i| title.value(*i) == "changed")
                    .count();
            }
        }
        let live: Vec<i64> = db
            .client
            .query(&format!("SELECT id FROM {rel} ORDER BY id"), &[])
            .await?
            .iter()
            .map(|r| r.get(0))
            .collect();
        assert_eq!(
            ids, live,
            "export must equal the merged table, in key order"
        );
        assert!(
            !ids.contains(&7) && ids.contains(&60),
            "deletes and inserts are reflected: {ids:?}"
        );
        assert_eq!(
            titles_changed, 5,
            "updated rows (ids 10, 20, 30, 40, 50) carry their new value"
        );

        // A prefix is never reused, and must stay inside the storage.
        for bad in ["exp/run1", "../escape", "/", "a//b"] {
            let refused = db
                .client
                .simple_query(&format!(
                    "SELECT koldstore.export_table('{rel}'::regclass, '{storage}', '{bad}')"
                ))
                .await;
            assert!(refused.is_err(), "prefix `{bad}` should be refused");
        }
        let missing = db
            .client
            .simple_query(&format!(
                "SELECT koldstore.export_table('{rel}'::regclass, 'no_such_storage')"
            ))
            .await;
        assert!(missing.is_err());

        // Default prefix: dated folder under exports/.
        let default: String = db
            .client
            .query_one(
                &format!(
                    "SELECT koldstore.export_table('{rel}'::regclass, '{storage}')->>'prefix'"
                ),
                &[],
            )
            .await?
            .get(0);
        assert!(default.starts_with("exports/"), "{default}");

        // Import the archive into a new plain table: identical rows, one transaction.
        let imp = format!("{rel}_imp");
        db.client
            .batch_execute(&format!(
                "CREATE TABLE {imp} (LIKE {rel} INCLUDING DEFAULTS INCLUDING CONSTRAINTS)"
            ))
            .await?;
        let done: String = db
            .client
            .query_one(
                &format!("SELECT koldstore.import_table('{imp}'::regclass, '{storage}', 'exp/run1')::text"),
                &[],
            )
            .await
            .map_err(|e| anyhow::anyhow!("import_table: {:?}", e.as_db_error()))?
            .get(0);
        let done: serde_json::Value = serde_json::from_str(&done)?;
        assert_eq!(done["rows"], expected, "{done}");
        let diff: i64 = db
            .client
            .query_one(
                &format!(
                    "SELECT count(*) FROM ((SELECT * FROM {rel} EXCEPT SELECT * FROM {imp}) \
                     UNION ALL (SELECT * FROM {imp} EXCEPT SELECT * FROM {rel})) d"
                ),
                &[],
            )
            .await?
            .get(0);
        assert_eq!(diff, 0, "imported rows must equal the exported table");
        // A second table with document, array and numeric columns round-trips value for value.
        db.client
            .batch_execute(&format!(
                "CREATE TABLE {rel}_typed (id bigint PRIMARY KEY, doc jsonb, raw json, tags text[], amount numeric, b bytea);
                 INSERT INTO {rel}_typed SELECT g, jsonb_build_object('k', g, 'n', jsonb_build_array(1, 'x')),
                   ('{{\"a\": ' || g || '}}')::json, ARRAY['p', 'q' || g], g / 3.0, decode('00ff' || lpad(to_hex(g), 2, '0'), 'hex')
                 FROM generate_series(1, 30) g"
            ))
            .await?;
        db.manage_shared(&format!("{rel}_typed"), "id").await?;
        db.client
            .query_one(
                &format!("SELECT koldstore.export_table('{rel}_typed'::regclass, '{storage}', 'exp/typed')::text"),
                &[],
            )
            .await?;
        db.client
            .batch_execute(&format!(
                "CREATE TABLE {rel}_typed_imp (LIKE {rel}_typed INCLUDING DEFAULTS);
                 SELECT koldstore.import_table('{rel}_typed_imp'::regclass, '{storage}', 'exp/typed')"
            ))
            .await?;
        let typed_diff: i64 = db
            .client
            .query_one(
                &format!(
                    "SELECT count(*) FROM ((SELECT id, doc, raw::text, tags, amount, b FROM {rel}_typed
                       EXCEPT SELECT id, doc, raw::text, tags, amount, b FROM {rel}_typed_imp)
                     UNION ALL (SELECT id, doc, raw::text, tags, amount, b FROM {rel}_typed_imp
                       EXCEPT SELECT id, doc, raw::text, tags, amount, b FROM {rel}_typed)) d"
                ),
                &[],
            )
            .await?
            .get(0);
        assert_eq!(typed_diff, 0, "json/jsonb/array/numeric/bytea cells must survive export + import");
        // A damaged archive file is caught by its checksum before any row is inserted.
        let part = db.storage_root.join("exp/typed/part-00000.parquet");
        let mut damaged = std::fs::read(&part)?;
        let last = damaged.len() / 2;
        damaged[last] ^= 0xff;
        std::fs::write(&part, damaged)?;
        db.client
            .batch_execute(&format!("CREATE TABLE {rel}_typed_bad (LIKE {rel}_typed INCLUDING DEFAULTS)"))
            .await?;
        let bad = db
            .client
            .simple_query(&format!(
                "SELECT koldstore.import_table('{rel}_typed_bad'::regclass, '{storage}', 'exp/typed')"
            ))
            .await;
        let message = format!("{:?}", bad.as_ref().err());
        assert!(bad.is_err() && message.contains("corrupt"), "{message}");
        let none: i64 = db
            .client
            .query_one(&format!("SELECT count(*) FROM {rel}_typed_bad"), &[])
            .await?
            .get(0);
        assert_eq!(none, 0);

        // The source itself already holds every archived key, hot or cold: the default refuses.
        let again = db
            .client
            .simple_query(&format!(
                "SELECT koldstore.import_table('{rel}'::regclass, '{storage}', 'exp/run1')"
            ))
            .await;
        let code = again.as_ref().err().and_then(|e| e.code().cloned());
        assert_eq!(code, Some(SqlState::UNIQUE_VIOLATION), "{again:?}");
        db.client
            .batch_execute(&format!("CREATE TABLE {imp}2 (id bigint PRIMARY KEY)"))
            .await?;
        let narrow = db
            .client
            .simple_query(&format!(
                "SELECT koldstore.import_table('{imp}2'::regclass, '{storage}', 'exp/run1')"
            ))
            .await;
        assert!(narrow.is_err(), "a target missing archive columns must be refused");
    }
    Ok(())
}

/// Rows of `relation` as `id:title`, in key order.
async fn id_titles(db: &common::TestDb, relation: &str) -> Result<Vec<String>> {
    Ok(db
        .client
        .query(&format!("SELECT id::text || ':' || title FROM {relation} ORDER BY id"), &[])
        .await?
        .iter()
        .map(|r| r.get(0))
        .collect())
}

/// Expected `id:title` rows after merging the archive (ids 1..=50, `item-…` titles) into a target
/// holding ids 41..=70 titled `target`: `archive_wins` decides the overlap 41..=50.
fn merged(archive_wins: bool) -> Vec<String> {
    (1..=70)
        .map(|id| {
            if id <= 40 || (id <= 50 && archive_wins) {
                format!("{id}:item-{id:06}")
            } else {
                format!("{id}:target")
            }
        })
        .collect()
}

#[tokio::test]
async fn import_table_merges_into_existing_rows() -> Result<()> {
    for target in common::scenario_pg_matrix() {
        let db = common::TestDb::start(target, "import_merge").await?;
        let source = db.create_indexed_items_table("merge_src", 50).await?;
        let src = &source.relation;
        db.manage_shared(src, "id").await?;
        db.flush_table_with_force(src, true).await?;
        let storage = &db.storage_name;
        db.client
            .query_one(
                &format!("SELECT koldstore.export_table('{src}'::regclass, '{storage}', 'exp/m1')::text"),
                &[],
            )
            .await?;
        // Native conflict handling must not depend on the caller's session setting.
        db.client
            .batch_execute("SET koldstore.hydrate_on_write = off")
            .await?;
        let import = |table: String, mode: &'static str| {
            let sql = format!(
                "SELECT koldstore.import_table('{table}'::regclass, '{storage}', 'exp/m1', '{mode}')::text"
            );
            let client = &db.client;
            async move {
                client.query_one(&sql, &[]).await.map(|row| {
                    serde_json::from_str::<serde_json::Value>(&row.get::<_, String>(0)).unwrap()
                })
            }
        };

        for managed in [false, true] {
            for mode in ["skip", "replace"] {
                let table = db.relation(&format!("merge_{mode}_{}", if managed { "m" } else { "p" }));
                db.client
                    .batch_execute(&format!(
                        "CREATE TABLE {table} (LIKE {src} INCLUDING ALL);
                         INSERT INTO {table} (id, account_id, title, qty, category)
                         SELECT g, 1, 'target', 1, 'odd' FROM generate_series(41, 70) g"
                    ))
                    .await?;
                if managed {
                    db.manage_shared(&table, "id").await?;
                    db.flush_table_with_force(&table, true).await?;
                    let hot: i64 = db
                        .client
                        .query_one(&format!("SELECT hot_row_count FROM koldstore.manifest WHERE table_oid = '{table}'::regclass"), &[])
                        .await?
                        .get(0);
                    assert_eq!(hot, 0, "the managed target's rows must all be cold");
                }

                // The default stops at the first existing key and leaves the target as it was.
                let refused = import(table.clone(), "error").await;
                let code = refused.as_ref().err().and_then(|e| e.code().cloned());
                assert_eq!(code, Some(SqlState::UNIQUE_VIOLATION), "{table}: {refused:?}");
                assert_eq!(id_titles(&db, &table).await?, merged(false)[40..], "{table}");

                let done = import(table.clone(), mode)
                    .await
                    .map_err(|e| anyhow::anyhow!("{table} {mode}: {:?}", e.as_db_error()))?;
                assert_eq!(done["rows"], 50, "{done}");
                assert_eq!(done["managed"], managed, "{done}");
                let (written, skipped) = if mode == "skip" { (40, 10) } else { (50, 0) };
                assert_eq!((done["written"].as_i64(), done["skipped"].as_i64()), (Some(written), Some(skipped)), "{done}");
                assert_eq!(id_titles(&db, &table).await?, merged(mode == "replace"), "{table} {mode}");
                let setting: String = db
                    .client
                    .query_one("SELECT current_setting('koldstore.hydrate_on_write')", &[])
                    .await?
                    .get(0);
                assert_eq!(setting, "off", "the import must not leave hydrate_on_write on");

                if managed {
                    // Flushed again, every key is still there exactly once.
                    db.flush_table_with_force(&table, true).await?;
                    assert_eq!(id_titles(&db, &table).await?, merged(mode == "replace"), "{table} after flush");
                }
            }
        }

        // An empty target is still the plain case; `replace` needs a primary key; unknown modes fail.
        let bare = db.relation("merge_bare");
        db.client
            .batch_execute(&format!("CREATE TABLE {bare} (LIKE {src} INCLUDING DEFAULTS)"))
            .await?;
        let refused = import(bare.clone(), "replace").await;
        assert!(format!("{refused:?}").contains("needs a primary key"), "{refused:?}");
        let refused = import(bare.clone(), "merge").await;
        assert!(format!("{refused:?}").contains("on_conflict must be"), "{refused:?}");
        let done = import(bare.clone(), "skip").await?;
        assert_eq!(done["written"], 50, "{done}");
    }
    Ok(())
}
