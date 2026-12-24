use crate::common;

use anyhow::{ensure, Result};

/// A hot-only dump plus `export_table_metadata` / `import_table_metadata` reproduces a managed
/// table whose cold rows stay in object storage.
#[tokio::test]
async fn hot_only_dump_and_metadata_round_trip_restores_cold_rows() -> Result<()> {
    let target = common::scenario_pg_matrix().into_iter().next().expect("PostgreSQL target");
    let db = common::TestDb::start(target, "table_metadata").await?;
    let table = db.create_indexed_items_table("tm_items", 10).await?;
    let relation = &table.relation;
    db.manage_shared(relation, "id").await?;
    db.flush_table(relation).await?;
    common::fence_async_mirror(&db.client).await?;
    // One hot row on top of ten cold ones.
    db.client
        .batch_execute(&format!(
            "INSERT INTO {relation} (id, account_id, title, qty, category) VALUES (900, 1, 'hot', 1, 'x')"
        ))
        .await?;
    common::fence_async_mirror(&db.client).await?;

    // Unflushed hot state is fine, but a pending delete marker is not.
    db.client.batch_execute(&format!("SELECT koldstore.delete_row('{relation}'::regclass, '{{\"id\": 5}}'::jsonb)")).await?;
    common::fence_async_mirror(&db.client).await?;
    let err = db
        .client
        .query_one(&format!("SELECT koldstore.export_table_metadata('{relation}'::regclass)"), &[])
        .await
        .err()
        .map(|e| e.as_db_error().map_or_else(|| e.to_string(), |d| d.message().to_string()))
        .expect("export refused with an unflushed delete marker");
    ensure!(err.contains("delete marker"), "{err}");
    db.flush_table(relation).await?;
    common::fence_async_mirror(&db.client).await?;

    let expected: Vec<(i64, String)> = db
        .client
        .query(&format!("SELECT id, title FROM {relation} ORDER BY id"), &[])
        .await?
        .iter()
        .map(|row| (row.get(0), row.get(1)))
        .collect();
    ensure!(expected.len() == 10, "9 survivors + 1 hot insert, got {}", expected.len());

    // Hot-only dump: the cold rows stay out of the file.
    let hot_file = format!("{}/tm_hot.txt", db.storage_root.display());
    db.client
        .batch_execute(&format!("SET koldstore.dump_cold_as_metadata = on; COPY {relation} TO '{hot_file}'; RESET koldstore.dump_cold_as_metadata"))
        .await?;
    let hot_lines = std::fs::read_to_string(&hot_file)?.lines().count();
    ensure!(hot_lines < expected.len(), "hot-only dump exported {hot_lines} rows");

    let metadata: String = db
        .client
        .query_one(&format!("SELECT koldstore.export_table_metadata('{relation}'::regclass)::text"), &[])
        .await?
        .get(0);
    ensure!(!metadata.contains("credentials"), "export must not carry credentials");
    ensure!(metadata.contains("\"segments\": [{"), "{metadata}");

    // Drop the table (objects retained), recreate its DDL, load the hot rows, import the metadata.
    let shadow = format!("{relation}_shadow");
    let bare = relation.rsplit('.').next().unwrap();
    db.client
        .batch_execute(&format!(
            "CREATE TABLE {shadow} (LIKE {relation} INCLUDING ALL); \
             SET koldstore.cold_object_retention_seconds = 3600; \
             DROP TABLE {relation}; \
             ALTER TABLE {shadow} RENAME TO {bare}; \
             COPY {relation} FROM '{hot_file}'"
        ))
        .await?;
    let adopted: i64 = db
        .client
        .query_one(
            "SELECT koldstore.import_table_metadata($1::text::regclass, $2::text::jsonb)",
            &[relation, &metadata],
        )
        .await?
        .get(0);
    ensure!(adopted >= 1, "no segments adopted");

    let restored: Vec<(i64, String)> = db
        .client
        .query(&format!("SELECT id, title FROM {relation} ORDER BY id"), &[])
        .await?
        .iter()
        .map(|row| (row.get(0), row.get(1)))
        .collect();
    ensure!(restored == expected, "restored {restored:?} != original {expected:?}");
    let ok: String = db
        .client
        .query_one("SELECT (koldstore.validate_cold_storage($1::text::regclass, true) ->> 'ok')", &[relation])
        .await?
        .get(0);
    ensure!(ok == "true", "validate_cold_storage reported problems");

    // Importing again is refused: the table is managed now.
    ensure!(
        db.client
            .query_one("SELECT koldstore.import_table_metadata($1::text::regclass, $2::text::jsonb)", &[relation, &metadata])
            .await
            .is_err()
    );
    Ok(())
}

/// Error message of a statement that must fail.
async fn refused(db: &common::TestDb, sql: &str) -> String {
    match db.client.batch_execute(sql).await {
        Ok(()) => panic!("expected an error from: {sql}"),
        Err(e) => e.as_db_error().map_or_else(|| e.to_string(), |d| d.message().to_string()),
    }
}

#[tokio::test]
async fn prepare_dump_carries_cold_metadata_through_a_hot_only_dump() -> Result<()> {
    let target = common::scenario_pg_matrix().into_iter().next().expect("PostgreSQL target");
    let db = common::TestDb::start(target, "dump_metadata").await?;
    let table = db.create_indexed_items_table("dm_items", 10).await?;
    let relation = &table.relation;
    db.manage_shared(relation, "id").await?;
    db.flush_table(relation).await?;
    common::fence_async_mirror(&db.client).await?;
    db.client
        .batch_execute(&format!(
            "INSERT INTO {relation} (id, account_id, title, qty, category) VALUES (900, 1, 'hot', 1, 'x')"
        ))
        .await?;
    common::fence_async_mirror(&db.client).await?;
    let key: String = db
        .client
        .query_one("SELECT format('%I.%I', n.nspname, c.relname) FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace WHERE c.oid = $1::text::regclass", &[relation])
        .await?
        .get(0);
    let prepare = format!("SELECT koldstore.prepare_dump(ARRAY['{key}'])");
    let hot_copy = |file: &str| {
        format!("SET koldstore.dump_cold_as_metadata = on; COPY {relation} TO '{file}'; RESET koldstore.dump_cold_as_metadata")
    };
    let hot_file = format!("{}/dm_hot.txt", db.storage_root.display());

    let prepared: String = db
        .client
        .query_one(&format!("SELECT koldstore.prepare_dump(ARRAY['{key}'])::text"), &[])
        .await?
        .get(0);
    ensure!(prepared.contains("\"segments\": 1") || prepared.contains("\"segments\":"), "{prepared}");
    // Registered as extension configuration, dumped only by a hot-only dump.
    let registered: bool = db
        .client
        .query_one(
            "SELECT 'koldstore.dump_metadata'::regclass::oid = ANY (extconfig) AND \
                    array_to_string(extcondition, ' ') LIKE '%dump_cold_as_metadata%' \
             FROM pg_extension WHERE extname = 'koldstore'",
            &[],
        )
        .await?
        .get(0);
    ensure!(registered, "dump_metadata must be registered with pg_extension_config_dump");
    // What pg_dump runs for a configuration table: its rows only under the hot-only setting.
    let condition: String = db
        .client
        .query_one(
            "SELECT extcondition[array_position(extconfig, 'koldstore.dump_metadata'::regclass::oid)] \
             FROM pg_extension WHERE extname = 'koldstore'",
            &[],
        )
        .await?
        .get(0);
    let config_rows = format!("SELECT count(*) FROM ONLY koldstore.dump_metadata {condition}");
    let off: i64 = db.client.query_one(&config_rows, &[]).await?.get(0);
    ensure!(off == 0, "a default dump must carry no dump metadata, carried {off}");

    // Fresh metadata: the hot-only COPY goes through.
    db.client.batch_execute(&hot_copy(&hot_file)).await?;
    db.client.batch_execute("SET koldstore.dump_cold_as_metadata = on").await?;
    let on: i64 = db.client.query_one(&config_rows, &[]).await?.get(0);
    db.client.batch_execute("RESET koldstore.dump_cold_as_metadata").await?;
    ensure!(on >= 1, "a hot-only dump must carry the dump metadata");

    // A flush since prepare_dump: the hot row moved to a new segment the metadata does not list.
    db.flush_table_with_force(relation, true).await?;
    common::fence_async_mirror(&db.client).await?;
    let err = refused(&db, &hot_copy(&hot_file)).await;
    ensure!(err.contains("cold tier changed"), "{err}");
    db.client.batch_execute(&prepare).await?;
    db.client.batch_execute(&hot_copy(&hot_file)).await?;

    // A cold row deleted and not flushed yet.
    db.client
        .batch_execute(&format!("SET koldstore.hydrate_on_write = on; DELETE FROM {relation} WHERE id = 3; RESET koldstore.hydrate_on_write"))
        .await?;
    let err = refused(&db, &hot_copy(&hot_file)).await;
    ensure!(err.contains("changed or deleted") || err.contains("delete markers"), "{err}");
    common::fence_async_mirror(&db.client).await?;
    let err = refused(&db, &hot_copy(&hot_file)).await;
    ensure!(err.contains("changed or deleted") || err.contains("delete markers") || err.contains("cold tier changed"), "{err}");
    db.flush_table_with_force(relation, true).await?;
    common::fence_async_mirror(&db.client).await?;
    db.client.batch_execute(&prepare).await?;

    // A managed table prepare_dump never saw cannot be dumped hot-only either.
    let other = db.create_indexed_items_table("dm_other", 3).await?;
    db.manage_shared(&other.relation, "id").await?;
    let err = refused(&db, &format!("SET koldstore.dump_cold_as_metadata = on; COPY {} TO '{}/dm_other.txt'", other.relation, db.storage_root.display())).await;
    db.client.batch_execute("RESET koldstore.dump_cold_as_metadata").await?;
    ensure!(err.contains("no stored cold-tier metadata"), "{err}");

    // The dump: hot rows plus the configuration rows, as pg_dump writes them.
    let expected: Vec<(i64, String)> = db
        .client
        .query(&format!("SELECT id, title FROM {relation} ORDER BY id"), &[])
        .await?
        .iter()
        .map(|row| (row.get(0), row.get(1)))
        .collect();
    ensure!(expected.len() == 10, "9 survivors + 1 flushed insert, got {}", expected.len());
    db.client.batch_execute(&hot_copy(&hot_file)).await?;
    let meta_file = format!("{}/dm_meta.txt", db.storage_root.display());
    db.client
        .batch_execute(&format!(
            "SET koldstore.dump_cold_as_metadata = on; \
             COPY (SELECT * FROM ONLY koldstore.dump_metadata {condition} AND table_name = '{key}') TO '{meta_file}'; \
             RESET koldstore.dump_cold_as_metadata"
        ))
        .await?;

    // The restore: the table comes back unmanaged with its hot rows, the configuration rows land in
    // koldstore.dump_metadata, then restore_from_dump re-manages it.
    let shadow = format!("{relation}_shadow");
    let bare = relation.rsplit('.').next().unwrap();
    db.client
        .batch_execute(&format!(
            "CREATE TABLE {shadow} (LIKE {relation} INCLUDING ALL); \
             SET koldstore.cold_object_retention_seconds = 3600; \
             DROP TABLE {relation}; \
             ALTER TABLE {shadow} RENAME TO {bare}; \
             COPY {relation} FROM '{hot_file}'; \
             DELETE FROM koldstore.dump_metadata WHERE table_name = '{key}'; \
             COPY koldstore.dump_metadata FROM '{meta_file}'"
        ))
        .await?;
    let restored: String = db
        .client
        .query_one(&format!("SELECT koldstore.restore_from_dump(ARRAY['{key}'])::text"), &[])
        .await?
        .get(0);
    ensure!(restored.contains(&key), "{restored}");
    let rows: Vec<(i64, String)> = db
        .client
        .query(&format!("SELECT id, title FROM {relation} ORDER BY id"), &[])
        .await?
        .iter()
        .map(|row| (row.get(0), row.get(1)))
        .collect();
    ensure!(rows == expected, "restored {rows:?} != original {expected:?}");
    let ok: String = db
        .client
        .query_one("SELECT (koldstore.validate_cold_storage($1::text::regclass, true) ->> 'ok')", &[relation])
        .await?
        .get(0);
    ensure!(ok == "true", "validate_cold_storage reported problems");
    let left: i64 = db
        .client
        .query_one("SELECT count(*) FROM koldstore.dump_metadata WHERE table_name = $1", &[&key])
        .await?
        .get(0);
    ensure!(left == 0, "a restored table's metadata row is removed");
    let err = refused(&db, &format!("SELECT koldstore.restore_from_dump(ARRAY['{key}'])")).await;
    ensure!(err.contains("no stored metadata"), "{err}");
    Ok(())
}
