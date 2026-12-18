//! Fail-closed SQL contracts required by WAL-only capture.

use anyhow::{Context, Result};

use crate::common;

/// TRUNCATE of a managed table empties it everywhere in the TRUNCATE's own transaction: the heap
/// (PostgreSQL), the async mirror and the cold segments (retired like compacted ones). A rollback
/// keeps everything; after a commit no row comes back -- not through the mirror catching up, not
/// through a flush -- and the same keys can be inserted again.
#[tokio::test]
async fn truncate_empties_hot_mirror_and_cold_atomically() -> Result<()> {
    common::require_pgrx_server().await?;
    let target = common::scenario_pg_matrix()
        .into_iter()
        .next()
        .context("PostgreSQL target")?;
    let db = common::TestDb::start(target, "truncate_managed").await?;
    let table_name = format!("{}_items", db.schema);
    let table = db.create_indexed_items_table(&table_name, 100).await?;
    db.client
        .batch_execute("SET koldstore.min_max_rows_per_file = 1")
        .await?;
    db.client
        .execute(
            r#"
            SELECT koldstore.manage_table(
                table_name => $1::text::regclass,
                storage => $2,
                hot_row_limit => 10,
                min_flush_rows => 1,
                max_rows_per_file => 10,
                migration_order_by => 'id',
                auto_flush => false
            )
            "#,
            &[&table.relation, &db.storage_name],
        )
        .await?;
    common::fence_async_mirror(&db.client).await?;
    let flushed = db.flush_table_with_force(&table.relation, true).await?;
    anyhow::ensure!(flushed > 0, "nothing reached cold storage");
    common::fence_async_mirror(&db.client).await?;
    anyhow::ensure!(common::relation_row_count(&db.client, &table.relation).await? == 100);

    // Rolled back: hot and cold rows are all still there.
    db.client
        .batch_execute(&format!("BEGIN; TRUNCATE TABLE {}; ROLLBACK", table.relation))
        .await?;
    anyhow::ensure!(common::relation_row_count(&db.client, &table.relation).await? == 100);

    // Mixed with an unmanaged table, and with changes the mirror may not have applied yet.
    let unmanaged = db.relation("truncate_unmanaged");
    db.client
        .batch_execute(&format!(
            "CREATE TABLE {unmanaged} (id bigint); INSERT INTO {unmanaged} VALUES (1)"
        ))
        .await?;
    db.client
        .batch_execute(&format!(
            "INSERT INTO {rel} (id, account_id, title, qty, category) VALUES (1000, 1, 'late', 1, 'c'); \
             TRUNCATE TABLE {unmanaged}, {rel} RESTART IDENTITY",
            rel = table.relation
        ))
        .await?;
    anyhow::ensure!(common::relation_row_count(&db.client, &unmanaged).await? == 0);
    anyhow::ensure!(common::relation_row_count(&db.client, &table.relation).await? == 0);
    common::fence_async_mirror(&db.client).await?;
    db.flush_table_with_force(&table.relation, true).await?;
    anyhow::ensure!(
        common::relation_row_count(&db.client, &table.relation).await? == 0,
        "rows came back after the mirror caught up and a flush ran"
    );
    let active: i64 = db
        .client
        .query_one(
            "SELECT count(*) FROM koldstore.cold_segments WHERE table_oid = $1::text::regclass AND status = 'active'",
            &[&table.relation],
        )
        .await?
        .get(0);
    anyhow::ensure!(active == 0, "{active} cold segment(s) still active after TRUNCATE");

    // The same keys again: not duplicates of the retired cold rows, and they flush normally.
    db.client
        .batch_execute(&format!(
            "INSERT INTO {rel} (id, account_id, title, qty, category) \
             SELECT g, 1, 'again-' || g, g, 'c' FROM generate_series(1, 20) AS g",
            rel = table.relation
        ))
        .await?;
    common::fence_async_mirror(&db.client).await?;
    db.flush_table_with_force(&table.relation, true).await?;
    common::fence_async_mirror(&db.client).await?;
    anyhow::ensure!(common::relation_row_count(&db.client, &table.relation).await? == 20);
    let old_titles: i64 = db
        .client
        .query_one(&format!("SELECT count(*) FROM {} WHERE title NOT LIKE 'again-%'", table.relation), &[])
        .await?
        .get(0);
    anyhow::ensure!(old_titles == 0, "{old_titles} pre-TRUNCATE row(s) came back");
    common::assert_pk_unique(&db.client, &table.relation, &["id"]).await?;
    Ok(())
}
