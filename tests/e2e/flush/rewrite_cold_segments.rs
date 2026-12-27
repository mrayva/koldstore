//! `koldstore.rewrite_cold_segments` gives segments written before 2026-12-26 the footer statistics
//! newer flushes write (row-group min/max of every column, numeric-order bounds), so footer pruning
//! covers them. The old layout is reproduced with the `legacy_footer_statistics` failpoint.

use crate::common;

use anyhow::Result;

fn row_groups_read(plan: &str) -> i64 {
    plan.lines()
        .filter_map(|line| line.split("Row Groups Read: ").nth(1))
        .filter_map(|rest| rest.split(|c: char| !c.is_ascii_digit()).next()?.parse::<i64>().ok())
        .sum()
}

#[tokio::test]
async fn rewrite_gives_old_segments_footer_statistics() -> Result<()> {
    common::require_pgrx_server().await?;
    for target in common::scenario_pg_matrix() {
        let db = common::TestDb::start(target, "rewrite_cold_segments").await?;
        let relation = db.relation("events");
        // Eight row groups of 500 rows: grp is (id - 1) / 500, amount id * 1.5; neither has
        // segment statistics.
        db.client
            .batch_execute(&format!(
                r#"
                CREATE TABLE {relation} (id bigint PRIMARY KEY, grp int NOT NULL, amount numeric NOT NULL, note text);
                INSERT INTO {relation} SELECT g, (g - 1) / 500, g * 1.5, 'n' || g FROM generate_series(1, 4000) g;
                "#
            ))
            .await?;
        db.client
            .execute(
                r#"
                SELECT koldstore.manage_table(
                  table_name => $1::text::regclass, storage => $2, hot_row_limit => 1, min_flush_rows => 1,
                  max_rows_per_file => 4000, parquet_row_group_size => 500, migration_order_by => 'id',
                  auto_flush => false)
                "#,
                &[&relation, &db.storage_name],
            )
            .await?;
        common::fence_async_mirror(&db.client).await?;
        db.client.batch_execute("SET koldstore.failpoint = 'error:legacy_footer_statistics';").await?;
        let flushed = db.flush_table_with_force(&relation, true).await;
        db.client.batch_execute("SET koldstore.failpoint = '';").await?;
        anyhow::ensure!(flushed? >= 4000, "expected the rows to flush");

        let grp_query = format!("SELECT count(*) FROM {relation} WHERE grp BETWEEN 3 AND 3");
        let amount_query = format!("SELECT count(*) FROM {relation} WHERE amount BETWEEN 1000 AND 1100");
        let count = |sql: String| {
            let client = &db.client;
            async move { Ok::<i64, anyhow::Error>(client.query_one(&sql, &[]).await?.get(0)) }
        };
        let grp_rows = count(grp_query.clone()).await?;
        let amount_rows = count(amount_query.clone()).await?;
        anyhow::ensure!(grp_rows == 500 && amount_rows == 67, "rows {grp_rows} / {amount_rows}");
        let before = row_groups_read(&common::explain_analyze(&db.client, &grp_query).await?);
        anyhow::ensure!(before == 8, "an old segment has no footer statistics for grp: read {before} of 8");

        let report: serde_json::Value = db
            .client
            .query_one(
                "SELECT koldstore.rewrite_cold_segments($1::text::regclass, grace_seconds => 0)::text",
                &[&relation],
            )
            .await?
            .get::<_, String>(0)
            .parse()?;
        anyhow::ensure!(
            report["stale_segments"] == 1 && report["segments_rewritten"] == 1 && report["done"] == true,
            "unexpected report {report}"
        );

        let grp_plan = common::explain_analyze(&db.client, &grp_query).await?;
        let amount_plan = common::explain_analyze(&db.client, &amount_query).await?;
        anyhow::ensure!(
            row_groups_read(&grp_plan) == 1 && row_groups_read(&amount_plan) == 1,
            "after the rewrite each range should read one row group:\n{grp_plan}\n{amount_plan}"
        );
        anyhow::ensure!(
            count(grp_query).await? == grp_rows && count(amount_query).await? == amount_rows,
            "the rewrite changed what the queries return"
        );
        let total = count(format!("SELECT count(*) FROM {relation}")).await?;
        anyhow::ensure!(total == 4000, "total rows {total}");

        let again: serde_json::Value = db
            .client
            .query_one(
                "SELECT koldstore.rewrite_cold_segments($1::text::regclass, grace_seconds => 0)::text",
                &[&relation],
            )
            .await?
            .get::<_, String>(0)
            .parse()?;
        anyhow::ensure!(
            again["stale_segments"] == 0 && again["units"] == 0,
            "a second call should find nothing to rewrite: {again}"
        );
    }
    Ok(())
}
