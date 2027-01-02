//! A follower's hot-row prune racing READ COMMITTED writers and row lockers.
//!
//! Two pooled databases on one server share a filesystem store: the leader flushes a table, the
//! follower holds the same rows hot and prunes them (`sync_from_leader` or `prune_follower_hot`).
//! The prune is held open in a transaction while a statement on one row starts. The row still
//! exists (now cold), so the statement must act on it or be refused; before the prune took an
//! EXCLUSIVE table lock, the statement waited on the deleted hot copy and then skipped it (UPDATE
//! and DELETE changed nothing, FOR UPDATE returned no row, all without an error).

use anyhow::{bail, Context, Result};
use tokio_postgres::Client;

use crate::common;

const ROWS: i64 = 50;

async fn wait_until_lock_waiter(client: &Client, pid: i32) -> Result<String> {
    for _ in 0..200 {
        let row = client
            .query_opt(
                "SELECT wait_event FROM pg_stat_activity WHERE pid = $1 AND wait_event_type = 'Lock'",
                &[&pid],
            )
            .await?;
        if let Some(row) = row {
            return Ok(row.get(0));
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    bail!("backend {pid} never waited on a lock")
}

async fn inline(client: &Client) -> Result<()> {
    client
        .batch_execute("SET koldstore.flush_execution = 'inline'; SET koldstore.min_max_rows_per_file = 1")
        .await?;
    Ok(())
}

/// What the statement on id 5 must do once the prune commits.
#[derive(Clone, Copy, Debug)]
enum Expect {
    Updated,
    Deleted,
    Locked,
    Refused,
}

async fn run_case(
    leader: &common::TestDb,
    follower: &common::TestDb,
    table: &str,
    via_sync: bool,
    hydrate: bool,
    statement: &str,
    expect: Expect,
) -> Result<()> {
    let relation = leader.relation(table);
    let ddl = format!("CREATE TABLE {relation} (id bigint PRIMARY KEY, v text NOT NULL)");
    let fill = format!("INSERT INTO {relation} SELECT g, 'v' || g FROM generate_series(1, {ROWS}) g");
    let l = &leader.client;
    let f = &follower.client;
    inline(l).await?;
    inline(f).await?;
    l.batch_execute(&format!("{ddl}; {fill}")).await?;
    l.execute(
        "SELECT koldstore.manage_table(table_name => $1::text::regclass, storage => $2, hot_row_limit => NULL, \
         migration_order_by => 'id', auto_flush => false)",
        &[&relation, &leader.storage_name],
    )
    .await?;
    common::fence_async_mirror(l).await?;
    let flush = format!("SELECT koldstore.flush_table('{relation}'::regclass, true)");
    if !via_sync {
        l.batch_execute(&flush).await?;
        common::fence_async_mirror(l).await?;
    }
    l.batch_execute(&format!("SELECT koldstore.set_table_leader('{relation}'::regclass, true)")).await?;
    let metadata: String = l
        .query_one(&format!("SELECT koldstore.export_table_metadata('{relation}'::regclass)::text"), &[])
        .await?
        .get(0);
    f.batch_execute(&format!("{ddl}; {fill}")).await?;
    f.execute("SELECT koldstore.import_table_metadata($1::text::regclass, $2::text::jsonb)", &[&relation, &metadata])
        .await
        .context("follower import")?;
    f.batch_execute(&format!("SELECT koldstore.set_table_follower('{relation}'::regclass, true)")).await?;
    if via_sync {
        l.batch_execute(&flush).await?;
        common::fence_async_mirror(l).await?;
        l.batch_execute(&format!("SELECT koldstore.publish_leader_catalog('{relation}'::regclass)")).await?;
    }

    // Hold the prune open: hot copies deleted, not committed.
    let pruner = common::connect_peer(follower).await?;
    inline(&pruner).await?;
    pruner.batch_execute("BEGIN").await?;
    let report: String = pruner
        .query_one(
            &if via_sync {
                format!("SELECT koldstore.sync_from_leader('{relation}'::regclass)::text")
            } else {
                format!("SELECT koldstore.prune_follower_hot('{relation}'::regclass)::text")
            },
            &[],
        )
        .await?
        .get(0);
    if !report.contains(&format!("\"hot_pruned\": {ROWS}")) {
        bail!("{table}: the prune did not delete every hot copy: {report}");
    }
    // The segments were read before the table lock, not under it.
    if !report.contains("reads_under_lock\": 0") {
        bail!("{table}: the prune read segments under its table lock: {report}");
    }

    let worker = common::connect_peer(follower).await?;
    worker
        .batch_execute(&format!("SET koldstore.hydrate_on_write = {}", if hydrate { "on" } else { "off" }))
        .await?;
    let pid: i32 = worker.query_one("SELECT pg_backend_pid()", &[]).await?.get(0);
    let sql = statement.replace("{t}", &relation);
    let task = tokio::spawn(async move {
        let result = worker.query(&sql, &[]).await;
        (worker, result)
    });
    let waited = wait_until_lock_waiter(f, pid).await;
    pruner.batch_execute("COMMIT").await?;
    let (_worker, result) = task.await?;
    let waited = waited?;
    if waited != "relation" {
        bail!("{table}: the statement waited on {waited}, not the prune's table lock");
    }

    let after: Option<String> = f
        .query_opt(&format!("SELECT v FROM {relation} WHERE id = 5"), &[])
        .await?
        .map(|row| row.get(0));
    match (expect, result) {
        (Expect::Refused, Ok(rows)) => bail!("{table}: expected a refusal, got {} rows", rows.len()),
        (Expect::Refused, Err(_)) => {}
        (_, Err(error)) => bail!("{table}: {expect:?} failed: {error}"),
        (Expect::Locked, Ok(rows)) => {
            if rows.len() != 1 {
                bail!("{table}: FOR UPDATE returned {} rows", rows.len());
            }
        }
        (Expect::Updated | Expect::Deleted, Ok(_)) => {}
    }
    let want = match expect {
        Expect::Updated => Some("x".to_string()),
        Expect::Deleted => None,
        Expect::Locked | Expect::Refused => Some("v5".to_string()),
    };
    if after != want {
        bail!("{table}: after {expect:?} id 5 is {after:?}, want {want:?}");
    }
    let total: i64 = f.query_one(&format!("SELECT count(*) FROM {relation}"), &[]).await?.get(0);
    let want_total = if matches!(expect, Expect::Deleted) { ROWS - 1 } else { ROWS };
    if total != want_total {
        bail!("{table}: follower has {total} rows, want {want_total}");
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn follower_prune_does_not_let_writers_skip_pruned_rows() -> Result<()> {
    common::require_pgrx_server().await?;
    if !(common::e2e_db_pool_enabled() && common::e2e_pool_size() >= 2) {
        eprintln!("skipping: needs two pooled databases");
        return Ok(());
    }
    let target = common::scenario_pg_matrix().into_iter().next().context("PostgreSQL target")?;
    let leader = common::TestDb::start(target.clone(), "fprune_leader").await?;
    let follower = common::TestDb::start(target, "fprune_follower").await?;
    // The follower reaches the leader's objects under the same schema, table and storage names.
    let root = leader.storage_root.display().to_string();
    follower
        .client
        .batch_execute(&format!("CREATE SCHEMA IF NOT EXISTS {}", leader.schema))
        .await?;
    follower
        .client
        .execute(
            "SELECT koldstore.register_storage($1, 'filesystem', $2, '{}'::jsonb, '{}'::jsonb, \"check\" => false)",
            &[&leader.storage_name, &root],
        )
        .await?;

    let update = "UPDATE {t} SET v = 'x' WHERE id = 5";
    let delete = "DELETE FROM {t} WHERE id = 5";
    let lock = "SELECT id, v FROM {t} WHERE id = 5 FOR UPDATE";
    let cases = [
        ("sync_update", true, true, update, Expect::Updated),
        ("sync_delete", true, true, delete, Expect::Deleted),
        ("sync_lock", true, true, lock, Expect::Locked),
        ("sync_lock_off", true, false, lock, Expect::Refused),
        ("prune_update", false, true, update, Expect::Updated),
        ("prune_lock", false, true, lock, Expect::Locked),
    ];
    for (table, via_sync, hydrate, statement, expect) in cases {
        run_case(&leader, &follower, table, via_sync, hydrate, statement, expect).await?;
    }
    follower.client.batch_execute(&format!("DROP SCHEMA {} CASCADE", leader.schema)).await.ok();
    Ok(())
}

/// A sync that adopts a segment with delete markers reads everything its marker pass needs before
/// the table lock, and still drops the follower's copy of a row the leader deleted.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn follower_sync_reads_delete_marker_segments_before_the_lock() -> Result<()> {
    common::require_pgrx_server().await?;
    if !(common::e2e_db_pool_enabled() && common::e2e_pool_size() >= 2) {
        eprintln!("skipping: needs two pooled databases");
        return Ok(());
    }
    let target = common::scenario_pg_matrix().into_iter().next().context("PostgreSQL target")?;
    let leader = common::TestDb::start(target.clone(), "fprune_mleader").await?;
    let follower = common::TestDb::start(target, "fprune_mfollower").await?;
    let root = leader.storage_root.display().to_string();
    let (l, f) = (&leader.client, &follower.client);
    f.batch_execute(&format!("CREATE SCHEMA IF NOT EXISTS {}", leader.schema)).await?;
    f.execute(
        "SELECT koldstore.register_storage($1, 'filesystem', $2, '{}'::jsonb, '{}'::jsonb, \"check\" => false)",
        &[&leader.storage_name, &root],
    )
    .await?;
    inline(l).await?;
    inline(f).await?;
    let relation = leader.relation("marker_items");
    let ddl = format!("CREATE TABLE {relation} (id bigint PRIMARY KEY, v text NOT NULL)");
    let fill = format!("INSERT INTO {relation} SELECT g, 'v' || g FROM generate_series(1, {ROWS}) g");
    l.batch_execute(&format!("{ddl}; {fill}")).await?;
    l.execute(
        "SELECT koldstore.manage_table(table_name => $1::text::regclass, storage => $2, hot_row_limit => NULL, \
         migration_order_by => 'id', auto_flush => false)",
        &[&relation, &leader.storage_name],
    )
    .await?;
    common::fence_async_mirror(l).await?;
    l.batch_execute(&format!("SELECT koldstore.set_table_leader('{relation}'::regclass, true)")).await?;
    let metadata: String = l
        .query_one(&format!("SELECT koldstore.export_table_metadata('{relation}'::regclass)::text"), &[])
        .await?
        .get(0);
    f.batch_execute(&format!("{ddl}; {fill}")).await?;
    f.execute("SELECT koldstore.import_table_metadata($1::text::regclass, $2::text::jsonb)", &[&relation, &metadata])
        .await?;
    f.batch_execute(&format!("SELECT koldstore.set_table_follower('{relation}'::regclass, true)")).await?;

    // Leader: flush everything, delete a now-cold row, flush the delete marker, publish.
    let flush = format!("SELECT koldstore.flush_table('{relation}'::regclass, true)");
    l.batch_execute(&flush).await?;
    common::fence_async_mirror(l).await?;
    l.batch_execute(&format!("SET koldstore.hydrate_on_write = on; DELETE FROM {relation} WHERE id = 7")).await?;
    common::fence_async_mirror(l).await?;
    l.batch_execute(&flush).await?;
    common::fence_async_mirror(l).await?;
    l.batch_execute(&format!("SELECT koldstore.publish_leader_catalog('{relation}'::regclass)")).await?;

    let report: String = f
        .query_one(&format!("SELECT koldstore.sync_from_leader('{relation}'::regclass)::text"), &[])
        .await?
        .get(0);
    if !report.contains("\"prune_reads_under_lock\": 0") {
        bail!("the sync read segments under its table lock: {report}");
    }
    let gone = f.query_opt(&format!("SELECT 1 FROM {relation} WHERE id = 7"), &[]).await?;
    if gone.is_some() {
        bail!("the follower still returns the row the leader deleted: {report}");
    }
    let total: i64 = f.query_one(&format!("SELECT count(*) FROM {relation}"), &[]).await?.get(0);
    if total != ROWS - 1 {
        bail!("follower has {total} rows, want {}: {report}", ROWS - 1);
    }
    f.batch_execute(&format!("DROP SCHEMA {} CASCADE", leader.schema)).await.ok();
    Ok(())
}
