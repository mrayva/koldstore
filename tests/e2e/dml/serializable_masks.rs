//! SERIALIZABLE transactions that touch cold rows, with `koldstore.reject_serializable_cold_reads`
//! off: koldstore's own bookkeeping (`koldstore.pending_cold_masks`) must not make unrelated
//! transactions conflict, and a real read-write conflict through a cold row must still fail.
//!
//! The masks used to be read with an ordinary query, which took SIREAD locks on whole pages of
//! `pending_cold_masks_table_idx`; every hydration inserts a mask there, so any two serializable
//! transactions touching cold rows of any managed table formed a dependency cycle. They are now read
//! without predicate locks; the real conflict is found on the table itself (the hydrated heap copy).
use crate::common;

use anyhow::{ensure, Context, Result};
use tokio_postgres::Client;

const SESSION: &str = "SET koldstore.hydrate_on_write = on; \
                       SET koldstore.reject_serializable_cold_reads = off; \
                       SET enable_seqscan = off";

async fn cold_table(db: &common::TestDb, name: &str, rows: i64) -> Result<String> {
    let table = db.create_indexed_items_table(name, rows).await?;
    let relation = table.relation.clone();
    db.manage_shared(&relation, "id").await?;
    db.flush_table(&relation).await?;
    common::fence_async_mirror(&db.client).await?;
    Ok(relation)
}

/// A plain side table with keys 1 and 2, for the other edge of a dependency cycle.
async fn side_table(db: &common::TestDb, name: &str) -> Result<String> {
    let relation = db.relation(name);
    db.client
        .batch_execute(&format!(
            "CREATE TABLE {relation} (k int PRIMARY KEY, v int NOT NULL); \
             INSERT INTO {relation} VALUES (1, 0), (2, 0);"
        ))
        .await?;
    Ok(relation)
}

async fn serializable(db: &common::TestDb) -> Result<Client> {
    let client = common::connect_peer(db).await?;
    client.batch_execute(SESSION).await?;
    client.batch_execute("BEGIN ISOLATION LEVEL SERIALIZABLE").await?;
    Ok(client)
}

fn sqlstate(error: &tokio_postgres::Error) -> Option<String> {
    error.as_db_error().map(|e| e.code().code().to_string())
}

/// Runs `sql`; a serialization failure is returned as `Ok(false)` after rolling back.
async fn step(client: &Client, sql: &str) -> Result<bool> {
    match client.batch_execute(sql).await {
        Ok(()) => Ok(true),
        Err(error) if sqlstate(&error).as_deref() == Some("40001") => {
            client.batch_execute("ROLLBACK").await?;
            Ok(false)
        }
        Err(error) => Err(error).with_context(|| format!("statement {sql}")),
    }
}

async fn mask_count(db: &common::TestDb, relation: &str) -> Result<i64> {
    Ok(db
        .client
        .query_one(
            "SELECT count(*) FROM koldstore.pending_cold_masks WHERE table_oid = $1::text::regclass",
            &[&relation],
        )
        .await?
        .get(0))
}

/// Waits until `pid` is blocked on a lock while running a statement containing `marker`, or has
/// finished that statement without waiting.
async fn wait_until_waiting_or_done(observer: &Client, pid: i32, marker: &str) -> Result<()> {
    for _ in 0..500 {
        let state: Option<(String, Option<String>, String)> = observer
            .query_opt(
                "SELECT state, wait_event_type, query FROM pg_stat_activity WHERE pid = $1",
                &[&pid],
            )
            .await?
            .map(|row| (row.get(0), row.get(1), row.get(2)));
        match state {
            Some((_, _, query)) if !query.contains(marker) => {}
            Some((_, Some(wait), _)) if wait == "Lock" => return Ok(()),
            Some((state, _, _)) if state.starts_with("idle") => return Ok(()),
            _ => {}
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    anyhow::bail!("T2's update neither waited on a lock nor finished")
}

/// Two serializable transactions each update a different cold key and read nothing else. Nothing
/// depends on anything, so both must commit (before the fix, one failed every time).
#[tokio::test]
async fn serializable_writers_of_different_cold_keys_both_commit() -> Result<()> {
    let target = common::scenario_pg_matrix().into_iter().next().expect("PostgreSQL target");
    let db = common::TestDb::start(target, "ser_masks_writers").await?;
    let relation = cold_table(&db, "ser_writers", 200).await?;
    let masks_before = mask_count(&db, &relation).await?;

    let t1 = serializable(&db).await?;
    let t2 = serializable(&db).await?;
    // Both take their snapshots before either writes, so the transactions overlap.
    let t2_pid: i32 = t2.query_one("SELECT pg_backend_pid()", &[]).await?.get(0);
    t1.query_one("SELECT pg_backend_pid()", &[]).await?;
    ensure!(step(&t1, &format!("UPDATE {relation} SET qty = qty + 1 WHERE id = 10")).await?, "T1 update failed");
    // A hydration fences the async mirror and keeps the database's apply lock until its transaction
    // ends (koldstore.hydrate_fence_mirror), so T2's hydration waits for T1 to finish; T1 commits
    // while it waits, as two concurrent transactions would.
    let update = format!("UPDATE {relation} SET qty = qty + 1 WHERE id = 150 /* t2_writer */");
    let t2_run = tokio::spawn(async move {
        let wrote = step(&t2, &update).await?;
        let committed = wrote && step(&t2, "COMMIT").await?;
        Ok::<_, anyhow::Error>((wrote, committed))
    });
    wait_until_waiting_or_done(&db.client, t2_pid, "t2_writer").await?;
    ensure!(step(&t1, "COMMIT").await?, "T1 commit failed with a serialization error");
    let (wrote, committed) = t2_run.await??;
    ensure!(wrote, "T2 update failed with a serialization error");
    ensure!(committed, "T2 commit failed with a serialization error");

    ensure!(
        mask_count(&db, &relation).await? >= masks_before + 2,
        "the updates did not hydrate (no masks recorded), so the test did not exercise cold rows"
    );
    let qtys: Vec<i32> = db
        .client
        .query(&format!("SELECT qty FROM {relation} WHERE id IN (10, 150) ORDER BY id"), &[])
        .await?
        .iter()
        .map(|row| row.get(0))
        .collect();
    ensure!(qtys == vec![11, 51], "qty after both updates: {qtys:?}");
    Ok(())
}

/// T1 reads a cold key of one managed table and writes side.k = 1; T2 reads side.k = 1 (a real
/// T2 -> T1 dependency) and updates a cold key of another managed table. Nothing goes from T1 to
/// T2, so both must commit, as they do with plain tables.
#[tokio::test]
async fn serializable_cold_read_and_a_write_to_another_managed_table_both_commit() -> Result<()> {
    let target = common::scenario_pg_matrix().into_iter().next().expect("PostgreSQL target");
    let db = common::TestDb::start(target, "ser_masks_tables").await?;
    let read_side = cold_table(&db, "ser_read", 20).await?;
    let write_side = cold_table(&db, "ser_write", 20).await?;
    let side = side_table(&db, "ser_side").await?;

    let t1 = serializable(&db).await?;
    let t2 = serializable(&db).await?;
    let read: i32 = t1
        .query_one(&format!("SELECT qty FROM {read_side} WHERE id = 5"), &[])
        .await?
        .get(0);
    ensure!(read == 5, "T1 read qty {read} for cold id 5");
    t2.query_one(&format!("SELECT v FROM {side} WHERE k = 1"), &[]).await?;
    ensure!(step(&t2, &format!("UPDATE {write_side} SET qty = 0 WHERE id = 7")).await?, "T2 update failed");
    ensure!(step(&t1, &format!("UPDATE {side} SET v = 1 WHERE k = 1")).await?, "T1 write failed");
    ensure!(step(&t1, "COMMIT").await?, "T1 commit failed with a serialization error");
    ensure!(step(&t2, "COMMIT").await?, "T2 commit failed with a serialization error");
    Ok(())
}

/// Write skew through a cold row: T1 reads cold x and writes side y; T2 reads side y and changes x
/// (hydrating it). In either order one of them must fail with 40001, as on a plain table.
#[tokio::test]
async fn serializable_write_skew_through_a_cold_row_still_fails() -> Result<()> {
    let target = common::scenario_pg_matrix().into_iter().next().expect("PostgreSQL target");
    let db = common::TestDb::start(target, "ser_masks_skew").await?;

    for (round, read_first) in [(1, true), (2, false)] {
        let relation = cold_table(&db, &format!("ser_skew{round}"), 20).await?;
        let side = side_table(&db, &format!("ser_skew_side{round}")).await?;
        let t1 = serializable(&db).await?;
        let t2 = serializable(&db).await?;
        let read_x = format!("SELECT qty FROM {relation} WHERE id = 5");
        let write_x = format!("UPDATE {relation} SET qty = qty + 50 WHERE id = 5");
        let (ok1, ok2) = if read_first {
            let x: i32 = t1.query_one(&read_x, &[]).await?.get(0);
            ensure!(x == 5, "T1 read qty {x}");
            t2.query_one(&format!("SELECT v FROM {side} WHERE k = 1"), &[]).await?;
            let wrote2 = step(&t2, &write_x).await?;
            let wrote1 = step(&t1, &format!("UPDATE {side} SET v = 1 WHERE k = 1")).await?;
            let ok1 = wrote1 && step(&t1, "COMMIT").await?;
            let ok2 = wrote2 && step(&t2, "COMMIT").await?;
            (ok1, ok2)
        } else {
            // T1 takes its snapshot first; T2 then changes x and commits; T1 reads the old x.
            t1.query_one(&format!("SELECT v FROM {side} WHERE k = 2"), &[]).await?;
            t2.query_one(&format!("SELECT v FROM {side} WHERE k = 1"), &[]).await?;
            let ok2 = step(&t2, &write_x).await? && step(&t2, "COMMIT").await?;
            ensure!(ok2, "write first: T2 failed, expected T1 to");
            let x: i32 = t1.query_one(&read_x, &[]).await?.get(0);
            ensure!(x == 5, "write first: T1 read qty {x}, expected the old value 5");
            let ok1 = step(&t1, &format!("UPDATE {side} SET v = 1 WHERE k = 1")).await?
                && step(&t1, "COMMIT").await?;
            (ok1, ok2)
        };
        ensure!(
            !(ok1 && ok2),
            "{}: both transactions committed a write skew through a cold row",
            if read_first { "read first" } else { "write first" }
        );
    }
    Ok(())
}
