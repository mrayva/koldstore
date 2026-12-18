//! Hydrate-on-write under concurrency: a statement that waits for another transaction working on
//! the same cold keys must end up exactly where PostgreSQL would -- READ COMMITTED acts on the
//! committed new version, REPEATABLE READ fails with a serialization error -- never silently skip
//! a row or bring a deleted one back.
use std::time::Duration;

use crate::common;

use anyhow::{ensure, Context, Result};
use tokio_postgres::Client;

const HYDRATE_ON: &str = "SET koldstore.hydrate_on_write = on";

async fn cold_table(db: &common::TestDb, name: &str) -> Result<String> {
    let table = db.create_indexed_items_table(name, 20).await?;
    let relation = table.relation.clone();
    db.manage_shared(&relation, "id").await?;
    db.flush_table(&relation).await?;
    common::fence_async_mirror(&db.client).await?;
    Ok(relation)
}

async fn qty(client: &Client, relation: &str, id: i64) -> Result<Option<i32>> {
    Ok(client
        .query_opt(&format!("SELECT qty FROM {relation} WHERE id = $1"), &[&id])
        .await?
        .map(|row| row.get(0)))
}

/// Waits until `pid` is running a statement containing `marker`, then a little longer so its
/// snapshot is taken and it is blocked on the key the holder has.
async fn wait_until_running(observer: &Client, pid: i32, marker: &str) -> Result<()> {
    for _ in 0..200 {
        let running: bool = observer
            .query_one(
                "SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE pid = $1 AND state = 'active' AND query LIKE '%' || $2 || '%')",
                &[&pid, &marker],
            )
            .await?
            .get(0);
        if running {
            tokio::time::sleep(Duration::from_millis(400)).await;
            return Ok(());
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    anyhow::bail!("statement {marker} never started")
}

/// READ COMMITTED: a range UPDATE whose snapshot predates a peer's hydrate-and-update of one of
/// its cold keys must still update that key (its committed new version), not skip it.
#[tokio::test]
async fn read_committed_update_after_a_concurrent_hydration_changes_the_new_version() -> Result<()> {
    let target = common::scenario_pg_matrix().into_iter().next().expect("PostgreSQL target");
    let db = common::TestDb::start(target, "hydrate_conc_rc").await?;
    let relation = cold_table(&db, "conc_rc").await?;
    let before = qty(&db.client, &relation, 5).await?.context("id 5")?;

    let holder = common::connect_peer(&db).await?;
    holder.batch_execute(HYDRATE_ON).await?;
    holder.batch_execute("BEGIN").await?;
    holder.batch_execute(&format!("UPDATE {relation} SET qty = qty + 100 WHERE id = 5")).await?;

    let waiter = common::connect_peer(&db).await?;
    waiter.batch_execute(HYDRATE_ON).await?;
    let pid: i32 = waiter.query_one("SELECT pg_backend_pid()", &[]).await?.get(0);
    let statement = format!("UPDATE {relation} SET qty = qty + 1 WHERE id BETWEEN 1 AND 10 /* rc_waiter */");
    let run = tokio::spawn(async move { waiter.execute(&statement, &[]).await });
    wait_until_running(&db.client, pid, "rc_waiter").await?;
    holder.batch_execute("COMMIT").await?;
    let updated = run.await?.context("waiting UPDATE")?;

    ensure!(updated == 10, "the waiting UPDATE changed {updated} of 10 rows");
    let after = qty(&db.client, &relation, 5).await?.context("id 5 after")?;
    ensure!(after == before + 101, "id 5: {after}, expected {} (both updates)", before + 101);
    let copies: i64 = db.client.query_one(&format!("SELECT count(*) FROM {relation} WHERE id = 5"), &[]).await?.get(0);
    ensure!(copies == 1, "id 5 visible {copies} times");
    Ok(())
}

/// REPEATABLE READ: a peer hydrates and deletes a cold key after this transaction's snapshot. The
/// UPDATE must fail with a serialization error (as for a heap row), not hydrate the key again and
/// resurrect it.
#[tokio::test]
async fn repeatable_read_update_of_a_concurrently_deleted_cold_key_is_a_serialization_failure() -> Result<()> {
    let target = common::scenario_pg_matrix().into_iter().next().expect("PostgreSQL target");
    let db = common::TestDb::start(target, "hydrate_conc_rr").await?;
    let relation = cold_table(&db, "conc_rr").await?;

    let holder = common::connect_peer(&db).await?;
    holder.batch_execute(HYDRATE_ON).await?;
    holder.batch_execute("BEGIN").await?;
    holder.batch_execute(&format!("DELETE FROM {relation} WHERE id = 15")).await?;

    let waiter = common::connect_peer(&db).await?;
    waiter.batch_execute(HYDRATE_ON).await?;
    let pid: i32 = waiter.query_one("SELECT pg_backend_pid()", &[]).await?.get(0);
    waiter.batch_execute("BEGIN ISOLATION LEVEL REPEATABLE READ").await?;
    let statement = format!("UPDATE {relation} SET qty = qty + 1 WHERE id BETWEEN 11 AND 20 /* rr_waiter */");
    let run = tokio::spawn(async move {
        let result = waiter.execute(&statement, &[]).await;
        let _ = waiter.batch_execute("ROLLBACK").await;
        result
    });
    wait_until_running(&db.client, pid, "rr_waiter").await?;
    holder.batch_execute("COMMIT").await?;
    let result = run.await?;

    let code = result.as_ref().err().and_then(|e| e.as_db_error()).map(|e| e.code().code().to_string());
    ensure!(code.as_deref() == Some("40001"), "expected a serialization failure, got {result:?}");
    common::fence_async_mirror(&db.client).await?;
    ensure!(qty(&db.client, &relation, 15).await?.is_none(), "deleted id 15 came back");
    Ok(())
}

/// REPEATABLE READ, single key: a peer hydrates and *updates* the cold key the statement names, and
/// commits while the statement waits. The statement's snapshot still sees the old version, so
/// PostgreSQL would fail with a serialization error; it must not skip the row silently.
#[tokio::test]
async fn repeatable_read_update_of_a_concurrently_updated_cold_key_is_a_serialization_failure() -> Result<()> {
    let target = common::scenario_pg_matrix().into_iter().next().expect("PostgreSQL target");
    let db = common::TestDb::start(target, "hydrate_conc_rr_upd").await?;
    let relation = cold_table(&db, "conc_rr_upd").await?;
    let before = qty(&db.client, &relation, 7).await?.context("id 7")?;

    let holder = common::connect_peer(&db).await?;
    holder.batch_execute(HYDRATE_ON).await?;
    holder.batch_execute("BEGIN").await?;
    holder.batch_execute(&format!("UPDATE {relation} SET qty = qty + 100 WHERE id = 7")).await?;

    let waiter = common::connect_peer(&db).await?;
    waiter.batch_execute(HYDRATE_ON).await?;
    let pid: i32 = waiter.query_one("SELECT pg_backend_pid()", &[]).await?.get(0);
    waiter.batch_execute("BEGIN ISOLATION LEVEL REPEATABLE READ").await?;
    let statement = format!("UPDATE {relation} SET qty = qty + 1 WHERE id = 7 /* rr_upd_waiter */");
    let run = tokio::spawn(async move {
        let result = waiter.execute(&statement, &[]).await;
        let _ = waiter.batch_execute("ROLLBACK").await;
        result
    });
    wait_until_running(&db.client, pid, "rr_upd_waiter").await?;
    holder.batch_execute("COMMIT").await?;
    let result = run.await?;

    let code = result.as_ref().err().and_then(|e| e.as_db_error()).map(|e| e.code().code().to_string());
    ensure!(code.as_deref() == Some("40001"), "expected a serialization failure, got {result:?}");
    common::fence_async_mirror(&db.client).await?;
    let after = qty(&db.client, &relation, 7).await?.context("id 7 after")?;
    ensure!(after == before + 100, "id 7 is {after}, expected the peer's {}", before + 100);
    Ok(())
}

/// An IN list that names a key that does not exist: the cold keys that do exist are hydrated and
/// changed, and the statement is not refused for them afterwards.
#[tokio::test]
async fn in_list_with_a_missing_key_changes_the_existing_cold_rows() -> Result<()> {
    let target = common::scenario_pg_matrix().into_iter().next().expect("PostgreSQL target");
    let db = common::TestDb::start(target, "hydrate_in_missing").await?;
    let relation = cold_table(&db, "in_missing").await?;

    // Off: a plain statement cannot reach the cold rows, so it is refused.
    let refused = db.client.execute(&format!("UPDATE {relation} SET qty = qty + 1 WHERE id IN (2, 3, 99999)"), &[]).await;
    ensure!(refused.is_err(), "without hydrate_on_write the cold rows must be refused, got {refused:?}");

    db.client.batch_execute(HYDRATE_ON).await?;
    let updated = db.client.execute(&format!("UPDATE {relation} SET qty = qty + 1 WHERE id IN (2, 3, 99999)"), &[]).await?;
    ensure!(updated == 2, "IN list updated {updated} rows, expected 2");
    let deleted = db.client.execute(&format!("DELETE FROM {relation} WHERE id = 4 OR id = 99998"), &[]).await?;
    ensure!(deleted == 1, "OR list deleted {deleted} rows, expected 1");
    db.client.batch_execute("RESET koldstore.hydrate_on_write").await?;
    Ok(())
}

/// Inserting a primary key that exists only in cold storage raises unique_violation (23505), the
/// error PostgreSQL raises for a duplicate hot key.
#[tokio::test]
async fn duplicate_insert_of_a_cold_key_is_a_unique_violation() -> Result<()> {
    let target = common::scenario_pg_matrix().into_iter().next().expect("PostgreSQL target");
    let db = common::TestDb::start(target, "cold_dup_insert").await?;
    let relation = cold_table(&db, "dup_insert").await?;
    let result = db
        .client
        .execute(&format!("INSERT INTO {relation} (id, account_id, title, qty, category) VALUES (7, 1, 'dup', 1, 'x')"), &[])
        .await;
    let code = result.as_ref().err().and_then(|e| e.as_db_error()).map(|e| e.code().code().to_string());
    ensure!(code.as_deref() == Some("23505"), "expected unique_violation, got {result:?}");
    Ok(())
}

/// After a transaction hydrated a cold key (and deleted it), later statements in the same
/// transaction that name that key are not refused because of its stale cold copy; a cold row the
/// transaction never touched still is.
#[tokio::test]
async fn keys_hydrated_earlier_in_the_transaction_do_not_trip_the_write_guard() -> Result<()> {
    let target = common::scenario_pg_matrix().into_iter().next().expect("PostgreSQL target");
    let db = common::TestDb::start(target, "hydrate_same_txn").await?;
    let relation = cold_table(&db, "same_txn").await?;
    let c = &db.client;
    let refused = |result: &Result<u64, tokio_postgres::Error>| {
        result.as_ref().err().and_then(|e| e.as_db_error()).is_some_and(|e| e.message().contains("refusing"))
    };

    // Explicit helper, hydrate_on_write off.
    c.batch_execute("BEGIN").await?;
    c.query_one(&format!("SELECT koldstore.delete_row('{relation}'::regclass, '{{\"id\": 5}}')"), &[]).await?;
    let again = c.execute(&format!("DELETE FROM {relation} WHERE id = 5"), &[]).await;
    ensure!(matches!(again, Ok(0)), "re-deleting the hydrated-and-deleted key: {again:?}");
    let other = c.execute(&format!("UPDATE {relation} SET qty = qty + 1 WHERE id IN (5, 6)"), &[]).await;
    ensure!(refused(&other), "untouched cold id 6 must still be refused: {other:?}");
    c.batch_execute("ROLLBACK").await?;

    // hydrate_on_write on.
    c.batch_execute(HYDRATE_ON).await?;
    c.batch_execute("BEGIN").await?;
    ensure!(c.execute(&format!("DELETE FROM {relation} WHERE id = 7"), &[]).await? == 1);
    let again = c.execute(&format!("UPDATE {relation} SET qty = qty + 1 WHERE id = 7"), &[]).await;
    ensure!(matches!(again, Ok(0)), "updating the key deleted earlier in the transaction: {again:?}");
    // Since the hydration masks (2026-12-18) a later statement reaching another cold row hydrates it
    // like any other, and the key deleted earlier stays deleted.
    let before_8 = qty(c, &relation, 8).await?.context("id 8")?;
    let other = c.execute(&format!("UPDATE {relation} SET qty = qty + 1 WHERE id BETWEEN 7 AND 8"), &[]).await;
    ensure!(matches!(other, Ok(1)), "the later UPDATE must change cold id 8 only: {other:?}");
    ensure!(qty(c, &relation, 7).await?.is_none(), "id 7, deleted earlier in the transaction, came back");
    let after_8 = qty(c, &relation, 8).await?.context("id 8 after")?;
    ensure!(after_8 == before_8 + 1, "id 8: {after_8}, expected {}", before_8 + 1);
    c.batch_execute("ROLLBACK").await?;
    c.batch_execute("RESET koldstore.hydrate_on_write").await?;
    ensure!(qty(c, &relation, 5).await?.is_some() && qty(c, &relation, 7).await?.is_some(), "rolled-back deletes stuck");
    Ok(())
}

/// Runs `statement` with hydrate-on-write and commits it while a peer holds the mirror table, so
/// the async applier cannot apply it. Returns the peer; committing it lets the applier continue.
async fn commit_while_mirror_is_held(
    db: &common::TestDb,
    mirror: &str,
    statement: &str,
) -> Result<Client> {
    // Hydration first applies pending mirror changes itself, so the statement runs before the
    // mirror is held; only the commit happens while the applier is blocked.
    let writer = common::connect_peer(db).await?;
    writer.batch_execute(HYDRATE_ON).await?;
    writer.batch_execute(&format!("BEGIN; {statement}")).await?;
    let blocker = common::connect_peer(db).await?;
    blocker
        .batch_execute(&format!("BEGIN; LOCK {mirror} IN SHARE MODE"))
        .await?;
    writer.batch_execute("COMMIT").await?;
    Ok(blocker)
}

async fn count(client: &Client, sql: &str) -> Result<i64> {
    Ok(client.query_one(sql, &[]).await?.get(0))
}

/// A committed DELETE or UPDATE of a cold row is final for every later reader at once, before the
/// async mirror applies it: the deleted row is gone, and the old version of an updated row no longer
/// matches a filter on the old value.
#[tokio::test]
async fn committed_cold_delete_and_update_are_hidden_before_the_mirror_applies_them() -> Result<()>
{
    let target = common::scenario_pg_matrix()
        .into_iter()
        .next()
        .expect("PostgreSQL target");
    let db = common::TestDb::start(target, "hydrate_conc_mask").await?;
    let relation = cold_table(&db, "conc_mask").await?;
    let mirror = common::change_log_mirror_relation(&relation);
    let reader = common::connect_peer(&db).await?;
    let masks = &format!(
        "SELECT count(*) FROM koldstore.pending_cold_masks WHERE table_oid = '{relation}'::regclass"
    );
    let unapplied = &format!("{masks} AND source_xid <> 0");

    let blocker = commit_while_mirror_is_held(
        &db,
        &mirror,
        &format!("DELETE FROM {relation} WHERE id = 3"),
    )
    .await?;
    let applied = count(
        &reader,
        &format!("SELECT count(*) FROM {mirror} WHERE id = 3"),
    )
    .await?;
    ensure!(
        applied == 0,
        "the mirror applied the DELETE early; the test proves nothing"
    );
    let deleted = count(
        &reader,
        &format!("SELECT count(*) FROM {relation} WHERE id = 3"),
    )
    .await?;
    ensure!(deleted == 0, "the deleted cold row is still visible");
    let total = count(&reader, &format!("SELECT count(*) FROM {relation}")).await?;
    ensure!(
        total == 19,
        "{total} rows visible after the DELETE, expected 19"
    );
    ensure!(
        count(&reader, masks).await? == 1,
        "expected one pending mask for the DELETE"
    );
    blocker.batch_execute("COMMIT").await?;
    common::fence_async_mirror(&db.client).await?;
    ensure!(
        count(&db.client, unapplied).await? == 0,
        "the applier did not mark the DELETE's mask applied"
    );

    let before_qty = qty(&reader, &relation, 7).await?.context("id 7")?;
    let blocker = commit_while_mirror_is_held(
        &db,
        &mirror,
        &format!("UPDATE {relation} SET qty = qty + 1000 WHERE id = 7"),
    )
    .await?;
    let applied = count(
        &reader,
        &format!("SELECT count(*) FROM {mirror} WHERE id = 7"),
    )
    .await?;
    ensure!(
        applied == 0,
        "the mirror applied the UPDATE early; the test proves nothing"
    );
    let old_version = count(
        &reader,
        &format!("SELECT count(*) FROM {relation} WHERE id = 7 AND qty = {before_qty}"),
    )
    .await?;
    ensure!(
        old_version == 0,
        "the old version of the updated cold row still matches its old value"
    );
    let current = qty(&reader, &relation, 7).await?.context("id 7 after")?;
    ensure!(
        current == before_qty + 1000,
        "id 7: {current}, expected {}",
        before_qty + 1000
    );
    blocker.batch_execute("COMMIT").await?;
    common::fence_async_mirror(&db.client).await?;
    ensure!(
        count(&db.client, unapplied).await? == 0,
        "the applier did not mark the UPDATE's mask applied"
    );

    // id 7 is hot now, with its old cold copy still in its segment: a later plain DELETE of the
    // hot row hydrates nothing, and the applied mask from the UPDATE keeps hiding the copy.
    let blocker = commit_while_mirror_is_held(
        &db,
        &mirror,
        &format!("DELETE FROM {relation} WHERE id = 7"),
    )
    .await?;
    let gone = count(
        &reader,
        &format!("SELECT count(*) FROM {relation} WHERE id = 7"),
    )
    .await?;
    ensure!(gone == 0, "the deleted hot row's old cold copy came back");
    blocker.batch_execute("COMMIT").await?;
    common::fence_async_mirror(&db.client).await?;

    // A flush that writes a key's newer state (here: tombstones) to cold storage drops its mask.
    db.flush_table_with_force(&relation, true).await?;
    let stale = count(
        &db.client,
        &format!(
            "SELECT count(*) FROM koldstore.pending_cold_masks m \
             WHERE m.table_oid = '{relation}'::regclass AND NOT EXISTS \
             (SELECT 1 FROM {mirror} c WHERE jsonb_build_object('id', c.id) = m.key)"
        ),
    )
    .await?;
    ensure!(
        stale == 0,
        "{stale} masks left for keys the flush wrote to cold storage"
    );
    let total = count(&db.client, &format!("SELECT count(*) FROM {relation}")).await?;
    ensure!(
        total == 18,
        "{total} rows visible after the flush, expected 18"
    );
    Ok(())
}
