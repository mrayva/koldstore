//! Concurrent DML during async flush must survive prune via the phase-6 fence.

use anyhow::{bail, Context, Result};
use tokio::task::JoinHandle;
use tokio_postgres::Row;

use crate::common;
use crate::flush::harness::{barrier_unlock, connect_peer, pause_flush_at, WORKER_COUNT};

async fn seed_async_table(db: &common::TestDb, table_name: &str, rows: i64) -> Result<String> {
    let relation = db.relation(table_name);
    db.client
        .batch_execute(&format!(
            r#"
            CREATE TABLE {relation} (
              id bigint PRIMARY KEY,
              body text NOT NULL
            );
            "#
        ))
        .await?;
    // Disable auto_flush so the background scheduler cannot race the failpoint
    // prune window under test.
    db.client
        .execute(
            r#"
            SELECT koldstore.manage_table(
              table_name => $1::text::regclass,
              storage => $2,
              hot_row_limit => NULL,
              migration_order_by => $3,
              auto_flush => false
            )
            "#,
            &[&relation, &db.storage_name, &"id"],
        )
        .await?;
    common::assert_system_columns_absent(&db.client, &relation).await?;
    common::assert_change_log_mirror_exists(
        &db.client,
        &common::change_log_mirror_relation(&relation),
    )
    .await?;
    common::assert_catalog_has_active_schema(&db.client, &relation).await?;
    db.client
        .batch_execute(&format!(
            r#"
            INSERT INTO {relation} (id, body)
            SELECT g, 'seed-' || g::text FROM generate_series(1, {rows}) AS g;
            "#
        ))
        .await?;
    common::fence_async_mirror(&db.client).await?;
    Ok(relation)
}

async fn pause_flush_after_manifest(
    db: &common::TestDb,
    relation: &str,
) -> Result<(tokio_postgres::Client, JoinHandle<Result<Row>>)> {
    pause_flush_at(db, relation, "wait:after_manifest_publish").await
}

/// Reproduces the async flush prune race: UPDATE a selected PK after manifest
/// publish and before prune. The writer fence + bounded apply must keep the
/// newer hot row instead of deleting it with the stale mirror watermark.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn update_during_async_flush_prune_keeps_newer_hot_row() -> Result<()> {
    common::require_pgrx_server().await?;

    for target in common::scenario_pg_matrix() {
        let db = common::TestDb::start(target, "flush_prune_race").await?;
        let relation = seed_async_table(&db, "prune_race_items", 32).await?;
        let mirror = common::change_log_mirror_relation(&relation);

        let max_seq_before: i64 = db
            .client
            .query_one(
                &format!("SELECT COALESCE(max(seq), 0)::bigint FROM {mirror}"),
                &[],
            )
            .await?
            .get(0);

        let (coordinator, flush_handle) = pause_flush_after_manifest(&db, &relation).await?;

        let peer = connect_peer(&db).await?;
        peer.execute(
            &format!("UPDATE {relation} SET body = 'raced-update' WHERE id = 5"),
            &[],
        )
        .await
        .context("concurrent update during flush prune window")?;

        barrier_unlock(&coordinator).await?;
        let _job = flush_handle.await??;
        let _ = db
            .client
            .batch_execute("SET koldstore.failpoint = '';")
            .await;

        let hot = db
            .client
            .query_opt(&format!("SELECT body FROM {relation} WHERE id = 5"), &[])
            .await?;
        let Some(hot) = hot else {
            bail!("expected id=5 to remain hot after async flush prune race");
        };
        assert_eq!(hot.get::<_, String>(0), "raced-update");

        let mirror_row = db
            .client
            .query_one(
                &format!(
                    "SELECT seq::bigint, op::smallint FROM {mirror} \
                     WHERE id = 5 ORDER BY seq DESC LIMIT 1"
                ),
                &[],
            )
            .await?;
        let seq: i64 = mirror_row.get(0);
        assert!(seq > max_seq_before, "mirror seq must exceed watermark");
        assert_eq!(mirror_row.get::<_, i16>(1), 2);
    }

    Ok(())
}

/// DELETE during the publish→prune window must leave a tombstone that masks cold.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn delete_during_async_flush_prune_keeps_tombstone() -> Result<()> {
    common::require_pgrx_server().await?;

    for target in common::scenario_pg_matrix() {
        let db = common::TestDb::start(target, "flush_prune_del").await?;
        let relation = seed_async_table(&db, "prune_del_items", 32).await?;
        let mirror = common::change_log_mirror_relation(&relation);
        let max_seq_before: i64 = db
            .client
            .query_one(
                &format!("SELECT COALESCE(max(seq), 0)::bigint FROM {mirror}"),
                &[],
            )
            .await?
            .get(0);

        let (coordinator, flush_handle) = pause_flush_after_manifest(&db, &relation).await?;
        let peer = connect_peer(&db).await?;
        peer.execute(&format!("DELETE FROM {relation} WHERE id = 5"), &[])
            .await
            .context("concurrent delete during flush prune window")?;

        barrier_unlock(&coordinator).await?;
        let _job = flush_handle.await??;
        let _ = db
            .client
            .batch_execute("SET koldstore.failpoint = '';")
            .await;

        let visible = db
            .client
            .query_opt(&format!("SELECT 1 FROM {relation} WHERE id = 5"), &[])
            .await?;
        assert!(
            visible.is_none(),
            "deleted id=5 must stay masked after prune fence"
        );

        let mirror_row = db
            .client
            .query_opt(
                &format!(
                    "SELECT seq::bigint, op::smallint FROM {mirror} \
                     WHERE id = 5 ORDER BY seq DESC LIMIT 1"
                ),
                &[],
            )
            .await?
            .with_context(|| {
                format!("expected mirror tombstone for id=5 in {mirror} after prune fence")
            })?;
        assert!(mirror_row.get::<_, i64>(0) > max_seq_before);
        assert_eq!(mirror_row.get::<_, i16>(1), 3, "expected delete op");
    }

    Ok(())
}

/// DELETE then re-INSERT the same PK during the fence window must keep the new row.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reinsert_during_async_flush_prune_keeps_new_row() -> Result<()> {
    common::require_pgrx_server().await?;

    for target in common::scenario_pg_matrix() {
        let db = common::TestDb::start(target, "flush_prune_reins").await?;
        let relation = seed_async_table(&db, "prune_reins_items", 32).await?;

        let (coordinator, flush_handle) = pause_flush_after_manifest(&db, &relation).await?;
        let peer = connect_peer(&db).await?;
        peer.batch_execute(&format!(
            "DELETE FROM {relation} WHERE id = 5; INSERT INTO {relation} (id, body) VALUES (5, 'reinserted');"
        ))
        .await
        .context("concurrent delete+reinsert during flush prune window")?;

        barrier_unlock(&coordinator).await?;
        let _job = flush_handle.await??;
        let _ = db
            .client
            .batch_execute("SET koldstore.failpoint = '';")
            .await;

        let body: String = db
            .client
            .query_one(&format!("SELECT body FROM {relation} WHERE id = 5"), &[])
            .await?
            .get(0);
        assert_eq!(body, "reinserted");
    }

    Ok(())
}

/// High DML during the publish→prune window must not lose newer hot winners.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn firehose_during_async_flush_prune_preserves_hot_winners() -> Result<()> {
    common::require_pgrx_server().await?;

    for target in common::scenario_pg_matrix() {
        let db = common::TestDb::start(target, "flush_prune_fire").await?;
        let relation = seed_async_table(&db, "prune_fire_items", 64).await?;

        let (coordinator, flush_handle) = pause_flush_after_manifest(&db, &relation).await?;

        let mut workers = Vec::new();
        for worker_id in 0..WORKER_COUNT {
            let peer = connect_peer(&db).await?;
            let rel = relation.clone();
            workers.push(tokio::spawn(async move {
                for seq in 0..10i64 {
                    let id = 1_000_000i64 + (worker_id as i64) * 10_000 + seq;
                    peer.execute(
                        &format!("INSERT INTO {rel} (id, body) VALUES ($1, $2) ON CONFLICT (id) DO UPDATE SET body = EXCLUDED.body"),
                        &[&id, &format!("w{worker_id}-{seq}")],
                    )
                    .await?;
                    if seq % 3 == 0 {
                        peer.execute(
                            &format!("UPDATE {rel} SET body = body || '-u' WHERE id = $1"),
                            &[&id],
                        )
                        .await?;
                    }
                }
                Ok::<(), anyhow::Error>(())
            }));
        }

        for handle in workers {
            handle.await??;
        }

        barrier_unlock(&coordinator).await?;
        let _job = flush_handle.await??;
        let _ = db
            .client
            .batch_execute("SET koldstore.failpoint = '';")
            .await;

        common::assert_pk_unique(&db.client, &relation, &["id"]).await?;
        let hot_new: i64 = db
            .client
            .query_one(
                &format!("SELECT count(*) FROM {relation} WHERE id >= 1000000"),
                &[],
            )
            .await?
            .get(0);
        assert!(
            hot_new > 0,
            "firehose inserts during prune window must remain visible"
        );
    }

    Ok(())
}

/// Waits until backend `pid` blocks on a heavyweight lock and returns its wait event.
async fn wait_until_lock_waiter(client: &tokio_postgres::Client, pid: i32) -> Result<String> {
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

/// READ COMMITTED `SELECT ... FOR UPDATE/SHARE` started after the prune deleted a hot row but
/// before the flush committed. The row still exists (now cold), so the statement must return it,
/// or be refused when hydration is off; it must never come back empty with no error. Before the
/// prune took an EXCLUSIVE table lock, the locker waited on the deleted hot row and then skipped
/// it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn row_lock_during_flush_prune_sees_flushed_row() -> Result<()> {
    common::require_pgrx_server().await?;

    for target in common::scenario_pg_matrix() {
        let db = common::TestDb::start(target, "flush_prune_lock").await?;
        for (index, (clause, hydrate)) in
            [("UPDATE", true), ("SHARE", true), ("UPDATE", false)].into_iter().enumerate()
        {
            let relation = seed_async_table(&db, &format!("prune_lock_items_{index}"), 32).await?;
            let (coordinator, flush_handle) =
                pause_flush_at(&db, &relation, "wait:after_cleanup_before_job_complete").await?;

            let peer = connect_peer(&db).await?;
            peer.batch_execute(&format!(
                "SET koldstore.hydrate_on_write = {}",
                if hydrate { "on" } else { "off" }
            ))
            .await?;
            let peer_pid: i32 = peer.query_one("SELECT pg_backend_pid()", &[]).await?.get(0);
            let sql = format!("SELECT id, body FROM {relation} WHERE id = 5 FOR {clause}");
            let locker = tokio::spawn(async move {
                let result = peer.query(&sql, &[]).await;
                (peer, result)
            });

            // The prune's table lock must hold the locker at the relation, not at the deleted row.
            let waited_on = wait_until_lock_waiter(&db.client, peer_pid).await;
            barrier_unlock(&coordinator).await?;
            let _job = flush_handle.await??;
            let (_peer, result) = locker.await?;
            let waited_on = waited_on?;
            assert_eq!(waited_on, "relation", "FOR {clause} waited on {waited_on}, not the table lock");

            match (hydrate, result) {
                (true, Ok(rows)) => {
                    assert_eq!(rows.len(), 1, "FOR {clause} lost the flushed row");
                    assert_eq!(rows[0].get::<_, String>(1), "seed-5");
                }
                (true, Err(error)) => bail!("FOR {clause} with hydration on failed: {error}"),
                (false, Ok(rows)) => {
                    bail!("FOR {clause} with hydration off returned {} rows instead of refusing", rows.len())
                }
                (false, Err(_)) => {}
            }
            let copies: i64 = db
                .client
                .query_one(&format!("SELECT count(*) FROM {relation} WHERE id = 5"), &[])
                .await?
                .get(0);
            assert_eq!(copies, 1, "id 5 must stay visible exactly once");
        }
    }

    Ok(())
}
