//! Ephemeral database-maintenance background worker.
//!
//! The cluster supervisor owns registration. At most one maintenance worker is
//! active per database. It performs database-local recovery, policy scheduling,
//! and queue reconciliation, waits briefly to coalesce a maintenance burst, and
//! exits when those generations are caught up. Near-realtime WAL application is
//! owned by the separate persistent WAL applier.

use std::time::Duration;

use koldstore_supervisor::{maintenance_worker_type, DatabaseOid, LIBRARY_NAME};
use pgrx::bgworkers::{BackgroundWorker, BackgroundWorkerBuilder, SignalWakeFlags};

const MAINTENANCE_FUNCTION: &str = "koldstore_maintenance_worker_main";
const IDLE_GRACE: Duration = Duration::from_millis(200);

/// Registers one already-reserved maintenance worker without waiting for startup.
///
/// Only the static cluster supervisor may call this in production. Shared state
/// reserves the database before registration so a second worker cannot race in
/// while PostgreSQL is still starting the first process.
pub(crate) fn register_maintenance_from_supervisor(database_oid: u32) -> Result<(), String> {
    let database_oid = DatabaseOid::new(database_oid);
    let worker_type = maintenance_worker_type(database_oid);
    BackgroundWorkerBuilder::new(&worker_type)
        .set_type(&worker_type)
        .set_library(LIBRARY_NAME)
        .set_function(MAINTENANCE_FUNCTION)
        .enable_spi_access()
        .set_restart_time(None)
        .set_argument(Some(pgrx::pg_sys::Datum::from(database_oid.get())))
        .set_notify_pid(unsafe { pgrx::pg_sys::MyProcPid })
        .load_dynamic()
        .map(|_| ())
        .map_err(|_| {
            format!(
                "could not register database maintenance worker \
                 (worker_type={worker_type}; usually max_worker_processes exhausted)"
            )
        })
}

/// Dynamic-worker C entry point registered by the cluster supervisor.
#[pgrx::pg_guard]
#[no_mangle]
pub extern "C-unwind" fn koldstore_maintenance_worker_main(argument: pgrx::pg_sys::Datum) {
    run_maintenance_worker(argument.value() as u32);
}

fn run_maintenance_worker(database_oid: u32) {
    attach_signal_handlers();
    BackgroundWorker::connect_worker_to_spi_by_oid(
        Some(pgrx::pg_sys::Oid::from(database_oid)),
        None,
    );

    if !super::wake::maintenance_started(database_oid) {
        pgrx::log!(
            "koldstore maintenance worker db={database_oid}: stale/unreserved start; exiting"
        );
        return;
    }
    let _registration = MaintenanceRegistration { database_oid };
    super::wake::set_flush_limit(
        database_oid,
        u32::try_from(crate::guc::max_parallel_flush_jobs())
            .unwrap_or(1)
            .max(1),
    );

    loop {
        let Some(snapshot) = super::wake::supervisor_snapshot(database_oid) else {
            return;
        };
        let target_maintenance_generation = snapshot.maintenance_generation;
        let recovery_requested =
            snapshot.event_flags & koldstore_supervisor::EVENT_RECOVERY_REQUIRED != 0;
        let schedule_requested =
            snapshot.event_flags & koldstore_supervisor::EVENT_SCHEDULE_DIRTY != 0;
        let needs_reconciliation = recovery_requested || schedule_requested;

        if needs_reconciliation {
            let maintenance_result = super::txn::run_recoverable("maintenance worker", || {
                if recovery_requested {
                    // A SIGKILL/FATAL executor cannot run Rust Drop. The supervisor
                    // marks RECOVERY_REQUIRED after native lifecycle reconciliation;
                    // reclaim durable owners before redispatch.
                    let reclaimed = crate::sql::flush::jobs::reclaim_orphan_running_flush_jobs()
                        .map_err(|error| error.to_string())?;
                    if reclaimed > 0 {
                        pgrx::log!(
                            "koldstore maintenance worker db={database_oid}: reclaimed {reclaimed} orphan flush job(s)"
                        );
                        super::wake::mark_flush_queue_pending();
                    }
                    super::flush_executor::reconcile_queue_after_recovery(database_oid)?;
                }

                super::flush_task::run_flush_scheduler_tick()
            });

            match maintenance_result {
                Ok(result) => {
                    update_timed_policy_deadline(database_oid, result.next_timed_wake_at_ms);
                    super::wake::mark_maintenance_reconciled(
                        database_oid,
                        target_maintenance_generation,
                    );
                    run_auto_purge(database_oid);
                }
                Err(error) => {
                    pgrx::warning!(
                        "koldstore maintenance worker db={database_oid} scheduling/recovery deferred: {error}"
                    );
                    // BUGFIX (2026-09-14): request_recovery() alone re-arms
                    // EVENT_RECOVERY_REQUIRED with no backoff, and this branch
                    // never advanced maintenance_processed_generation, so
                    // maintenance_due() (which gates the supervisor's registration
                    // backoff) stayed true immediately again. For a PERMANENT
                    // error (e.g. this database never had `CREATE EXTENSION
                    // koldstore` run, so koldstore.jobs/koldstore.schemas don't
                    // exist -- which will never become true on its own), this
                    // produced an unbounded busy-loop: confirmed live, >1000
                    // maintenance-worker register/start/exit cycles per second,
                    // pegging the postmaster's CPU, since RegistrationBackoff in
                    // supervisor.rs only tracks REGISTRATION failures (no free
                    // worker slot), not "the worker ran fine but its own job
                    // failed" -- registration itself always succeeds here, so
                    // that backoff never engages either.
                    //
                    // Mark this generation reconciled (same call the success
                    // path already makes) so the supervisor stops seeing this
                    // attempt as still-due, and schedule the next attempt after
                    // flush_check_interval_seconds via the same
                    // schedule_maintenance_at_ms() primitive
                    // update_timed_policy_deadline() already uses below for the
                    // success path, instead of retrying instantly. This is
                    // correct for a genuinely transient error too (still
                    // retried, just on a bounded cadence instead of a busy-loop)
                    // and turns a permanent one into a fixed, sane background
                    // retry rate instead of unbounded CPU/worker-slot churn.
                    super::wake::mark_maintenance_reconciled(
                        database_oid,
                        target_maintenance_generation,
                    );
                    let cadence_ms = crate::guc::flush_check_interval_seconds().saturating_mul(1000);
                    let retry_at_ms =
                        koldstore_common::unix_now_ms().saturating_add(cadence_ms.max(1000));
                    super::wake::schedule_maintenance_at_ms(database_oid, retry_at_ms);
                    return;
                }
            }
        }

        if maintenance_due(database_oid) {
            continue;
        }

        // Brief interruptible grace amortizes fork/exit cost across a burst of
        // policy/recovery requests without making maintenance permanently resident.
        if !super::wait_latch_interruptible(Some(IDLE_GRACE)) {
            return;
        }
        if BackgroundWorker::sighup_received() {
            unsafe { pgrx::pg_sys::ProcessConfigFile(pgrx::pg_sys::GucContext::PGC_SIGHUP) };
        }
        if !maintenance_due(database_oid) {
            return;
        }
    }
}

/// Removes retained cold objects whose window has passed (see `sql::backup::auto_purge_tick`).
///
/// Runs in its own recoverable transaction after scheduling, so a storage outage here is logged and
/// retried on the next tick but can never disturb flush scheduling.
fn run_auto_purge(database_oid: u32) {
    match super::txn::run_recoverable("cold object auto-purge", crate::sql::backup::auto_purge_tick) {
        Ok(Some(report)) => {
            let count = |key: &str| report.get(key).and_then(serde_json::Value::as_i64).unwrap_or(0);
            if count("deleted") > 0 || count("failed") > 0 || count("skipped_live_prefix") > 0 {
                pgrx::log!(
                    "koldstore maintenance worker db={database_oid}: auto-purge deleted={} skipped_live_prefix={} failed={} remaining={}",
                    count("deleted"),
                    count("skipped_live_prefix"),
                    count("failed"),
                    count("remaining")
                );
            }
        }
        Ok(None) => {}
        Err(error) => pgrx::warning!(
            "koldstore maintenance worker db={database_oid}: auto-purge deferred: {error}"
        ),
    }
    match super::txn::run_recoverable("auto-compaction", crate::sql::flush::compact::auto_compaction_tick) {
        Ok(Some(report)) => pgrx::log!(
            "koldstore maintenance worker db={database_oid}: auto-compaction tables={} rows_read={}",
            report["tables_compacted"],
            report["rows_read"]
        ),
        Ok(None) => {}
        Err(error) => pgrx::warning!(
            "koldstore maintenance worker db={database_oid}: auto-compaction deferred: {error}"
        ),
    }
    match super::txn::run_recoverable("auto-rewrite", crate::sql::flush::compact::auto_rewrite_tick) {
        Ok(Some(report)) => pgrx::log!(
            "koldstore maintenance worker db={database_oid}: rewrote cold segments without footer statistics tables={} segments={} rows_read={}",
            report["tables_rewritten"],
            report["segments_rewritten"],
            report["rows_read"]
        ),
        Ok(None) => {}
        Err(error) => pgrx::warning!(
            "koldstore maintenance worker db={database_oid}: auto-rewrite deferred: {error}"
        ),
    }
    // Compacted segments are retired objects of live tables (see `sql::flush::compact`); they are
    // reaped on the same cadence, independently of the retention setting above.
    match super::txn::run_recoverable("compacted segment reap", crate::sql::flush::compact::reap_tick) {
        Ok(Some(report)) => {
            let reaped = report.get("reaped_segments").and_then(serde_json::Value::as_i64).unwrap_or(0);
            if reaped > 0 {
                pgrx::log!(
                    "koldstore maintenance worker db={database_oid}: reaped {reaped} compacted segments"
                );
            }
        }
        Ok(None) => {}
        Err(error) => pgrx::warning!(
            "koldstore maintenance worker db={database_oid}: compacted segment reap deferred: {error}"
        ),
    }
    // Statistics from `koldstore.analyze_table` that the table's changes have made stale (see
    // `sql::cold_stats::refresh_tick`); at most one table per pass.
    match super::txn::run_recoverable("cold statistics refresh", crate::sql::cold_stats::refresh_tick) {
        Ok(Some(report)) => pgrx::log!(
            "koldstore maintenance worker db={database_oid}: refreshed statistics of {} (changed_rows={} sampled_rows={})",
            report["table"].as_str().unwrap_or("?"),
            report["changed_rows"],
            report["sampled_rows"]
        ),
        Ok(None) => {}
        Err(error) => pgrx::warning!(
            "koldstore maintenance worker db={database_oid}: cold statistics refresh deferred: {error}"
        ),
    }
}

fn maintenance_due(database_oid: u32) -> bool {
    super::wake::supervisor_snapshot(database_oid)
        .is_some_and(|state| state.maintenance_generation != state.maintenance_processed_generation)
}

/// Replaces database timed-policy state after a full configuration/recovery
/// reconciliation.
///
/// Always arms the next `flush_check_interval_seconds` tick so RowLimit
/// auto-flush keeps a durable cadence even when no OlderThan deadline exists.
/// Policy deadlines that fire sooner win.
fn update_timed_policy_deadline(database_oid: u32, next_due_at_ms: Option<i64>) {
    let now_ms = koldstore_common::unix_now_ms();
    let cadence_ms = crate::guc::flush_check_interval_seconds().saturating_mul(1000);
    let cadence_deadline = now_ms.saturating_add(cadence_ms);
    let deadline_ms = match next_due_at_ms.filter(|deadline| *deadline > now_ms) {
        Some(policy_deadline) => policy_deadline.min(cadence_deadline),
        None => cadence_deadline,
    };
    if deadline_ms > now_ms {
        super::wake::schedule_maintenance_at_ms(database_oid, deadline_ms);
    } else {
        super::wake::clear_maintenance_deadline(database_oid);
    }
}

struct MaintenanceRegistration {
    database_oid: u32,
}

impl Drop for MaintenanceRegistration {
    fn drop(&mut self) {
        super::wake::maintenance_stopped(self.database_oid);
    }
}

fn attach_signal_handlers() {
    BackgroundWorker::attach_signal_handlers(SignalWakeFlags::SIGHUP);
    unsafe {
        #[cfg(any(feature = "pg15", feature = "pg16", feature = "pg17"))]
        pgrx::pg_sys::pqsignal(pgrx::pg_sys::SIGTERM as i32, Some(maintenance_sigterm));
        #[cfg(feature = "pg18")]
        pgrx::pg_sys::pqsignal_be(pgrx::pg_sys::SIGTERM as i32, Some(maintenance_sigterm));
        #[cfg(feature = "pg19")]
        pgrx::pg_sys::pqsignal_be(pgrx::pg_sys::SIGTERM as i32, Some(maintenance_sigterm_pg19));
    }
}

#[cfg(not(feature = "pg19"))]
unsafe extern "C-unwind" fn maintenance_sigterm(signal: std::os::raw::c_int) {
    unsafe { pgrx::pg_sys::die(signal) }
}

#[cfg(feature = "pg19")]
unsafe extern "C-unwind" fn maintenance_sigterm_pg19(
    signal: std::os::raw::c_int,
    info: *const pgrx::pg_sys::pg_signal_info,
) {
    unsafe { pgrx::pg_sys::die(signal, info) }
}
