//! PostgreSQL advisory locks for table-scoped job execution.
//!
//! The durable jobs catalog prevents duplicate active rows. These **session-level**
//! locks are the primary ownership signal for flush executors: they survive
//! short commits between batches and are released on explicit unlock, backend
//! exit, or crash.
//!
//! Keys use the single-argument `bigint` advisory-lock form so every table OID
//! maps 1:1. Lock/unlock go through `DirectFunctionCall` (not SPI) so queue
//! flush executors can release ownership between short SPI commits without an
//! open transaction (`GetCurrentTransactionId` / relcache asserts).

/// Namespace for table-scoped flush/migration job locks (fits in 32 bits).
/// Longest a cold-row write waits for a table's job lock before giving up.
pub(crate) const WRITE_LOCK_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(5);

const TABLE_JOB_LOCK_NAMESPACE: i64 = 0x4b54_4a42;

/// Namespace for the flush-enqueue critical section (`KTEN`).
///
/// Distinct from [`TABLE_JOB_LOCK_NAMESPACE`] so this transaction-scoped lock
/// does not share a lock count with the session-level executor ownership lock.
const TABLE_JOB_ENQUEUE_LOCK_NAMESPACE: i64 = 0x4b54_454e;

/// Packs namespace + table OID into one PostgreSQL bigint advisory-lock key.
#[must_use]
pub(crate) const fn table_job_advisory_lock_key(table_oid: u32) -> i64 {
    (TABLE_JOB_LOCK_NAMESPACE << 32) | (table_oid as i64)
}

/// Advisory-lock key that serializes flush job insert/lookup for one table.
///
/// Held with `pg_advisory_xact_lock` until the inserting transaction commits.
#[must_use]
pub(crate) const fn table_job_enqueue_lock_key(table_oid: u32) -> i64 {
    (TABLE_JOB_ENQUEUE_LOCK_NAMESPACE << 32) | (table_oid as i64)
}

/// Session-level table job ownership guard.
///
/// Unlocks on drop so manage/flush/drop paths cannot leak the lock across
/// statement boundaries when using session advisory locks.
pub struct TableJobLockGuard {
    table_oid: pgrx::pg_sys::Oid,
    held: bool,
}

impl TableJobLockGuard {
    /// Waits until the session lock is acquired, polling (see [`Self::lock_bounded`]) for at most
    /// the longest a flush attempt may run (`koldstore.flush_job_max_runtime_seconds`) plus a
    /// minute; without that limit, until the statement is cancelled.
    ///
    /// Never a blocking advisory-lock call: when the deadlock detector chose the waiter (DROP TABLE
    /// waited here while a flush needed the job row DROP had just updated), the error was raised
    /// inside `DirectFunctionCall` and aborted the server.
    ///
    /// # Errors
    ///
    /// Returns an error when the lock is still held elsewhere after the limit, or when PostgreSQL
    /// cannot evaluate the advisory lock query.
    pub fn lock(table_oid: pgrx::pg_sys::Oid) -> Result<Self, String> {
        let limit = crate::guc::flush_job_max_runtime_seconds();
        if limit > 0 {
            let limit = std::time::Duration::from_secs(u64::from(limit.unsigned_abs()) + 60);
            return Self::lock_bounded(table_oid, limit);
        }
        poll_lock(|| try_lock_table_job(table_oid), None)?;
        Ok(Self {
            table_oid,
            held: true,
        })
    }

    /// Acquires the lock, waiting at most `timeout`, polling instead of blocking.
    ///
    /// A blocking advisory-lock call can be chosen as the victim of PostgreSQL's
    /// deadlock detector (a flush holds this lock while it needs row locks an updater
    /// holds, and the updater is waiting here). The error is raised inside a
    /// `DirectFunctionCall`, whose FFI boundary cannot unwind, so it aborts the whole
    /// server. Polling with `try_lock` never enters the lock manager's wait queue, so a
    /// cycle ends with an ordinary, catchable timeout error instead.
    ///
    /// # Errors
    ///
    /// Returns an error when the lock is still held elsewhere after `timeout`.
    pub fn lock_bounded(table_oid: pgrx::pg_sys::Oid, timeout: std::time::Duration) -> Result<Self, String> {
        if poll_lock(|| try_lock_table_job(table_oid), Some(timeout))? {
            return Ok(Self {
                table_oid,
                held: true,
            });
        }
        Err(format!(
            "table oid {} is busy: a flush or maintenance job has held its job lock for more than {}s; retry",
            table_oid.to_u32(),
            timeout.as_secs()
        ))
    }

    /// Attempts a non-blocking acquire.
    ///
    /// Returns `Ok(None)` when another backend holds the lock.
    ///
    /// # Errors
    ///
    /// Returns an error when PostgreSQL cannot evaluate the advisory lock query.
    pub fn try_lock(table_oid: pgrx::pg_sys::Oid) -> Result<Option<Self>, String> {
        if try_lock_table_job(table_oid)? {
            Ok(Some(Self {
                table_oid,
                held: true,
            }))
        } else {
            Ok(None)
        }
    }

    /// Releases ownership without waiting for `Drop`.
    pub fn unlock(mut self) {
        self.release();
    }

    fn release(&mut self) {
        if !self.held {
            return;
        }
        self.held = false;
        if let Err(error) = unlock_table_job(self.table_oid) {
            pgrx::warning!(
                "koldstore: failed to release table job lock oid={}: {error}",
                self.table_oid.to_u32()
            );
        }
    }
}

impl Drop for TableJobLockGuard {
    fn drop(&mut self) {
        self.release();
    }
}

unsafe extern "C-unwind" fn advisory_try_lock_int8(
    call_info: pgrx::pg_sys::FunctionCallInfo,
) -> pgrx::pg_sys::Datum {
    unsafe { pgrx::pg_sys::pg_try_advisory_lock_int8(call_info) }
}

unsafe extern "C-unwind" fn advisory_unlock_int8(
    call_info: pgrx::pg_sys::FunctionCallInfo,
) -> pgrx::pg_sys::Datum {
    unsafe { pgrx::pg_sys::pg_advisory_unlock_int8(call_info) }
}

unsafe extern "C-unwind" fn advisory_try_xact_lock_int8(
    call_info: pgrx::pg_sys::FunctionCallInfo,
) -> pgrx::pg_sys::Datum {
    unsafe { pgrx::pg_sys::pg_try_advisory_xact_lock_int8(call_info) }
}

/// Serializes flush-job enqueue until the current transaction commits.
///
/// `INSERT … ON CONFLICT` on `jobs_one_active_flush_per_scope_idx` does not
/// arbitrate `jobs_one_active_table_work_idx`. Two transactions inserting a
/// flush job for the same table can therefore raise
/// `duplicate key value violates unique constraint "jobs_one_active_table_work_idx"`
/// even though both rows also match the per-scope index. Waiting here until the
/// other transaction commits makes the follow-up insert observe that row and
/// take `ON CONFLICT DO UPDATE` instead of inserting a second one.
///
/// The key is not the session table-job lock, so queue mode can still release
/// executor ownership before commit without dropping this critical section.
///
/// Uses `DirectFunctionCall` rather than SPI so claim can take it while an SPI
/// connection is already open. The caller must already be inside a transaction;
/// the lock lasts until that transaction commits.
///
/// Polls the non-blocking variant (see [`poll_lock`]) for at most
/// [`ENQUEUE_LOCK_TIMEOUT`]: the holder is another enqueue that has not committed yet.
///
/// # Errors
///
/// Returns an error when another transaction still holds the lock after the timeout, or when
/// PostgreSQL cannot evaluate the advisory lock.
pub(crate) fn lock_table_job_enqueue(table_oid: pgrx::pg_sys::Oid) -> Result<(), String> {
    let attempt = || try_lock_table_job_enqueue(table_oid);
    if poll_lock(attempt, Some(ENQUEUE_LOCK_TIMEOUT))? {
        return Ok(());
    }
    Err(format!(
        "table oid {} is busy: another transaction has been enqueuing a flush job for it for more than {}s; retry",
        table_oid.to_u32(),
        ENQUEUE_LOCK_TIMEOUT.as_secs()
    ))
}

/// Longest a flush enqueue waits for another transaction's enqueue of the same table to commit.
pub(crate) const ENQUEUE_LOCK_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(60);

/// Waits for a lock by repeating a non-blocking `attempt` until it succeeds, honouring cancel and
/// terminate requests between attempts. Returns `Ok(true)` once acquired, `Ok(false)` when
/// `timeout` passed first (no timeout: waits until acquired or the statement is cancelled).
///
/// Never wait in a blocking advisory-lock call made through `DirectFunctionCall`: an error raised
/// while waiting there (the deadlock detector choosing the waiter, a statement timeout, a cancel)
/// cannot unwind through that FFI boundary and aborts the server. Polling never enters the lock
/// manager's wait queue, and interrupts are taken here, outside the call.
///
/// # Errors
///
/// Returns the error of a failed `attempt`.
pub(crate) fn poll_lock(
    mut attempt: impl FnMut() -> Result<bool, String>,
    timeout: Option<std::time::Duration>,
) -> Result<bool, String> {
    let started = std::time::Instant::now();
    loop {
        if attempt()? {
            return Ok(true);
        }
        if timeout.is_some_and(|timeout| started.elapsed() >= timeout) {
            return Ok(false);
        }
        // SAFETY: plain sleep; then honour cancel/terminate requests while waiting.
        unsafe { pgrx::pg_sys::pg_usleep(5_000) };
        pgrx::check_for_interrupts();
    }
}

/// Attempts the flush-enqueue lock without waiting.
///
/// Returns `true` when this transaction holds the lock (including when it
/// already did). Returns `false` when another transaction holds it.
///
/// WAL apply calls this while it already owns the database slot lock. A
/// blocking wait would pin that slot until a flush, which holds this enqueue
/// lock and is itself waiting for the slot, gave up.
///
/// # Errors
///
/// Returns an error when PostgreSQL cannot evaluate the advisory lock.
pub(crate) fn try_lock_table_job_enqueue(table_oid: pgrx::pg_sys::Oid) -> Result<bool, String> {
    let key = table_job_enqueue_lock_key(table_oid.to_u32());
    let datum = unsafe {
        pgrx::pg_sys::DirectFunctionCall1Coll(
            Some(advisory_try_xact_lock_int8),
            pgrx::pg_sys::InvalidOid,
            pgrx::pg_sys::Datum::from(key),
        )
    };
    Ok(datum.value() != 0)
}

/// Attempts a non-blocking session table job lock.
///
/// Returns `true` when this backend now holds the lock (including when the
/// same backend already held it — PostgreSQL increments the lock count).
/// Returns `false` when another backend owns the table.
///
/// # Errors
///
/// Returns an error when PostgreSQL cannot evaluate the advisory lock query.
pub fn try_lock_table_job(table_oid: pgrx::pg_sys::Oid) -> Result<bool, String> {
    let key = table_job_advisory_lock_key(table_oid.to_u32());
    let datum = unsafe {
        pgrx::pg_sys::DirectFunctionCall1Coll(
            Some(advisory_try_lock_int8),
            pgrx::pg_sys::InvalidOid,
            pgrx::pg_sys::Datum::from(key),
        )
    };
    // PostgreSQL bool datums are non-zero for true (`DatumGetBool` is a C macro).
    Ok(datum.value() != 0)
}

/// Releases one level of session table job lock ownership.
///
/// Safe to call with no open PostgreSQL transaction (queue flush Drop paths).
///
/// # Errors
///
/// Returns an error when the lock was not held by this backend.
pub fn unlock_table_job(table_oid: pgrx::pg_sys::Oid) -> Result<(), String> {
    let key = table_job_advisory_lock_key(table_oid.to_u32());
    let datum = unsafe {
        pgrx::pg_sys::DirectFunctionCall1Coll(
            Some(advisory_unlock_int8),
            pgrx::pg_sys::InvalidOid,
            pgrx::pg_sys::Datum::from(key),
        )
    };
    let released = datum.value() != 0;
    if !released {
        return Err(format!(
            "table job lock was not held for oid={}",
            table_oid.to_u32()
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{table_job_advisory_lock_key, table_job_enqueue_lock_key};

    #[test]
    fn enqueue_lock_key_does_not_alias_the_session_job_lock() {
        for oid in [0, 1, 42, i32::MAX as u32, u32::MAX] {
            assert_ne!(
                table_job_advisory_lock_key(oid),
                table_job_enqueue_lock_key(oid),
                "oid {oid}"
            );
            assert_eq!(
                table_job_enqueue_lock_key(oid) & 0xffff_ffff,
                i64::from(oid)
            );
        }
    }

    #[test]
    fn high_oids_stay_distinct_from_low_oids() {
        let low = table_job_advisory_lock_key(1);
        let high = table_job_advisory_lock_key(u32::MAX);
        let mid = table_job_advisory_lock_key(i32::MAX as u32 + 1);
        assert_ne!(low, high);
        assert_ne!(low, mid);
        assert_ne!(high, mid);
        // OID bits occupy the low 32 bits without sign-wrapping.
        assert_eq!(low & 0xffff_ffff, 1);
        assert_eq!(high & 0xffff_ffff, u32::MAX as i64);
        assert_eq!(mid & 0xffff_ffff, (i32::MAX as u32 + 1) as i64);
    }
}
