//! PostgreSQL GUC registration.

use crate::settings;

#[cfg(feature = "pg")]
use std::ffi::CString;

#[cfg(feature = "pg")]
use pgrx::guc::{GucContext, GucFlags, GucRegistry, GucSetting};

#[cfg(feature = "pg")]
static COLD_READS: GucSetting<Option<CString>> = GucSetting::<Option<CString>>::new(Some(c"auto"));
#[cfg(feature = "pg")]
static USER_ID: GucSetting<Option<CString>> = GucSetting::<Option<CString>>::new(Some(c""));
#[cfg(feature = "pg")]
static MAX_OPEN_PARQUET_READERS: GucSetting<i32> =
    GucSetting::<i32>::new(settings::DEFAULT_MAX_OPEN_PARQUET_READERS);
#[cfg(feature = "pg")]
static MAX_MERGE_SEEN_KEYS: GucSetting<i32> =
    GucSetting::<i32>::new(settings::DEFAULT_MAX_MERGE_SEEN_KEYS);
#[cfg(feature = "pg")]
static MAX_MERGE_SEEN_KEY_SPILL: GucSetting<i32> =
    GucSetting::<i32>::new(settings::DEFAULT_MAX_MERGE_SEEN_KEY_SPILL_KB);
#[cfg(feature = "pg")]
static OBJECT_STORE_TIMEOUT_MS: GucSetting<i32> =
    GucSetting::<i32>::new(settings::DEFAULT_OBJECT_STORE_TIMEOUT_MS);
#[cfg(feature = "pg")]
static LOG_LEVEL: GucSetting<Option<CString>> = GucSetting::<Option<CString>>::new(Some(c"info"));
#[cfg(feature = "pg")]
static ENABLE_MERGE_SCAN: GucSetting<bool> = GucSetting::<bool>::new(true);
#[cfg(feature = "pg")]
static USE_COLD_STATISTICS: GucSetting<bool> = GucSetting::<bool>::new(true);
#[cfg(feature = "pg")]
static COLD_STATISTICS_AUTO_REFRESH: GucSetting<bool> = GucSetting::<bool>::new(true);
#[cfg(feature = "pg")]
static COLD_STATISTICS_SAMPLE_ROW_GROUPS: GucSetting<bool> = GucSetting::<bool>::new(true);
#[cfg(feature = "pg")]
static COLD_STATISTICS_REFRESH_THRESHOLD: GucSetting<i32> = GucSetting::<i32>::new(1000);
#[cfg(feature = "pg")]
static COLD_STATISTICS_REFRESH_SCALE_FACTOR: GucSetting<f64> = GucSetting::<f64>::new(0.1);
#[cfg(feature = "pg")]
static ALLOW_SAME_TXN_COLD_READS: GucSetting<bool> = GucSetting::<bool>::new(false);
#[cfg(feature = "pg")]
static GUARD_SCAN_WRITES: GucSetting<bool> = GucSetting::<bool>::new(true);
#[cfg(feature = "pg")]
static COLD_OBJECT_AUTO_PURGE: GucSetting<bool> = GucSetting::<bool>::new(true);
#[cfg(feature = "pg")]
static AUTO_COMPACTION: GucSetting<bool> = GucSetting::<bool>::new(false);
#[cfg(feature = "pg")]
static AUTO_REWRITE_COLD_SEGMENTS: GucSetting<bool> = GucSetting::<bool>::new(false);
#[cfg(feature = "pg")]
static DUMP_COLD_AS_METADATA: GucSetting<bool> = GucSetting::<bool>::new(false);
#[cfg(feature = "pg")]
static MAX_SCOPES_PER_FLUSH: GucSetting<i32> =
    GucSetting::<i32>::new(settings::DEFAULT_MAX_SCOPES_PER_FLUSH);
#[cfg(feature = "pg")]
static HYDRATE_ON_WRITE: GucSetting<bool> = GucSetting::<bool>::new(false);
#[cfg(feature = "pg")]
static HYDRATING: GucSetting<bool> = GucSetting::<bool>::new(false);
#[cfg(feature = "pg")]
static HYDRATE_TAKE_JOB_LOCK: GucSetting<bool> = GucSetting::<bool>::new(false);
#[cfg(feature = "pg")]
static HYDRATE_FENCE_MIRROR: GucSetting<bool> = GucSetting::<bool>::new(true);
#[cfg(feature = "pg")]
static CAPTURE_REPLICATED_CHANGES: GucSetting<bool> = GucSetting::<bool>::new(false);
#[cfg(feature = "pg")]
static SPOCK_RECONCILE_INTERVAL: GucSetting<i32> = GucSetting::<i32>::new(0);
#[cfg(feature = "pg")]
static SPOCK_RECONCILE_DATABASES: GucSetting<Option<CString>> = GucSetting::<Option<CString>>::new(None);
#[cfg(feature = "pg")]
static CATALOG_SYNC_INTERVAL: GucSetting<i32> = GucSetting::<i32>::new(0);
#[cfg(feature = "pg")]
static ALLOW_PUBLISHED_TABLES: GucSetting<bool> = GucSetting::<bool>::new(false);
#[cfg(feature = "pg")]
static FOLLOWER_ACK_MAX_AGE: GucSetting<i32> = GucSetting::<i32>::new(3600);
#[cfg(feature = "pg")]
static PUBLISHED_TOMBSTONE_LIMIT: GucSetting<i32> = GucSetting::<i32>::new(10_000);
#[cfg(feature = "pg")]
static AUTO_ELECT: GucSetting<bool> = GucSetting::<bool>::new(false);
#[cfg(feature = "pg")]
static LEADER_LEASE_TTL: GucSetting<i32> = GucSetting::<i32>::new(30);
#[cfg(feature = "pg")]
static ELECTION_PRIORITY: GucSetting<i32> = GucSetting::<i32>::new(100);
#[cfg(feature = "pg")]
static ELECTION_CLAIM_DELAY_MS: GucSetting<i32> = GucSetting::<i32>::new(0);
#[cfg(feature = "pg")]
static CATALOG_SYNC_DATABASES: GucSetting<Option<CString>> = GucSetting::<Option<CString>>::new(None);
#[cfg(feature = "pg")]
static MAX_HYDRATE_ROWS: GucSetting<i32> = GucSetting::<i32>::new(10_000);
#[cfg(feature = "pg")]
static MAX_PURGE_ROWS: GucSetting<i32> = GucSetting::<i32>::new(1_000_000);
#[cfg(feature = "pg")]
static INSERT_GUARD_FENCE: GucSetting<bool> = GucSetting::<bool>::new(true);
#[cfg(feature = "pg")]
static HYDRATE_SLOT_LOCK_POLL_MS: GucSetting<i32> = GucSetting::<i32>::new(0);
#[cfg(feature = "pg")]
static REJECT_SERIALIZABLE_COLD_READS: GucSetting<bool> = GucSetting::<bool>::new(true);
#[cfg(feature = "pg")]
static INTERNAL_SYSTEM_WRITE: GucSetting<bool> = GucSetting::<bool>::new(false);
#[cfg(feature = "pg")]
static INTERNAL_FLUSH_CLEANUP: GucSetting<bool> = GucSetting::<bool>::new(false);
#[cfg(feature = "pg")]
static INTERNAL_ASYNC_MIRROR_WORKER: GucSetting<bool> = GucSetting::<bool>::new(true);
#[cfg(feature = "pg")]
static MIN_MAX_ROWS_PER_FILE: GucSetting<i32> =
    GucSetting::<i32>::new(settings::default_min_max_rows_per_file());
#[cfg(feature = "pg")]
static FAILPOINT: GucSetting<Option<CString>> = GucSetting::<Option<CString>>::new(Some(c""));
#[cfg(feature = "pg")]
static PENDING_SEGMENT_TTL_SECONDS: GucSetting<i32> =
    GucSetting::<i32>::new(settings::DEFAULT_PENDING_SEGMENT_TTL_SECONDS);
#[cfg(feature = "pg")]
static FLUSH_CHECK_INTERVAL_SECONDS: GucSetting<i32> =
    GucSetting::<i32>::new(settings::DEFAULT_FLUSH_CHECK_INTERVAL_SECONDS);
#[cfg(feature = "pg")]
static MAX_PARALLEL_FLUSH_JOBS: GucSetting<i32> =
    GucSetting::<i32>::new(settings::DEFAULT_MAX_PARALLEL_FLUSH_JOBS);
#[cfg(feature = "pg")]
static FLUSH_JOB_MAX_RUNTIME_SECONDS: GucSetting<i32> =
    GucSetting::<i32>::new(settings::DEFAULT_FLUSH_JOB_MAX_RUNTIME_SECONDS);
#[cfg(feature = "pg")]
static JOB_RETENTION_DAYS: GucSetting<i32> =
    GucSetting::<i32>::new(settings::DEFAULT_JOB_RETENTION_DAYS);
#[cfg(feature = "pg")]
static COLD_OBJECT_RETENTION_SECONDS: GucSetting<i32> =
    GucSetting::<i32>::new(settings::DEFAULT_COLD_OBJECT_RETENTION_SECONDS);
#[cfg(feature = "pg")]
static CDC_RETENTION_SECONDS: GucSetting<i32> =
    GucSetting::<i32>::new(settings::DEFAULT_CDC_RETENTION_SECONDS);
#[cfg(feature = "pg")]
static FLUSH_EXECUTION: GucSetting<Option<CString>> =
    GucSetting::<Option<CString>>::new(Some(c"queue"));
#[cfg(feature = "pg")]
static ASYNC_APPLY_WATCHDOG_INTERVAL_MS: GucSetting<i32> =
    GucSetting::<i32>::new(settings::DEFAULT_ASYNC_APPLY_WATCHDOG_INTERVAL_MS);
#[cfg(feature = "pg")]
static ASYNC_APPLY_MAX_ROWS_PER_TICK: GucSetting<i32> =
    GucSetting::<i32>::new(settings::DEFAULT_ASYNC_APPLY_MAX_ROWS_PER_TICK);
#[cfg(feature = "pg")]
static ASYNC_APPLY_MAX_MS_PER_TICK: GucSetting<i32> =
    GucSetting::<i32>::new(settings::DEFAULT_ASYNC_APPLY_MAX_MS_PER_TICK);
#[cfg(feature = "pg")]
static FLUSH_PRELOCK_MAX_PASSES: GucSetting<i32> =
    GucSetting::<i32>::new(settings::DEFAULT_FLUSH_PRELOCK_MAX_PASSES);
#[cfg(feature = "pg")]
static FLUSH_PRELOCK_MAX_MS: GucSetting<i32> =
    GucSetting::<i32>::new(settings::DEFAULT_FLUSH_PRELOCK_MAX_MS);
#[cfg(feature = "pg")]
static ASYNC_MIRROR_MAX_RETAINED_BYTES: GucSetting<i32> =
    GucSetting::<i32>::new(settings::DEFAULT_ASYNC_MIRROR_MAX_RETAINED_BYTES);

/// Defines pg-koldstore configuration variables.
#[cfg(feature = "pg")]
pub fn define_gucs() {
    let flags = GucFlags::default();
    GucRegistry::define_string_guc(
        c"koldstore.user_id",
        c"Active user/tenant scope for user-scoped managed tables.",
        c"Fail-closed session scope for user-typed tables. Must be set before scoped DML, SELECT, and changes_since. Empty means unset.",
        &USER_ID,
        GucContext::Userset,
        flags,
    );
    GucRegistry::define_string_guc(
        c"koldstore.cold_reads",
        c"Controls KoldStore cold reads.",
        c"Controls whether KoldStore reads cold Parquet data. Supported values are auto, on, and off.",
        &COLD_READS,
        GucContext::Userset,
        flags,
    );
    GucRegistry::define_int_guc(
        c"koldstore.max_open_parquet_readers",
        c"Maximum open KoldStore Parquet readers.",
        c"Caps concurrent open Parquet readers per PostgreSQL backend (fail-fast when exceeded).",
        &MAX_OPEN_PARQUET_READERS,
        settings::MIN_CONCURRENCY_LIMIT,
        settings::MAX_CONCURRENCY_LIMIT,
        GucContext::Userset,
        flags,
    );
    GucRegistry::define_int_guc(
        c"koldstore.max_merge_seen_keys",
        c"Maximum exact PK identities retained by one KoldMergeScan.",
        c"Optional fail-closed per-scan cap on the winner seen-set. The set spills to temporary files past work_mem x hash_mem_multiplier, so memory stays bounded without it. 0 (the default) disables the cap.",
        &MAX_MERGE_SEEN_KEYS,
        settings::MIN_MAX_MERGE_SEEN_KEYS,
        settings::MAX_MAX_MERGE_SEEN_KEYS,
        GucContext::Userset,
        flags,
    );
    GucRegistry::define_int_guc(
        c"koldstore.max_merge_seen_key_spill",
        c"Maximum temporary-file space one KoldMergeScan's seen-key set may use.",
        c"The seen-key set spills to temporary files past work_mem x hash_mem_multiplier; a scan that would need more than this fails. temp_file_limit, when set, applies too. -1 removes this cap.",
        &MAX_MERGE_SEEN_KEY_SPILL,
        settings::MIN_MAX_MERGE_SEEN_KEY_SPILL_KB,
        settings::MAX_MAX_MERGE_SEEN_KEY_SPILL_KB,
        GucContext::Userset,
        flags | GucFlags::UNIT_KB,
    );
    GucRegistry::define_int_guc(
        c"koldstore.object_store_timeout_ms",
        c"Timeout for one ObjectStore or Parquet segment operation.",
        c"Fail-fast wall-clock budget for cold reads and flush object I/O. 0 disables the timeout (query cancel still aborts in-flight waits). Clamped to 0..=600000 milliseconds.",
        &OBJECT_STORE_TIMEOUT_MS,
        settings::MIN_OBJECT_STORE_TIMEOUT_MS,
        settings::MAX_OBJECT_STORE_TIMEOUT_MS,
        GucContext::Userset,
        flags,
    );
    GucRegistry::define_string_guc(
        c"koldstore.log_level",
        c"KoldStore log level.",
        c"Controls KoldStore logging verbosity. Intended values are error, warn, info, debug, and trace.",
        &LOG_LEVEL,
        GucContext::Userset,
        flags,
    );
    GucRegistry::define_bool_guc(
        c"koldstore.enable_merge_scan",
        c"Enables KoldStore merge scans.",
        c"Required for managed-table SELECT. When off, KoldMergeScan errors instead of allowing an incorrect heap-only read.",
        &ENABLE_MERGE_SCAN,
        GucContext::Userset,
        flags,
    );
    GucRegistry::define_bool_guc(
        c"koldstore.use_cold_statistics",
        c"Plans managed tables with the statistics from koldstore.analyze_table.",
        c"koldstore.analyze_table samples hot and cold rows and stores column statistics for the whole table. When on (default), the planner uses them in place of the table's own hot-only statistics and counts the cold rows in the table's size. Tables never analyzed that way are unaffected. Turn off to plan with the hot-only statistics again.",
        &USE_COLD_STATISTICS,
        GucContext::Userset,
        flags,
    );
    GucRegistry::define_bool_guc(
        c"koldstore.cold_statistics_auto_refresh",
        c"Refreshes the statistics koldstore.analyze_table() stored, from the maintenance worker.",
        c"On (default). Each database's maintenance worker re-runs koldstore.analyze_table() (with the sample size last used) for one analyzed table per pass whose rows changed by more than koldstore.cold_statistics_refresh_threshold plus koldstore.cold_statistics_refresh_scale_factor times its row count since it was last analyzed. Tables never analyzed are left alone.",
        &COLD_STATISTICS_AUTO_REFRESH,
        GucContext::Sighup,
        flags,
    );
    GucRegistry::define_bool_guc(
        c"koldstore.cold_statistics_sample_row_groups",
        c"Samples cold rows for koldstore.analyze_table() by reading a random share of their Parquet row groups.",
        c"On (default). A table with enough cold row groups is sampled by reading a random share of them, enough for about five times the cold rows the sample needs and about five sampled rows per group, instead of every cold row; hot rows are always read, since they decide which cold rows are live. Off reads every row, as before 2026-12-26. A cold row whose newer version or delete marker sits in a row group that was not read can then be counted, so a table with many superseded cold rows can get slightly skewed statistics.",
        &COLD_STATISTICS_SAMPLE_ROW_GROUPS,
        GucContext::Userset,
        flags,
    );
    GucRegistry::define_int_guc(
        c"koldstore.cold_statistics_refresh_threshold",
        c"Changed rows, besides the scale factor, before cold statistics are refreshed.",
        c"Like autovacuum_analyze_threshold. Changed rows are the rows inserted or updated since the last koldstore.analyze_table(), or the change in the table's row count when that is larger.",
        &COLD_STATISTICS_REFRESH_THRESHOLD,
        0,
        i32::MAX,
        GucContext::Sighup,
        flags,
    );
    GucRegistry::define_float_guc(
        c"koldstore.cold_statistics_refresh_scale_factor",
        c"Fraction of a table's rows that must change before its cold statistics are refreshed.",
        c"Like autovacuum_analyze_scale_factor; 0.1 (default) is 10% of the rows counted at the last koldstore.analyze_table().",
        &COLD_STATISTICS_REFRESH_SCALE_FACTOR,
        0.0,
        100.0,
        GucContext::Sighup,
        flags,
    );
    GucRegistry::define_bool_guc(
        c"koldstore.allow_same_txn_cold_reads",
        c"Allows reading cold data of a managed table already modified in this transaction.",
        c"Only matters in a database without koldstore.pending_cold_masks (created by sync_sql_objects()); with it, such reads and hydrate-on-write statements are exact and allowed. Without it, a managed-table read that must consult cold storage fails once the same transaction has modified that table: logical decoding cannot see uncommitted work, so a cold row for a key changed in this transaction could be returned stale (upstream #121), and a later hydrate-on-write UPDATE/DELETE that matches cold rows is refused. Turn on to accept the risk; those statements then skip their cold rows silently. With hydrate_on_write off it also lets a later plain UPDATE/DELETE skip the cold rows it matches instead of being refused.",
        &ALLOW_SAME_TXN_COLD_READS,
        GucContext::Userset,
        flags,
    );
    GucRegistry::define_bool_guc(
        c"koldstore.allow_published_tables",
        c"Allows tables that move rows to cold storage to be in logical publications.",
        c"Off by default: subscribers receive flush as DELETE and rehydration as duplicate INSERT, and miss purges of cold rows. Turn on only when they read the same cold storage. Flush runs in background workers, so set it in the server or database configuration. Superuser-only.",
        &ALLOW_PUBLISHED_TABLES,
        GucContext::Suset,
        flags,
    );
    GucRegistry::define_bool_guc(
        c"koldstore.guard_scan_writes",
        c"Rejects UPDATE/DELETE whose WHERE clause also matches cold-only rows.",
        c"A plain UPDATE/DELETE only sees the hot heap. When on (default), after such a statement on a managed table with cold data KoldStore counts how many cold rows its WHERE clause matches and rejects the statement if any were left untouched (upstream #122). This reads cold storage for every non-primary-key UPDATE/DELETE on such a table; turn off to skip the check and accept silently partial writes.",
        &GUARD_SCAN_WRITES,
        GucContext::Userset,
        flags,
    );
    GucRegistry::define_bool_guc(
        c"koldstore.hydrate_on_write",
        c"EXPERIMENTAL: lets UPDATE/DELETE/MERGE change cold-only rows by hydrating them first.",
        c"Before a managed table scans, the cold-only rows a statement's own target condition matches are inserted into the heap (up to koldstore.max_hydrate_rows) so the native statement can act on them: a single-table UPDATE/DELETE (top-level or inside a data-modifying CTE), or any row-changing MERGE (always joined, via the planner hook's probe). READ COMMITTED and REPEATABLE READ always qualify; SERIALIZABLE only when koldstore.reject_serializable_cold_reads is off. A join/sub-query inside a CTE, or a MERGE inside a CTE, keeps being rejected by the write guards (upstream #122).",
        &HYDRATE_ON_WRITE,
        GucContext::Userset,
        flags,
    );
    GucRegistry::define_bool_guc(
        c"koldstore.hydrate_fence_mirror",
        c"Applies committed WAL to the async mirror before hydrate-on-write looks for cold rows.",
        c"A delete that committed moments ago is not masked from cold reads until the asynchronous mirror applies its tombstone; without this fence a hydrating statement in that window sees the stale cold copy, re-hydrates it and acts on a row that is already gone (an UPDATE succeeds after the DELETE, or a deleted row reappears). The fence costs a mirror apply pass per hydrating statement. Turn off only if you accept that window.",
        &HYDRATE_FENCE_MIRROR,
        GucContext::Userset,
        flags,
    );
    GucRegistry::define_bool_guc(
        c"koldstore.hydrate_take_job_lock",
        c"Makes hydrate-on-write hold the table's flush/maintenance job lock for the statement.",
        c"Off by default: a hydrated row is uncommitted, so a concurrent flush cannot see or prune it, and holding the lock serializes every hydrating statement behind any running flush (measured: ~10 tps against ~16000 tps with a continuously running flusher). Turn on to be conservative; waits are bounded (5 s) and fail with an ordinary error.",
        &HYDRATE_TAKE_JOB_LOCK,
        GucContext::Userset,
        flags,
    );
    GucRegistry::define_bool_guc(
        c"koldstore.hydrating",
        c"On while KoldStore inserts a cold row back into the heap (hydration).",
        c"Set by KoldStore around the hydration INSERT (hydrate_pk, update_row, delete_row, hydrate-on-write) together with session_replication_role = replica, so ordinary user triggers do not fire for it. A trigger marked ENABLE ALWAYS/REPLICA can test current_setting('koldstore.hydrating', true) = 'on' to tell hydration from a real insert. Not meant to be set by applications.",
        &HYDRATING,
        GucContext::Userset,
        flags,
    );
    GucRegistry::define_bool_guc(
        c"koldstore.capture_replicated_changes",
        c"Mirrors changes applied by logical replication (Spock, native subscriptions).",
        c"By default the async mirror ignores every change that carries a replication origin, which includes everything a Spock apply worker or a subscription writes. Turn on for a node that receives replicated writes: flush prunes are then stamped with a named origin (koldstore_flush_<dboid>) and skipped by name instead. Changing it needs a restart, and the async mirror must be fully caught up (koldstore.wait_for_async_mirror()) first, otherwise prune deletes still in the slot are mirrored as tombstones.",
        &CAPTURE_REPLICATED_CHANGES,
        GucContext::Postmaster,
        flags,
    );
    GucRegistry::define_int_guc(
        c"koldstore.spock_reconcile_interval_seconds",
        c"Seconds between background runs of koldstore.reconcile_spock_conflicts(); 0 disables.",
        c"When positive, a background worker per database named in koldstore.spock_reconcile_databases calls koldstore.reconcile_spock_conflicts() on this interval. Needs koldstore.capture_replicated_changes = on. Changing it requires a restart.",
        &SPOCK_RECONCILE_INTERVAL,
        0,
        86_400,
        GucContext::Postmaster,
        flags,
    );
    GucRegistry::define_string_guc(
        c"koldstore.spock_reconcile_databases",
        c"Comma-separated databases that get a Spock-conflict reconciler worker.",
        c"One background worker is started per listed database (typically the Spock database). Changing it requires a restart.",
        &SPOCK_RECONCILE_DATABASES,
        GucContext::Postmaster,
        flags,
    );
    GucRegistry::define_int_guc(
        c"koldstore.catalog_sync_interval_seconds",
        c"Seconds between background publishes of leader catalogs and syncs of follower tables; 0 disables.",
        c"When positive, a background worker per database named in koldstore.catalog_sync_databases publishes the catalog of every table marked with koldstore.set_table_leader() when its manifest generation changed, and syncs every table marked with koldstore.set_table_follower() from its leader's published catalog, on this interval. Changing it requires a restart.",
        &CATALOG_SYNC_INTERVAL,
        0,
        86_400,
        GucContext::Postmaster,
        flags,
    );
    GucRegistry::define_int_guc(
        c"koldstore.follower_ack_max_age_seconds",
        c"Seconds a follower's acknowledgement keeps holding back the leader's reaping; 0 disables the check.",
        c"Each follower records the leader manifest generation it holds in the shared storage after every sync. Reaping compacted segments is deferred while a follower whose acknowledgement is younger than this still holds an older generation, so the follower never loses a segment it still reads. A follower silent for longer is treated as gone and its reads fail closed until it syncs. Superuser-only.",
        &FOLLOWER_ACK_MAX_AGE,
        0,
        31_536_000,
        GucContext::Suset,
        flags,
    );
    GucRegistry::define_bool_guc(
        c"koldstore.auto_elect",
        c"Lets the catalog sync worker elect a new tiering leader and demote a deposed one.",
        c"When on, the worker of a follower table claims the leader lease once the shared lease has expired (provided this node holds the leader's latest published generation) and switches the table to leader; the worker of a leader table that loses its lease switches back to follower. Needs koldstore.catalog_sync_interval_seconds, and a leader that already acquired a lease. Superuser-only.",
        &AUTO_ELECT,
        GucContext::Suset,
        flags,
    );
    GucRegistry::define_int_guc(
        c"koldstore.leader_lease_ttl_seconds",
        c"Lease time-to-live used when the catalog sync worker elects this node leader.",
        c"Keep it several times koldstore.catalog_sync_interval_seconds (the worker renews on that interval) and well above the clock skew between nodes. A dead leader is replaced after about this long. Superuser-only.",
        &LEADER_LEASE_TTL,
        3,
        86_400,
        GucContext::Suset,
        flags,
    );
    GucRegistry::define_int_guc(
        c"koldstore.election_priority",
        c"How strongly this node is preferred as the next tiering leader.",
        c"When the leader's lease runs out, the live follower with the highest priority that holds the latest published generation claims it first; ties go to the node with more generation, then the lower cluster identifier. The others wait one stagger (a fifth of the lease ttl, at least 2 s) per rank in case the preferred node is down. 0 means this node never elects itself. Superuser-only.",
        &ELECTION_PRIORITY,
        0,
        1000,
        GucContext::Suset,
        flags,
    );
    GucRegistry::define_int_guc(
        c"koldstore.election_claim_delay_ms",
        c"Test hook: pause between an election's catch-up check and its lease claim.",
        c"Widens the window in which a deposed leader's late catalog write can land before the claim, so tests can hit it on purpose. Leave at 0. Superuser-only.",
        &ELECTION_CLAIM_DELAY_MS,
        0,
        60_000,
        GucContext::Suset,
        flags,
    );
    GucRegistry::define_int_guc(
        c"koldstore.published_tombstone_limit",
        c"Most unflushed delete markers a tiering leader publishes to its followers.",
        c"The leader's published catalog carries its delete markers that have not reached a segment yet, so followers stop returning those keys at once. This many ride inline in the catalog and any beyond it go to checksummed sidecar objects of this size, up to 100 times this many in all; past that the oldest are published and a warning is logged, and the remainder is masked on followers only after the leader flushes (or the Spock reconciler replays the delete). Larger values make every republish bigger. 0 publishes none. Superuser-only.",
        &PUBLISHED_TOMBSTONE_LIMIT,
        0,
        1_000_000,
        GucContext::Suset,
        flags,
    );
    GucRegistry::define_string_guc(
        c"koldstore.catalog_sync_databases",
        c"Comma-separated databases that get a catalog sync worker.",
        c"One background worker is started per listed database. Changing it requires a restart.",
        &CATALOG_SYNC_DATABASES,
        GucContext::Postmaster,
        flags,
    );
    GucRegistry::define_int_guc(
        c"koldstore.hydrate_slot_lock_poll_ms",
        c"Polls (instead of queueing) for the async-mirror slot lock during a hydrate-on-write fence, for at most this many milliseconds.",
        c"0 (default) queues on the lock, so the deadlock detector resolves lock cycles. A positive value polls, which keeps the WAL applier and flush from being starved by many concurrent hydrating transactions (about 1.5-3x the throughput at 8 clients) but fails the statement with a retryable serialization_failure when the lock is still busy at the deadline.",
        &HYDRATE_SLOT_LOCK_POLL_MS,
        0,
        60_000,
        GucContext::Userset,
        flags,
    );
    GucRegistry::define_bool_guc(
        c"koldstore.insert_guard_fence",
        c"Apply committed WAL to the mirror before refusing an INSERT whose key looks present in cold storage.",
        c"A delete committed moments ago is not masked from cold reads until the background applier has applied it, so re-inserting the key straight after deleting it would be refused. When the INSERT guard finds the key in cold storage it applies committed WAL to the mirror (the same fence hydrate-on-write uses) and looks again before refusing. Skipped when the transaction already wrote the table (its own delete is not committed) and when koldstore.hydrate_fence_mirror is off.",
        &INSERT_GUARD_FENCE,
        GucContext::Userset,
        flags,
    );
    GucRegistry::define_int_guc(
        c"koldstore.max_hydrate_rows",
        c"Most cold rows one statement may hydrate.",
        c"Statements matching more cold-only rows are rejected instead of hydrating.",
        &MAX_HYDRATE_ROWS,
        1,
        10_000_000,
        GucContext::Userset,
        flags,
    );
    GucRegistry::define_int_guc(
        c"koldstore.max_purge_rows",
        c"Most cold-only rows one koldstore.purge_where call may tombstone.",
        c"A purge matching more cold-only rows is rejected; narrow the predicate or purge in batches.",
        &MAX_PURGE_ROWS,
        1,
        100_000_000,
        GucContext::Userset,
        flags,
    );
    GucRegistry::define_bool_guc(
        c"koldstore.reject_serializable_cold_reads",
        c"Rejects cold reads under SERIALIZABLE isolation.",
        c"Cold rows live in Parquet segments and take no SSI predicate locks, so a SERIALIZABLE transaction that reads them does not get PostgreSQL's serializability guarantee for those rows. Default on (2026-09-27, matching upstream #121's same-transaction guard): fail such reads rather than silently running them with a weaker guarantee. Turn off to accept the weaker guarantee instead.",
        &REJECT_SERIALIZABLE_COLD_READS,
        GucContext::Userset,
        flags,
    );
    GucRegistry::define_bool_guc(
        c"koldstore.internal_system_write",
        c"Allows internal KoldStore system writes.",
        c"Internal guard used by extension-owned maintenance paths.",
        &INTERNAL_SYSTEM_WRITE,
        GucContext::Suset,
        flags,
    );
    GucRegistry::define_bool_guc(
        c"koldstore.internal_flush_cleanup",
        c"Allows internal KoldStore flush cleanup.",
        c"Internal guard used while pruning flushed hot and mirror rows.",
        &INTERNAL_FLUSH_CLEANUP,
        GucContext::Suset,
        flags,
    );
    GucRegistry::define_bool_guc(
        c"koldstore.internal_async_mirror_worker",
        c"Enables automatic async mirror worker registration.",
        c"Internal benchmark control. Keep enabled in production so async mirrors apply committed WAL automatically.",
        &INTERNAL_ASYNC_MIRROR_WORKER,
        GucContext::Suset,
        flags,
    );
    GucRegistry::define_int_guc(
        c"koldstore.min_max_rows_per_file",
        c"Minimum allowed max_rows_per_file for managed tables.",
        c"Rejects manage_table (and ALTER) settings below this floor. Already-persisted catalog policies are trusted at flush time so queue executors need not inherit the managing session's SET. Lower temporarily for tests with SET / ALTER DATABASE koldstore.min_max_rows_per_file = <value>.",
        &MIN_MAX_ROWS_PER_FILE,
        settings::MIN_MIN_MAX_ROWS_PER_FILE,
        settings::MAX_MIN_MAX_ROWS_PER_FILE,
        GucContext::Userset,
        flags,
    );
    // Test-only: empty default keeps production paths inert unless explicitly armed.
    // wait/panic/sleep require the test-failpoints build so production cannot park.
    GucRegistry::define_string_guc(
        c"koldstore.failpoint",
        c"Test-only KoldStore flush failpoint.",
        c"Arms a named flush failpoint (error:<name>, wait:<name>, panic:<name>, or sleep:<name>). Empty disables. wait/panic/sleep require a test-failpoints build. For crash-recovery and isolation suites only.",
        &FAILPOINT,
        GucContext::Userset,
        flags,
    );
    GucRegistry::define_int_guc(
        c"koldstore.pending_segment_ttl_seconds",
        c"TTL for pending cold segments before recovery expiry.",
        c"recover_segments quarantines object-store blobs and deletes catalog rows for pending segments older than this many seconds.",
        &PENDING_SEGMENT_TTL_SECONDS,
        settings::MIN_PENDING_SEGMENT_TTL_SECONDS,
        settings::MAX_PENDING_SEGMENT_TTL_SECONDS,
        GucContext::Userset,
        flags,
    );
    GucRegistry::define_int_guc(
        c"koldstore.flush_check_interval_seconds",
        c"Interval between built-in auto-flush eligibility checks.",
        c"Database worker wakes on this cadence to evaluate auto_flush managed tables, enqueue flush jobs when needed, and spawn flush executors. SET / ALTER SYSTEM + reload; workers pick up changes on SIGHUP.",
        &FLUSH_CHECK_INTERVAL_SECONDS,
        settings::MIN_FLUSH_CHECK_INTERVAL_SECONDS,
        settings::MAX_FLUSH_CHECK_INTERVAL_SECONDS,
        GucContext::Userset,
        flags,
    );
    GucRegistry::define_int_guc(
        c"koldstore.max_parallel_flush_jobs",
        c"Maximum concurrent one-shot flush executor workers per database.",
        c"Caps how many koldstore flush executor background workers may run at once. Default stays at 2 until broader failure-sweep coverage lands. Clamped to 1..=16.",
        &MAX_PARALLEL_FLUSH_JOBS,
        settings::MIN_MAX_PARALLEL_FLUSH_JOBS,
        settings::MAX_MAX_PARALLEL_FLUSH_JOBS,
        GucContext::Userset,
        flags,
    );
    GucRegistry::define_int_guc(
        c"koldstore.flush_job_max_runtime_seconds",
        c"Wall-clock budget for one flush job attempt.",
        c"Flush aborts with an error when a single attempt exceeds this many seconds (checked between passes and between streamed batches within a pass). 0 disables. Default 1800 (30 minutes). Clamped to 0..=86400.",
        &FLUSH_JOB_MAX_RUNTIME_SECONDS,
        settings::MIN_FLUSH_JOB_MAX_RUNTIME_SECONDS,
        settings::MAX_FLUSH_JOB_MAX_RUNTIME_SECONDS,
        GucContext::Userset,
        flags,
    );
    GucRegistry::define_int_guc(
        c"koldstore.job_retention_days",
        c"Days to retain terminal KoldStore jobs before purge.",
        c"Coordinator ticks delete completed/cancelled/error jobs whose finished_at is older than this many days. 0 disables purge. Jobs still referenced by pending cold segments are never deleted. Clamped to 0..=3650.",
        &JOB_RETENTION_DAYS,
        settings::MIN_JOB_RETENTION_DAYS,
        settings::MAX_JOB_RETENTION_DAYS,
        GucContext::Userset,
        flags,
    );
    GucRegistry::define_int_guc(
        c"koldstore.cold_object_retention_seconds",
        c"Seconds to keep the cold objects of a dropped or unmanaged table before purge.",
        c"0 (default) deletes them when the DROP / unmanage_table(drop_cold) commits. A positive value records them in koldstore.deferred_cold_deletes instead and leaves them in place until koldstore.purge_deferred_cold_objects() runs after the window, so a backup taken before the DROP stays restorable. Superuser-only so a table owner cannot switch the guard off. Clamped to 0..=315360000.",
        &COLD_OBJECT_RETENTION_SECONDS,
        settings::MIN_COLD_OBJECT_RETENTION_SECONDS,
        settings::MAX_COLD_OBJECT_RETENTION_SECONDS,
        GucContext::Suset,
        flags,
    );
    GucRegistry::define_int_guc(
        c"koldstore.cdc_retention_seconds",
        c"Seconds of superseded cold row versions and delete markers compaction keeps for changes_since.",
        c"0 (default): compaction collapses every key to its newest version and changes_since refuses cursors older than what it dropped. A positive value makes compaction move the versions newer than this window into history segments (invisible to queries, read only by changes_since) and purge history segments once they fall out of the window, so a cursor within the window keeps working across compaction. Superuser-only. Clamped to 0..=315360000.",
        &CDC_RETENTION_SECONDS,
        settings::MIN_CDC_RETENTION_SECONDS,
        settings::MAX_CDC_RETENTION_SECONDS,
        GucContext::Suset,
        flags,
    );
    GucRegistry::define_int_guc(
        c"koldstore.max_scopes_per_flush",
        c"Most distinct scopes one flush pass writes per-scope segments for.",
        c"A user-scoped table flushes one segment group per scope. When a single pass touches more distinct scopes than this, it is written as ordinary table-wide segments instead, so a flush across very many scopes does not scatter into very many tiny objects. 0 disables the limit. Superuser-only.",
        &MAX_SCOPES_PER_FLUSH,
        0,
        1_000_000,
        GucContext::Suset,
        flags,
    );
    GucRegistry::define_bool_guc(
        c"koldstore.auto_compaction",
        c"Compacts cold segments of managed tables from the maintenance worker.",
        c"Off (default). When on, each database's maintenance worker periodically runs a bounded koldstore.compact_table() pass over tables whose cold segments overlap or are small, skipping tables with a flush running. Replaced objects are deleted after the compaction grace (never shorter than koldstore.cold_object_retention_seconds), so enable it only once backups are arranged accordingly. Superuser-only.",
        &AUTO_COMPACTION,
        GucContext::Suset,
        flags,
    );
    GucRegistry::define_bool_guc(
        c"koldstore.auto_rewrite_cold_segments",
        c"Rewrites cold segments written without the current footer statistics from the maintenance worker.",
        c"Off (default). When on, each database's maintenance worker runs a bounded koldstore.rewrite_cold_segments() pass per tick, with the limits of koldstore.auto_compaction (no streamed units; overlap components only for tables ordered by a single-column key). A table found with nothing to rewrite is checked again only after its manifest generation changes. Replaced objects are deleted after the compaction grace, so enable it only once backups are arranged accordingly. Superuser-only.",
        &AUTO_REWRITE_COLD_SEGMENTS,
        GucContext::Suset,
        flags,
    );
    GucRegistry::define_bool_guc(
        c"koldstore.dump_cold_as_metadata",
        c"Makes COPY TO and pg_dump carry only the hot rows of managed tables.",
        c"Off (default): COPY table TO and pg_dump export the merged hot+cold rows. On: they export the heap only; the cold rows stay in object storage and travel as metadata via koldstore.export_table_metadata() / koldstore.import_table_metadata().",
        &DUMP_COLD_AS_METADATA,
        GucContext::Userset,
        flags,
    );
    GucRegistry::define_bool_guc(
        c"koldstore.cold_object_auto_purge",
        c"Deletes retained cold objects automatically once their retention window has passed.",
        c"Only has an effect while koldstore.cold_object_retention_seconds > 0. On (default), each database's maintenance worker removes the cold objects of dropped tables whose window has passed, in bounded batches, so koldstore.deferred_cold_deletes does not grow without limit. Turn off to purge only by calling koldstore.purge_deferred_cold_objects() yourself. Superuser-only.",
        &COLD_OBJECT_AUTO_PURGE,
        GucContext::Suset,
        flags,
    );
    GucRegistry::define_string_guc(
        c"koldstore.flush_execution",
        c"How flush_table runs after enqueueing a durable job.",
        c"queue (default): enqueue UUID and spawn a one-shot flush executor. inline: enqueue then run flush in the calling backend (required for pg_test SPI transactions).",
        &FLUSH_EXECUTION,
        GucContext::Userset,
        flags,
    );
    GucRegistry::define_int_guc(
        c"koldstore.async_apply_watchdog_interval_ms",
        c"Idle wake interval for the persistent WAL applier; also its missed-wake safety net.",
        c"Managed commits normally wake the database worker immediately; this interval only matters while it is otherwise idle. Two roles: (1) recovers a missed in-memory notification (COMMIT PREPARED, a lost wake), and (2) bounds how far this database's slot can fall behind unrelated WAL from other databases on the same PostgreSQL instance (logical decoding reads and filters the whole shared WAL stream, so an idle koldstore database still pays to skip past it eventually) by running a normal drain pass on every idle wake too, not just when this database has its own work due -- a no-op pass is cheap, so this only ever pays for a real backlog, in bounded per-wake increments instead of one unbounded catch-up on this database's own next commit. Lower for a tighter backlog bound on a busy shared instance; raise to reduce idle wakeups. SET / ALTER SYSTEM + reload; the worker picks up changes on SIGHUP. Clamped to 1000..=300000 milliseconds.",
        &ASYNC_APPLY_WATCHDOG_INTERVAL_MS,
        settings::MIN_ASYNC_APPLY_WATCHDOG_INTERVAL_MS,
        settings::MAX_ASYNC_APPLY_WATCHDOG_INTERVAL_MS,
        GucContext::Userset,
        flags,
    );
    GucRegistry::define_int_guc(
        c"koldstore.async_apply_max_rows_per_tick",
        c"Maximum source row changes applied in one async mirror tick.",
        c"Bounds work per apply transaction. 0 drains all peekable WAL in the tick (legacy). Explicit fences (wait_for_async_mirror / flush) may loop with a higher effective budget.",
        &ASYNC_APPLY_MAX_ROWS_PER_TICK,
        settings::MIN_ASYNC_APPLY_MAX_ROWS_PER_TICK,
        settings::MAX_ASYNC_APPLY_MAX_ROWS_PER_TICK,
        GucContext::Userset,
        flags,
    );
    GucRegistry::define_int_guc(
        c"koldstore.async_apply_max_ms_per_tick",
        c"Maximum wall-clock milliseconds for one async mirror tick.",
        c"Bounds apply transaction duration. 0 disables the time budget. Commit applied_lsn and continue on the next wake when the budget is exhausted.",
        &ASYNC_APPLY_MAX_MS_PER_TICK,
        settings::MIN_ASYNC_APPLY_MAX_MS_PER_TICK,
        settings::MAX_ASYNC_APPLY_MAX_MS_PER_TICK,
        GucContext::Userset,
        flags,
    );
    GucRegistry::define_int_guc(
        c"koldstore.flush_prelock_max_passes",
        c"Maximum phase-5.5 pre-lock async apply passes during flush.",
        c"Finite catch-up after Parquet upload and before the flush takes its EXCLUSIVE table lock. Fail closed when the budget is exhausted rather than holding writers indefinitely.",
        &FLUSH_PRELOCK_MAX_PASSES,
        settings::MIN_FLUSH_PRELOCK_MAX_PASSES,
        settings::MAX_FLUSH_PRELOCK_MAX_PASSES,
        GucContext::Userset,
        flags,
    );
    GucRegistry::define_int_guc(
        c"koldstore.flush_prelock_max_ms",
        c"Maximum wall-clock milliseconds for flush phase-5.5 pre-lock catch-up.",
        c"Combined budget across pre-lock passes. Exceeding this fails the flush before taking the source relation lock.",
        &FLUSH_PRELOCK_MAX_MS,
        settings::MIN_FLUSH_PRELOCK_MAX_MS,
        settings::MAX_FLUSH_PRELOCK_MAX_MS,
        GucContext::Userset,
        flags,
    );
    GucRegistry::define_int_guc(
        c"koldstore.async_mirror_max_retained_bytes",
        c"Unhealthy threshold for async mirror retained WAL bytes (default 1 GiB).",
        c"When > 0 and pg_wal_lsn_diff(current, confirmed_flush_lsn) exceeds this, async_mirror_status reports unhealthy. Apply always remains enabled so it can drain the slot. Default 1073741824 (1 GiB). 0 disables this health threshold. Never silently drops WAL.",
        &ASYNC_MIRROR_MAX_RETAINED_BYTES,
        settings::MIN_ASYNC_MIRROR_MAX_RETAINED_BYTES,
        settings::MAX_ASYNC_MIRROR_MAX_RETAINED_BYTES,
        GucContext::Userset,
        flags,
    );
}

/// No-op placeholder for non-PostgreSQL tests.
#[cfg(not(feature = "pg"))]
pub fn define_gucs() {}

/// Static description of a pg-koldstore GUC.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GucDefinition {
    /// GUC name.
    pub name: &'static str,
    /// Whether normal application roles are forbidden from setting it.
    pub internal: bool,
    /// Default value.
    pub default_value: &'static str,
}

/// Returns all GUC definitions.
#[must_use]
pub const fn definitions() -> &'static [GucDefinition] {
    &[
        GucDefinition {
            name: USER_ID_GUC,
            internal: false,
            default_value: "",
        },
        GucDefinition {
            name: ENABLE_MERGE_SCAN_GUC,
            internal: false,
            default_value: "on",
        },
        GucDefinition {
            name: ALLOW_SAME_TXN_COLD_READS_GUC,
            internal: false,
            default_value: "off",
        },
        GucDefinition {
            name: GUARD_SCAN_WRITES_GUC,
            internal: false,
            default_value: "on",
        },
        GucDefinition {
            name: HYDRATE_ON_WRITE_GUC,
            internal: false,
            default_value: "off",
        },
        GucDefinition {
            name: HYDRATE_FENCE_MIRROR_GUC,
            internal: false,
            default_value: "on",
        },
        GucDefinition {
            name: HYDRATE_TAKE_JOB_LOCK_GUC,
            internal: false,
            default_value: "off",
        },
        GucDefinition {
            name: HYDRATING_GUC,
            internal: false,
            default_value: "off",
        },
        GucDefinition {
            name: ALLOW_PUBLISHED_TABLES_GUC,
            internal: false,
            default_value: "off",
        },
        GucDefinition {
            name: CAPTURE_REPLICATED_CHANGES_GUC,
            internal: false,
            default_value: "off",
        },
        GucDefinition {
            name: SPOCK_RECONCILE_INTERVAL_GUC,
            internal: false,
            default_value: "0",
        },
        GucDefinition {
            name: SPOCK_RECONCILE_DATABASES_GUC,
            internal: false,
            default_value: "",
        },
        GucDefinition {
            name: CATALOG_SYNC_INTERVAL_GUC,
            internal: false,
            default_value: "0",
        },
        GucDefinition {
            name: FOLLOWER_ACK_MAX_AGE_GUC,
            internal: false,
            default_value: "3600",
        },
        GucDefinition {
            name: AUTO_ELECT_GUC,
            internal: false,
            default_value: "off",
        },
        GucDefinition {
            name: LEADER_LEASE_TTL_GUC,
            internal: false,
            default_value: "30",
        },
        GucDefinition {
            name: ELECTION_PRIORITY_GUC,
            internal: false,
            default_value: "100",
        },
        GucDefinition {
            name: ELECTION_CLAIM_DELAY_MS_GUC,
            internal: false,
            default_value: "0",
        },
        GucDefinition {
            name: PUBLISHED_TOMBSTONE_LIMIT_GUC,
            internal: false,
            default_value: "10000",
        },
        GucDefinition {
            name: CATALOG_SYNC_DATABASES_GUC,
            internal: false,
            default_value: "",
        },
        GucDefinition {
            name: HYDRATE_SLOT_LOCK_POLL_MS_GUC,
            internal: false,
            default_value: "0",
        },
        GucDefinition {
            name: MAX_HYDRATE_ROWS_GUC,
            internal: false,
            default_value: "10000",
        },
        GucDefinition {
            name: MAX_PURGE_ROWS_GUC,
            internal: false,
            default_value: "1000000",
        },
        GucDefinition {
            name: INSERT_GUARD_FENCE_GUC,
            internal: false,
            default_value: "on",
        },
        GucDefinition {
            name: REJECT_SERIALIZABLE_COLD_READS_GUC,
            internal: false,
            default_value: "on",
        },
        GucDefinition {
            name: settings::COLD_READS_GUC,
            internal: false,
            default_value: settings::DEFAULT_COLD_READS,
        },
        GucDefinition {
            name: settings::MAX_OPEN_PARQUET_READERS_GUC,
            internal: false,
            default_value: "32",
        },
        GucDefinition {
            name: settings::MAX_MERGE_SEEN_KEYS_GUC,
            internal: false,
            default_value: "0",
        },
        GucDefinition {
            name: settings::MAX_MERGE_SEEN_KEY_SPILL_GUC,
            internal: false,
            default_value: "10GB",
        },
        GucDefinition {
            name: settings::OBJECT_STORE_TIMEOUT_MS_GUC,
            internal: false,
            default_value: "30000",
        },
        GucDefinition {
            name: settings::LOG_LEVEL_GUC,
            internal: false,
            default_value: settings::DEFAULT_LOG_LEVEL,
        },
        GucDefinition {
            name: settings::MIN_MAX_ROWS_PER_FILE_GUC,
            internal: false,
            default_value: "1000",
        },
        GucDefinition {
            name: INTERNAL_SYSTEM_WRITE_GUC,
            internal: true,
            default_value: "off",
        },
        GucDefinition {
            name: INTERNAL_FLUSH_CLEANUP_GUC,
            internal: true,
            default_value: "off",
        },
        GucDefinition {
            name: INTERNAL_ASYNC_MIRROR_WORKER_GUC,
            internal: true,
            default_value: "on",
        },
        GucDefinition {
            name: settings::FAILPOINT_GUC,
            internal: false,
            default_value: settings::DEFAULT_FAILPOINT,
        },
        GucDefinition {
            name: settings::PENDING_SEGMENT_TTL_SECONDS_GUC,
            internal: false,
            default_value: "3600",
        },
        GucDefinition {
            name: settings::FLUSH_CHECK_INTERVAL_SECONDS_GUC,
            internal: false,
            default_value: "30",
        },
        GucDefinition {
            name: settings::MAX_PARALLEL_FLUSH_JOBS_GUC,
            internal: false,
            default_value: "2",
        },
        GucDefinition {
            name: settings::FLUSH_JOB_MAX_RUNTIME_SECONDS_GUC,
            internal: false,
            default_value: "1800",
        },
        GucDefinition {
            name: settings::JOB_RETENTION_DAYS_GUC,
            internal: false,
            default_value: "30",
        },
        GucDefinition {
            name: settings::COLD_OBJECT_RETENTION_SECONDS_GUC,
            internal: false,
            default_value: "0",
        },
        GucDefinition {
            name: settings::CDC_RETENTION_SECONDS_GUC,
            internal: false,
            default_value: "0",
        },
        GucDefinition {
            name: settings::MAX_SCOPES_PER_FLUSH_GUC,
            internal: false,
            default_value: "256",
        },
        GucDefinition {
            name: settings::AUTO_COMPACTION_GUC,
            internal: false,
            default_value: "off",
        },
        GucDefinition {
            name: settings::AUTO_REWRITE_COLD_SEGMENTS_GUC,
            internal: false,
            default_value: "off",
        },
        GucDefinition {
            name: settings::DUMP_COLD_AS_METADATA_GUC,
            internal: false,
            default_value: "off",
        },
        GucDefinition {
            name: settings::COLD_OBJECT_AUTO_PURGE_GUC,
            internal: false,
            default_value: "on",
        },
        GucDefinition {
            name: settings::FLUSH_EXECUTION_GUC,
            internal: false,
            default_value: settings::DEFAULT_FLUSH_EXECUTION,
        },
        GucDefinition {
            name: settings::ASYNC_APPLY_WATCHDOG_INTERVAL_MS_GUC,
            internal: false,
            default_value: "30000",
        },
        GucDefinition {
            name: settings::ASYNC_APPLY_MAX_ROWS_PER_TICK_GUC,
            internal: false,
            default_value: "0",
        },
        GucDefinition {
            name: settings::ASYNC_APPLY_MAX_MS_PER_TICK_GUC,
            internal: false,
            default_value: "0",
        },
        GucDefinition {
            name: settings::FLUSH_PRELOCK_MAX_PASSES_GUC,
            internal: false,
            default_value: "3",
        },
        GucDefinition {
            name: settings::FLUSH_PRELOCK_MAX_MS_GUC,
            internal: false,
            default_value: "5000",
        },
        GucDefinition {
            name: settings::ASYNC_MIRROR_MAX_RETAINED_BYTES_GUC,
            internal: false,
            default_value: "1073741824",
        },
    ]
}

/// Names of GUCs owned by pg-koldstore.
pub const USER_ID_GUC: &str = "koldstore.user_id";
pub const ENABLE_MERGE_SCAN_GUC: &str = "koldstore.enable_merge_scan";
pub const ALLOW_SAME_TXN_COLD_READS_GUC: &str = "koldstore.allow_same_txn_cold_reads";
pub const GUARD_SCAN_WRITES_GUC: &str = "koldstore.guard_scan_writes";
pub const HYDRATE_ON_WRITE_GUC: &str = "koldstore.hydrate_on_write";
pub const MAX_HYDRATE_ROWS_GUC: &str = "koldstore.max_hydrate_rows";
pub const MAX_PURGE_ROWS_GUC: &str = "koldstore.max_purge_rows";
/// SQL name of [`insert_guard_fence`].
pub const INSERT_GUARD_FENCE_GUC: &str = "koldstore.insert_guard_fence";
pub const HYDRATE_SLOT_LOCK_POLL_MS_GUC: &str = "koldstore.hydrate_slot_lock_poll_ms";
pub const SPOCK_RECONCILE_INTERVAL_GUC: &str = "koldstore.spock_reconcile_interval_seconds";
pub const SPOCK_RECONCILE_DATABASES_GUC: &str = "koldstore.spock_reconcile_databases";
pub const CATALOG_SYNC_INTERVAL_GUC: &str = "koldstore.catalog_sync_interval_seconds";
pub const FOLLOWER_ACK_MAX_AGE_GUC: &str = "koldstore.follower_ack_max_age_seconds";
pub const PUBLISHED_TOMBSTONE_LIMIT_GUC: &str = "koldstore.published_tombstone_limit";
pub const AUTO_ELECT_GUC: &str = "koldstore.auto_elect";
pub const LEADER_LEASE_TTL_GUC: &str = "koldstore.leader_lease_ttl_seconds";
pub const ELECTION_PRIORITY_GUC: &str = "koldstore.election_priority";
pub const ELECTION_CLAIM_DELAY_MS_GUC: &str = "koldstore.election_claim_delay_ms";
pub const CATALOG_SYNC_DATABASES_GUC: &str = "koldstore.catalog_sync_databases";
pub const CAPTURE_REPLICATED_CHANGES_GUC: &str = "koldstore.capture_replicated_changes";
pub const ALLOW_PUBLISHED_TABLES_GUC: &str = "koldstore.allow_published_tables";
pub const HYDRATING_GUC: &str = "koldstore.hydrating";
pub const HYDRATE_TAKE_JOB_LOCK_GUC: &str = "koldstore.hydrate_take_job_lock";
pub const HYDRATE_FENCE_MIRROR_GUC: &str = "koldstore.hydrate_fence_mirror";
pub const REJECT_SERIALIZABLE_COLD_READS_GUC: &str = "koldstore.reject_serializable_cold_reads";
pub const INTERNAL_SYSTEM_WRITE_GUC: &str = "koldstore.internal_system_write";
pub const INTERNAL_FLUSH_CLEANUP_GUC: &str = "koldstore.internal_flush_cleanup";
pub const INTERNAL_ASYNC_MIRROR_WORKER_GUC: &str = "koldstore.internal_async_mirror_worker";

/// Active `koldstore.user_id` when set to a non-empty value.
#[must_use]
pub fn user_id() -> Option<String> {
    #[cfg(feature = "pg")]
    {
        let from_setting = USER_ID.get().and_then(|value| {
            value
                .to_str()
                .ok()
                .map(str::trim)
                .filter(|text| !text.is_empty())
                .map(str::to_string)
        });
        from_setting.or_else(read_user_id_config_option)
    }

    #[cfg(not(feature = "pg"))]
    {
        None
    }
}

/// Fallback for placeholder GUCs set before the extension registered the setting.
#[cfg(feature = "pg")]
fn read_user_id_config_option() -> Option<String> {
    let setting = unsafe {
        let name = c"koldstore.user_id";
        let value = pgrx::pg_sys::GetConfigOption(name.as_ptr(), true, false);
        if value.is_null() {
            return None;
        }
        std::ffi::CStr::from_ptr(value)
            .to_string_lossy()
            .into_owned()
    };
    let trimmed = setting.trim();
    (!trimmed.is_empty()).then(|| trimmed.to_string())
}

/// Whether UPDATE/DELETE hydrate the cold-only rows they match (experimental).
#[must_use]
pub fn hydrate_on_write() -> bool {
    #[cfg(feature = "pg")]
    {
        HYDRATE_ON_WRITE.get()
    }

    #[cfg(not(feature = "pg"))]
    {
        false
    }
}

/// Whether tables that move rows to cold storage may be logically published.
#[must_use]
pub fn allow_published_tables() -> bool {
    #[cfg(feature = "pg")]
    {
        ALLOW_PUBLISHED_TABLES.get()
    }

    #[cfg(not(feature = "pg"))]
    {
        false
    }
}

/// Whether the async mirror also captures changes that carry a replication origin.
#[must_use]
pub fn capture_replicated_changes() -> bool {
    #[cfg(feature = "pg")]
    {
        CAPTURE_REPLICATED_CHANGES.get()
    }

    #[cfg(not(feature = "pg"))]
    {
        false
    }
}

/// Seconds between background Spock-conflict reconciliations (0 = off).
#[must_use]
pub fn spock_reconcile_interval_seconds() -> i32 {
    #[cfg(feature = "pg")]
    {
        SPOCK_RECONCILE_INTERVAL.get()
    }

    #[cfg(not(feature = "pg"))]
    {
        0
    }
}

/// Databases that get a Spock-conflict reconciler worker.
#[must_use]
pub fn spock_reconcile_databases() -> Vec<String> {
    #[cfg(feature = "pg")]
    {
        SPOCK_RECONCILE_DATABASES
            .get()
            .and_then(|value| value.to_str().ok().map(str::to_string))
            .unwrap_or_default()
            .split(',')
            .map(str::trim)
            .filter(|name| !name.is_empty())
            .map(str::to_string)
            .collect()
    }

    #[cfg(not(feature = "pg"))]
    {
        Vec::new()
    }
}

/// Most unflushed delete markers published to followers.
#[must_use]
pub fn published_tombstone_limit() -> usize {
    #[cfg(feature = "pg")]
    {
        usize::try_from(PUBLISHED_TOMBSTONE_LIMIT.get()).unwrap_or(0)
    }

    #[cfg(not(feature = "pg"))]
    {
        10_000
    }
}

/// Whether the catalog sync worker elects and demotes leaders on its own.
#[must_use]
pub fn auto_elect() -> bool {
    #[cfg(feature = "pg")]
    {
        AUTO_ELECT.get()
    }

    #[cfg(not(feature = "pg"))]
    {
        false
    }
}

/// Preference of this node in an election; 0 opts out.
#[must_use]
pub fn election_priority() -> i32 {
    #[cfg(feature = "pg")]
    {
        ELECTION_PRIORITY.get()
    }

    #[cfg(not(feature = "pg"))]
    {
        100
    }
}

/// Test hook: milliseconds an election pauses before claiming the lease.
#[must_use]
pub fn election_claim_delay_ms() -> i32 {
    #[cfg(feature = "pg")]
    {
        ELECTION_CLAIM_DELAY_MS.get()
    }

    #[cfg(not(feature = "pg"))]
    {
        0
    }
}

/// Lease ttl (seconds) the worker claims with when it elects this node.
#[must_use]
pub fn leader_lease_ttl_seconds() -> i32 {
    #[cfg(feature = "pg")]
    {
        LEADER_LEASE_TTL.get()
    }

    #[cfg(not(feature = "pg"))]
    {
        30
    }
}

/// Seconds a follower acknowledgement holds back reaping (0 = the check is off).
#[must_use]
pub fn follower_ack_max_age_seconds() -> i32 {
    #[cfg(feature = "pg")]
    {
        FOLLOWER_ACK_MAX_AGE.get()
    }

    #[cfg(not(feature = "pg"))]
    {
        3600
    }
}

/// Seconds between background leader-publish and follower syncs (0 = off).
#[must_use]
pub fn catalog_sync_interval_seconds() -> i32 {
    #[cfg(feature = "pg")]
    {
        CATALOG_SYNC_INTERVAL.get()
    }

    #[cfg(not(feature = "pg"))]
    {
        0
    }
}

/// Databases that get a catalog sync worker.
#[must_use]
pub fn catalog_sync_databases() -> Vec<String> {
    #[cfg(feature = "pg")]
    {
        CATALOG_SYNC_DATABASES
            .get()
            .and_then(|value| value.to_str().ok().map(str::to_string))
            .unwrap_or_default()
            .split(',')
            .map(str::trim)
            .filter(|name| !name.is_empty())
            .map(str::to_string)
            .collect()
    }

    #[cfg(not(feature = "pg"))]
    {
        Vec::new()
    }
}

/// Whether hydrate-on-write fences on the async mirror before locating cold rows.
#[must_use]
pub fn hydrate_fence_mirror() -> bool {
    #[cfg(feature = "pg")]
    {
        HYDRATE_FENCE_MIRROR.get()
    }

    #[cfg(not(feature = "pg"))]
    {
        true
    }
}

/// Whether hydrate-on-write holds the table job lock for the statement.
#[must_use]
pub fn hydrate_take_job_lock() -> bool {
    #[cfg(feature = "pg")]
    {
        HYDRATE_TAKE_JOB_LOCK.get()
    }

    #[cfg(not(feature = "pg"))]
    {
        false
    }
}

/// Milliseconds a hydrate-on-write fence polls for the slot lock (0 = queue on it).
#[must_use]
pub fn hydrate_slot_lock_poll_ms() -> u64 {
    #[cfg(feature = "pg")]
    {
        u64::try_from(HYDRATE_SLOT_LOCK_POLL_MS.get()).unwrap_or(0)
    }

    #[cfg(not(feature = "pg"))]
    {
        0
    }
}

/// Whether an INSERT that finds its key in cold storage fences the mirror and looks again before refusing.
#[must_use]
pub fn insert_guard_fence() -> bool {
    #[cfg(feature = "pg")]
    {
        INSERT_GUARD_FENCE.get()
    }

    #[cfg(not(feature = "pg"))]
    {
        true
    }
}

/// Most cold-only rows a single `koldstore.purge_where` call may tombstone.
#[must_use]
pub fn max_purge_rows() -> usize {
    #[cfg(feature = "pg")]
    {
        usize::try_from(MAX_PURGE_ROWS.get()).unwrap_or(1_000_000)
    }

    #[cfg(not(feature = "pg"))]
    {
        1_000_000
    }
}

/// Most cold rows a single statement may hydrate.
#[must_use]
pub fn max_hydrate_rows() -> usize {
    #[cfg(feature = "pg")]
    {
        usize::try_from(MAX_HYDRATE_ROWS.get()).unwrap_or(10_000)
    }

    #[cfg(not(feature = "pg"))]
    {
        10_000
    }
}

/// Whether cold reads are refused under SERIALIZABLE isolation.
#[must_use]
pub fn reject_serializable_cold_reads() -> bool {
    #[cfg(feature = "pg")]
    {
        REJECT_SERIALIZABLE_COLD_READS.get()
    }

    #[cfg(not(feature = "pg"))]
    {
        false
    }
}

/// `koldstore.cold_statistics_sample_row_groups`.
#[must_use]
pub fn cold_statistics_sample_row_groups() -> bool {
    #[cfg(feature = "pg")]
    {
        COLD_STATISTICS_SAMPLE_ROW_GROUPS.get()
    }
    #[cfg(not(feature = "pg"))]
    {
        true
    }
}

/// `koldstore.cold_statistics_auto_refresh`.
pub fn cold_statistics_auto_refresh() -> bool {
    #[cfg(feature = "pg")]
    {
        COLD_STATISTICS_AUTO_REFRESH.get()
    }

    #[cfg(not(feature = "pg"))]
    {
        false
    }
}

/// `koldstore.cold_statistics_refresh_threshold` and `..._scale_factor`.
pub fn cold_statistics_refresh_limits() -> (f64, f64) {
    #[cfg(feature = "pg")]
    {
        (
            f64::from(COLD_STATISTICS_REFRESH_THRESHOLD.get().max(0)),
            COLD_STATISTICS_REFRESH_SCALE_FACTOR.get().max(0.0),
        )
    }

    #[cfg(not(feature = "pg"))]
    {
        (1000.0, 0.1)
    }
}

/// Whether the planner uses the statistics from `koldstore.analyze_table`.
#[must_use]
pub fn use_cold_statistics() -> bool {
    #[cfg(feature = "pg")]
    {
        USE_COLD_STATISTICS.get()
    }

    #[cfg(not(feature = "pg"))]
    {
        false
    }
}

/// Whether UPDATE/DELETE statements are checked for cold-only matches of their
/// WHERE clause (upstream #122).
#[must_use]
pub fn guard_scan_writes() -> bool {
    #[cfg(feature = "pg")]
    {
        GUARD_SCAN_WRITES.get()
    }

    #[cfg(not(feature = "pg"))]
    {
        true
    }
}

/// Whether a read may consult cold data of a managed table this transaction
/// already modified (upstream #121 fail-closed check disabled).
#[must_use]
pub fn allow_same_txn_cold_reads() -> bool {
    #[cfg(feature = "pg")]
    {
        ALLOW_SAME_TXN_COLD_READS.get()
    }

    #[cfg(not(feature = "pg"))]
    {
        false
    }
}

/// Whether the planner may inject KoldMergeScan paths.
#[must_use]
pub fn enable_merge_scan() -> bool {
    #[cfg(feature = "pg")]
    {
        ENABLE_MERGE_SCAN.get()
    }

    #[cfg(not(feature = "pg"))]
    {
        true
    }
}

/// Whether async capture should register the bounded-lag database worker.
///
/// This is disabled only by deterministic benchmarks that account for each
/// explicit catch-up phase. Production sessions keep the default enabled.
#[must_use]
pub fn async_mirror_worker_enabled() -> bool {
    #[cfg(feature = "pg")]
    {
        INTERNAL_ASYNC_MIRROR_WORKER.get()
    }

    #[cfg(not(feature = "pg"))]
    {
        true
    }
}

/// Current cold-read mode.
#[must_use]
pub fn cold_reads_mode() -> settings::ColdReadsMode {
    #[cfg(feature = "pg")]
    {
        let value = COLD_READS
            .get()
            .and_then(|value| value.to_str().ok().map(str::to_string))
            .unwrap_or_else(|| settings::DEFAULT_COLD_READS.to_string());
        settings::ColdReadsMode::parse(&value).unwrap_or(settings::ColdReadsMode::Auto)
    }

    #[cfg(not(feature = "pg"))]
    {
        settings::ColdReadsMode::Auto
    }
}

/// Current maximum open Parquet readers.
#[must_use]
pub fn max_open_parquet_readers() -> i32 {
    #[cfg(feature = "pg")]
    {
        settings::bounded_concurrency_limit(MAX_OPEN_PARQUET_READERS.get())
    }

    #[cfg(not(feature = "pg"))]
    {
        settings::DEFAULT_MAX_OPEN_PARQUET_READERS
    }
}

/// Current per-scan merge seen-key cap (`0` = unlimited).
#[must_use]
pub fn max_merge_seen_keys() -> i32 {
    #[cfg(feature = "pg")]
    {
        settings::bounded_max_merge_seen_keys(MAX_MERGE_SEEN_KEYS.get())
    }

    #[cfg(not(feature = "pg"))]
    {
        settings::DEFAULT_MAX_MERGE_SEEN_KEYS
    }
}

/// Cap on one merge scan's seen-key spill files in kB (`None` = no koldstore cap).
#[must_use]
pub fn max_merge_seen_key_spill_kb() -> Option<u64> {
    #[cfg(feature = "pg")]
    {
        u64::try_from(MAX_MERGE_SEEN_KEY_SPILL.get()).ok()
    }

    #[cfg(not(feature = "pg"))]
    {
        u64::try_from(settings::DEFAULT_MAX_MERGE_SEEN_KEY_SPILL_KB).ok()
    }
}

/// ObjectStore / Parquet operation timeout (`None` when disabled / `0`).
#[must_use]
pub fn object_store_timeout() -> Option<std::time::Duration> {
    let ms = object_store_timeout_ms();
    (ms > 0).then(|| std::time::Duration::from_millis(ms))
}

/// ObjectStore / Parquet operation timeout in milliseconds (`0` = disabled).
#[must_use]
pub fn object_store_timeout_ms() -> u64 {
    #[cfg(feature = "pg")]
    {
        u64::try_from(settings::bounded_object_store_timeout_ms(
            OBJECT_STORE_TIMEOUT_MS.get(),
        ))
        .unwrap_or(0)
    }

    #[cfg(not(feature = "pg"))]
    {
        u64::try_from(settings::DEFAULT_OBJECT_STORE_TIMEOUT_MS).unwrap_or(30_000)
    }
}

/// Current minimum allowed `max_rows_per_file` for managed tables.
#[must_use]
pub fn min_max_rows_per_file() -> i32 {
    #[cfg(feature = "pg")]
    {
        settings::bounded_min_max_rows_per_file(MIN_MAX_ROWS_PER_FILE.get())
    }

    #[cfg(not(feature = "pg"))]
    {
        settings::default_min_max_rows_per_file()
    }
}

/// Current test-only failpoint arming value, owned but unparsed.
///
/// Returns the raw `CString` rather than an allocated `String` so the hot
/// `failpoints::hit` call sites (invoked at every flush phase and mirror
/// apply tick) can borrow the text with zero extra allocations instead of
/// paying for a fresh UTF-8 copy on every disarmed check.
#[must_use]
pub fn failpoint_value() -> Option<std::ffi::CString> {
    #[cfg(feature = "pg")]
    {
        FAILPOINT.get()
    }

    #[cfg(not(feature = "pg"))]
    {
        None
    }
}

/// TTL in seconds for pending cold segments before recover_segments expires them.
#[must_use]
pub fn pending_segment_ttl_seconds() -> i64 {
    #[cfg(feature = "pg")]
    {
        i64::from(
            PENDING_SEGMENT_TTL_SECONDS
                .get()
                .max(settings::MIN_PENDING_SEGMENT_TTL_SECONDS),
        )
    }

    #[cfg(not(feature = "pg"))]
    {
        i64::from(settings::DEFAULT_PENDING_SEGMENT_TTL_SECONDS)
    }
}

/// Seconds between built-in auto-flush eligibility checks in the database worker.
#[must_use]
pub fn flush_check_interval_seconds() -> i64 {
    #[cfg(feature = "pg")]
    {
        let value = FLUSH_CHECK_INTERVAL_SECONDS.get();
        i64::from(value.clamp(
            settings::MIN_FLUSH_CHECK_INTERVAL_SECONDS,
            settings::MAX_FLUSH_CHECK_INTERVAL_SECONDS,
        ))
    }

    #[cfg(not(feature = "pg"))]
    {
        i64::from(settings::DEFAULT_FLUSH_CHECK_INTERVAL_SECONDS)
    }
}

/// Maximum concurrent one-shot flush executor workers for this database.
#[must_use]
pub fn max_parallel_flush_jobs() -> i32 {
    #[cfg(feature = "pg")]
    {
        settings::bounded_max_parallel_flush_jobs(MAX_PARALLEL_FLUSH_JOBS.get())
    }

    #[cfg(not(feature = "pg"))]
    {
        settings::DEFAULT_MAX_PARALLEL_FLUSH_JOBS
    }
}

/// Wall-clock budget for one flush job attempt (`0` = disabled).
#[must_use]
pub fn flush_job_max_runtime_seconds() -> i32 {
    #[cfg(feature = "pg")]
    {
        settings::bounded_flush_job_max_runtime_seconds(FLUSH_JOB_MAX_RUNTIME_SECONDS.get())
    }

    #[cfg(not(feature = "pg"))]
    {
        settings::DEFAULT_FLUSH_JOB_MAX_RUNTIME_SECONDS
    }
}

/// Most distinct scopes one flush pass writes per-scope segments for (`0` = unlimited).
#[must_use]
pub fn max_scopes_per_flush() -> i32 {
    #[cfg(feature = "pg")]
    {
        MAX_SCOPES_PER_FLUSH.get().max(0)
    }

    #[cfg(not(feature = "pg"))]
    {
        settings::DEFAULT_MAX_SCOPES_PER_FLUSH
    }
}

/// Whether the maintenance worker runs `koldstore.rewrite_cold_segments` on its own.
#[must_use]
pub fn auto_rewrite_cold_segments() -> bool {
    #[cfg(feature = "pg")]
    {
        AUTO_REWRITE_COLD_SEGMENTS.get()
    }

    #[cfg(not(feature = "pg"))]
    {
        false
    }
}

/// Whether the maintenance worker compacts cold segments on its own.
#[must_use]
pub fn auto_compaction() -> bool {
    #[cfg(feature = "pg")]
    {
        AUTO_COMPACTION.get()
    }

    #[cfg(not(feature = "pg"))]
    {
        false
    }
}

/// Whether `COPY table TO` / `pg_dump` export only the hot rows of managed tables.
#[must_use]
pub fn dump_cold_as_metadata() -> bool {
    #[cfg(feature = "pg")]
    {
        DUMP_COLD_AS_METADATA.get()
    }

    #[cfg(not(feature = "pg"))]
    {
        false
    }
}

/// Whether the maintenance worker purges retained cold objects whose window has passed.
#[must_use]
pub fn cold_object_auto_purge() -> bool {
    #[cfg(feature = "pg")]
    {
        COLD_OBJECT_AUTO_PURGE.get()
    }

    #[cfg(not(feature = "pg"))]
    {
        true
    }
}

/// Seconds to keep a dropped table's cold objects before purge (`0` = delete at commit).
#[must_use]
pub fn cold_object_retention_seconds() -> i32 {
    #[cfg(feature = "pg")]
    {
        settings::bounded_cold_object_retention_seconds(COLD_OBJECT_RETENTION_SECONDS.get())
    }

    #[cfg(not(feature = "pg"))]
    {
        settings::DEFAULT_COLD_OBJECT_RETENTION_SECONDS
    }
}

/// Seconds of superseded cold versions kept for `changes_since` (`0` = collapse, the default).
#[must_use]
pub fn cdc_retention_seconds() -> i32 {
    #[cfg(feature = "pg")]
    {
        settings::bounded_cdc_retention_seconds(CDC_RETENTION_SECONDS.get())
    }

    #[cfg(not(feature = "pg"))]
    {
        settings::DEFAULT_CDC_RETENTION_SECONDS
    }
}

/// Days to retain terminal jobs before coordinator purge (`0` = disabled).
#[must_use]
pub fn job_retention_days() -> i32 {
    #[cfg(feature = "pg")]
    {
        settings::bounded_job_retention_days(JOB_RETENTION_DAYS.get())
    }

    #[cfg(not(feature = "pg"))]
    {
        settings::DEFAULT_JOB_RETENTION_DAYS
    }
}

/// Whether `flush_table` should run inline or enqueue for background executors.
#[must_use]
pub fn flush_execution_mode() -> settings::FlushExecutionMode {
    #[cfg(feature = "pg")]
    {
        let value = FLUSH_EXECUTION
            .get()
            .and_then(|value| value.to_str().ok().map(str::to_string))
            .unwrap_or_else(|| settings::DEFAULT_FLUSH_EXECUTION.to_string());
        settings::FlushExecutionMode::parse(&value).unwrap_or(settings::FlushExecutionMode::Queue)
    }

    #[cfg(not(feature = "pg"))]
    {
        settings::FlushExecutionMode::Queue
    }
}

/// Idle wake interval for the persistent WAL applier (missed-wake safety net and
/// idle-backlog-bounding nudge interval; see the GUC's own registration doc).
#[must_use]
pub fn async_apply_watchdog_interval_ms() -> u64 {
    #[cfg(feature = "pg")]
    {
        let value = ASYNC_APPLY_WATCHDOG_INTERVAL_MS.get();
        u64::try_from(value.clamp(
            settings::MIN_ASYNC_APPLY_WATCHDOG_INTERVAL_MS,
            settings::MAX_ASYNC_APPLY_WATCHDOG_INTERVAL_MS,
        ))
        .unwrap_or(u64::from(
            settings::DEFAULT_ASYNC_APPLY_WATCHDOG_INTERVAL_MS as u32,
        ))
    }

    #[cfg(not(feature = "pg"))]
    {
        u64::try_from(settings::DEFAULT_ASYNC_APPLY_WATCHDOG_INTERVAL_MS).unwrap_or(30_000)
    }
}

/// Maximum source row changes applied in one background apply tick (`0` = unlimited).
#[must_use]
pub fn async_apply_max_rows_per_tick() -> i64 {
    #[cfg(feature = "pg")]
    {
        i64::from(ASYNC_APPLY_MAX_ROWS_PER_TICK.get().clamp(
            settings::MIN_ASYNC_APPLY_MAX_ROWS_PER_TICK,
            settings::MAX_ASYNC_APPLY_MAX_ROWS_PER_TICK,
        ))
    }

    #[cfg(not(feature = "pg"))]
    {
        i64::from(settings::DEFAULT_ASYNC_APPLY_MAX_ROWS_PER_TICK)
    }
}

/// Maximum wall-clock milliseconds for one background apply tick (`0` = unlimited).
#[must_use]
pub fn async_apply_max_ms_per_tick() -> i64 {
    #[cfg(feature = "pg")]
    {
        i64::from(ASYNC_APPLY_MAX_MS_PER_TICK.get().clamp(
            settings::MIN_ASYNC_APPLY_MAX_MS_PER_TICK,
            settings::MAX_ASYNC_APPLY_MAX_MS_PER_TICK,
        ))
    }

    #[cfg(not(feature = "pg"))]
    {
        i64::from(settings::DEFAULT_ASYNC_APPLY_MAX_MS_PER_TICK)
    }
}

/// Maximum phase-5.5 pre-lock apply passes during flush.
#[must_use]
pub fn flush_prelock_max_passes() -> i32 {
    #[cfg(feature = "pg")]
    {
        FLUSH_PRELOCK_MAX_PASSES.get().clamp(
            settings::MIN_FLUSH_PRELOCK_MAX_PASSES,
            settings::MAX_FLUSH_PRELOCK_MAX_PASSES,
        )
    }

    #[cfg(not(feature = "pg"))]
    {
        settings::DEFAULT_FLUSH_PRELOCK_MAX_PASSES
    }
}

/// Combined wall-clock budget (ms) for flush phase-5.5 pre-lock catch-up.
#[must_use]
pub fn flush_prelock_max_ms() -> i64 {
    #[cfg(feature = "pg")]
    {
        i64::from(FLUSH_PRELOCK_MAX_MS.get().clamp(
            settings::MIN_FLUSH_PRELOCK_MAX_MS,
            settings::MAX_FLUSH_PRELOCK_MAX_MS,
        ))
    }

    #[cfg(not(feature = "pg"))]
    {
        i64::from(settings::DEFAULT_FLUSH_PRELOCK_MAX_MS)
    }
}

/// Retained-WAL unhealthy threshold in bytes (`0` = disabled).
#[must_use]
pub fn async_mirror_max_retained_bytes() -> i64 {
    #[cfg(feature = "pg")]
    {
        i64::from(ASYNC_MIRROR_MAX_RETAINED_BYTES.get().clamp(
            settings::MIN_ASYNC_MIRROR_MAX_RETAINED_BYTES,
            settings::MAX_ASYNC_MIRROR_MAX_RETAINED_BYTES,
        ))
    }

    #[cfg(not(feature = "pg"))]
    {
        i64::from(settings::DEFAULT_ASYNC_MIRROR_MAX_RETAINED_BYTES)
    }
}
