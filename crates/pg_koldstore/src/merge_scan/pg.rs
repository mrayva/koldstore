//! PostgreSQL CustomScan wiring for managed hot/cold reads.
//!
//! `KoldMergeScan` is a merge coordinator over:
//! - a native PostgreSQL hot child plan (`custom_paths` / `custom_plans`)
//! - streaming cold Parquet reads
//! - an immediate mirror overlay for unflushed inserts/updates/tombstones
#![allow(unsafe_op_in_unsafe_fn)]

use std::cell::RefCell;
use std::collections::HashMap;
use std::os::raw::{c_char, c_int, c_void};
#[cfg(feature = "pg_test")]
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Instant;

use koldstore_merge::scan::CUSTOM_PATH_NAME;
use pgrx::pg_sys;

mod cold;
pub(crate) use cold::read_clean_rows_of_segments;
mod cold_frontier;
mod cold_selectivity;
mod emit;
mod execute;
mod hot;
mod hot_cursor;
mod keyset;
mod knn;
pub(crate) mod literals;
mod missing;
mod mirror;
pub(crate) use mirror::{in_utc, zone_sensitive_relation};
mod path_strategy;
mod pg_list;
mod profile;
pub(crate) mod qual;
mod spi_query;
mod tablesample;
mod tuple;
mod write_sources;

pub(crate) use write_sources::wrap_cold_read_sources;

use cold::{cold_side_proven_empty, planned_cold_read_profile};
use path_strategy::{
    install_path_portfolio, leading_column_id_from_path_private,
    order_descending_from_path_private, path_strategy_tag_from_private,
    scope_key_from_path_private, sort_order_id_from_path_private, strategy_explain_label,
    PortfolioInstallArgs, STRATEGY_TAG_GENERAL_MERGE, STRATEGY_TAG_ORDERED_PROGRESSIVE,
    STRATEGY_TAG_UNORDERED_HOT_FIRST,
};
use profile::{ColdReadProfile, EmitPath, ScanExecutionProfile, ScanProfileSink, ScanProfiler};
use qual::{physical_scan_projection, required_scan_projection, residual_filters};
use tuple::{
    clear_custom_scan_slots, clear_slot, slot_attribute_count, store_materialized_row,
    MaterializedRow, ScanMemory,
};

use pg_list::{
    list_cstring_at, list_integer_at, list_len, list_nth_ptr, make_pg_string, order_descending_flag,
};

const CUSTOM_SCAN_NAME: &[u8] = b"KoldMergeScan\0";
const PRIVATE_EXACT_PK_INDEX: i32 = 0;
const PRIVATE_RUNTIME_DELEGATE_SAFE_INDEX: i32 = 1;
const PRIVATE_STRATEGY_TAG_INDEX: i32 = 2;
const PRIVATE_SCOPE_KEY_INDEX: i32 = 3;
const PRIVATE_SORT_ORDER_ID_INDEX: i32 = 4;
const PRIVATE_LEADING_COLUMN_ID_INDEX: i32 = 5;
const PRIVATE_ORDER_DESCENDING_INDEX: i32 = 6;
const PRIVATE_KNN_COLUMN_INDEX: i32 = 7;
const PRIVATE_KNN_METRIC_INDEX: i32 = 8;
const PRIVATE_KNN_ROWS_INDEX: i32 = 9;
const PRIVATE_KNN_QUERY_INDEX: i32 = 10;

thread_local! {
    static SCAN_STATES: RefCell<HashMap<usize, ScanSlot>> = RefCell::new(HashMap::new());
    static DISABLE_HOOK: RefCell<bool> = const { RefCell::new(false) };
    /// Planner-hook state saved as each subtransaction starts, restored if it aborts (see
    /// [`merge_scan_subxact_callback`]).
    static SUBXACT_HOOK_STATE: RefCell<Vec<SavedHookState>> = const { RefCell::new(Vec::new()) };
    /// Managed relations whose scans must stay plain heap scans (no KoldMergeScan
    /// path), while every other managed relation is still read hot + cold.
    static HOT_ONLY_RELATIONS: RefCell<Vec<pg_sys::Oid>> = const { RefCell::new(Vec::new()) };
}

/// [`DISABLE_HOOK`] and the length of [`HOT_ONLY_RELATIONS`] when subtransaction `subxact` started.
///
/// Both are set and restored by guards on the Rust stack. A PostgreSQL ERROR raised under one
/// (in a scan's child plan, reached through a raw function pointer) longjmps past it to the
/// nearest catch, so the guard never restores. When that catch is a subtransaction (a PL/pgSQL
/// EXCEPTION block), aborting it restores the values saved here. Before 2026-12-24 nothing did:
/// an error caught that way left the hook off for the rest of the session, which then planned
/// every read of a managed table as a plain heap scan and silently saw only hot rows.
struct SavedHookState {
    subxact: pg_sys::SubTransactionId,
    hook_disabled: bool,
    hot_only_len: usize,
}

/// A [`SCAN_STATES`] entry.
struct ScanSlot {
    /// Subtransaction the executor initialized the node in.
    subxact: pg_sys::SubTransactionId,
    /// Set while [`next_scan_tuple`] runs the scan, to the subtransaction it started in. Still set
    /// after an abort means an ERROR longjmped out of the fetch.
    fetching: Option<pg_sys::SubTransactionId>,
    /// Boxed so its address holds while the fetch runs without the map borrowed: the fetch runs
    /// the child plan, whose quals can call functions that start other merge scans.
    state: Box<RefCell<ScanExecutionState>>,
}

impl ScanSlot {
    fn new(subxact: pg_sys::SubTransactionId, state: ScanExecutionState) -> Self {
        Self {
            subxact,
            fetching: None,
            state: Box::new(RefCell::new(state)),
        }
    }

    /// Whether an abort of `aborted` (`None`: the whole transaction) ends this scan.
    fn ends_with(&self, aborted: Option<pg_sys::SubTransactionId>) -> bool {
        aborted.is_none_or(|aborted| {
            self.subxact >= aborted || self.fetching.is_some_and(|since| since >= aborted)
        })
    }
}

/// Marks `relation` hot-only for planning while alive (restored on drop, so an
/// error raised by nested SQL cannot leave it stuck).
pub(crate) struct HotOnlyRelation(pg_sys::Oid);

impl HotOnlyRelation {
    pub(crate) fn new(relation: pg_sys::Oid) -> Self {
        HOT_ONLY_RELATIONS.with(|relations| relations.borrow_mut().push(relation));
        Self(relation)
    }
}

impl Drop for HotOnlyRelation {
    fn drop(&mut self) {
        HOT_ONLY_RELATIONS.with(|relations| {
            let mut relations = relations.borrow_mut();
            if let Some(position) = relations.iter().rposition(|oid| *oid == self.0) {
                relations.remove(position);
            }
        });
    }
}

/// A row-group sample of one managed table's cold rows, for `koldstore.analyze_table`: its merge
/// scan opens only `row_groups` (segment path to the row groups to read; a segment not listed is
/// skipped) and passes each hot row on with probability `hot_keep`, the share of row groups
/// read. Every live row then reaches the scan's output with the same probability, so a filter
/// above it that keeps rows with probability `f / hot_keep` yields a uniform sample of rate `f`.
pub(crate) struct ColdSample {
    pub(crate) row_groups: HashMap<String, Vec<usize>>,
    pub(crate) hot_keep: f64,
}

thread_local! {
    /// Relations read through a [`ColdSample`], with the subtransaction each was set in (an
    /// abort removes the entries of the subtransactions it ends, in case an ERROR skipped the
    /// guard's drop: a leftover entry would make later reads of the table miss rows).
    static SAMPLED_RELATIONS: RefCell<Vec<(pg_sys::Oid, pg_sys::SubTransactionId, std::rc::Rc<ColdSample>)>> =
        const { RefCell::new(Vec::new()) };
}

/// Reads `relation` through `sample` while alive.
pub(crate) struct SampledRelation(pg_sys::Oid);

impl SampledRelation {
    pub(crate) fn new(relation: pg_sys::Oid, sample: ColdSample) -> Self {
        let subxact = unsafe { pg_sys::GetCurrentSubTransactionId() };
        SAMPLED_RELATIONS.with(|relations| {
            relations
                .borrow_mut()
                .push((relation, subxact, std::rc::Rc::new(sample)));
        });
        Self(relation)
    }
}

impl Drop for SampledRelation {
    fn drop(&mut self) {
        SAMPLED_RELATIONS.with(|relations| {
            if let Ok(mut relations) = relations.try_borrow_mut() {
                if let Some(position) = relations.iter().rposition(|(oid, ..)| *oid == self.0) {
                    relations.remove(position);
                }
            }
        });
    }
}

/// The sample `relation` is read through, if any.
pub(super) fn cold_sample(relation: pg_sys::Oid) -> Option<std::rc::Rc<ColdSample>> {
    SAMPLED_RELATIONS.with(|relations| {
        relations
            .try_borrow()
            .ok()?
            .iter()
            .rev()
            .find(|(oid, ..)| *oid == relation)
            .map(|(_, _, sample)| std::rc::Rc::clone(sample))
    })
}

/// Forgets the samples set in subtransaction `from_subxact` or one nested in it, or all of them
/// when the transaction ends (`None`).
fn reset_cold_samples_after_abort(from_subxact: Option<pg_sys::SubTransactionId>) {
    SAMPLED_RELATIONS.with(|relations| {
        if let Ok(mut relations) = relations.try_borrow_mut() {
            match from_subxact {
                None => relations.clear(),
                Some(aborted) => relations.retain(|(_, subxact, _)| *subxact < aborted),
            }
        }
    });
}

#[cfg(feature = "pg_test")]
static FAST_PATH_GLOBAL_STATE_INSERTS: AtomicU64 = AtomicU64::new(0);
#[cfg(feature = "pg_test")]
static FAST_PATH_TUPLE_COPIES: AtomicU64 = AtomicU64::new(0);
#[cfg(feature = "pg_test")]
static FALLBACK_INITIALIZATIONS: AtomicU64 = AtomicU64::new(0);

/// Test-only counters for work forbidden on an uninstrumented exact-PK hot hit.
#[cfg(feature = "pg_test")]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct FastPathTestCounters {
    pub(crate) global_state_inserts: u64,
    pub(crate) tuple_copies: u64,
    pub(crate) fallback_initializations: u64,
}

/// Resets exact-PK hot-path regression counters.
#[cfg(feature = "pg_test")]
pub(crate) fn reset_fast_path_test_counters() {
    FAST_PATH_GLOBAL_STATE_INSERTS.store(0, Ordering::Relaxed);
    FAST_PATH_TUPLE_COPIES.store(0, Ordering::Relaxed);
    FALLBACK_INITIALIZATIONS.store(0, Ordering::Relaxed);
}

/// Returns exact-PK hot-path regression counters.
#[cfg(feature = "pg_test")]
pub(crate) fn fast_path_test_counters() -> FastPathTestCounters {
    FastPathTestCounters {
        global_state_inserts: FAST_PATH_GLOBAL_STATE_INSERTS.load(Ordering::Relaxed),
        tuple_copies: FAST_PATH_TUPLE_COPIES.load(Ordering::Relaxed),
        fallback_initializations: FALLBACK_INITIALIZATIONS.load(Ordering::Relaxed),
    }
}

#[derive(Debug)]
enum ScanEmitMode {
    /// Hot-only: pull tuples from the native child plan one at a time.
    HotChild {
        /// First tuple probed before KoldStore executor metadata was initialized.
        prefetched: Option<*mut pg_sys::TupleTableSlot>,
    },
    /// Merged/materialized buffer (mirror-filtered). Parent LIMIT stops pulling.
    Buffer {
        rows: Vec<MaterializedRow>,
        next: usize,
        slot_indexes: Vec<usize>,
        tuple_width: usize,
    },
    /// Hot winners plus newest-first cold segment groups emitted lazily.
    Stream {
        stream: Box<execute::MergeRowStream>,
        projection: qual::ScanProjection,
        slot_indexes: Vec<usize>,
        tuple_width: usize,
    },
}

impl ScanEmitMode {
    fn buffer(rows: Vec<MaterializedRow>, projection: &qual::ScanProjection) -> Self {
        Self::Buffer {
            rows,
            next: 0,
            slot_indexes: projection
                .columns
                .iter()
                .map(|column| column.slot_index)
                .collect(),
            tuple_width: projection.tuple_width,
        }
    }

    fn stream(stream: execute::MergeRowStream, projection: qual::ScanProjection) -> Self {
        let slot_indexes = projection
            .columns
            .iter()
            .map(|column| column.slot_index)
            .collect();
        let tuple_width = projection.tuple_width;
        Self::Stream {
            stream: Box::new(stream),
            projection,
            slot_indexes,
            tuple_width,
        }
    }
}

#[derive(Debug)]
struct ScanExecutionState {
    mode: ScanEmitMode,
    cold_profile: ColdReadProfile,
    hot_plan_label: String,
    emit_path: EmitPath,
    /// Allocated only when PostgreSQL instruments this node for EXPLAIN.
    execution: Option<Box<ScanExecutionProfile>>,
    /// Owns buffered Datums or the current streamed row's pass-by-ref Datums.
    ///
    /// Native hot-child hits need no KoldStore allocation.
    memory: Option<ScanMemory>,
}

/// Provider-owned executor state.
///
/// PostgreSQL explicitly permits providers to place [`pg_sys::CustomScanState`]
/// first in a larger `repr(C)` structure. The compact fields below serve the
/// exact-PK hot probe without consulting [`SCAN_STATES`]. Rich Rust merge state
/// remains in that map only after the conservative fallback is initialized.
#[repr(C)]
struct KoldMergeScanState {
    custom: pg_sys::CustomScanState,
    hot_probe: HotProbeState,
    hot_child: *mut pg_sys::PlanState,
    /// One-shot slot stashed for exact-PK hits that still need ExecScan projection.
    prefetched_slot: *mut pg_sys::TupleTableSlot,
    eflags: c_int,
    /// Subtransaction the executor initialized this node in; a [`SCAN_STATES`] entry carries it
    /// even when it is created later, on the first fetch.
    init_subxact: pg_sys::SubTransactionId,
    /// The scan's volatile quals (`random() < 0.1`, ...), when it has any; `ps.qual` then holds
    /// only the others. See [`split_volatile_quals`].
    volatile_qual: *mut pg_sys::ExprState,
    /// The salt of the scan's `TABLESAMPLE SYSTEM` clause, or 0 (see `tablesample::set_presampled`).
    system_salt: i64,
    /// `SYSTEM_ROWS (n)`'s n when the scan samples in two passes, or 0 (see
    /// `tablesample::rows_needs_second_pass`).
    rows_target: i64,
}

/// Allocation-free exact-PK probe lifecycle.
///
/// `Disabled` is deliberately zero so `palloc0` creates a valid value.
#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum HotProbeState {
    Disabled = 0,
    Pending = 1,
    Hit = 2,
    Fallback = 3,
    Delegate = 4,
}

impl KoldMergeScanState {
    /// Recovers provider state from its first-field PostgreSQL base.
    ///
    /// # Safety
    ///
    /// `node` must have been allocated by [`create_custom_scan_state`].
    unsafe fn from_custom(node: *mut pg_sys::CustomScanState) -> *mut Self {
        node.cast()
    }
}

impl ScanExecutionState {
    /// Stores the next row in `slot`: `Some(prefiltered)`, true when the row came from the native
    /// hot child and so has passed every qual already; `None` at the end.
    /// Stores the next row in `slot`. Returns, for a row, whether the native hot child already
    /// applied the scan's quals to it, and whether it came from a cold read limited to sampled row
    /// groups (`TABLESAMPLE SYSTEM`).
    unsafe fn store_next_row(
        &mut self,
        slot: *mut pg_sys::TupleTableSlot,
    ) -> Result<Option<(bool, bool)>, String> {
        let Self {
            mode,
            cold_profile,
            execution,
            memory,
            ..
        } = self;
        match mode {
            ScanEmitMode::HotChild { .. } => Ok(None),
            ScanEmitMode::Buffer {
                rows,
                next,
                slot_indexes,
                tuple_width,
            } => {
                let Some(row) = rows.get(*next) else {
                    return Ok(None);
                };
                *next += 1;
                store_materialized_row(slot, row, slot_indexes, *tuple_width);
                Ok(Some((false, false)))
            }
            ScanEmitMode::Stream {
                stream,
                projection,
                slot_indexes,
                tuple_width,
            } => {
                let memory = memory
                    .as_mut()
                    .ok_or_else(|| "stream scan memory is unavailable".to_string())?;
                // Drop slot aliases before resetting the AllocSet that owns them.
                clear_slot(slot);
                memory.reset();
                let Some(row) = stream.next_materialized(
                    projection,
                    memory,
                    cold_profile,
                    execution.as_deref_mut(),
                )?
                else {
                    return Ok(None);
                };
                store_materialized_row(slot, &row, slot_indexes, *tuple_width);
                Ok(Some((stream.last_row_prefiltered(), stream.last_row_presampled())))
            }
        }
    }
}

static mut PREVIOUS_SET_REL_PATHLIST_HOOK: pg_sys::set_rel_pathlist_hook_type = None;

static mut PATH_METHODS: pg_sys::CustomPathMethods = pg_sys::CustomPathMethods {
    CustomName: CUSTOM_SCAN_NAME.as_ptr().cast::<c_char>(),
    PlanCustomPath: Some(plan_custom_path),
    ReparameterizeCustomPathByChild: None,
};

static mut SCAN_METHODS: pg_sys::CustomScanMethods = pg_sys::CustomScanMethods {
    CustomName: CUSTOM_SCAN_NAME.as_ptr().cast::<c_char>(),
    CreateCustomScanState: Some(create_custom_scan_state),
};

static mut EXEC_METHODS: pg_sys::CustomExecMethods = pg_sys::CustomExecMethods {
    CustomName: CUSTOM_SCAN_NAME.as_ptr().cast::<c_char>(),
    BeginCustomScan: Some(begin_custom_scan),
    ExecCustomScan: Some(exec_custom_scan),
    EndCustomScan: Some(end_custom_scan),
    ReScanCustomScan: Some(rescan_custom_scan),
    MarkPosCustomScan: None,
    RestrPosCustomScan: None,
    EstimateDSMCustomScan: None,
    InitializeDSMCustomScan: None,
    ReInitializeDSMCustomScan: None,
    InitializeWorkerCustomScan: None,
    // Must not share EndCustomScan: ExecutorFinish always calls Shutdown first.
    // Dropping scan state there leaves EXPLAIN ANALYZE reading freed child planstate.
    ShutdownCustomScan: None,
    ExplainCustomScan: Some(explain_custom_scan),
};

/// Registers KoldMergeScan with PostgreSQL and installs the planner hook.
pub fn register_custom_scan_hooks() {
    unsafe {
        pg_sys::RegisterCustomScanMethods(&raw const SCAN_METHODS);
        PREVIOUS_SET_REL_PATHLIST_HOOK = pg_sys::set_rel_pathlist_hook;
        pg_sys::set_rel_pathlist_hook = Some(set_rel_pathlist);
        cold_selectivity::install_stats_hooks();
        pg_sys::RegisterXactCallback(Some(merge_scan_xact_callback), std::ptr::null_mut());
        pg_sys::RegisterSubXactCallback(Some(merge_scan_subxact_callback), std::ptr::null_mut());
    }
}

/// Abandon thread-local scan state when PostgreSQL skips `EndCustomScan` on ERROR.
///
/// Portal abort deletes the query AllocSet that [`ScanMemory`] wraps. Disowning
/// prevents a second `MemoryContextDelete` when the next statement drops the
/// stale [`SCAN_STATES`] entry (otherwise glibc aborts the backend).
///
/// `from_subxact` `None` (the transaction aborted) abandons every scan. A
/// subtransaction abort abandons only the scans created in that subtransaction
/// or one nested in it (subtransaction ids only grow, so those are the ids at or
/// above it): a scan of an enclosing query is still running. Before 2026-12-24
/// every scan was abandoned, so a function in a scan's quals that caught an
/// error (rolling back its own subtransaction) ended that scan silently and
/// its remaining rows, the cold ones included, were never returned.
fn abandon_scan_states_after_abort(from_subxact: Option<pg_sys::SubTransactionId>) {
    SCAN_STATES.with(|states| {
        let Ok(mut states) = states.try_borrow_mut() else {
            // A longjmp left a live RefMut; force-clearing would panic under
            // panic=abort. Leave the map; the next successful EndCustomScan or
            // a later abort with a free borrow still scrubs.
            return;
        };
        let abandoned: Vec<usize> = states
            .iter()
            .filter(|(_, slot)| slot.ends_with(from_subxact))
            .map(|(key, _)| *key)
            .collect();
        for key in abandoned {
            if let Some(slot) = states.remove(&key) {
                // An ERROR that longjmped out of the fetch leaves its RefCell marked borrowed. That
                // frame is gone; `into_inner` takes the state without checking the flag.
                let mut scan = slot.state.into_inner();
                if let Some(memory) = scan.memory.as_mut() {
                    memory.disown();
                }
                // Drop remaining Rust/Arrow state normally.
                drop(scan);
            }
        }
    });
    profile::abandon_completed_explain_states(from_subxact);
}

/// Restores [`DISABLE_HOOK`] and [`HOT_ONLY_RELATIONS`] after an abort: to their values when
/// subtransaction `from_subxact` started, or cleared when the transaction aborted (`None`).
fn reset_hook_state_after_abort(from_subxact: Option<pg_sys::SubTransactionId>) {
    let restore = SUBXACT_HOOK_STATE.with(|saved| {
        let Ok(mut saved) = saved.try_borrow_mut() else {
            return None;
        };
        let Some(aborted) = from_subxact else {
            saved.clear();
            return Some((false, 0));
        };
        let position = saved.iter().position(|state| state.subxact >= aborted)?;
        let state = &saved[position];
        let restore = (state.hook_disabled, state.hot_only_len);
        saved.truncate(position);
        Some(restore)
    });
    let Some((hook_disabled, hot_only_len)) = restore else {
        return;
    };
    DISABLE_HOOK.with(|disabled| {
        if let Ok(mut disabled) = disabled.try_borrow_mut() {
            *disabled = hook_disabled;
        }
    });
    HOT_ONLY_RELATIONS.with(|relations| {
        if let Ok(mut relations) = relations.try_borrow_mut() {
            relations.truncate(hot_only_len);
        }
    });
}

#[pgrx::pg_guard]
unsafe extern "C-unwind" fn merge_scan_xact_callback(
    event: pg_sys::XactEvent::Type,
    _arg: *mut std::ffi::c_void,
) {
    if crate::thread_guard::is_foreign() {
        return;
    }
    crate::thread_guard::apply_deferred_invalidations();
    match event {
        pg_sys::XactEvent::XACT_EVENT_ABORT | pg_sys::XactEvent::XACT_EVENT_PARALLEL_ABORT => {
            abandon_scan_states_after_abort(None);
            reset_hook_state_after_abort(None);
            reset_cold_samples_after_abort(None);
            crate::sql::cold_dml::guard::reset_after_abort();
            crate::txn_writes::reset_suppression_after_abort();
            crate::txn_writes::clear();
            crate::hooks::hydrate_on_write::release_locks();
            crate::hooks::hydrate_on_write::clear_covered();
            crate::mirror::apply::clear_fence_applied();
            crate::hooks::upsert_hydrate::clear();
        }
        pg_sys::XactEvent::XACT_EVENT_COMMIT
        | pg_sys::XactEvent::XACT_EVENT_PARALLEL_COMMIT
        | pg_sys::XactEvent::XACT_EVENT_PREPARE => {
            reset_cold_samples_after_abort(None);
            SUBXACT_HOOK_STATE.with(|saved| {
                if let Ok(mut saved) = saved.try_borrow_mut() {
                    saved.clear();
                }
            });
            crate::txn_writes::clear();
            crate::hooks::hydrate_on_write::release_locks();
            crate::hooks::hydrate_on_write::clear_covered();
            crate::mirror::apply::clear_fence_applied();
            crate::hooks::upsert_hydrate::clear();
        }
        _ => {}
    }
}

#[pgrx::pg_guard]
unsafe extern "C-unwind" fn merge_scan_subxact_callback(
    event: pg_sys::SubXactEvent::Type,
    my_subid: pg_sys::SubTransactionId,
    parent_subid: pg_sys::SubTransactionId,
    _arg: *mut std::ffi::c_void,
) {
    if crate::thread_guard::is_foreign() {
        return;
    }
    match event {
        pg_sys::SubXactEvent::SUBXACT_EVENT_START_SUB => {
            let hook_disabled = DISABLE_HOOK.with(|disabled| disabled.try_borrow().map(|d| *d).unwrap_or(false));
            let hot_only_len = HOT_ONLY_RELATIONS.with(|relations| relations.try_borrow().map(|r| r.len()).unwrap_or(0));
            SUBXACT_HOOK_STATE.with(|saved| {
                if let Ok(mut saved) = saved.try_borrow_mut() {
                    saved.push(SavedHookState { subxact: my_subid, hook_disabled, hot_only_len });
                }
            });
        }
        pg_sys::SubXactEvent::SUBXACT_EVENT_ABORT_SUB => {
            abandon_scan_states_after_abort(Some(my_subid));
            reset_hook_state_after_abort(Some(my_subid));
            reset_cold_samples_after_abort(Some(my_subid));
            crate::txn_writes::on_subxact_abort(my_subid);
            crate::hooks::upsert_hydrate::on_subxact_abort(my_subid);
            crate::hooks::hydrate_on_write::release_subxact_locks(my_subid);
        }
        pg_sys::SubXactEvent::SUBXACT_EVENT_COMMIT_SUB => {
            SUBXACT_HOOK_STATE.with(|saved| {
                if let Ok(mut saved) = saved.try_borrow_mut() {
                    saved.retain(|state| state.subxact < my_subid);
                }
            });
            crate::txn_writes::on_subxact_commit(my_subid, parent_subid);
        }
        _ => {}
    }
}

/// Runs extension-internal SQL without injecting KoldMergeScan paths.
pub fn with_custom_scan_disabled<T>(f: impl FnOnce() -> T) -> T {
    with_hook_disabled(f)
}

/// Disables the planner hook for nested catalog/SPI work.
pub(crate) fn with_hook_disabled<T>(f: impl FnOnce() -> T) -> T {
    // Restore on unwind too: a PostgreSQL ERROR raised inside `f` surfaces as a Rust panic, and
    // leaving the flag set would silently turn the merge scan off for the rest of the backend.
    struct Restore(bool);
    impl Drop for Restore {
        fn drop(&mut self) {
            DISABLE_HOOK.with(|disabled| *disabled.borrow_mut() = self.0);
        }
    }
    let _restore = DISABLE_HOOK.with(|disabled| {
        let was_disabled = *disabled.borrow();
        *disabled.borrow_mut() = true;
        Restore(was_disabled)
    });
    f()
}

#[pgrx::pg_guard]
unsafe extern "C-unwind" fn set_rel_pathlist(
    root: *mut pg_sys::PlannerInfo,
    rel: *mut pg_sys::RelOptInfo,
    rti: pg_sys::Index,
    rte: *mut pg_sys::RangeTblEntry,
) {
    if let Some(previous) = PREVIOUS_SET_REL_PATHLIST_HOOK {
        previous(root, rel, rti, rte);
    }
    if crate::thread_guard::is_foreign() {
        return;
    }
    crate::thread_guard::apply_deferred_invalidations();

    if root.is_null() || rel.is_null() || rte.is_null() {
        return;
    }
    if DISABLE_HOOK.with(|disabled| *disabled.borrow()) {
        return;
    }
    if (*rte).rtekind != pg_sys::RTEKind::RTE_RELATION {
        return;
    }
    if HOT_ONLY_RELATIONS.with(|relations| relations.borrow().contains(&(*rte).relid)) {
        return;
    }
    if (*root).parse.is_null() {
        return;
    }
    if (*(*root).parse).commandType != pg_sys::CmdType::CMD_SELECT {
        return;
    }
    if !crate::catalog::cache::managed_catalog_ready() {
        return;
    }
    if is_ri_key_share_probe(root, rti, rte) {
        return;
    }

    let table_oid = (*rte).relid;
    let managed = with_hook_disabled(|| crate::catalog::cache::is_managed_relation(table_oid));
    if !managed {
        return;
    }

    let known_manifest = with_hook_disabled(|| {
        match crate::catalog::cache::cached_manifest_planner_hint(table_oid) {
            Ok(Some(hint)) => Some(hint),
            Ok(None) => Some((0, 0)),
            Err(_) => None,
        }
    });
    // Keep PostgreSQL's original paths when the published catalog proves that
    // cold storage cannot contribute. Flush publication broadcasts a relcache
    // invalidation, so cached native plans are rebuilt before the first read
    // that can observe a newly published cold segment. Catalog errors remain
    // fail-closed and continue through KoldMergeScan.
    if known_manifest.is_some_and(|(segment_count, _)| segment_count == 0) {
        return;
    }

    let snapshot = with_hook_disabled(|| {
        crate::catalog::cache::managed_table_snapshot(table_oid)
            .ok()
            .flatten()
    });

    if let Some((_, generation)) = known_manifest {
        let cold_side_empty = with_hook_disabled(|| {
            let Some(snapshot) = snapshot.as_ref() else {
                return Ok(false);
            };
            let catalog = crate::catalog::cache::cached_migration_catalog(table_oid)?;
            let actual_clauses = pg_sys::extract_actual_clauses((*rel).baserestrictinfo, false);
            unsafe {
                cold_side_proven_empty(
                    table_oid,
                    rti,
                    snapshot,
                    &catalog,
                    actual_clauses,
                    generation,
                    std::ptr::null_mut(),
                )
            }
        })
        .unwrap_or(false);
        if cold_side_empty {
            return;
        }
    }

    // Cold data can contribute from here on. Constructs that only make sense on a
    // real heap must be refused now rather than quietly running against the hot
    // side alone (upstream #125).
    // `SELECT ... FOR UPDATE/SHARE` plans the locked table hot-only under
    // `koldstore.hydrate_on_write`: the executor hook hydrates the cold row first (and fails closed
    // if it cannot), so the lock lands on a real heap tuple.
    if row_lock_hydratable(root, rti, rte, snapshot.as_deref()) {
        return;
    }
    // `TABLESAMPLE BERNOULLI/SYSTEM` is applied by the merge scan itself (see `tablesample`): its
    // hot child must then be an unsampled scan, not the `SampleScan` PostgreSQL planned.
    let sample_fraction = if (*rte).tablesample.is_null() {
        None
    } else {
        let key_attnums = sample_key_attnums(snapshot.as_deref());
        match tablesample::sample_clause(rte, rti, &key_attnums) {
            Ok(_) => Some(tablesample::constant_fraction(rte).unwrap_or(1.0)),
            Err(reason) => refuse_cold_read_feature(
                table_oid,
                &format!("TABLESAMPLE ({reason})"),
            ),
        }
    };
    reject_unsupported_cold_read_features(root, rti, rte, table_oid);
    if sample_fraction.is_some() {
        (*rel).pathlist = std::ptr::null_mut();
        (*rel).partial_pathlist = std::ptr::null_mut();
        pg_sys::add_path(rel, pg_sys::create_seqscan_path(root, rel, (*rel).lateral_relids, 0));
    }

    let segment_count = known_manifest.map_or(0, |(segment_count, _)| segment_count);
    // Row-estimate contribution of the active cold segments (upstream #124). A cache/SPI
    // error fails open to 0 -- the pre-#124 hot-only estimate -- rather than blocking the
    // plan or guessing; this is a cost-model input, not a correctness gate.
    let stored_cold_rows = with_hook_disabled(|| {
        crate::catalog::cache::cached_cold_row_count_hint(table_oid)
    })
    .unwrap_or(0)
    .max(0) as f64;
    // The stored count includes every cold version since superseded (updated or deleted after
    // its flush, or flushed again). `koldstore.analyze_table` measures the share still live.
    let cold_row_count = match crate::guc::use_cold_statistics()
        .then(|| with_hook_disabled(|| crate::catalog::cache::cached_cold_live_share(table_oid)))
        .flatten()
    {
        Some(share) => stored_cold_rows * share,
        None => stored_cold_rows,
    };
    let primary_key_attnums = snapshot
        .as_ref()
        .map(|snap| {
            snap.primary_key_columns
                .iter()
                .map(|column| column.column_id.get())
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();
    let segment_order_attnum = snapshot
        .as_ref()
        .and_then(|snap| snap.segment_order_column_id.map(|id| id.get()));
    let actual_clauses = pg_sys::extract_actual_clauses((*rel).baserestrictinfo, false);
    let exact_full_primary_key_equality =
        qual::quals_cover_primary_key(rti, actual_clauses, &primary_key_attnums);
    let cold_total = cold_row_count;
    // The cold rows the `WHERE` clauses may match (`cold_selectivity`): open ranges against
    // the cold min/max bounds, other clauses without the hot heap's column statistics.
    let cold_row_count = cold_selectivity::estimated_cold_matches(
        root,
        rel,
        table_oid,
        known_manifest.map(|(_, generation)| generation),
        cold_row_count,
    ) * sample_fraction.unwrap_or(1.0);

    // Strategy selection and CustomPath portfolio live in `path_strategy`.
    install_path_portfolio(
        rel,
        &PortfolioInstallArgs {
            scanrelid: rti,
            primary_key_attnums,
            segment_order_attnum,
            exact_full_primary_key_equality,
            segment_count,
            cold_row_count,
            scope_key: koldstore_common::DEFAULT_SCOPE_KEY.to_string(),
        },
        &raw const PATH_METHODS,
    );

    // Join-order sizing (upstream #124, continued). `RelOptInfo.rows` -- not any
    // individual path's `.rows` -- is what `calc_joinrel_size_estimate` reads when
    // this table takes part in a join, and PostgreSQL finishes computing every base
    // rel's `.rows` (`set_base_rel_sizes`, over the whole range table) before it
    // calls `set_rel_pathlist_hook` for *any* rel (`set_base_rel_pathlists`, a
    // separate later pass) -- so a write here is not stale by the time join sizing
    // reads it a few steps later in the same planning pass.
    //
    // Deliberately not touching `rel->tuples`/`rel->pages` for this (which an
    // earlier revision of this fix considered): those feed the *native* hot child
    // paths' own per-tuple CPU cost (`cost_seqscan`/`cost_index` scale their CPU
    // term by `baserel->tuples`, the physical heap size), already computed by the
    // time this hook fires. Inflating them would inflate the hot child's own
    // reported cost by the same cold-row factor -- exactly backwards, since the hot
    // child never touches a single cold row, and for a large cold tail over a tiny
    // pruned hot heap this swing is not cosmetic (a 10-row hot scan reporting
    // millions of cost units because a sibling cold store holds a million rows).
    // Only the already-finalized `rel->rows` is adjusted here, after any native
    // paths -- and this scan's own CustomPath wrappers, which already carry their
    // own correct per-strategy row estimate from the untouched original value --
    // have been built.
    //
    // Skipped for an exact primary-key equality, matching `add_custom_wrapper`'s
    // own strategy-dependent choice: a unique-key lookup matches at most one row
    // across hot+cold, so the native estimate (already ~1) is correct as-is.
    let rows_before = (*rel).rows;
    if !exact_full_primary_key_equality && cold_row_count > 0.0 {
        (*rel).rows = pg_sys::clamp_row_est((*rel).rows + cold_row_count);
    }

    // With statistics from `koldstore.analyze_table`, `rel->tuples` counts the cold rows too.
    // The distinct counts those statistics carry are read against it: a proportional
    // `n_distinct` is multiplied by it, and `estimate_num_groups` caps a `GROUP BY`/`DISTINCT`
    // estimate at it, so with the hot row count alone a mostly-cold table could never report
    // more groups than it has hot rows. Every path above is already costed, so no hot child's
    // cost changes (see the comment on `rel->rows`).
    let leaf_statistics = cold_selectivity::cold_statistics_active(table_oid);
    if cold_total > 0.0 && leaf_statistics {
        (*rel).tuples = (*rel).tuples.max(0.0) + cold_total;
    }

    add_cold_rows_to_append_parents(root, rel, (*rel).rows - rows_before, cold_total, leaf_statistics);
}

/// Gives a partition's cold rows to the partitioned table above it (and to each level above that,
/// for sub-partitions). PostgreSQL sizes a partitioned table as the sum of its partitions' sizes
/// (`set_append_rel_size`) before any partition reaches this hook, so it counted their hot rows
/// only: a `GROUP BY` over the parent was capped at that count, and joins with it were sized from
/// it. The parent's paths are built after its partitions', so they and every later step see the
/// corrected sizes. `rel->tuples` grows when this partition or that parent has statistics from
/// `koldstore.analyze_table`, as for the partition itself.
unsafe fn add_cold_rows_to_append_parents(
    root: *mut pg_sys::PlannerInfo,
    rel: *mut pg_sys::RelOptInfo,
    added_rows: f64,
    cold_total: f64,
    leaf_statistics: bool,
) {
    if root.is_null()
        || (*root).append_rel_array.is_null()
        || (*root).simple_rel_array.is_null()
        || (*root).simple_rte_array.is_null()
        || (added_rows <= 0.0 && cold_total <= 0.0)
    {
        return;
    }
    let size = usize::try_from((*root).simple_rel_array_size).unwrap_or(0);
    let mut relid = (*rel).relid as usize;
    // Partition trees are shallow; the bound only guards against a malformed chain.
    for _ in 0..64 {
        if relid == 0 || relid >= size {
            return;
        }
        let appinfo = *(*root).append_rel_array.add(relid);
        if appinfo.is_null() {
            return;
        }
        let parent_relid = (*appinfo).parent_relid as usize;
        if parent_relid == 0 || parent_relid >= size {
            return;
        }
        let parent = *(*root).simple_rel_array.add(parent_relid);
        if parent.is_null() {
            return;
        }
        if added_rows > 0.0 {
            (*parent).rows = pg_sys::clamp_row_est((*parent).rows + added_rows);
        }
        let parent_rte = *(*root).simple_rte_array.add(parent_relid);
        let parent_statistics = !parent_rte.is_null()
            && (*parent_rte).rtekind == pg_sys::RTEKind::RTE_RELATION
            && cold_selectivity::cold_statistics_active((*parent_rte).relid);
        if cold_total > 0.0 && (leaf_statistics || parent_statistics) {
            (*parent).tuples = (*parent).tuples.max(0.0) + cold_total;
        }
        relid = parent_relid;
    }
}

/// True for the probe PostgreSQL's referential-integrity trigger runs against a referencing table
/// when a referenced row is deleted or re-keyed: `SELECT 1 FROM ONLY child x WHERE ... FOR KEY
/// SHARE OF x`. It plans hot-only, because cold children cannot be row-locked; the write guard
/// on the parent (`cold_dml::fk_guard`) refuses the change when cold children reference the key.
unsafe fn is_ri_key_share_probe(
    root: *mut pg_sys::PlannerInfo,
    rti: pg_sys::Index,
    rte: *mut pg_sys::RangeTblEntry,
) -> bool {
    if (*rte).inh || (*rte).eref.is_null() || list_len((*root).rowMarks) != 1 {
        return false;
    }
    let alias = std::ffi::CStr::from_ptr((*(*rte).eref).aliasname);
    if alias.to_bytes() != b"x" {
        return false;
    }
    let mark = list_nth_ptr((*root).rowMarks, 0).cast::<pg_sys::PlanRowMark>();
    !mark.is_null() && (*mark).rti == rti && (*mark).strength == pg_sys::LockClauseStrength::LCS_FORKEYSHARE
}

/// True for a top-level `SELECT ... FOR UPDATE/NO KEY UPDATE/SHARE/KEY SHARE` locking `rti`, while
/// `koldstore.hydrate_on_write` is on. Such a statement scans the locked table hot-only;
/// `hooks::hydrate_on_write` first hydrates the cold rows the statement's `WHERE` / join selects
/// (a deparsed single-table `WHERE`, or the probe `hooks::dml_planner` attached), and fails closed
/// when it cannot, so the lock always lands on a real heap tuple.
unsafe fn row_lock_hydratable(
    root: *mut pg_sys::PlannerInfo,
    rti: pg_sys::Index,
    rte: *mut pg_sys::RangeTblEntry,
    snapshot: Option<&koldstore_catalog::ManagedTableSnapshot>,
) -> bool {
    // A lock inside a CTE body or sub-select (`parent_root` set) is hydrated too: the executor
    // walks the statement's sub-plans for their `LockRows` nodes.
    if !crate::guc::hydrate_on_write() || (*rte).inh || snapshot.is_none() {
        return false;
    }
    let parse = (*root).parse;
    if (*parse).hasAggs
        || (*parse).hasWindowFuncs
        || (*parse).hasModifyingCTE
        || (*parse).hasRecursive
        || !(*parse).setOperations.is_null()
        || !(*parse).groupClause.is_null()
        || !(*parse).distinctClause.is_null()
    {
        return false;
    }
    // The statement's own relation (`prti == rti`), or a leaf of a partitioned/inherited parent it
    // locks through (`prti` is a parent mark); the executor hydrates each managed leaf separately.
    (0..list_len((*root).rowMarks)).any(|index| {
        let mark = list_nth_ptr((*root).rowMarks, index).cast::<pg_sys::PlanRowMark>();
        if mark.is_null() || (*mark).rti != rti {
            return false;
        }
        (*mark).prti == rti
            || (0..list_len((*root).rowMarks)).any(|other| {
                let parent = list_nth_ptr((*root).rowMarks, other).cast::<pg_sys::PlanRowMark>();
                !parent.is_null() && (*parent).rti == (*mark).prti && (*parent).isParent
            })
    })
}

/// Fails a plan before it runs when a query construct cannot be honoured over
/// hot + cold data: `TABLESAMPLE` (the sample method only ever sees the hot heap,
/// so cold rows would come back unsampled) and row-level locks
/// (`FOR UPDATE` / `FOR SHARE` need a heap `ctid` that cold rows do not have).
///
/// Only called once cold storage can contribute, so a managed table with no cold
/// data keeps its ordinary plans.
unsafe fn reject_unsupported_cold_read_features(
    root: *mut pg_sys::PlannerInfo,
    rti: pg_sys::Index,
    rte: *mut pg_sys::RangeTblEntry,
    table_oid: pg_sys::Oid,
) {
    // `TABLESAMPLE` was checked by the caller: only the supported methods get here.
    let _ = rte;
    let feature = if (0..list_len((*root).rowMarks)).any(|index| {
        let mark = list_nth_ptr((*root).rowMarks, index).cast::<pg_sys::PlanRowMark>();
        !mark.is_null() && ((*mark).rti == rti || (*mark).prti == rti)
    }) {
        Some("row-level locking (SELECT ... FOR UPDATE / NO KEY UPDATE / SHARE / KEY SHARE)")
    } else {
        None
    };
    if let Some(feature) = feature {
        refuse_cold_read_feature(table_oid, feature);
    }
}

unsafe fn refuse_cold_read_feature(table_oid: pg_sys::Oid, feature: &str) -> ! {
    pgrx::ereport!(
        pgrx::PgLogLevel::ERROR,
        pgrx::PgSqlErrorCode::ERRCODE_FEATURE_NOT_SUPPORTED,
        format!(
            "koldstore: {feature} is not supported on managed table {} while it has cold data \
             (upstream issue #125)",
            crate::txn_writes::relation_display_name(table_oid)
        ),
        "cold rows live in Parquet segments, not in the heap; run the query on a table without cold data, or select the rows first and lock them by primary key in a separate statement"
    );
    unreachable!()
}

/// The columns that identify a row across hot and cold storage (scope, then primary key), which a
/// sampled scan hashes to decide each row.
fn sample_key_attnums(snapshot: Option<&koldstore_catalog::ManagedTableSnapshot>) -> Vec<i16> {
    let Some(snapshot) = snapshot else {
        return Vec::new();
    };
    snapshot
        .scope_column_id
        .map(|id| id.get())
        .into_iter()
        .chain(snapshot.primary_key_columns.iter().map(|column| column.column_id.get()))
        .map(|attnum| attnum as i16)
        .collect()
}

#[pgrx::pg_guard]
unsafe extern "C-unwind" fn plan_custom_path(
    root: *mut pg_sys::PlannerInfo,
    rel: *mut pg_sys::RelOptInfo,
    best_path: *mut pg_sys::CustomPath,
    tlist: *mut pg_sys::List,
    clauses: *mut pg_sys::List,
    custom_plans: *mut pg_sys::List,
) -> *mut pg_sys::Plan {
    let scan =
        pg_sys::palloc0(std::mem::size_of::<pg_sys::CustomScan>()) as *mut pg_sys::CustomScan;
    if scan.is_null() {
        return std::ptr::null_mut();
    }

    let scanrelid = if rel.is_null() { 0 } else { (*rel).relid };
    let table_oid = resolve_rte_oid(root, scanrelid).unwrap_or(pg_sys::InvalidOid);
    let primary_key_attnums = with_hook_disabled(|| {
        crate::catalog::cache::managed_table_snapshot(table_oid)
            .ok()
            .flatten()
            .map(|snapshot| {
                snapshot
                    .primary_key_columns
                    .iter()
                    .map(|column| column.column_id.get())
                    .collect::<Vec<_>>()
            })
            .unwrap_or_default()
    });
    let actual_clauses = pg_sys::extract_actual_clauses(clauses, false);
    let exact_pk_lookup = (*best_path).path.param_info.is_null()
        && qual::quals_cover_primary_key(scanrelid, actual_clauses, &primary_key_attnums);
    let runtime_delegate_safe = (*best_path).path.param_info.is_null();

    let path_private = (*best_path).custom_private;
    let strategy_tag = path_strategy_tag_from_private(path_private);
    let scope_key = unsafe { scope_key_from_path_private(path_private) };
    let sort_order_id = unsafe { sort_order_id_from_path_private(path_private) };
    let leading_column_id = unsafe { leading_column_id_from_path_private(path_private) };
    let order_descending = unsafe { order_descending_from_path_private(path_private) };

    // Native hot merge (ordered + unordered hot-first) needs PK and full row
    // images from ExecProcNode even when the query SELECT list is narrow.
    // Prefer widening the native child over custom_scan_tlist: INDEX_VAR
    // rewrite against a physical custom_scan_tlist has caused
    // "variable not found in subplan target list" on Aggregate/Limit plans.
    let knn_hint = if actual_clauses.is_null() && table_oid != pg_sys::InvalidOid {
        with_hook_disabled(|| crate::catalog::cache::cached_migration_catalog(table_oid).ok())
            .and_then(|catalog| knn::plan_knn_hint(root, scanrelid, &catalog, actual_clauses))
    } else {
        None
    };

    // A sampled scan applies the sample in its own filter, after the merge; every row it returns
    // must then pass through `ExecScan`, which a hot child of the scan's own row shape ensures.
    let rte = sampled_rte(root, scanrelid);
    let mut actual_clauses = actual_clauses;
    if !rte.is_null() {
        let key_attnums = with_hook_disabled(|| {
            crate::catalog::cache::managed_table_snapshot(table_oid).ok().flatten()
        });
        match tablesample::sample_clause(rte, scanrelid, &sample_key_attnums(key_attnums.as_deref())) {
            Ok(clause) => {
                actual_clauses = pg_sys::lappend(actual_clauses, clause.cast::<c_void>());
            }
            Err(reason) => refuse_cold_read_feature(table_oid, &format!("TABLESAMPLE ({reason})")),
        }
    }
    let mut planned_children = custom_plans;
    if (matches!(
        strategy_tag,
        STRATEGY_TAG_ORDERED_PROGRESSIVE | STRATEGY_TAG_UNORDERED_HOT_FIRST
    ) || !rte.is_null())
        && !root.is_null()
        && !rel.is_null()
    {
        planned_children = widen_native_hot_children(root, rel, custom_plans);
    }

    (*scan).scan.plan.type_ = pg_sys::NodeTag::T_CustomScan;
    (*scan).scan.plan.startup_cost = (*best_path).path.startup_cost;
    (*scan).scan.plan.total_cost = (*best_path).path.total_cost;
    (*scan).scan.plan.plan_rows = (*best_path).path.rows;
    (*scan).scan.plan.targetlist = tlist;
    (*scan).scan.plan.qual = actual_clauses;
    (*scan).scan.scanrelid = scanrelid;
    (*scan).flags = (*best_path).flags;
    (*scan).custom_plans = planned_children;
    // Do not alias `qual` here: Postgres frees `custom_exprs` and `qual` separately.
    (*scan).custom_exprs = std::ptr::null_mut();
    (*scan).custom_private = serialize_custom_private(
        exact_pk_lookup,
        runtime_delegate_safe,
        strategy_tag,
        &scope_key,
        sort_order_id,
        leading_column_id,
        order_descending,
        knn_hint.as_ref(),
    );
    (*scan).custom_scan_tlist = std::ptr::null_mut();
    (*scan).custom_relids = std::ptr::null_mut();
    (*scan).methods = &raw const SCAN_METHODS;

    scan.cast::<pg_sys::Plan>()
}

/// The range-table entry of `scanrelid` when it has a `TABLESAMPLE` clause, else null.
unsafe fn sampled_rte(root: *mut pg_sys::PlannerInfo, scanrelid: pg_sys::Index) -> *mut pg_sys::RangeTblEntry {
    if root.is_null()
        || (*root).simple_rte_array.is_null()
        || scanrelid == 0
        || scanrelid as i32 >= (*root).simple_rel_array_size
    {
        return std::ptr::null_mut();
    }
    let rte = *(*root).simple_rte_array.add(scanrelid as usize);
    if rte.is_null() || (*rte).tablesample.is_null() {
        std::ptr::null_mut()
    } else {
        rte
    }
}

/// `plan` returning the full row `physical`, or `None` when it cannot (an index-only scan cannot
/// project arbitrary heap columns). A `Result` over another plan -- the gating node PostgreSQL puts
/// over a scan whose rel has a condition that uses no column of it, such as one on an outer query's
/// row (`WHERE outer.id > 0`) -- passes its input's columns through, so that input is widened
/// first: widening the `Result` alone left it projecting columns its input did not return
/// ("variable not found in subplan target list").
unsafe fn widen_plan(plan: *mut pg_sys::Plan, physical: *mut pg_sys::List) -> Option<*mut pg_sys::Plan> {
    if (*plan).type_ == pg_sys::NodeTag::T_IndexOnlyScan {
        return None;
    }
    if (*plan).type_ == pg_sys::NodeTag::T_Result && !(*plan).lefttree.is_null() {
        (*plan).lefttree = widen_plan((*plan).lefttree, physical)?;
        (*plan).targetlist = physical;
        return Some(plan);
    }
    let widened = pg_sys::change_plan_targetlist(plan, physical, (*plan).parallel_safe);
    Some(if widened.is_null() { plan } else { widened })
}

/// Widens each native-hot-merge child to a physical relation tlist.
///
/// Ordered progressive and unordered hot-first need PK (and full row images)
/// from `ExecProcNode`; a query-shaped projection like `SELECT body` would
/// omit those attributes and force SPI JSON keyset fallback.
///
/// [`IndexOnlyScan`] children are left unchanged: a physical tlist asks for
/// heap columns the index-only path cannot emit, and setrefs then fails with
/// `variable not found in subplan target list`. When the index-only tlist
/// already covers the PK (e.g. `SELECT id ORDER BY id`), [`NativeHotCursor`]
/// still opens; otherwise execution falls back to SPI JSON.
unsafe fn widen_native_hot_children(
    root: *mut pg_sys::PlannerInfo,
    rel: *mut pg_sys::RelOptInfo,
    custom_plans: *mut pg_sys::List,
) -> *mut pg_sys::List {
    if custom_plans.is_null() {
        return custom_plans;
    }
    let physical = pg_sys::build_physical_tlist(root, rel);
    if physical.is_null() {
        return custom_plans;
    }
    let len = list_len(custom_plans);
    let mut widened_list: *mut pg_sys::List = std::ptr::null_mut();
    for idx in 0..len {
        let child = list_nth_ptr(custom_plans, idx).cast::<pg_sys::Plan>();
        if child.is_null() {
            continue;
        }
        let node = widen_plan(child, physical).unwrap_or(child);
        widened_list = pg_sys::lappend(widened_list, node.cast::<c_void>());
    }
    if widened_list.is_null() {
        custom_plans
    } else {
        widened_list
    }
}

#[pgrx::pg_guard]
unsafe extern "C-unwind" fn create_custom_scan_state(
    _cscan: *mut pg_sys::CustomScan,
) -> *mut pg_sys::Node {
    let provider =
        pg_sys::palloc0(std::mem::size_of::<KoldMergeScanState>()) as *mut KoldMergeScanState;
    if provider.is_null() {
        return std::ptr::null_mut();
    }
    let state = (&raw mut (*provider).custom).cast::<pg_sys::CustomScanState>();
    (*state).ss.ps.type_ = pg_sys::NodeTag::T_CustomScanState;
    (*state).methods = &raw const EXEC_METHODS;
    (*provider).hot_probe = HotProbeState::Disabled;
    (*provider).prefetched_slot = std::ptr::null_mut();
    (*provider).init_subxact = pg_sys::GetCurrentSubTransactionId();
    #[cfg(not(feature = "pg15"))]
    {
        (*state).slotOps = &raw const pg_sys::TTSOpsVirtual;
    }
    state.cast::<pg_sys::Node>()
}

#[pgrx::pg_guard]
unsafe extern "C-unwind" fn begin_custom_scan(
    node: *mut pg_sys::CustomScanState,
    estate: *mut pg_sys::EState,
    eflags: c_int,
) {
    if node.is_null() || (*node).ss.ss_currentRelation.is_null() {
        return;
    }
    split_volatile_quals(node);
    tablesample::reset_execution_seed((*(*node).ss.ps.plan).qual);
    // Plain `EXPLAIN` may have no values for the statement's parameters.
    if eflags & (pg_sys::EXEC_FLAG_EXPLAIN_ONLY as c_int) == 0 {
        tablesample::rows_prepare(
            &raw mut (*node).ss.ps,
            (*(*node).ss.ps.plan).qual,
            (*(*node).ss.ss_currentRelation).rd_id,
        );
    }
    let sample = tablesample::system_sample((*(*node).ss.ps.plan).qual);
    let provider = KoldMergeScanState::from_custom(node);
    (*provider).system_salt = sample.as_ref().map_or(0, |sample| sample.salt);
    (*provider).rows_target = sample.as_ref().and_then(|sample| sample.rows).unwrap_or(0);
    if (*provider).rows_target > 0 {
        tablesample::rows_reset((*provider).system_salt);
    }
    // PostgreSQL attaches PlanState.instrument only after BeginCustomScan
    // returns. EState already carries the same native instrumentation request.
    let instrumentation = estate.as_ref().map_or(0, |estate| estate.es_instrument);
    let profiler = ScanProfiler::from_instrumentation(instrumentation);
    if profiler.is_enabled() {
        profile::clear_completed_explain_state(node as usize);
    }
    let scan_started = profiler.start_timer();
    if !crate::guc::enable_merge_scan() {
        pgrx::error!(
            "{CUSTOM_PATH_NAME} is required for managed-table SELECT; \
             koldstore.enable_merge_scan is off"
        );
    }

    let plan = (*node).ss.ps.plan;
    let mut release_exhausted_hot_child = false;
    if custom_private_exact_pk(plan) {
        initialize_custom_plan_children(node, estate, eflags);
        if let Some(child) = hot_child_planstate(node) {
            if !profiler.is_enabled() {
                let provider = KoldMergeScanState::from_custom(node);
                (*provider).hot_probe = HotProbeState::Pending;
                (*provider).hot_child = child;
                (*provider).eflags = eflags;
                return;
            }
            let child_slot = exec_proc_node(child);
            if !tuple_slot_is_empty(child_slot) {
                store_profiled_hot_hit(node, child_slot, profiler, scan_started);
                return;
            }
            // EXPLAIN ANALYZE probed the native child, but its miss means the
            // cold fallback now owns the real work. Drop the exhausted child
            // so PostgreSQL does not render it as the only `Plans` entry;
            // the fallback's diagnostic JSON tree then represents the actual
            // catalog, Parquet, overlay, and merge pipeline.
            release_exhausted_hot_child = true;
        }
    }

    if !profiler.is_enabled()
        && custom_private_runtime_delegate_safe(plan)
        && runtime_cold_side_proven_empty(node, estate)
    {
        initialize_custom_plan_children(node, estate, eflags);
        if let Some(child) = hot_child_planstate(node) {
            let provider = KoldMergeScanState::from_custom(node);
            (*provider).hot_probe = HotProbeState::Delegate;
            (*provider).hot_child = child;
            (*provider).eflags = eflags;
            return;
        }
    }

    if release_exhausted_hot_child {
        end_custom_plan_children(node);
    }
    initialize_fallback_scan(node, estate, eflags, profiler, scan_started);
}

/// Resolves executor parameters and proves whether the cold side is empty.
///
/// Failures stay conservative: the normal merge fallback owns user-visible
/// diagnostics and correctness when any catalog metadata is unavailable.
///
/// # Safety
///
/// `node` and `estate` must belong to the active executor invocation.
unsafe fn runtime_cold_side_proven_empty(
    node: *mut pg_sys::CustomScanState,
    estate: *mut pg_sys::EState,
) -> bool {
    if node.is_null() || estate.is_null() || (*node).ss.ss_currentRelation.is_null() {
        return false;
    }
    let table_oid = (*(*node).ss.ss_currentRelation).rd_id;
    let plan = (*node).ss.ps.plan;
    if plan.is_null() {
        return false;
    }
    let scan = plan.cast::<pg_sys::CustomScan>();
    let scanrelid = (*scan).scan.scanrelid;
    let qual = (*plan).qual;
    let params = (*estate).es_param_list_info;

    with_hook_disabled(|| {
        let snapshot = crate::catalog::cache::managed_table_snapshot(table_oid)
            .map_err(|error| error.to_string())?
            .ok_or_else(|| "managed table snapshot is unavailable".to_string())?;
        let catalog = crate::catalog::cache::cached_migration_catalog(table_oid)?;
        let manifest_generation = crate::catalog::cache::cached_manifest_planner_hint(table_oid)?
            .ok_or_else(|| "published manifest is unavailable".to_string())?
            .1;
        unsafe {
            cold_side_proven_empty(
                table_oid,
                scanrelid,
                &snapshot,
                &catalog,
                qual,
                manifest_generation,
                params,
            )
        }
    })
    .unwrap_or(false)
}

/// Stores an instrumented exact-PK hot hit for `EXPLAIN ANALYZE`.
///
/// Ordinary execution uses [`KoldMergeScanState`] instead and therefore avoids
/// allocating labels, profiles, and a thread-local hash-map entry.
///
/// # Safety
///
/// `node` and `child_slot` must belong to the active executor invocation, and
/// `child_slot` must contain the first tuple returned by the native hot child.
unsafe fn store_profiled_hot_hit(
    node: *mut pg_sys::CustomScanState,
    child_slot: *mut pg_sys::TupleTableSlot,
    profiler: ScanProfiler,
    scan_started: Option<Instant>,
) {
    let cold_profile = ColdReadProfile::empty("(none)");
    let hot_plan_label = hot_child_explain_label(node);
    let execution = profiler.finish(1, scan_started);
    #[cfg(feature = "pg_test")]
    FAST_PATH_GLOBAL_STATE_INSERTS.fetch_add(1, Ordering::Relaxed);
    SCAN_STATES.with(|states| {
        states.borrow_mut().insert(
            node as usize,
            ScanSlot::new(
                (*KoldMergeScanState::from_custom(node)).init_subxact,
                ScanExecutionState {
                    mode: ScanEmitMode::HotChild {
                        prefetched: Some(child_slot),
                    },
                    cold_profile,
                    hot_plan_label,
                    emit_path: EmitPath::HotChild,
                    execution,
                    memory: None,
                },
            ),
        );
    });
}

/// Initializes the complete hot/cold merge pipeline after fast-path rejection.
///
/// This is intentionally separate from [`begin_custom_scan`]: an
/// uninstrumented exact-PK lookup calls it only when the native hot child
/// returns no row. General predicates and instrumented scans initialize it
/// eagerly because they must inspect cold storage or expose execution metrics.
///
/// # Safety
///
/// All executor pointers must belong to the current query. The function may be
/// called at most once for a node unless its previous [`SCAN_STATES`] entry has
/// been removed.
unsafe fn initialize_fallback_scan(
    node: *mut pg_sys::CustomScanState,
    estate: *mut pg_sys::EState,
    eflags: c_int,
    mut profiler: ScanProfiler,
    scan_started: Option<Instant>,
) {
    #[cfg(feature = "pg_test")]
    FALLBACK_INITIALIZATIONS.fetch_add(1, Ordering::Relaxed);

    let table_oid = (*(*node).ss.ss_currentRelation).rd_id;
    // Plain EXPLAIN builds the scan without reading; everything else is about to
    // consult cold storage (upstream #121 fail-closed check).
    if eflags & (pg_sys::EXEC_FLAG_EXPLAIN_ONLY as c_int) == 0 {
        crate::txn_writes::enforce_before_cold_read(table_oid);
    }
    let relation_owner = (*(*node).ss.ss_currentRelation)
        .rd_rel
        .as_ref()
        .map_or(pg_sys::InvalidOid, |relation| relation.relowner);
    let plan = (*node).ss.ps.plan;
    let targetlist = if plan.is_null() {
        std::ptr::null_mut()
    } else {
        (*plan).targetlist
    };
    let qual = if plan.is_null() {
        std::ptr::null_mut()
    } else {
        (*plan).qual
    };
    let params = if estate.is_null() {
        std::ptr::null_mut()
    } else {
        (*estate).es_param_list_info
    };

    let metadata_started = profiler.start_timer();
    let (relation, catalog, snapshot) = with_hook_disabled(|| {
        let relation = crate::catalog::resolve::qualified_relation_name(table_oid)?;
        let catalog = crate::catalog::cache::cached_migration_catalog(table_oid)?;
        let snapshot = crate::catalog::cache::managed_table_snapshot(table_oid)
            .map_err(|error| error.to_string())?
            .ok_or_else(|| "managed schema has no change-log mirror".to_string())?;
        Ok::<_, String>((relation, catalog, snapshot))
    })
    .unwrap_or_else(|error| pgrx::error!("{CUSTOM_PATH_NAME} catalog lookup failed: {error}"));

    let scanrelid = plan
        .cast::<pg_sys::CustomScan>()
        .as_ref()
        .map_or(0, |scan| scan.scan.scanrelid);
    let tuple_width = unsafe { slot_attribute_count((*node).ss.ss_ScanTupleSlot) }
        .unwrap_or_else(|| pgrx::error!("{CUSTOM_PATH_NAME} scan tuple descriptor is unavailable"));
    let custom_scan = plan.cast::<pg_sys::CustomScan>();
    let mut scan_projection = unsafe {
        if !custom_scan.is_null() && !(*custom_scan).custom_scan_tlist.is_null() {
            // After setrefs, targetlist/qual Vars are INDEX_VAR against
            // custom_scan_tlist. pull_varattnos(scanrelid) would see nothing;
            // materialize the full physical row for ExecScan projection.
            physical_scan_projection(&catalog, tuple_width)
        } else {
            required_scan_projection(scanrelid, targetlist, qual, &catalog, tuple_width)
        }
    }
    .unwrap_or_else(|error| pgrx::error!("{CUSTOM_PATH_NAME} projection failed: {error}"));
    for column in &mut scan_projection.columns {
        if matches!(
            column.catalog.pg_type,
            koldstore_schema::PgType::Enum | koldstore_schema::PgType::Composite
        ) {
            // SAFETY: a syscache lookup of a column of the relation being scanned.
            column.type_oid = unsafe { pg_sys::get_atttype(table_oid, (column.slot_index + 1) as i16) };
        }
    }
    let residual = unsafe { residual_filters(scanrelid, qual, &catalog, params) };
    // Hot heap is current-state only, so PK + scope equality and PK range
    // predicates can be pushed into the SPI load. Mutable columns stay residual
    // for cold (pre-merge), but may still appear in hot_equality for post-merge
    // ExecScan. Scope pushdown matches catalog segment-index prune on the shared
    // manifest until per-scope manifests land.
    let mut source_equality_columns = snapshot
        .primary_key_columns
        .iter()
        .map(|column| column.name.as_str())
        .collect::<std::collections::HashSet<_>>();
    if let Some(scope_id) = snapshot.scope_column_id {
        if let Some(scope) = catalog.column_by_id(scope_id) {
            source_equality_columns.insert(scope.name.as_str());
        }
    }
    let pk_equality = residual
        .hot_equality
        .iter()
        .filter(|filter| source_equality_columns.contains(filter.column.as_str()))
        .cloned()
        .collect::<Vec<_>>();
    let primary_key_columns = snapshot
        .primary_key_columns
        .iter()
        .map(|column| column.name.as_str())
        .collect::<std::collections::HashSet<_>>();
    let pk_range = residual
        .hot_range
        .iter()
        .filter(|filter| primary_key_columns.contains(filter.column.as_str()))
        .cloned()
        .collect::<Vec<_>>();
    let image_columns = scan_projection.catalog_columns();
    let pk_point_lookup =
        hot::equality_covers_primary_key(&pk_equality, &snapshot.primary_key_columns);

    profiler.record_metadata(metadata_started);
    let source_inputs = execute::ScanSourceInputs {
        node,
        estate,
        eflags,
        table_oid,
        scanrelid,
        relation_owner,
        relation: &relation,
        snapshot: &snapshot,
        catalog: Arc::clone(&catalog),
        qual,
        params,
        projection: &scan_projection,
        image_columns: &image_columns,
        pk_equality: &pk_equality,
        pk_range: &pk_range,
        pk_point_lookup,
        knn: unsafe { custom_private_knn((*node).ss.ps.plan) },
        row_group_sample: unsafe { tablesample::system_sample(qual).and_then(|sample| sample.row_groups) },
    };
    let source_execution = if profiler.is_enabled() {
        unsafe { execute::execute_scan_sources(source_inputs, &mut profiler) }
    } else {
        unsafe { execute::execute_scan_sources_unprofiled(source_inputs) }
    };
    let execute::ScanSourceExecution {
        mode,
        mut cold_profile,
        emit_path,
        hot_rows,
        memory,
    } = source_execution;

    let hot_plan_label = if profiler.is_enabled() {
        hot_child_explain_label(node)
    } else {
        String::new()
    };
    cold_profile.segments_opened = cold_profile.segments.len();
    let execution = profiler.finish(hot_rows, scan_started);

    SCAN_STATES.with(|states| {
        states.borrow_mut().insert(
            node as usize,
            ScanSlot::new(
                (*KoldMergeScanState::from_custom(node)).init_subxact,
                ScanExecutionState {
                    mode,
                    cold_profile,
                    hot_plan_label,
                    emit_path,
                    execution,
                    memory: Some(memory),
                },
            ),
        );
    });
}

#[pgrx::pg_guard]
unsafe extern "C-unwind" fn exec_custom_scan(
    node: *mut pg_sys::CustomScanState,
) -> *mut pg_sys::TupleTableSlot {
    if node.is_null() {
        return std::ptr::null_mut();
    }
    loop {
        let slot = exec_custom_scan_pass(node);
        if !tuple_slot_is_empty(slot) {
            return slot;
        }
        // `SYSTEM_ROWS (n)`: a first pass over a sample that let fewer than n rows through is
        // followed by one over every row (see `tablesample::rows_needs_second_pass`).
        let provider = KoldMergeScanState::from_custom(node);
        if (*provider).rows_target <= 0
            || !tablesample::rows_needs_second_pass((*provider).system_salt, (*provider).rows_target)
        {
            return slot;
        }
        restart_scan(node);
        SCAN_STATES.with(|states| {
            if let Some(slot) = states.borrow_mut().get_mut(&(node as usize)) {
                if let ScanEmitMode::Stream { stream, .. } = &mut slot.state.get_mut().mode {
                    stream.disable_row_group_sample();
                }
            }
        });
    }
}

/// One pass of [`exec_custom_scan`].
unsafe fn exec_custom_scan_pass(node: *mut pg_sys::CustomScanState) -> *mut pg_sys::TupleTableSlot {

    // PostgreSQL's nodeCustom.c runs CHECK_FOR_INTERRUPTS immediately before
    // this provider callback. Do not duplicate that per-tuple work here.
    let provider = KoldMergeScanState::from_custom(node);
    match (*provider).hot_probe {
        HotProbeState::Pending => {
            let child = (*provider).hot_child;
            let child_slot = if child.is_null() {
                std::ptr::null_mut()
            } else {
                exec_proc_node(child)
            };
            if !tuple_slot_is_empty(child_slot) {
                (*provider).hot_probe = HotProbeState::Hit;
                if hot_child_matches_scan_tupdesc(node, child) {
                    (*provider).prefetched_slot = child_slot;
                    return pg_sys::ExecScan(
                        &raw mut (*node).ss,
                        Some(next_provider_prefetched_hot_child),
                        Some(recheck_scan_tuple),
                    );
                }
                // Query-shaped child already matches CustomScan output.
                return child_slot;
            }

            if custom_private_runtime_delegate_safe((*node).ss.ps.plan)
                && runtime_cold_side_proven_empty(node, (*node).ss.ps.state)
            {
                (*provider).hot_probe = HotProbeState::Hit;
                return std::ptr::null_mut();
            }

            (*provider).hot_probe = HotProbeState::Fallback;
            let profiler = ScanProfiler::from_instrumentation(0);
            let scan_started = profiler.start_timer();
            initialize_fallback_scan(
                node,
                (*node).ss.ps.state,
                (*provider).eflags,
                profiler,
                scan_started,
            );
        }
        HotProbeState::Hit => return std::ptr::null_mut(),
        HotProbeState::Delegate => {
            let child = (*provider).hot_child;
            if hot_child_matches_scan_tupdesc(node, child) {
                return pg_sys::ExecScan(
                    &raw mut (*node).ss,
                    Some(next_delegate_hot_child_tuple),
                    Some(recheck_scan_tuple),
                );
            }
            return if child.is_null() {
                std::ptr::null_mut()
            } else {
                exec_proc_node(child)
            };
        }
        HotProbeState::Disabled | HotProbeState::Fallback => {}
    }

    let use_child = SCAN_STATES.with(|states| {
        states
            .borrow()
            .get(&(node as usize))
            .is_some_and(|slot| matches!(slot.state.borrow().mode, ScanEmitMode::HotChild { .. }))
    });

    if use_child {
        return emit_hot_child_from_scan_state(node);
    }

    // Emitted rows are base-relation scan tuples. ExecScan applies the
    // ExprState compiled from plan.qual (including RLS/security quals), counts
    // rejected rows, and projects into ps_ResultTupleSlot.
    pg_sys::ExecScan(
        &raw mut (*node).ss,
        Some(next_scan_tuple),
        Some(recheck_scan_tuple),
    )
}

#[pgrx::pg_guard]
unsafe extern "C-unwind" fn next_scan_tuple(
    scan_state: *mut pg_sys::ScanState,
) -> *mut pg_sys::TupleTableSlot {
    if scan_state.is_null() {
        return std::ptr::null_mut();
    }
    let node = scan_state.cast::<pg_sys::CustomScanState>();
    let slot = (*scan_state).ss_ScanTupleSlot;
    if slot.is_null() {
        return std::ptr::null_mut();
    }

    let volatile_qual = (*KoldMergeScanState::from_custom(node)).volatile_qual;
    loop {
        // The fetch runs the child plan, which can raise an ERROR (a longjmp past this frame) or
        // call functions that start other merge scans, so it runs without `SCAN_STATES` borrowed:
        // only this scan's own boxed state is. `fetching` marks the fetch for an abort that
        // interrupts it.
        let key = node as usize;
        let fetch_subxact = pg_sys::GetCurrentSubTransactionId();
        let state = SCAN_STATES.with(|states| {
            let mut states = states.borrow_mut();
            let slot = states.get_mut(&key)?;
            slot.fetching = Some(fetch_subxact);
            Some(&raw const *slot.state)
        });
        // SAFETY: the box is freed only by `end_custom_scan` for this node (not while it is being
        // fetched), by a new scan at this node's address (likewise), or by an abort that ends this
        // scan, which only follows an ERROR that has already left this frame.
        let outcome = state.map(|state| (*state).borrow_mut().store_next_row(slot));
        SCAN_STATES.with(|states| {
            if let Some(slot) = states.borrow_mut().get_mut(&key) {
                slot.fetching = None;
            }
        });

        // Resolved outside every borrow so `pgrx::error!` (ereport / unwind) never longjmps while
        // one is held.
        let (prefiltered, presampled) = match outcome {
            Some(Ok(Some(flags))) => flags,
            Some(Ok(None)) | None => return std::ptr::null_mut(),
            Some(Err(error)) => {
                pgrx::error!("{CUSTOM_PATH_NAME} stream failed: {error}")
            }
        };
        let slot = stamp_table_oid(node, slot);
        let system_salt = (*KoldMergeScanState::from_custom(node)).system_salt;
        if system_salt != 0 {
            tablesample::set_presampled(system_salt, presampled);
        }
        // Volatile quals are checked here, once per row, and not by `ExecScan`: a row from the
        // native hot child has passed them there already (see `split_volatile_quals`).
        if !volatile_qual.is_null() && !prefiltered && !passes_qual(node, volatile_qual, slot) {
            continue;
        }
        return slot;
    }
}

/// Evaluates `qual` on `slot` for this scan; a rejected row is counted as removed by the filter.
unsafe fn passes_qual(
    node: *mut pg_sys::CustomScanState,
    qual: *mut pg_sys::ExprState,
    slot: *mut pg_sys::TupleTableSlot,
) -> bool {
    let econtext = (*node).ss.ps.ps_ExprContext;
    if econtext.is_null() {
        return true;
    }
    (*econtext).ecxt_scantuple = slot;
    if pg_sys::ExecQual(qual, econtext) {
        return true;
    }
    let instrument = (*node).ss.ps.instrument;
    if !instrument.is_null() {
        (*instrument).nfiltered1 += 1.0;
    }
    pg_sys::MemoryContextReset((*econtext).ecxt_per_tuple_memory);
    false
}

/// Takes the volatile clauses out of the scan's compiled qual (`ps.qual`) into a qual of their own.
///
/// `ExecScan` applies `ps.qual` to every row this scan returns, while a hot row read through the
/// native child plan has already passed the same quals there (PostgreSQL plans that child with all
/// of them). Applying a deterministic qual twice changes nothing, but a volatile one is drawn
/// again: `WHERE random() < 0.5` kept about a quarter of the hot rows. So `ps.qual` keeps the
/// deterministic clauses, and [`next_scan_tuple`] applies the volatile ones to every row except
/// those from the native child. `plan.qual`, which `EXPLAIN` shows, is unchanged.
unsafe fn split_volatile_quals(node: *mut pg_sys::CustomScanState) {
    let plan = (*node).ss.ps.plan;
    if plan.is_null() || (*plan).qual.is_null() {
        return;
    }
    let mut stable: *mut pg_sys::List = std::ptr::null_mut();
    let mut volatile: *mut pg_sys::List = std::ptr::null_mut();
    let clauses = (*plan).qual;
    for index in 0..list_len(clauses) {
        let clause = list_nth_ptr(clauses, index).cast::<pg_sys::Node>();
        if pg_sys::contain_volatile_functions(clause) {
            volatile = pg_sys::lappend(volatile, clause.cast::<c_void>());
        } else {
            stable = pg_sys::lappend(stable, clause.cast::<c_void>());
        }
    }
    if volatile.is_null() {
        return;
    }
    let parent = node.cast::<pg_sys::PlanState>();
    (*node).ss.ps.qual = pg_sys::ExecInitQual(stable, parent);
    (*KoldMergeScanState::from_custom(node)).volatile_qual = pg_sys::ExecInitQual(volatile, parent);
}

#[pgrx::pg_guard]
unsafe extern "C-unwind" fn recheck_scan_tuple(
    scan_state: *mut pg_sys::ScanState,
    slot: *mut pg_sys::TupleTableSlot,
) -> bool {
    // `ExecScan` checks an EvalPlanQual row against `ps.qual`, which no longer holds the volatile
    // quals; check those here.
    if scan_state.is_null() || slot.is_null() {
        return true;
    }
    let node = scan_state.cast::<pg_sys::CustomScanState>();
    let volatile_qual = (*KoldMergeScanState::from_custom(node)).volatile_qual;
    if volatile_qual.is_null() {
        return true;
    }
    let econtext = (*node).ss.ps.ps_ExprContext;
    if econtext.is_null() {
        return true;
    }
    (*econtext).ecxt_scantuple = slot;
    pg_sys::ExecQual(volatile_qual, econtext)
}

#[pgrx::pg_guard]
unsafe extern "C-unwind" fn end_custom_scan(node: *mut pg_sys::CustomScanState) {
    if !node.is_null() {
        let provider = KoldMergeScanState::from_custom(node);
        if !matches!(
            (*provider).hot_probe,
            HotProbeState::Pending | HotProbeState::Hit
        ) {
            // Clear slots before deleting ScanMemory: nodeCustom.c calls
            // ExecClearTuple *after* EndCustomScan.
            clear_custom_scan_slots(node);
            SCAN_STATES.with(|states| {
                let removed = states.borrow_mut().remove(&(node as usize));
                if let Some(mut scan) = removed.map(|slot| slot.state.into_inner()) {
                    if let Some(mut execution) = scan.execution.take() {
                        if scan.emit_path == EmitPath::HotChild {
                            if let Some(rows) = hot_child_instrumented_rows(node) {
                                execution.hot_rows = rows;
                                execution.merge_input_rows = rows;
                                execution.merge_output_rows = rows;
                            }
                        }
                        profile::remember_completed_explain_state(
                            node as usize,
                            profile::CompletedExplainState {
                                cold_profile: scan.cold_profile,
                                hot_plan_label: scan.hot_plan_label,
                                emit_path: scan.emit_path,
                                execution,
                            },
                        );
                    }
                    // `scan` drops here, releasing ScanMemory and buffered Datums.
                }
            });
            // Rust/Arrow arenas are outside PostgreSQL MemoryContexts. Mark a
            // trim so ExecutorEnd returns free huge pages after this query;
            // otherwise pooled idle backends keep hundreds of MB of RSS.
            crate::memory::mark_heap_trim_pending();
        }
        end_custom_plan_children(node);
    }
}

/// Initializes planned native children selected for hot-only delegation.
///
/// PostgreSQL leaves `custom_plans` initialization to the custom provider.
///
/// # Safety
///
/// `node`, `estate`, and every entry in `custom_plans` must belong to the active
/// executor invocation. The caller must invoke this at most once per node.
unsafe fn initialize_custom_plan_children(
    node: *mut pg_sys::CustomScanState,
    estate: *mut pg_sys::EState,
    eflags: c_int,
) {
    if node.is_null() || estate.is_null() || !(*node).custom_ps.is_null() {
        return;
    }
    let plan = (*node).ss.ps.plan;
    if plan.is_null() {
        return;
    }
    let custom_scan = plan.cast::<pg_sys::CustomScan>();
    let planned_children = (*custom_scan).custom_plans;
    for index in 0..list_len(planned_children) {
        let child_plan = list_nth_ptr(planned_children, index).cast::<pg_sys::Plan>();
        if child_plan.is_null() {
            continue;
        }
        let child_state = pg_sys::ExecInitNode(child_plan, estate, eflags);
        if !child_state.is_null() {
            (*node).custom_ps = pg_sys::lappend((*node).custom_ps, child_state.cast::<c_void>());
        }
    }
}

/// Ends native children initialized by [`initialize_custom_plan_children`].
///
/// # Safety
///
/// `node.custom_ps` must contain only live `PlanState` pointers owned by `node`.
unsafe fn end_custom_plan_children(node: *mut pg_sys::CustomScanState) {
    let children = (*node).custom_ps;
    for index in 0..list_len(children) {
        let child = list_nth_ptr(children, index).cast::<pg_sys::PlanState>();
        if !child.is_null() {
            pg_sys::ExecEndNode(child);
        }
    }
    (*node).custom_ps = std::ptr::null_mut();
}

#[pgrx::pg_guard]
unsafe extern "C-unwind" fn rescan_custom_scan(node: *mut pg_sys::CustomScanState) {
    if node.is_null() {
        return;
    }
    restart_scan(node);
    let provider = KoldMergeScanState::from_custom(node);
    if (*provider).rows_target > 0 {
        tablesample::rows_reset((*provider).system_salt);
    }
}

/// Rewinds the scan to its first row (for a rescan, or a second `SYSTEM_ROWS` pass).
unsafe fn restart_scan(node: *mut pg_sys::CustomScanState) {
    pg_sys::ExecScanReScan(&raw mut (*node).ss);
    if let Some(child) = hot_child_planstate(node) {
        pg_sys::ExecReScan(child);
    }
    let provider = KoldMergeScanState::from_custom(node);
    if matches!(
        (*provider).hot_probe,
        HotProbeState::Pending | HotProbeState::Hit
    ) {
        (*provider).hot_probe = HotProbeState::Pending;
    }
    SCAN_STATES.with(|states| {
        if let Some(slot) = states.borrow_mut().get_mut(&(node as usize)) {
            let scan = slot.state.get_mut();
            match &mut scan.mode {
                ScanEmitMode::Buffer { next, .. } => *next = 0,
                ScanEmitMode::Stream { stream, .. } => {
                    stream.reset();
                    scan.cold_profile.segments.clear();
                    scan.cold_profile.segments_opened = 0;
                    if let Some(memory) = scan.memory.as_mut() {
                        memory.reset();
                    }
                }
                ScanEmitMode::HotChild { prefetched } => *prefetched = None,
            }
        }
    });
}

#[pgrx::pg_guard]
unsafe extern "C-unwind" fn explain_custom_scan(
    node: *mut pg_sys::CustomScanState,
    _ancestors: *mut pg_sys::List,
    es: *mut pg_sys::ExplainState,
) {
    if node.is_null() || es.is_null() {
        return;
    }

    let plan = (*node).ss.ps.plan;
    let strategy_tag = custom_private_strategy_tag(plan);
    profile::explain_text(es, "Strategy", strategy_explain_label(strategy_tag));
    if strategy_tag == STRATEGY_TAG_ORDERED_PROGRESSIVE {
        let leading = custom_private_leading_column_id(plan);
        if leading > 0 {
            profile::explain_text(
                es,
                "Output Order",
                &format!("column_id {leading} (with primary-key tie-break)"),
            );
        }
        let order = if custom_private_order_descending(plan) {
            "DESC"
        } else {
            "ASC"
        };
        profile::explain_text(es, "Order Direction", order);
        profile::explain_text(
            es,
            "Cold Frontier Source",
            "koldstore.cold_segment_order_index",
        );
    }

    let execution_meta = if (*es).analyze {
        let active = SCAN_STATES.with(|states| {
            states.borrow().get(&(node as usize)).map(|slot| {
                let scan = slot.state.borrow();
                (
                    scan.cold_profile.clone(),
                    scan.hot_plan_label.clone(),
                    scan.emit_path,
                    scan.execution.as_deref().cloned(),
                )
            })
        });
        active.or_else(|| {
            profile::take_completed_explain_state(node as usize).map(|scan| {
                (
                    scan.cold_profile,
                    scan.hot_plan_label,
                    scan.emit_path,
                    Some(*scan.execution),
                )
            })
        })
    } else {
        None
    };
    let (cold_profile, hot_label, emit_path, mut execution) = match execution_meta {
        Some((cold_profile, hot_plan_label, emit_path, execution)) => {
            (cold_profile, hot_plan_label, emit_path, execution)
        }
        None => {
            // EXPLAIN without ANALYZE: inspect catalog metadata, but do not claim
            // that any source, overlay, or merge phase executed.
            let cold_profile = match resolve_table_oid(node).and_then(planned_cold_read_profile) {
                Ok(profile) => profile,
                Err(error) => {
                    profile::explain_text(es, "Cold Storage", &format!("unavailable: {error}"));
                    return;
                }
            };
            (
                cold_profile,
                hot_child_explain_label(node),
                EmitPath::default(),
                None,
            )
        }
    };

    if emit_path == EmitPath::HotChild {
        if let (Some(execution), Some(rows)) =
            (execution.as_mut(), hot_child_instrumented_rows(node))
        {
            execution.hot_rows = rows;
            execution.merge_input_rows = rows;
            execution.merge_output_rows = rows;
        }
    }

    if !hot_label.is_empty() {
        // Always emit the JSON tracing diagram under `KoldStore Pipeline`
        // (not `Plans`) so it coexists with a native hot child.
        if hot_child_planstate(node).is_none() {
            profile::explain_text(es, "Hot Planned Access", &hot_label);
        }
        profile::explain_visual_pipeline(
            es,
            &cold_profile,
            &hot_label,
            emit_path,
            execution.as_ref(),
        );
    }
    if let Some(execution) = execution.as_ref() {
        profile::explain_integer(es, "Mirror Tombstones", None, execution.mirror_rows as i64);
    }
    profile::explain_scan_profile(es, &cold_profile, &hot_label, emit_path, execution.as_ref());
}

pub(super) unsafe fn exec_proc_node(node: *mut pg_sys::PlanState) -> *mut pg_sys::TupleTableSlot {
    let Some(exec) = (*node).ExecProcNode else {
        return std::ptr::null_mut();
    };
    exec(node)
}

unsafe fn exec_copy_slot(dst: *mut pg_sys::TupleTableSlot, src: *mut pg_sys::TupleTableSlot) {
    if let Some(ops) = (*dst).tts_ops.as_ref() {
        if let Some(copy) = ops.copyslot {
            copy(dst, src);
            return;
        }
    }
    if let Some(ops) = (*src).tts_ops.as_ref() {
        if let Some(copy) = ops.copyslot {
            copy(dst, src);
        }
    }
}

/// Pulls the next native hot-child tuple into the CustomScan scan slot.
///
/// Used as the [`ExecScan`] access method for [`ScanEmitMode::HotChild`]. The
/// child may be tlist-widened to a physical relation image; ExecScan then
/// projects to the query target list.
#[pgrx::pg_guard]
unsafe extern "C-unwind" fn next_hot_child_tuple(
    scan_state: *mut pg_sys::ScanState,
) -> *mut pg_sys::TupleTableSlot {
    if scan_state.is_null() {
        return std::ptr::null_mut();
    }
    let node = scan_state.cast::<pg_sys::CustomScanState>();
    let slot = (*scan_state).ss_ScanTupleSlot;
    if slot.is_null() {
        return std::ptr::null_mut();
    }
    let Some(child) = hot_child_planstate(node) else {
        return std::ptr::null_mut();
    };
    let prefetched = SCAN_STATES.with(|states| {
        let mut states = states.borrow_mut();
        let scan = states.get_mut(&(node as usize))?.state.get_mut();
        match &mut scan.mode {
            ScanEmitMode::HotChild { prefetched } => prefetched.take(),
            _ => None,
        }
    });
    let child_slot = prefetched.unwrap_or_else(|| exec_proc_node(child));
    if tuple_slot_is_empty(child_slot) {
        return std::ptr::null_mut();
    }
    #[cfg(feature = "pg_test")]
    FAST_PATH_TUPLE_COPIES.fetch_add(1, Ordering::Relaxed);
    exec_copy_slot(slot, child_slot);
    stamp_table_oid(node, slot)
}

#[pgrx::pg_guard]
unsafe extern "C-unwind" fn next_delegate_hot_child_tuple(
    scan_state: *mut pg_sys::ScanState,
) -> *mut pg_sys::TupleTableSlot {
    if scan_state.is_null() {
        return std::ptr::null_mut();
    }
    let node = scan_state.cast::<pg_sys::CustomScanState>();
    let slot = (*scan_state).ss_ScanTupleSlot;
    if slot.is_null() {
        return std::ptr::null_mut();
    }
    let provider = KoldMergeScanState::from_custom(node);
    let child = (*provider).hot_child;
    if child.is_null() {
        return std::ptr::null_mut();
    }
    let child_slot = exec_proc_node(child);
    if tuple_slot_is_empty(child_slot) {
        return std::ptr::null_mut();
    }
    exec_copy_slot(slot, child_slot);
    stamp_table_oid(node, slot)
}

/// Sets `tableoid` on a scan tuple: a cold row has no heap tuple to carry it, and a copied
/// hot-child tuple does not keep it, so every row the scan returns gets the scanned relation.
unsafe fn stamp_table_oid(
    node: *mut pg_sys::CustomScanState,
    slot: *mut pg_sys::TupleTableSlot,
) -> *mut pg_sys::TupleTableSlot {
    let relation = (*node).ss.ss_currentRelation;
    if !relation.is_null() {
        (*slot).tts_tableOid = (*relation).rd_id;
    }
    // A row from the hot child is sampled by the filter (`next_scan_tuple` sets its own rows' flag).
    let system_salt = (*KoldMergeScanState::from_custom(node)).system_salt;
    if system_salt != 0 {
        tablesample::set_presampled(system_salt, false);
    }
    slot
}

/// One-shot access method for exact-PK hits that still need ExecScan projection.
#[pgrx::pg_guard]
unsafe extern "C-unwind" fn next_provider_prefetched_hot_child(
    scan_state: *mut pg_sys::ScanState,
) -> *mut pg_sys::TupleTableSlot {
    if scan_state.is_null() {
        return std::ptr::null_mut();
    }
    let node = scan_state.cast::<pg_sys::CustomScanState>();
    let slot = (*scan_state).ss_ScanTupleSlot;
    if slot.is_null() {
        return std::ptr::null_mut();
    }
    let provider = KoldMergeScanState::from_custom(node);
    let child_slot = (*provider).prefetched_slot;
    (*provider).prefetched_slot = std::ptr::null_mut();
    if tuple_slot_is_empty(child_slot) {
        return std::ptr::null_mut();
    }
    exec_copy_slot(slot, child_slot);
    stamp_table_oid(node, slot)
}

/// Emits HotChild mode rows from [`SCAN_STATES`].
///
/// Widened (relation-shaped) children go through ExecScan so plan projection
/// can narrow `SELECT body` etc. Query-shaped children passthrough.
unsafe fn emit_hot_child_from_scan_state(
    node: *mut pg_sys::CustomScanState,
) -> *mut pg_sys::TupleTableSlot {
    let child = hot_child_planstate(node).unwrap_or(std::ptr::null_mut());
    if hot_child_matches_scan_tupdesc(node, child) {
        return pg_sys::ExecScan(
            &raw mut (*node).ss,
            Some(next_hot_child_tuple),
            Some(recheck_scan_tuple),
        );
    }
    let prefetched = SCAN_STATES.with(|states| {
        let mut states = states.borrow_mut();
        let scan = states.get_mut(&(node as usize))?.state.get_mut();
        match &mut scan.mode {
            ScanEmitMode::HotChild { prefetched } => prefetched.take(),
            _ => None,
        }
    });
    prefetched.unwrap_or_else(|| {
        if child.is_null() {
            std::ptr::null_mut()
        } else {
            exec_proc_node(child)
        }
    })
}

/// True when the native child's result type matches `ss_ScanTupleSlot`.
///
/// Widened Index/Seq/Bitmap children match the relation descriptor. Unwidened
/// IndexOnlyScan children usually do not and must passthrough without
/// ExecScan re-projection.
unsafe fn hot_child_matches_scan_tupdesc(
    node: *mut pg_sys::CustomScanState,
    child: *mut pg_sys::PlanState,
) -> bool {
    if child.is_null() {
        return false;
    }
    let scan_slot = (*node).ss.ss_ScanTupleSlot;
    if scan_slot.is_null() {
        return false;
    }
    // A scan child that needs no projection (physical target list) has no result slot of its own: it
    // returns its scan slot, and the layout it produces is `ps_ResultTupleDesc`.
    let child_slot = (*child).ps_ResultTupleSlot;
    let child_desc = if child_slot.is_null() {
        (*child).ps_ResultTupleDesc
    } else {
        (*child_slot).tts_tupleDescriptor
    };
    let scan_desc = (*scan_slot).tts_tupleDescriptor;
    if scan_desc.is_null() || child_desc.is_null() {
        return false;
    }
    tupdesc_layouts_match(scan_desc, child_desc)
}

/// True when two tuple descriptors describe the same column layout: the same descriptor, or the same
/// number of columns with identical types and dropped flags.
///
/// A widened (physical-tlist) child scan produces the relation's own layout but through a descriptor
/// object of its own, so comparing descriptor *pointers* wrongly treated it as unwidened. Its raw
/// tuple was then passed through as the custom scan's output, which is only right when the query
/// selects every column in table order: any narrower projection (`SELECT id ...`) returned a tuple of
/// the wrong width.
unsafe fn tupdesc_layouts_match(left: pg_sys::TupleDesc, right: pg_sys::TupleDesc) -> bool {
    if left == right {
        return true;
    }
    if (*left).natts != (*right).natts {
        return false;
    }
    // `from_pg_unchecked` borrows the descriptor without taking a reference count.
    let left = pgrx::PgTupleDesc::from_pg_unchecked(left);
    let right = pgrx::PgTupleDesc::from_pg_unchecked(right);
    left.iter().zip(right.iter()).all(|(l, r)| {
        l.atttypid == r.atttypid && l.attisdropped == r.attisdropped && l.attlen == r.attlen && l.attbyval == r.attbyval
    })
}

pub(super) unsafe fn tuple_slot_is_empty(slot: *mut pg_sys::TupleTableSlot) -> bool {
    slot.is_null()
        || ((*slot).tts_nvalid == 0 && ((*slot).tts_flags & pg_sys::TTS_FLAG_EMPTY as u16) != 0)
}

pub(super) unsafe fn hot_child_planstate(
    node: *mut pg_sys::CustomScanState,
) -> Option<*mut pg_sys::PlanState> {
    let list = (*node).custom_ps;
    if list_len(list) < 1 {
        return None;
    }
    let child = list_nth_ptr(list, 0) as *mut pg_sys::PlanState;
    if child.is_null() {
        None
    } else {
        Some(child)
    }
}

/// Returns rows emitted by the native hot child from PostgreSQL instrumentation.
///
/// The child is instrumented whenever the parent is executing under
/// `EXPLAIN ANALYZE`, so KoldMergeScan does not need per-row bookkeeping.
unsafe fn hot_child_instrumented_rows(node: *mut pg_sys::CustomScanState) -> Option<usize> {
    let child = hot_child_planstate(node)?;
    let instrumentation = (*child).instrument.as_ref()?;
    let rows = if instrumentation.nloops > 0.0 {
        instrumentation.ntuples
    } else {
        instrumentation.tuplecount
    };
    rows.is_finite().then(|| rows.max(0.0).round() as usize)
}

unsafe fn hot_child_explain_label(node: *mut pg_sys::CustomScanState) -> String {
    let plan = (*node).ss.ps.plan;
    if plan.is_null() {
        return String::new();
    }
    let custom_scan = plan.cast::<pg_sys::CustomScan>();
    let plans = (*custom_scan).custom_plans;
    if list_len(plans) < 1 {
        return "native child".to_string();
    }
    let child = list_nth_ptr(plans, 0) as *mut pg_sys::Plan;
    if child.is_null() {
        return "native child".to_string();
    }
    match (*child).type_ {
        pg_sys::NodeTag::T_IndexScan | pg_sys::NodeTag::T_IndexOnlyScan => "Index Scan".to_string(),
        pg_sys::NodeTag::T_BitmapHeapScan => "Bitmap Heap Scan".to_string(),
        pg_sys::NodeTag::T_SeqScan => "Seq Scan".to_string(),
        _ => format!("{:?}", (*child).type_),
    }
}

/// Encodes executor-critical flags plus strategy identity as native nodes.
///
/// Layout: `[exact_pk, runtime_delegate_safe, strategy_tag, scope_key,
/// sort_order_id, leading_column_id, order_descending]`.
unsafe fn serialize_custom_private(
    exact_pk_lookup: bool,
    runtime_delegate_safe: bool,
    strategy_tag: i32,
    scope_key: &str,
    sort_order_id: i32,
    leading_column_id: i16,
    order_descending: bool,
    knn: Option<&knn::PlannedKnn>,
) -> *mut pg_sys::List {
    let exact_pk = pg_sys::makeInteger(i32::from(exact_pk_lookup));
    let runtime_delegate = pg_sys::makeInteger(i32::from(runtime_delegate_safe));
    let strategy = pg_sys::makeInteger(strategy_tag);
    let scope_node = make_pg_string(scope_key);
    let sort_order = pg_sys::makeInteger(sort_order_id);
    let leading = pg_sys::makeInteger(i32::from(leading_column_id));
    let descending = pg_sys::makeInteger(i32::from(order_descending));
    let mut private = pg_sys::lappend(std::ptr::null_mut(), exact_pk.cast::<c_void>());
    private = pg_sys::lappend(private, runtime_delegate.cast::<c_void>());
    private = pg_sys::lappend(private, strategy.cast::<c_void>());
    private = pg_sys::lappend(private, scope_node.cast::<c_void>());
    private = pg_sys::lappend(private, sort_order.cast::<c_void>());
    private = pg_sys::lappend(private, leading.cast::<c_void>());
    private = pg_sys::lappend(private, descending.cast::<c_void>());
    let (column, metric, rows, query) = knn.map_or((0, 0, 0, ""), |knn| {
        (i32::from(knn.column_id), knn.metric, knn.rows, knn.query_text.as_str())
    });
    private = pg_sys::lappend(private, pg_sys::makeInteger(column).cast::<c_void>());
    private = pg_sys::lappend(private, pg_sys::makeInteger(metric).cast::<c_void>());
    private = pg_sys::lappend(private, pg_sys::makeInteger(rows).cast::<c_void>());
    pg_sys::lappend(private, make_pg_string(query).cast::<c_void>())
}

/// Returns the nearest-neighbour hint from scan private data, when the planner found that query shape.
unsafe fn custom_private_knn(plan: *mut pg_sys::Plan) -> Option<knn::KnnHint> {
    let list = custom_private_list(plan);
    let column = list_integer_at(list, PRIVATE_KNN_COLUMN_INDEX).filter(|id| *id > 0)?;
    let metric = list_integer_at(list, PRIVATE_KNN_METRIC_INDEX)?;
    let rows = list_integer_at(list, PRIVATE_KNN_ROWS_INDEX)?;
    let query = list_cstring_at(list, PRIVATE_KNN_QUERY_INDEX)?;
    knn::KnnHint::from_private(column, metric, rows, &query)
}

/// Returns the path strategy tag from scan private data (default: general merge).
pub(super) unsafe fn custom_private_strategy_tag(plan: *mut pg_sys::Plan) -> i32 {
    list_integer_at(custom_private_list(plan), PRIVATE_STRATEGY_TAG_INDEX)
        .unwrap_or(STRATEGY_TAG_GENERAL_MERGE)
}

/// Returns the single-scope key from scan private data (default: `""`).
pub(super) unsafe fn custom_private_scope_key(plan: *mut pg_sys::Plan) -> String {
    list_cstring_at(custom_private_list(plan), PRIVATE_SCOPE_KEY_INDEX).unwrap_or_default()
}

/// Returns the catalog sort-order id from scan private data (0 if absent).
pub(super) unsafe fn custom_private_sort_order_id(plan: *mut pg_sys::Plan) -> i32 {
    list_integer_at(custom_private_list(plan), PRIVATE_SORT_ORDER_ID_INDEX).unwrap_or(0)
}

unsafe fn custom_private_leading_column_id(plan: *mut pg_sys::Plan) -> i16 {
    list_integer_at(custom_private_list(plan), PRIVATE_LEADING_COLUMN_ID_INDEX).unwrap_or(0) as i16
}

/// Returns true when ordered progressive private data advertises DESC order.
///
/// Missing/invalid private data defaults to ASC.
pub(super) unsafe fn custom_private_order_descending(plan: *mut pg_sys::Plan) -> bool {
    order_descending_flag(list_integer_at(
        custom_private_list(plan),
        PRIVATE_ORDER_DESCENDING_INDEX,
    ))
}

/// Reads the executor's exact-PK marker without allocation or JSON parsing.
unsafe fn custom_private_exact_pk(plan: *mut pg_sys::Plan) -> bool {
    list_integer_at(custom_private_list(plan), PRIVATE_EXACT_PK_INDEX).is_some_and(|v| v != 0)
}

/// Returns whether executor-time external parameters are stable across rescans.
unsafe fn custom_private_runtime_delegate_safe(plan: *mut pg_sys::Plan) -> bool {
    list_integer_at(
        custom_private_list(plan),
        PRIVATE_RUNTIME_DELEGATE_SAFE_INDEX,
    )
    .is_some_and(|v| v != 0)
}

unsafe fn custom_private_list(plan: *mut pg_sys::Plan) -> *mut pg_sys::List {
    if plan.is_null() {
        return std::ptr::null_mut();
    }
    (*plan.cast::<pg_sys::CustomScan>()).custom_private
}

unsafe fn resolve_rte_oid(
    root: *mut pg_sys::PlannerInfo,
    scanrelid: pg_sys::Index,
) -> Option<pg_sys::Oid> {
    if root.is_null() || scanrelid == 0 || (*root).parse.is_null() {
        return None;
    }
    let rte = pg_sys::list_nth((*(*root).parse).rtable, (scanrelid as i32) - 1)
        .cast::<pg_sys::RangeTblEntry>();
    if rte.is_null() {
        None
    } else {
        Some((*rte).relid)
    }
}

unsafe fn resolve_table_oid(node: *mut pg_sys::CustomScanState) -> Result<pg_sys::Oid, String> {
    if !(*node).ss.ss_currentRelation.is_null() {
        return Ok((*(*node).ss.ss_currentRelation).rd_id);
    }

    let plan = (*node).ss.ps.plan;
    if plan.is_null() {
        return Err("custom scan plan is missing".to_string());
    }
    let custom_scan = plan.cast::<pg_sys::CustomScan>();
    let scanrelid = (*custom_scan).scan.scanrelid;
    if scanrelid == 0 {
        return Err("custom scan relid is missing".to_string());
    }

    let estate = (*node).ss.ps.state;
    if estate.is_null() {
        return Err("executor state is missing".to_string());
    }
    let rte = pg_sys::list_nth((*estate).es_range_table, (scanrelid as i32) - 1)
        .cast::<pg_sys::RangeTblEntry>();
    if rte.is_null() {
        return Err("range table entry is missing".to_string());
    }
    Ok((*rte).relid)
}
