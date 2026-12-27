//! `TABLESAMPLE BERNOULLI` / `SYSTEM` over hot + cold data.
//!
//! PostgreSQL's sample methods only see the heap, so a sampled scan of a managed table with cold
//! data is planned as an ordinary merge scan over an unsampled sequential-scan child, and the
//! sample becomes one more clause of the merge scan's own filter:
//!
//! ```text
//! koldstore.tablesample_keep(hash(primary key, seed), percent)
//! ```
//!
//! The clause is applied once to every row the merge returns, after hot rows have hidden their
//! cold versions, so a sampled-out hot row can never let a stale cold version through. Each row is
//! kept with probability `percent / 100`, decided by a hash of its key: `REPEATABLE (seed)` gives
//! the same sample on every run, also after rows move from the heap to cold storage. Without
//! `REPEATABLE`, each execution draws its own seed (see [`reset_execution_seed`]).
//!
//! `SYSTEM`, which PostgreSQL samples by heap page, samples cold data by Parquet row group: a
//! streamed cold read opens only `percent` per cent of each segment's row groups and returns all
//! their rows, which `koldstore.tablesample_keep_system` then lets through (see [`set_presampled`]).
//! When a key may have several cold versions, the newer row groups that may hold a newer version
//! of a sampled key are read too, as delete markers only (see `ColdRowStream::enable_row_group_sample`).
//! Hot rows, and cold rows when the key bounds that needs are missing (user-scoped tables), are
//! sampled row by row as above.
//!
//! `SYSTEM_ROWS (n)` (`tsm_system_rows`) becomes a sub-query ordered by `random()` with `LIMIT n`
//! (see `write_sources::wrap_rows_sample`). When n is a constant, its scan first reads a `SYSTEM`
//! sample sized for about 2n rows (`koldstore.tablesample_keep_rows`); only when that returns
//! fewer than n rows does the scan run again over every row, leaving out those it returned
//! already (see [`rows_needs_second_pass`]), so the sub-query still gets n rows whenever the table
//! has them.

use std::cell::RefCell;
use std::collections::{HashMap, HashSet};
use std::os::raw::c_void;

use pgrx::pg_sys;

use super::pg_list::{list_len, list_nth_ptr, make_pg_string};

const KEEP_FUNCTION: &str = "tablesample_keep";
const SEED_FUNCTION: &str = "tablesample_seed";
const SYSTEM_KEEP_FUNCTION: &str = "tablesample_keep_system";
const ROWS_LIMIT_FUNCTION: &str = "tablesample_rows_limit";
const ROWS_KEEP_FUNCTION: &str = "tablesample_keep_rows";
const ROWS_KEEP_ARGUMENTS: [pg_sys::Oid; 4] = [pg_sys::INT8OID, pg_sys::FLOAT4OID, pg_sys::INT8OID, pg_sys::INT8OID];
/// Rows a `SYSTEM_ROWS (n)` scan's first pass aims for: twice n, and at least this many more.
const ROWS_SAMPLE_SLACK: f64 = 1000.0;

thread_local! {
    /// The seed of the current execution of each sampled scan without `REPEATABLE`, by the
    /// random salt its plan carries.
    static EXECUTION_SEEDS: RefCell<HashMap<i64, i64>> = RefCell::new(HashMap::new());
    /// For each `SYSTEM` scan, by its salt: whether the row it last returned came from a cold read
    /// limited to sampled row groups, and so is already in the sample.
    static PRESAMPLED: RefCell<HashMap<i64, bool>> = RefCell::new(HashMap::new());
    /// For each `SYSTEM_ROWS` scan, by its salt: its pass (see [`tablesample_keep_rows`]).
    static ROWS_PASSES: RefCell<HashMap<i64, RowsPass>> = RefCell::new(HashMap::new());
}

/// The state of one `SYSTEM_ROWS (n)` scan.
#[derive(Default)]
struct RowsPass {
    /// The scan is reading every row, after a first pass that returned fewer than n.
    second: bool,
    /// Rows the first pass let through.
    kept: i64,
    /// The key hashes of those rows, which the second pass leaves out (at most n of them: past n,
    /// no second pass is needed).
    hashes: HashSet<i64>,
    /// The first pass sampled every row (100 per cent): a second pass could add nothing.
    complete: bool,
}

/// Whether `rte` samples with a method this module supports.
pub(super) unsafe fn supported(rte: *mut pg_sys::RangeTblEntry) -> bool {
    let clause = (*rte).tablesample;
    !clause.is_null()
        && list_len((*clause).args) == 1
        && (matches!((*clause).tsmhandler.to_u32(), pg_sys::F_BERNOULLI | pg_sys::F_SYSTEM)
            || is_rows_sample(clause))
}

/// Whether `clause` is the `SYSTEM_ROWS (n)` clause [`rows_sample_clause`] left on the table inside
/// the sub-query that samples it. `tsm_system_rows` takes no `REPEATABLE`, which the parser
/// refuses, so a `REPEATABLE` value marks it.
pub(super) unsafe fn is_rows_sample(clause: *mut pg_sys::TableSampleClause) -> bool {
    is_system_rows(clause) && !(*clause).repeatable.is_null()
}

/// For the table inside a `SYSTEM_ROWS (n)` sub-query: a copy of `clause` marked to be sampled by
/// the merge scan in two passes (see the module documentation), or `None` when n is not a
/// constant, the table has a key column without a hash function, or the support function is
/// missing; the table is then read whole.
pub(super) unsafe fn rows_sample_clause(
    clause: *mut pg_sys::TableSampleClause,
    relation: pg_sys::Oid,
) -> Option<*mut pg_sys::TableSampleClause> {
    if !is_system_rows(clause) || !(*clause).repeatable.is_null() {
        return None;
    }
    let rows = rows_constant(clause)?;
    if rows < 0 || function_oid(ROWS_KEEP_FUNCTION, &ROWS_KEEP_ARGUMENTS).is_err() {
        return None;
    }
    let snapshot = super::with_hook_disabled(|| {
        crate::catalog::cache::managed_table_snapshot(relation).ok().flatten()
    })?;
    let key_attnums = super::sample_key_attnums(Some(&snapshot));
    if key_attnums.is_empty() || key_attnums.iter().any(|&attnum| hash_proc(relation, attnum).is_none()) {
        return None;
    }
    let marked = pg_sys::copyObjectImpl(clause.cast::<c_void>()).cast::<pg_sys::TableSampleClause>();
    (*marked).repeatable = pg_sys::makeConst(
        pg_sys::FLOAT8OID,
        -1,
        pg_sys::InvalidOid,
        8,
        pg_sys::Datum::from(0.0_f64.to_bits()),
        false,
        true,
    )
    .cast();
    Some(marked)
}

/// `SYSTEM_ROWS (n)`'s n when it is a constant (`10` is parsed as a cast of an integer to bigint,
/// folded here).
unsafe fn rows_constant(clause: *mut pg_sys::TableSampleClause) -> Option<i64> {
    let argument = list_nth_ptr((*clause).args, 0).cast::<pg_sys::Node>();
    if argument.is_null() {
        return None;
    }
    let copy = pg_sys::copyObjectImpl(argument.cast::<c_void>()).cast::<pg_sys::Node>();
    int8_constant(pg_sys::eval_const_expressions(std::ptr::null_mut(), copy))
}

/// The percentage of a `SYSTEM_ROWS (rows)` scan's first pass: enough for about twice `rows` of
/// the table's estimated hot and cold rows.
unsafe fn rows_percent(relation: pg_sys::Oid, rows: i64) -> f32 {
    let cold = super::with_hook_disabled(|| crate::catalog::cache::cached_cold_row_count_hint(relation))
        .unwrap_or(0)
        .max(0) as f64;
    // Windows bindgen may already type this as i32; keep the cast for Linux/macOS.
    #[allow(clippy::unnecessary_cast)]
    let class = pg_sys::SearchSysCache1(pg_sys::SysCacheIdentifier::RELOID as i32, pg_sys::Datum::from(relation));
    let hot = if class.is_null() {
        0.0
    } else {
        let form = pg_sys::GETSTRUCT(class).cast::<pg_sys::FormData_pg_class>();
        let tuples = f64::from((*form).reltuples).max(0.0);
        pg_sys::ReleaseSysCache(class);
        tuples
    };
    let total = cold + hot;
    if total <= 0.0 {
        return 100.0;
    }
    let percent = 100.0 * (2.0 * rows as f64 + ROWS_SAMPLE_SLACK) / total;
    percent.clamp(0.0, 100.0) as f32
}

/// The extended hash function of `relation`'s column `attnum`'s type, if it has one.
unsafe fn hash_proc(relation: pg_sys::Oid, attnum: i16) -> Option<pg_sys::Oid> {
    let type_oid = pg_sys::get_atttype(relation, attnum);
    let cache = pg_sys::lookup_type_cache(pg_sys::getBaseType(type_oid), pg_sys::TYPECACHE_HASH_EXTENDED_PROC as i32);
    let proc = if cache.is_null() { pg_sys::InvalidOid } else { (*cache).hash_extended_proc };
    (proc != pg_sys::InvalidOid).then_some(proc)
}

/// The sampled fraction, when the percentage is a valid constant: used to scale row estimates.
pub(super) unsafe fn constant_fraction(rte: *mut pg_sys::RangeTblEntry) -> Option<f64> {
    let clause = (*rte).tablesample;
    if clause.is_null() || list_len((*clause).args) != 1 {
        return None;
    }
    let argument = list_nth_ptr((*clause).args, 0).cast::<pg_sys::Node>();
    if argument.is_null() || (*argument).type_ != pg_sys::NodeTag::T_Const {
        return None;
    }
    let constant = argument.cast::<pg_sys::Const>();
    if (*constant).constisnull || (*constant).consttype != pg_sys::FLOAT4OID {
        return None;
    }
    let percent = f64::from(f32::from_bits((*constant).constvalue.value() as u32));
    (0.0..=100.0).contains(&percent).then_some(percent / 100.0)
}

/// Builds the sampling clause for the merge scan of `rte` (relation `scanrelid`), keyed by
/// `key_attnums`. Returns an error, for the caller to refuse the query with, when a key column's
/// type has no hash function or the extension's support functions are missing.
pub(super) unsafe fn sample_clause(
    rte: *mut pg_sys::RangeTblEntry,
    scanrelid: pg_sys::Index,
    key_attnums: &[i16],
) -> Result<*mut pg_sys::Expr, String> {
    let clause = (*rte).tablesample;
    if clause.is_null() || !supported(rte) {
        return Err("sample methods other than BERNOULLI, SYSTEM and SYSTEM_ROWS".to_string());
    }
    if key_attnums.is_empty() {
        return Err("a table without a primary key".to_string());
    }
    let keep = function_oid(KEEP_FUNCTION, &[pg_sys::INT8OID, pg_sys::FLOAT4OID])?;
    let rows_sample = is_rows_sample(clause);
    let mut hash: *mut pg_sys::Expr = if (*clause).repeatable.is_null() || rows_sample {
        let seed = function_oid(SEED_FUNCTION, &[pg_sys::INT8OID])?;
        let salt = pg_sys::pg_prng_uint64(&raw mut pg_sys::pg_global_prng_state) as i64;
        function_call(seed, pg_sys::INT8OID, &[int8_const(salt)], pg_sys::InvalidOid)
    } else {
        let repeatable = pg_sys::copyObjectImpl((*clause).repeatable.cast::<c_void>()).cast::<pg_sys::Expr>();
        function_call(
            pg_sys::Oid::from(pg_sys::F_HASHFLOAT8EXTENDED),
            pg_sys::INT8OID,
            &[repeatable, int8_const(0)],
            pg_sys::InvalidOid,
        )
    };
    let hash = key_hash_chain((*rte).relid, scanrelid as i32, key_attnums, hash)?;
    if rows_sample {
        let keep_rows = function_oid(ROWS_KEEP_FUNCTION, &ROWS_KEEP_ARGUMENTS)?;
        let rows = rows_constant(clause)
            .ok_or_else(|| "a SYSTEM_ROWS row count that is not a constant".to_string())?;
        let percent = float4_const(rows_percent((*rte).relid, rows));
        let salt = int8_const(random_i64());
        return Ok(function_call(
            keep_rows,
            pg_sys::BOOLOID,
            &[hash, percent, salt, int8_const(rows)],
            pg_sys::InvalidOid,
        ));
    }
    let percent = pg_sys::copyObjectImpl(list_nth_ptr((*clause).args, 0)).cast::<pg_sys::Expr>();
    if (*clause).tsmhandler.to_u32() == pg_sys::F_SYSTEM {
        let keep_system =
            function_oid(SYSTEM_KEEP_FUNCTION, &[pg_sys::INT8OID, pg_sys::FLOAT4OID, pg_sys::INT8OID])?;
        let salt = int8_const(random_i64());
        return Ok(function_call(keep_system, pg_sys::BOOLOID, &[hash, percent, salt], pg_sys::InvalidOid));
    }
    Ok(function_call(keep, pg_sys::BOOLOID, &[hash, percent], pg_sys::InvalidOid))
}

/// `hash_n(column_n, ... hash_1(column_1, seed))` over `key_attnums` of `relation`, scanned as
/// range-table entry `varno`, with each column type's extended hash function.
unsafe fn key_hash_chain(
    relation: pg_sys::Oid,
    varno: i32,
    key_attnums: &[i16],
    seed: *mut pg_sys::Expr,
) -> Result<*mut pg_sys::Expr, String> {
    let mut hash = seed;
    for &attnum in key_attnums {
        let mut type_oid = pg_sys::InvalidOid;
        let mut typmod = -1;
        let mut collation = pg_sys::InvalidOid;
        pg_sys::get_atttypetypmodcoll(relation, attnum, &mut type_oid, &mut typmod, &mut collation);
        let cache = pg_sys::lookup_type_cache(
            pg_sys::getBaseType(type_oid),
            pg_sys::TYPECACHE_HASH_EXTENDED_PROC as i32,
        );
        let hash_proc = if cache.is_null() { pg_sys::InvalidOid } else { (*cache).hash_extended_proc };
        if hash_proc == pg_sys::InvalidOid {
            return Err(format!(
                "a primary key column (attribute {attnum}) whose type has no hash function"
            ));
        }
        let column = pg_sys::makeVar(varno, attnum, type_oid, typmod, collation, 0);
        hash = function_call(hash_proc, pg_sys::INT8OID, &[column.cast(), hash], collation);
    }
    Ok(hash)
}

/// Whether `clause` samples with `tsm_system_rows`' `SYSTEM_ROWS (n)`.
pub(super) unsafe fn is_system_rows(clause: *mut pg_sys::TableSampleClause) -> bool {
    if clause.is_null() || list_len((*clause).args) != 1 {
        return false;
    }
    let handler = (*clause).tsmhandler;
    if pg_sys::get_func_rettype(handler) != pg_sys::TSM_HANDLEROID {
        return false;
    }
    let name = pg_sys::get_func_name(handler);
    !name.is_null() && std::ffi::CStr::from_ptr(name).to_bytes() == b"system_rows"
}

/// The row count of a `SYSTEM_ROWS (n)` clause, checked when the query runs as
/// `tsm_system_rows` checks it (`koldstore.tablesample_rows_limit(n)`).
pub(super) unsafe fn rows_limit(clause: *mut pg_sys::TableSampleClause) -> Result<*mut pg_sys::Expr, String> {
    let limit_function = function_oid(ROWS_LIMIT_FUNCTION, &[pg_sys::INT8OID])?;
    let rows = pg_sys::copyObjectImpl(list_nth_ptr((*clause).args, 0)).cast::<pg_sys::Expr>();
    Ok(function_call(limit_function, pg_sys::INT8OID, &[rows], pg_sys::InvalidOid))
}

/// `random()`, the order `SYSTEM_ROWS` takes its rows in.
pub(super) unsafe fn random_call() -> *mut pg_sys::Expr {
    function_call(pg_sys::Oid::from(pg_sys::F_RANDOM_), pg_sys::FLOAT8OID, &[], pg_sys::InvalidOid)
}

/// A `SYSTEM` sampling clause found in a scan's filter: the salt its rows are flagged by, and the
/// row-group sample for its cold reads when the percentage and seed are known when the scan
/// starts (a constant percentage; a constant `REPEATABLE` value or none).
pub(super) struct SystemSample {
    pub(super) salt: i64,
    pub(super) row_groups: Option<koldstore_parquet::RowGroupSample>,
    /// `SYSTEM_ROWS (n)`'s n (see [`rows_needs_second_pass`]).
    pub(super) rows: Option<i64>,
}

/// Finds the `SYSTEM` sampling clause in `qual` (after [`reset_execution_seed`] ran for it).
pub(super) unsafe fn system_sample(qual: *mut pg_sys::List) -> Option<SystemSample> {
    let keep_system =
        function_oid(SYSTEM_KEEP_FUNCTION, &[pg_sys::INT8OID, pg_sys::FLOAT4OID, pg_sys::INT8OID]).ok();
    let keep_rows = function_oid(ROWS_KEEP_FUNCTION, &ROWS_KEEP_ARGUMENTS).ok();
    let seed_function = function_oid(SEED_FUNCTION, &[pg_sys::INT8OID]).ok()?;
    for index in 0..list_len(qual) {
        let node = list_nth_ptr(qual, index).cast::<pg_sys::Node>();
        let (arguments, rows) = if let Some(arguments) =
            keep_system.and_then(|function| function_arguments(node, function, 3))
        {
            (arguments, None)
        } else if let Some(arguments) = keep_rows.and_then(|function| function_arguments(node, function, 4)) {
            let rows = int8_constant(arguments[3])?;
            (arguments, Some(rows))
        } else {
            continue;
        };
        let salt = int8_constant(arguments[2])?;
        // A second `SYSTEM_ROWS` pass reads every row group.
        if rows.is_some() && ROWS_PASSES.with(|passes| passes.borrow().get(&salt).is_some_and(|pass| pass.second)) {
            return Some(SystemSample { salt, row_groups: None, rows });
        }
        let fraction = float4_constant(arguments[1])
            .filter(|percent| (0.0..=100.0).contains(percent))
            .map(|percent| f64::from(percent) / 100.0);
        let seed = chain_seed(arguments[0], seed_function);
        let row_groups = fraction
            .zip(seed)
            .map(|(fraction, seed)| koldstore_parquet::RowGroupSample::new(seed, fraction));
        return Some(SystemSample { salt, row_groups, rows });
    }
    None
}

/// The seed at the end of a key-hash chain (`hash_n(column_n, ... hash_1(column_1, seed))`).
unsafe fn chain_seed(mut node: *mut pg_sys::Node, seed_function: pg_sys::Oid) -> Option<u64> {
    for _ in 0..64 {
        if node.is_null() || (*node).type_ != pg_sys::NodeTag::T_FuncExpr {
            return None;
        }
        let call = node.cast::<pg_sys::FuncExpr>();
        let arguments = (0..list_len((*call).args))
            .map(|index| list_nth_ptr((*call).args, index).cast::<pg_sys::Node>())
            .collect::<Vec<_>>();
        if (*call).funcid == seed_function {
            let salt = int8_constant(*arguments.first()?)?;
            return Some(tablesample_seed(salt) as u64);
        }
        if (*call).funcid.to_u32() == pg_sys::F_HASHFLOAT8EXTENDED {
            let repeatable = *arguments.first()?;
            if repeatable.is_null() || (*repeatable).type_ != pg_sys::NodeTag::T_Const {
                return None;
            }
            let constant = repeatable.cast::<pg_sys::Const>();
            if (*constant).constisnull {
                return None;
            }
            return Some(((*constant).constvalue.value() as u64) ^ 0x5157_4d50_4c45_u64);
        }
        node = *arguments.get(1)?;
    }
    None
}

unsafe fn function_arguments(
    node: *mut pg_sys::Node,
    function: pg_sys::Oid,
    count: i32,
) -> Option<Vec<*mut pg_sys::Node>> {
    if node.is_null() || (*node).type_ != pg_sys::NodeTag::T_FuncExpr {
        return None;
    }
    let call = node.cast::<pg_sys::FuncExpr>();
    if (*call).funcid != function || list_len((*call).args) != count {
        return None;
    }
    Some((0..count).map(|index| list_nth_ptr((*call).args, index).cast()).collect())
}

unsafe fn int8_constant(node: *mut pg_sys::Node) -> Option<i64> {
    if node.is_null() || (*node).type_ != pg_sys::NodeTag::T_Const {
        return None;
    }
    let constant = node.cast::<pg_sys::Const>();
    ((*constant).consttype == pg_sys::INT8OID && !(*constant).constisnull)
        .then(|| (*constant).constvalue.value() as i64)
}

unsafe fn float4_constant(node: *mut pg_sys::Node) -> Option<f32> {
    if node.is_null() || (*node).type_ != pg_sys::NodeTag::T_Const {
        return None;
    }
    let constant = node.cast::<pg_sys::Const>();
    ((*constant).consttype == pg_sys::FLOAT4OID && !(*constant).constisnull)
        .then(|| f32::from_bits((*constant).constvalue.value() as u32))
}

/// Records, for the `SYSTEM` scan with `salt`, whether the row it is about to return came from a
/// cold read limited to sampled row groups. Called for every row, just before `ExecScan` checks
/// the scan's filter.
pub(super) fn set_presampled(salt: i64, presampled: bool) {
    PRESAMPLED.with(|flags| {
        flags.borrow_mut().insert(salt, presampled);
    });
}

/// Starts the first pass of the `SYSTEM_ROWS` scan with `salt` (when it begins or is rescanned).
pub(super) fn rows_reset(salt: i64) {
    ROWS_PASSES.with(|passes| {
        passes.borrow_mut().insert(salt, RowsPass::default());
    });
}

/// At the end of a `SYSTEM_ROWS (rows)` scan's first pass: whether it let fewer than `rows` rows
/// through, out of a sample of less than the whole table, so that the scan must run again over
/// every row. Starts that second pass, in which [`tablesample_keep_rows`] lets through every row
/// but those the first pass did. False once the second pass has started.
pub(super) fn rows_needs_second_pass(salt: i64, rows: i64) -> bool {
    ROWS_PASSES.with(|passes| {
        let mut passes = passes.borrow_mut();
        let pass = passes.entry(salt).or_default();
        if pass.second || pass.complete || pass.kept >= rows {
            return false;
        }
        pass.second = true;
        true
    })
}

/// Draws a fresh seed for each sampling clause without `REPEATABLE` in `qual`: called when a scan
/// starts, so each execution of a cached plan samples anew.
pub(super) unsafe fn reset_execution_seed(qual: *mut pg_sys::List) {
    let Ok(seed_oid) = function_oid(SEED_FUNCTION, &[pg_sys::INT8OID]) else {
        return;
    };
    let mut salts = Vec::new();
    for index in 0..list_len(qual) {
        collect_salts(list_nth_ptr(qual, index).cast(), seed_oid, &mut salts);
    }
    if salts.is_empty() {
        return;
    }
    EXECUTION_SEEDS.with(|seeds| {
        let mut seeds = seeds.borrow_mut();
        for salt in salts {
            seeds.insert(salt, random_i64());
        }
    });
}

unsafe fn collect_salts(node: *mut pg_sys::Node, seed_oid: pg_sys::Oid, salts: &mut Vec<i64>) {
    if node.is_null() || (*node).type_ != pg_sys::NodeTag::T_FuncExpr {
        return;
    }
    let call = node.cast::<pg_sys::FuncExpr>();
    if (*call).funcid == seed_oid && list_len((*call).args) == 1 {
        let argument = list_nth_ptr((*call).args, 0).cast::<pg_sys::Node>();
        if !argument.is_null() && (*argument).type_ == pg_sys::NodeTag::T_Const {
            let constant = argument.cast::<pg_sys::Const>();
            if !(*constant).constisnull {
                salts.push((*constant).constvalue.value() as i64);
            }
        }
        return;
    }
    for index in 0..list_len((*call).args) {
        collect_salts(list_nth_ptr((*call).args, index).cast(), seed_oid, salts);
    }
}

fn random_i64() -> i64 {
    // SAFETY: PostgreSQL's backend-global generator, seeded at backend start.
    unsafe { pg_sys::pg_prng_uint64(&raw mut pg_sys::pg_global_prng_state) as i64 }
}

unsafe fn function_oid(name: &str, argument_types: &[pg_sys::Oid]) -> Result<pg_sys::Oid, String> {
    let mut names = pg_sys::lappend(std::ptr::null_mut(), make_pg_string("koldstore").cast::<c_void>());
    names = pg_sys::lappend(names, make_pg_string(name).cast::<c_void>());
    let oid = pg_sys::LookupFuncName(
        names,
        argument_types.len() as i32,
        argument_types.as_ptr(),
        true,
    );
    if oid == pg_sys::InvalidOid {
        Err(format!(
            "function koldstore.{name} is missing; run SELECT koldstore.sync_sql_objects(dry_run => false)"
        ))
    } else {
        Ok(oid)
    }
}

unsafe fn function_call(
    function: pg_sys::Oid,
    result_type: pg_sys::Oid,
    arguments: &[*mut pg_sys::Expr],
    input_collation: pg_sys::Oid,
) -> *mut pg_sys::Expr {
    let mut list: *mut pg_sys::List = std::ptr::null_mut();
    for argument in arguments {
        list = pg_sys::lappend(list, argument.cast::<c_void>());
    }
    pg_sys::makeFuncExpr(
        function,
        result_type,
        list,
        pg_sys::InvalidOid,
        input_collation,
        pg_sys::CoercionForm::COERCE_EXPLICIT_CALL,
    )
    .cast()
}

unsafe fn float4_const(value: f32) -> *mut pg_sys::Expr {
    pg_sys::makeConst(
        pg_sys::FLOAT4OID,
        -1,
        pg_sys::InvalidOid,
        4,
        pg_sys::Datum::from(value.to_bits()),
        false,
        true,
    )
    .cast()
}

unsafe fn int8_const(value: i64) -> *mut pg_sys::Expr {
    pg_sys::makeConst(
        pg_sys::INT8OID,
        -1,
        pg_sys::InvalidOid,
        8,
        pg_sys::Datum::from(value),
        false,
        true,
    )
    .cast()
}

/// Whether a row whose key hashes to `key_hash` is in a `percent` per cent sample.
/// `key_hash` is null only when the `REPEATABLE` seed was null.
#[pgrx::pg_extern(immutable, parallel_safe, schema = "koldstore", name = "tablesample_keep")]
fn tablesample_keep(key_hash: Option<i64>, percent: Option<f32>) -> bool {
    let Some(percent) = percent else {
        pgrx::ereport!(
            pgrx::PgLogLevel::ERROR,
            pgrx::PgSqlErrorCode::ERRCODE_INVALID_TABLESAMPLE_ARGUMENT,
            "TABLESAMPLE parameter cannot be null"
        );
        unreachable!()
    };
    if percent.is_nan() || !(0.0..=100.0).contains(&percent) {
        pgrx::ereport!(
            pgrx::PgLogLevel::ERROR,
            pgrx::PgSqlErrorCode::ERRCODE_INVALID_TABLESAMPLE_ARGUMENT,
            "sample percentage must be between 0 and 100"
        );
    }
    let Some(key_hash) = key_hash else {
        pgrx::ereport!(
            pgrx::PgLogLevel::ERROR,
            pgrx::PgSqlErrorCode::ERRCODE_INVALID_TABLESAMPLE_REPEAT,
            "TABLESAMPLE REPEATABLE parameter cannot be null"
        );
        unreachable!()
    };
    sample_position(key_hash as u64) < f64::from(percent) / 100.0
}

/// `SYSTEM`'s clause: a row a sampled cold read returned is in the sample already (see
/// [`set_presampled`]); any other row is decided like [`tablesample_keep`]'s.
#[pgrx::pg_extern(stable, parallel_safe, schema = "koldstore", name = "tablesample_keep_system")]
fn tablesample_keep_system(key_hash: Option<i64>, percent: Option<f32>, salt: i64) -> bool {
    let presampled = PRESAMPLED.with(|flags| flags.borrow().get(&salt).copied().unwrap_or(false));
    if presampled {
        // Still check the arguments, so an invalid one fails whatever rows come first.
        validate_percent(percent);
        return true;
    }
    tablesample_keep(key_hash, percent)
}

/// `SYSTEM_ROWS (rows)`'s clause on the merged table (see the module documentation). First pass:
/// [`tablesample_keep_system`]'s decision at `percent`, remembering the rows let through; second
/// pass (see [`rows_needs_second_pass`]): every row the first pass did not let through.
#[pgrx::pg_extern(stable, parallel_safe, schema = "koldstore", name = "tablesample_keep_rows")]
fn tablesample_keep_rows(key_hash: Option<i64>, percent: Option<f32>, salt: i64, rows: i64) -> bool {
    let second = ROWS_PASSES.with(|passes| passes.borrow().get(&salt).is_some_and(|pass| pass.second));
    let key = key_hash.unwrap_or(0);
    if second {
        return ROWS_PASSES.with(|passes| passes.borrow().get(&salt).is_none_or(|pass| !pass.hashes.contains(&key)));
    }
    let keep = tablesample_keep_system(key_hash, percent, salt);
    ROWS_PASSES.with(|passes| {
        let mut passes = passes.borrow_mut();
        let pass = passes.entry(salt).or_default();
        pass.complete = percent.is_some_and(|percent| percent >= 100.0);
        if keep {
            pass.kept += 1;
            if !pass.complete && (pass.hashes.len() as i64) < rows {
                pass.hashes.insert(key);
            }
        }
    });
    keep
}

/// The row count of `SYSTEM_ROWS (rows)`, checked as `tsm_system_rows` checks it.
#[pgrx::pg_extern(immutable, parallel_safe, schema = "koldstore", name = "tablesample_rows_limit")]
fn tablesample_rows_limit(rows: Option<i64>) -> i64 {
    match rows {
        None => {
            pgrx::ereport!(
                pgrx::PgLogLevel::ERROR,
                pgrx::PgSqlErrorCode::ERRCODE_INVALID_TABLESAMPLE_ARGUMENT,
                "TABLESAMPLE parameter cannot be null"
            );
            0
        }
        Some(rows) if rows < 0 => {
            pgrx::ereport!(
                pgrx::PgLogLevel::ERROR,
                pgrx::PgSqlErrorCode::ERRCODE_INVALID_TABLESAMPLE_ARGUMENT,
                "sample size must not be negative"
            );
            0
        }
        Some(rows) => rows,
    }
}

fn validate_percent(percent: Option<f32>) {
    match percent {
        None => pgrx::ereport!(
            pgrx::PgLogLevel::ERROR,
            pgrx::PgSqlErrorCode::ERRCODE_INVALID_TABLESAMPLE_ARGUMENT,
            "TABLESAMPLE parameter cannot be null"
        ),
        Some(percent) if percent.is_nan() || !(0.0..=100.0).contains(&percent) => pgrx::ereport!(
            pgrx::PgLogLevel::ERROR,
            pgrx::PgSqlErrorCode::ERRCODE_INVALID_TABLESAMPLE_ARGUMENT,
            "sample percentage must be between 0 and 100"
        ),
        Some(_) => {}
    }
}

/// The seed for the current execution of the sampled scan whose plan carries `salt`.
#[pgrx::pg_extern(stable, parallel_safe, schema = "koldstore", name = "tablesample_seed")]
fn tablesample_seed(salt: i64) -> i64 {
    EXECUTION_SEEDS.with(|seeds| *seeds.borrow_mut().entry(salt).or_insert_with(random_i64))
}

/// Maps a key hash to `[0, 1)`, after one more mixing round (splitmix64's finalizer) so a hash
/// function with weak high bits still spreads evenly.
fn sample_position(hash: u64) -> f64 {
    let mut mixed = hash;
    mixed = (mixed ^ (mixed >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    mixed = (mixed ^ (mixed >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    mixed ^= mixed >> 31;
    (mixed >> 11) as f64 / (1_u64 << 53) as f64
}

#[cfg(test)]
mod tests {
    use super::sample_position;

    #[test]
    fn sample_positions_spread_evenly_over_consecutive_hashes() {
        let rows = 100_000_u64;
        let kept = (0..rows).filter(|hash| sample_position(*hash) < 0.1).count();
        assert!((9_000..11_000).contains(&kept), "kept {kept} of {rows}");
        assert!((0..rows).all(|hash| (0.0..1.0).contains(&sample_position(hash))));
    }
}
