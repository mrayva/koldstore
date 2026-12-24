//! PostgreSQL planner literal extraction for merge-scan filters.
//!
//! Supports both planner `Const` nodes and bound `PARAM_EXTERN` values so
//! prepared/parameterized queries (`WHERE id = $1`) prune cold segments and
//! push equality into the hot SPI load the same way as literal SQL.

use std::ffi::{CStr, CString};

use koldstore_schema::PgType;
use pgrx::pg_sys;

/// Resolves a Const or bound Param into a typed SQL literal for SPI pushdown.
pub(super) unsafe fn typed_literal_sql(
    expr: *mut pg_sys::Expr,
    column: &koldstore_migrate::order::CatalogColumn,
    params: pg_sys::ParamListInfo,
) -> Option<String> {
    let (datum, isnull, _) = const_or_param_datum(expr, params)?;
    if isnull {
        return None;
    }
    datum_typed_sql(datum, column)
}

/// Resolves a Const or bound Param into a Sort Key V1 value for cold prune.
pub(super) unsafe fn literal_sort_key_value(
    expr: *mut pg_sys::Expr,
    column: &koldstore_migrate::order::CatalogColumn,
    params: pg_sys::ParamListInfo,
) -> Option<koldstore_sortkey::SortKeyValue> {
    let (datum, isnull, literal_type) = const_or_param_datum(expr, params)?;
    if isnull || !literal_type_readable(literal_type, column) {
        return None;
    }
    datum_to_sort_key_value(datum, column)
}

/// Whether a literal of `literal_type` can be read as a value of `column`'s type for pruning. The
/// integer, date, timestamp, uuid and numeric columns keep their existing handling (cross-width
/// integer literals included); a column with text bounds or `money` needs a literal of its own type
/// (`text`/`varchar` interchangeably, `inet`/`cidr` interchangeably), since a cross-type operator such as
/// `name = text` hands over a value with another representation.
pub(super) fn literal_type_readable(
    literal_type: pg_sys::Oid,
    column: &koldstore_migrate::order::CatalogColumn,
) -> bool {
    let column_type = column.pg_type.type_oid();
    let literal = literal_type.to_u32();
    let text_bounds = koldstore_sortkey::SortKeyType::from_type_oid_for_bounds(column_type)
        == Some(koldstore_sortkey::SortKeyType::Text);
    if !(text_bounds || column_type == 790) || literal == column_type {
        return true;
    }
    // inet and cidr share a representation; the planner folds a literal compared with a cidr column
    // into an inet constant (the operator is inet's), and an equal value prints the same either way.
    matches!((column_type, literal), (25 | 1043, 25 | 1043) | (869, 650) | (650, 869))
}

/// The elements of a constant (or bound) array as Sort Key V1 values for `column`, for
/// `col = ANY(array)` / `col IN (...)` segment pruning. NULL elements are dropped (they never equal
/// anything). `None` when the array's element type cannot be read as the column's type: integer
/// arrays of another width are accepted for any integer column (the comparison operator is a
/// cross-type one), everything else must match exactly.
pub(super) unsafe fn array_sort_key_values(
    expr: *mut pg_sys::Expr,
    column: &koldstore_migrate::order::CatalogColumn,
    params: pg_sys::ParamListInfo,
) -> Option<Vec<koldstore_sortkey::SortKeyValue>> {
    let (datum, isnull, array_type) = const_or_param_datum(expr, params)?;
    if isnull {
        return None;
    }
    let element_type = pg_sys::get_element_type(array_type);
    if element_type == pg_sys::InvalidOid {
        return None;
    }
    let column_type = column.pg_type.type_oid();
    let is_integer = |oid: u32| {
        oid == pg_sys::INT2OID.to_u32() || oid == pg_sys::INT4OID.to_u32() || oid == pg_sys::INT8OID.to_u32()
    };
    if !(element_type.to_u32() == column_type || (is_integer(column_type) && is_integer(element_type.to_u32()))) {
        return None;
    }
    let array = pg_sys::pg_detoast_datum(datum.cast_mut_ptr()).cast::<pg_sys::ArrayType>();
    if array.is_null() {
        return None;
    }
    let mut typlen: i16 = 0;
    let mut typbyval = false;
    let mut typalign: std::os::raw::c_char = 0;
    pg_sys::get_typlenbyvalalign(element_type, &mut typlen, &mut typbyval, &mut typalign);
    let mut elements: *mut pg_sys::Datum = std::ptr::null_mut();
    let mut nulls: *mut bool = std::ptr::null_mut();
    let mut count: std::os::raw::c_int = 0;
    pg_sys::deconstruct_array(
        array,
        element_type,
        i32::from(typlen),
        typbyval,
        typalign,
        &mut elements,
        &mut nulls,
        &mut count,
    );
    let count = usize::try_from(count).ok()?;
    let mut values = Vec::with_capacity(count);
    for index in 0..count {
        if *nulls.add(index) {
            continue;
        }
        values.push(datum_to_sort_key_value(*elements.add(index), column)?);
    }
    Some(values)
}

pub(crate) unsafe fn const_or_param_datum(
    expr: *mut pg_sys::Expr,
    params: pg_sys::ParamListInfo,
) -> Option<(pg_sys::Datum, bool, pg_sys::Oid)> {
    let expr = unwrap_relabel(expr);
    if expr.is_null() {
        return None;
    }
    match (*expr).type_ {
        pg_sys::NodeTag::T_Const => {
            let konst = expr.cast::<pg_sys::Const>();
            Some((
                (*konst).constvalue,
                (*konst).constisnull,
                (*konst).consttype,
            ))
        }
        pg_sys::NodeTag::T_Param => {
            let param = expr.cast::<pg_sys::Param>();
            if (*param).paramkind != pg_sys::ParamKind::PARAM_EXTERN {
                return None;
            }
            let param_id = (*param).paramid;
            if params.is_null() || param_id < 1 || param_id > (*params).numParams {
                return None;
            }
            // Prefer the fetch hook (used by some ParamListInfo owners); otherwise
            // read the inline params[] slot (libpq prepared statements).
            if let Some(fetch) = (*params).paramFetch {
                let mut workspace = pg_sys::ParamExternData::default();
                let fetched = fetch(params, param_id, false, &mut workspace);
                if fetched.is_null() {
                    return None;
                }
                Some(((*fetched).value, (*fetched).isnull, (*fetched).ptype))
            } else {
                let slot = (*params).params.as_slice((*params).numParams as usize);
                let entry = &slot[(param_id - 1) as usize];
                Some((entry.value, entry.isnull, entry.ptype))
            }
        }
        _ => None,
    }
}

unsafe fn datum_typed_sql(
    datum: pg_sys::Datum,
    column: &koldstore_migrate::order::CatalogColumn,
) -> Option<String> {
    let pg_type = column.pg_type;
    match pg_type {
        // An enum's type OID is per column and not carried here: leave the predicate to the executor.
        PgType::Enum | PgType::Composite | PgType::Money | PgType::Int4Range | PgType::Int8Range | PgType::NumRange
        | PgType::TsRange | PgType::TstzRange | PgType::DateRange | PgType::Point | PgType::Lseg | PgType::Path | PgType::Box | PgType::Polygon | PgType::Line | PgType::Circle => None,
        PgType::Bool => Some((datum.value() != 0).to_string()),
        PgType::Int2 | PgType::Int4 | PgType::Int8 => {
            pg_type.integer_sql_literal(datum.value() as i64)
        }
        PgType::Text
        | PgType::Numeric
        | PgType::Uuid
        | PgType::Jsonb
        | PgType::TextArray
        | PgType::Vector
        | PgType::Tsvector
        | PgType::Json
        | PgType::Inet
        | PgType::Cidr
        | PgType::Macaddr
        | PgType::Bpchar
        | PgType::Time
        | PgType::Timetz
        | PgType::Interval
        | PgType::Int2Array
        | PgType::Int4Array
        | PgType::Int8Array
        | PgType::Float4Array
        | PgType::Float8Array
        | PgType::NumericArray
        | PgType::UuidArray
        | PgType::BoolArray
        | PgType::DateArray
        | PgType::TimestampArray
        | PgType::TimestamptzArray
        | PgType::IntervalArray
        | PgType::Bit
        | PgType::Varbit
        | PgType::Macaddr8
        | PgType::Name
        | PgType::Oid | PgType::Xml
        | PgType::Bytea
        | PgType::Timestamptz
        | PgType::Timestamp
        | PgType::Date
        | PgType::Float4
        | PgType::Float8 => {
            // Use PostgreSQL's real output function: varlena binary formats
            // such as numeric/jsonb/arrays are not compatible with `text`.
            let mut typoutput = pg_sys::InvalidOid;
            let mut typisvarlena = false;
            let oid = column_type_oid(pg_type);
            pg_sys::getTypeOutputInfo(oid, &mut typoutput, &mut typisvarlena);
            let out = pg_sys::OidOutputFunctionCall(typoutput, datum);
            let text = cstr_owned_pfree(out)?;
            quote_sql_literal(&text)
        }
    }
}

unsafe fn quote_sql_literal(value: &str) -> Option<String> {
    let raw = CString::new(value).ok()?;
    let quoted = pg_sys::quote_literal_cstr(raw.as_ptr());
    if quoted.is_null() {
        return None;
    }
    // PostgreSQL emits the appropriate ordinary or escape-string literal for
    // the active `standard_conforming_strings` mode.
    let literal = CStr::from_ptr(quoted).to_string_lossy().into_owned();
    pg_sys::pfree(quoted.cast());
    Some(literal)
}

/// Converts a non-null Datum to a Sort Key V1 value for cold segment prune.
pub(super) unsafe fn datum_to_sort_key_value(
    datum: pg_sys::Datum,
    column: &koldstore_migrate::order::CatalogColumn,
) -> Option<koldstore_sortkey::SortKeyValue> {
    use koldstore_sortkey::SortKeyValue;

    let sort_type = koldstore_sortkey::SortKeyType::from_type_oid_for_bounds(column.pg_type.type_oid())?;
    match sort_type {
        // A text-form type (inet, name, time, ...) is stored as its output text: render the literal
        // the same way, through the column type's output function.
        // `bpchar` bounds and summaries are over the value without trailing spaces (see
        // `SortKeyType::from_type_oid_for_bounds`).
        koldstore_sortkey::SortKeyType::Text if column.pg_type == PgType::Bpchar => {
            datum_output_text(datum, pg_sys::Oid::from(column.pg_type.type_oid()))
                .map(|text| SortKeyValue::Text(text.trim_end_matches(' ').to_string()))
        }
        koldstore_sortkey::SortKeyType::Text if column.pg_type != PgType::Text => {
            datum_output_text(datum, pg_sys::Oid::from(column.pg_type.type_oid())).map(SortKeyValue::Text)
        }
        koldstore_sortkey::SortKeyType::Text => {
            let text = datum.cast_mut_ptr::<pg_sys::text>();
            if text.is_null() {
                return None;
            }
            let cstr = pg_sys::text_to_cstring(text);
            cstr_owned_pfree(cstr).map(SortKeyValue::Text)
        }
        koldstore_sortkey::SortKeyType::Numeric => {
            let mut typoutput = pg_sys::InvalidOid;
            let mut typisvarlena = false;
            pg_sys::getTypeOutputInfo(pg_sys::NUMERICOID, &mut typoutput, &mut typisvarlena);
            let out = pg_sys::OidOutputFunctionCall(typoutput, datum);
            cstr_owned_pfree(out).map(SortKeyValue::Numeric)
        }
        koldstore_sortkey::SortKeyType::Bool => Some(SortKeyValue::Bool(datum.value() != 0)),
        koldstore_sortkey::SortKeyType::Int2 => {
            let narrowed = i16::try_from(datum.value() as i64).ok()?;
            Some(SortKeyValue::Int2(narrowed))
        }
        koldstore_sortkey::SortKeyType::Int4 => {
            let narrowed = i32::try_from(datum.value() as i64).ok()?;
            Some(SortKeyValue::Int4(narrowed))
        }
        koldstore_sortkey::SortKeyType::Int8 => Some(SortKeyValue::Int8(datum.value() as i64)),
        koldstore_sortkey::SortKeyType::Date => {
            let narrowed = i32::try_from(datum.value() as i64).ok()?;
            Some(SortKeyValue::Date(narrowed))
        }
        koldstore_sortkey::SortKeyType::Timestamp => {
            Some(SortKeyValue::Timestamp(datum.value() as i64))
        }
        koldstore_sortkey::SortKeyType::Timestamptz => {
            Some(SortKeyValue::Timestamptz(datum.value() as i64))
        }
        koldstore_sortkey::SortKeyType::Uuid => {
            let mut typoutput = pg_sys::InvalidOid;
            let mut typisvarlena = false;
            let oid = column_type_oid(PgType::Uuid);
            pg_sys::getTypeOutputInfo(oid, &mut typoutput, &mut typisvarlena);
            let out = pg_sys::OidOutputFunctionCall(typoutput, datum);
            let text = cstr_owned_pfree(out)?;
            let uuid = uuid::Uuid::parse_str(&text).ok()?;
            Some(SortKeyValue::Uuid(uuid))
        }
    }
}

/// Converts a non-null Datum to a typed cell for merge-candidate / prune helpers.
pub(super) unsafe fn datum_to_cell_value(
    datum: pg_sys::Datum,
    column: &koldstore_migrate::order::CatalogColumn,
) -> Option<koldstore_common::CellValue> {
    use koldstore_common::CellValue;

    datum_cell_value(datum, column).or_else(|| {
        datum_json_value_via_output(datum, column).map(|value| CellValue::from_json(&value))
    })
}

unsafe fn datum_cell_value(
    datum: pg_sys::Datum,
    column: &koldstore_migrate::order::CatalogColumn,
) -> Option<koldstore_common::CellValue> {
    use koldstore_common::CellValue;

    match column.pg_type {
        // `xml` is a text varlena; its output function would drop a leading `<?xml ...?>`
        // declaration, so read the stored text as `xml::text` does.
        PgType::Text | PgType::Xml => {
            let text = datum.cast_mut_ptr::<pg_sys::text>();
            if text.is_null() {
                return None;
            }
            let cstr = pg_sys::text_to_cstring(text);
            let value = cstr_owned_pfree(cstr)?;
            Some(CellValue::Utf8(value))
        }
        PgType::Uuid => {
            let mut typoutput = pg_sys::InvalidOid;
            let mut typisvarlena = false;
            let oid = column_type_oid(PgType::Uuid);
            pg_sys::getTypeOutputInfo(oid, &mut typoutput, &mut typisvarlena);
            let out = pg_sys::OidOutputFunctionCall(typoutput, datum);
            let value = cstr_owned_pfree(out)?;
            Some(CellValue::Utf8(value))
        }
        PgType::Bool => Some(CellValue::Bool(datum.value() != 0)),
        PgType::Int2 => {
            let narrowed = i16::try_from(datum.value() as i64).ok()?;
            Some(CellValue::Int16(narrowed))
        }
        PgType::Int4 => {
            let narrowed = i32::try_from(datum.value() as i64).ok()?;
            Some(CellValue::Int32(narrowed))
        }
        PgType::Int8 | PgType::Money => Some(CellValue::Int64(datum.value() as i64)),
        // `float4` / `float8` datums hold the IEEE bits by value (a 64-bit build; the extension
        // supports no other).
        PgType::Float4 => Some(CellValue::Float32(f32::from_bits(datum.value() as u32))),
        PgType::Float8 => Some(CellValue::Float64(f64::from_bits(datum.value() as u64))),
        // TimestampTzADT is microseconds since the PostgreSQL epoch — the same
        // unit Sort Key V1 persists for timestamptz bounds.
        PgType::Timestamptz => Some(CellValue::TimestamptzMicros(datum.value() as i64)),
        // `Timestamp` and `DateADT` datums are PostgreSQL-epoch microseconds / days, the units the
        // cold decode and the hot SPI read use, so equality probes compare like with like.
        PgType::Timestamp => Some(CellValue::TimestampMicros(datum.value() as i64)),
        PgType::Date => {
            let narrowed = i32::try_from(datum.value() as i64).ok()?;
            Some(CellValue::DateDays(narrowed))
        }
        _ => None,
    }
}

unsafe fn datum_json_value_via_output(
    datum: pg_sys::Datum,
    column: &koldstore_migrate::order::CatalogColumn,
) -> Option<serde_json::Value> {
    if matches!(column.pg_type, PgType::Enum | PgType::Composite) {
        return None;
    }
    let mut typoutput = pg_sys::InvalidOid;
    let mut typisvarlena = false;
    let oid = column_type_oid(column.pg_type);
    pg_sys::getTypeOutputInfo(oid, &mut typoutput, &mut typisvarlena);
    let out = pg_sys::OidOutputFunctionCall(typoutput, datum);
    let text = cstr_owned_pfree(out)?;
    match column.pg_type {
        PgType::Float4 | PgType::Float8 => text
            .parse::<f64>()
            .ok()
            .map(|number| serde_json::json!(number)),
        // Keep numeric textual to preserve scale/precision; float parse would
        // lose exact decimal representation used for bound comparisons.
        PgType::Numeric => Some(serde_json::Value::String(text)),
        _ => Some(serde_json::Value::String(text)),
    }
}

/// Copies a PostgreSQL C string into a Rust `String`, then always `pfree`s it.
pub(crate) unsafe fn cstr_owned_pfree(ptr: *mut std::os::raw::c_char) -> Option<String> {
    if ptr.is_null() {
        return None;
    }
    let owned = CStr::from_ptr(ptr).to_str().ok().map(str::to_string);
    pg_sys::pfree(ptr.cast());
    owned
}

fn column_type_oid(pg_type: PgType) -> pg_sys::Oid {
    match pg_type {
        PgType::Vector => vector_type_oid(),
        _ => pg_sys::Oid::from(pg_type.type_oid()),
    }
}

/// pgvector's `vector` type OID: assigned by `CREATE EXTENSION vector`, so resolved by name.
pub(crate) fn vector_type_oid() -> pg_sys::Oid {
    let name = c"vector";
    // SAFETY: `TypenameGetTypid` only reads the C string and the syscache.
    let oid = unsafe { pg_sys::TypenameGetTypid(name.as_ptr()) };
    if oid == pg_sys::InvalidOid {
        pgrx::error!("the `vector` type is not installed: CREATE EXTENSION vector");
    }
    oid
}

/// Renders `datum` of type `oid` with the type's output function.
pub(crate) unsafe fn datum_output_text(datum: pg_sys::Datum, oid: pg_sys::Oid) -> Option<String> {
    if let Some(text) = reg_oid_text(datum, oid) {
        return text;
    }
    let mut typoutput = pg_sys::InvalidOid;
    let mut typisvarlena = false;
    pg_sys::getTypeOutputInfo(oid, &mut typoutput, &mut typisvarlena);
    // An interval's text form follows the session's IntervalStyle; ISO 8601 is stable and `interval_in`
    // accepts it under every style, so a stored value reads back identically.
    // Dates and timestamps likewise follow DateStyle; ISO output parses back under every style, and a
    // timestamptz carries its UTC offset, so the instant survives any TimeZone. Array, range and
    // composite output call the element/field output functions, so the same styles apply to them.
    // Geometric coordinates and float4[]/float8[] elements are floats, whose digits follow extra_float_digits; > 0 is the shortest
    // text that parses back to the same bits.
    // A container type (composite, range, multirange or array, also behind a domain) may hold any of
    // these, so it gets all three; one holding `money` is also rendered under `lc_monetary = C`
    // (`with_c_monetary`), which the read side uses too.
    let container = is_container_type(oid);
    let (saved_interval, saved_date, saved_digits) =
        (pg_sys::IntervalStyle, pg_sys::DateStyle, pg_sys::extra_float_digits);
    if container || oid == pg_sys::INTERVALOID || oid == pg_sys::INTERVALARRAYOID {
        pg_sys::IntervalStyle = pg_sys::INTSTYLE_ISO_8601 as _;
    }
    // The timestamp/date range types (tsrange, tstzrange, daterange) print their bounds the same way.
    let range_oid = matches!(oid.to_u32(), 3908 | 3910 | 3912);
    if container
        || range_oid
        || matches!(
            oid,
            pg_sys::DATEARRAYOID | pg_sys::TIMESTAMPARRAYOID | pg_sys::TIMESTAMPTZARRAYOID
        )
    {
        pg_sys::DateStyle = pg_sys::USE_ISO_DATES as _;
    }
    if container
        || matches!(oid, pg_sys::FLOAT4ARRAYOID | pg_sys::FLOAT8ARRAYOID)
        || matches!(oid.to_u32(), 600 | 601 | 602 | 603 | 604 | 628 | 718)
    {
        pg_sys::extra_float_digits = 1;
    }
    // A composite or array holding reg* values (fields, elements, nested) prints them as OIDs, as
    // `reg_oid_text` does for a top-level one; the rest of its text is what its output function prints.
    let call = || {
        if container && type_contains_reg(oid) {
            reg_aware_text(datum, oid, 0)
        } else {
            cstr_owned_pfree(pg_sys::OidOutputFunctionCall(typoutput, datum))
        }
    };
    let text = if container && type_contains_money(oid) {
        with_c_monetary(call)
    } else {
        call()
    };
    (pg_sys::IntervalStyle, pg_sys::DateStyle, pg_sys::extra_float_digits) =
        (saved_interval, saved_date, saved_digits);
    text
}

/// The object-identifier alias types: regproc, regprocedure, regoper, regoperator, regclass, regtype,
/// regrole, regnamespace, regconfig, regdictionary, regcollation.
const REG_TYPE_OIDS: [u32; 11] = [24, 2202, 2203, 2204, 2205, 2206, 4096, 4089, 3734, 3769, 4191];

/// The text of a reg* value (or array of them, also behind domains) as its numeric OID: `{16384,16390}`
/// rather than object names. A name depends on `search_path` and changes when the object is renamed;
/// the OID is what the heap stores, and every reg* input function accepts a plain number, so the value
/// reads back exactly. `None` when `oid` is not such a type.
unsafe fn reg_oid_text(datum: pg_sys::Datum, oid: pg_sys::Oid) -> Option<Option<String>> {
    let base = pg_sys::getBaseType(oid);
    if REG_TYPE_OIDS.contains(&base.to_u32()) {
        return Some(Some((datum.value() as u32).to_string()));
    }
    let element = pg_sys::get_element_type(base);
    if element == pg_sys::InvalidOid
        || !REG_TYPE_OIDS.contains(&pg_sys::getBaseType(element).to_u32())
    {
        return None;
    }
    // reg* and oid share their representation: relabel a private copy of the array as oid[] so
    // array_out prints its elements with oidout.
    let copy = pg_sys::pg_detoast_datum_copy(datum.cast_mut_ptr::<pg_sys::varlena>())
        .cast::<pg_sys::ArrayType>();
    (*copy).elemtype = pg_sys::OIDOID;
    let mut typoutput = pg_sys::InvalidOid;
    let mut typisvarlena = false;
    pg_sys::getTypeOutputInfo(pg_sys::OIDARRAYOID, &mut typoutput, &mut typisvarlena);
    let text = cstr_owned_pfree(pg_sys::OidOutputFunctionCall(
        typoutput,
        pg_sys::Datum::from(copy.cast::<core::ffi::c_void>()),
    ));
    pg_sys::pfree(copy.cast());
    Some(text)
}

/// Whether `oid`, looked through domains, is a composite, range, multirange or array type: one whose
/// text form is built from other types' output functions.
pub(crate) unsafe fn is_container_type(oid: pg_sys::Oid) -> bool {
    let base = pg_sys::getBaseType(oid);
    matches!(pg_sys::get_typtype(base) as u8, b'c' | b'r' | b'm')
        || pg_sys::get_element_type(base) != pg_sys::InvalidOid
}

type TypeCache = std::cell::RefCell<std::collections::HashMap<u32, bool>>;

thread_local! {
    static CONTAINS_MONEY: TypeCache = std::cell::RefCell::new(std::collections::HashMap::new());
    static CONTAINS_REG: TypeCache = std::cell::RefCell::new(std::collections::HashMap::new());
}

/// Whether a value of type `oid` holds, anywhere (through domains, array elements, range or multirange
/// bounds and composite fields, recursively), a base type for which `is_target` holds. Cached per
/// backend in `cache`.
unsafe fn type_contains(
    cache: &'static std::thread::LocalKey<TypeCache>,
    oid: pg_sys::Oid,
    is_target: fn(u32) -> bool,
) -> bool {
    if let Some(cached) = cache.with(|cache| cache.borrow().get(&oid.to_u32()).copied()) {
        return cached;
    }
    let found = contains_walk(oid, 0, is_target);
    cache.with(|cache| {
        let mut cache = cache.borrow_mut();
        if cache.len() >= 1024 {
            cache.clear();
        }
        cache.insert(oid.to_u32(), found);
    });
    found
}

/// Whether a value of type `oid` can hold a `money` value anywhere: the type itself, or (through
/// domains) an array element, a range or multirange bound, or a composite field, recursively.
/// `money` text follows `lc_monetary`, so such a value is stored and read under a fixed locale.
/// Cached per backend.
pub(crate) unsafe fn type_contains_money(oid: pg_sys::Oid) -> bool {
    // money (CASHOID)
    type_contains(&CONTAINS_MONEY, oid, |base| base == 790)
}

/// Whether a value of type `oid` can hold a reg* value anywhere (see [`type_contains_money`]).
unsafe fn type_contains_reg(oid: pg_sys::Oid) -> bool {
    type_contains(&CONTAINS_REG, oid, |base| REG_TYPE_OIDS.contains(&base))
}

unsafe fn contains_walk(oid: pg_sys::Oid, depth: u32, is_target: fn(u32) -> bool) -> bool {
    if depth > 32 {
        return true; // unreasonably deep: assume yes, the safe answer
    }
    let base = pg_sys::getBaseType(oid);
    if is_target(base.to_u32()) {
        return true;
    }
    match pg_sys::get_typtype(base) as u8 {
        b'c' => {
            let tupdesc = pg_sys::lookup_rowtype_tupdesc(base, -1);
            let found = pgrx::PgTupleDesc::from_pg_unchecked(tupdesc)
                .iter()
                .any(|attribute| !attribute.is_dropped() && contains_walk(attribute.atttypid, depth + 1, is_target));
            pg_sys::DecrTupleDescRefCount(tupdesc);
            found
        }
        b'r' => contains_walk(pg_sys::get_range_subtype(base), depth + 1, is_target),
        b'm' => contains_walk(pg_sys::get_multirange_range(base), depth + 1, is_target),
        _ => {
            let element = pg_sys::get_element_type(base);
            element != pg_sys::InvalidOid && contains_walk(element, depth + 1, is_target)
        }
    }
}

/// The text of `datum` (of type `oid`) with every reg* value inside it printed as its numeric OID:
/// composites and arrays that can hold one are printed here, quoted exactly as `record_out` and
/// `array_out` quote; any other value (a field or element without reg*, or a range or multirange,
/// whose bounds are never reg* for the built-in types) by its own output function. Every reg* input
/// function accepts a plain number, so the composite's and array's input read it back unchanged.
unsafe fn reg_aware_text(datum: pg_sys::Datum, oid: pg_sys::Oid, depth: u32) -> Option<String> {
    let base = pg_sys::getBaseType(oid);
    if REG_TYPE_OIDS.contains(&base.to_u32()) {
        return Some((datum.value() as u32).to_string());
    }
    if depth < 32 && type_contains_reg(base) {
        if pg_sys::get_typtype(base) as u8 == b'c' {
            return Some(composite_reg_text(datum, depth));
        }
        if pg_sys::get_element_type(base) != pg_sys::InvalidOid {
            return Some(array_reg_text(datum, depth));
        }
    }
    let mut typoutput = pg_sys::InvalidOid;
    let mut typisvarlena = false;
    pg_sys::getTypeOutputInfo(oid, &mut typoutput, &mut typisvarlena);
    cstr_owned_pfree(pg_sys::OidOutputFunctionCall(typoutput, datum))
}

/// `record_out` of a composite datum, with its fields printed by [`reg_aware_text`].
unsafe fn composite_reg_text(datum: pg_sys::Datum, depth: u32) -> String {
    let header = pg_sys::pg_detoast_datum(datum.cast_mut_ptr::<pg_sys::varlena>())
        .cast::<pg_sys::HeapTupleHeaderData>();
    let type_id = (*header).t_choice.t_datum.datum_typeid;
    let typmod = (*header).t_choice.t_datum.datum_typmod;
    let tupdesc = pg_sys::lookup_rowtype_tupdesc(type_id, typmod);
    let natts = usize::try_from((*tupdesc).natts).unwrap_or(0);
    let mut tuple: pg_sys::HeapTupleData = std::mem::zeroed();
    tuple.t_len = pg_sys::varsize_any(header.cast()) as u32;
    tuple.t_data = header;
    let mut values = vec![pg_sys::Datum::from(0_usize); natts];
    let mut nulls = vec![false; natts];
    pg_sys::heap_deform_tuple(&mut tuple, tupdesc, values.as_mut_ptr(), nulls.as_mut_ptr());
    let mut out = String::from("(");
    let mut first = true;
    for (index, attribute) in pgrx::PgTupleDesc::from_pg_unchecked(tupdesc).iter().enumerate() {
        if attribute.is_dropped() {
            continue;
        }
        if !first {
            out.push(',');
        }
        first = false;
        if nulls[index] {
            continue;
        }
        let text = reg_aware_text(values[index], attribute.atttypid, depth + 1).unwrap_or_default();
        // record_out: quote an empty string and anything with a quote, backslash, parenthesis, comma
        // or space; inside quotes, double the quotes and backslashes.
        let quote = text.is_empty()
            || text
                .bytes()
                .any(|b| matches!(b, b'"' | b'\\' | b'(' | b')' | b',') || b.is_ascii_whitespace() || b == 0x0b);
        if quote {
            out.push('"');
        }
        for ch in text.chars() {
            if ch == '"' || ch == '\\' {
                out.push(ch);
            }
            out.push(ch);
        }
        if quote {
            out.push('"');
        }
    }
    out.push(')');
    pg_sys::DecrTupleDescRefCount(tupdesc);
    out
}

/// `array_out` of an array datum, with its elements printed by [`reg_aware_text`]. Its elements are
/// reg* values or composites (the only element types that can hold one), whose delimiter is `,`.
unsafe fn array_reg_text(datum: pg_sys::Datum, depth: u32) -> String {
    let array = pg_sys::pg_detoast_datum(datum.cast_mut_ptr::<pg_sys::varlena>()).cast::<pg_sys::ArrayType>();
    let ndim = usize::try_from((*array).ndim).unwrap_or(0);
    let element_type = (*array).elemtype;
    // The dimensions, then the lower bounds, follow the fixed `ArrayType` header.
    let dims_ptr = array
        .cast::<u8>()
        .add(std::mem::size_of::<pg_sys::ArrayType>())
        .cast::<i32>();
    let dims: Vec<i32> = (0..ndim).map(|d| dims_ptr.add(d).read_unaligned()).collect();
    let lower: Vec<i32> = (0..ndim).map(|d| dims_ptr.add(ndim + d).read_unaligned()).collect();
    if ndim == 0 || dims.iter().any(|&d| d <= 0) {
        return "{}".to_string();
    }
    let (mut typlen, mut typbyval, mut typalign) = (0_i16, false, 0 as std::os::raw::c_char);
    pg_sys::get_typlenbyvalalign(element_type, &mut typlen, &mut typbyval, &mut typalign);
    let mut elements: *mut pg_sys::Datum = std::ptr::null_mut();
    let mut nulls: *mut bool = std::ptr::null_mut();
    let mut count = 0;
    pg_sys::deconstruct_array(
        array,
        element_type,
        i32::from(typlen),
        typbyval,
        typalign,
        &mut elements,
        &mut nulls,
        &mut count,
    );
    let mut out = String::new();
    if lower.iter().any(|&lb| lb != 1) {
        for d in 0..ndim {
            out.push_str(&format!("[{}:{}]", lower[d], lower[d] + dims[d] - 1));
        }
        out.push('=');
    }
    let mut next = 0_usize;
    let total = usize::try_from(count).unwrap_or(0);
    array_reg_level(&mut out, &dims, 0, &mut next, total, elements, nulls, element_type, depth);
    if !elements.is_null() {
        pg_sys::pfree(elements.cast());
    }
    if !nulls.is_null() {
        pg_sys::pfree(nulls.cast());
    }
    out
}

#[allow(clippy::too_many_arguments)]
unsafe fn array_reg_level(
    out: &mut String,
    dims: &[i32],
    level: usize,
    next: &mut usize,
    total: usize,
    elements: *mut pg_sys::Datum,
    nulls: *mut bool,
    element_type: pg_sys::Oid,
    depth: u32,
) {
    out.push('{');
    for position in 0..dims[level] {
        if position > 0 {
            out.push(',');
        }
        if level + 1 < dims.len() {
            array_reg_level(out, dims, level + 1, next, total, elements, nulls, element_type, depth);
            continue;
        }
        let index = *next;
        *next += 1;
        if index >= total || *nulls.add(index) {
            out.push_str("NULL");
            continue;
        }
        let text = reg_aware_text(*elements.add(index), element_type, depth + 1).unwrap_or_default();
        // array_out: quote an empty string, `NULL`, and anything with a quote, backslash, brace,
        // delimiter or space; inside quotes, backslash-escape quotes and backslashes.
        let quote = text.is_empty()
            || text.eq_ignore_ascii_case("NULL")
            || text
                .bytes()
                .any(|b| matches!(b, b'"' | b'\\' | b'{' | b'}' | b',') || b.is_ascii_whitespace() || b == 0x0b);
        if quote {
            out.push('"');
        }
        for ch in text.chars() {
            if ch == '"' || ch == '\\' {
                out.push('\\');
            }
            out.push(ch);
        }
        if quote {
            out.push('"');
        }
    }
    out.push('}');
}

/// Runs `f` with `lc_monetary = C`, restored afterwards (also on error, by transaction abort).
pub(crate) unsafe fn with_c_monetary<T>(f: impl FnOnce() -> T) -> T {
    let nest = pg_sys::NewGUCNestLevel();
    pg_sys::set_config_option(
        c"lc_monetary".as_ptr(),
        c"C".as_ptr(),
        pg_sys::GucContext::PGC_USERSET,
        pg_sys::GucSource::PGC_S_SESSION,
        pg_sys::GucAction::GUC_ACTION_SAVE,
        true,
        0,
        false,
    );
    let result = f();
    pg_sys::AtEOXact_GUC(true, nest);
    result
}

pub(crate) unsafe fn unwrap_relabel(expr: *mut pg_sys::Expr) -> *mut pg_sys::Expr {
    if expr.is_null() {
        return expr;
    }
    if (*expr).type_ == pg_sys::NodeTag::T_RelabelType {
        let relabel = expr.cast::<pg_sys::RelabelType>();
        (*relabel).arg.cast::<pg_sys::Expr>()
    } else {
        expr
    }
}

pub(crate) unsafe fn list_node_pointers(list: *mut pg_sys::List) -> Vec<*mut std::ffi::c_void> {
    if list.is_null() {
        return Vec::new();
    }
    let len = usize::try_from((*list).length).unwrap_or(0);
    (0..len)
        .map(|index| (*(*list).elements.add(index)).ptr_value)
        .collect::<Vec<_>>()
}
