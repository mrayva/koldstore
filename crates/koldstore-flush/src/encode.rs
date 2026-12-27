//! Mirror-row streaming encoder: typed rows → Arrow chunks.
//!
//! SPI fetch stays in `pg_koldstore`; this module owns the PG-free encode loop.
//! Post-flush cleanup uses a seq-range DELETE (see `cleanup::plan_seq_range_cleanup`)
//! so this path no longer materializes per-row cleanup JSON.
//!
//! Ordered flush relies on PostgreSQL `ORDER BY order_key, PK…, seq` plus a matching
//! keyset page cursor so this crate never accumulates the full pass in a `Vec`.

use koldstore_common::{CellValue, ColumnRef, QualifiedTableName, SqlParamType, SqlStatement};
use koldstore_parquet::{
    CleanColdRecordBatchBuilder, ColdMetadataColumn, ColdRecordBatch, FlushMirrorRow, PgColumn,
    SegmentSplitPolicy, SortingColumnSpec, StreamingParquetSegmentWriter, WriterOptions,
    add_key_columns_to_value_summary, extract_packed_segment_metadata, supports_value_summary,
};

use crate::write::FlushWriteChunk;

/// Builds Parquet writer options (stats + Bloom) for one encode pass.
#[must_use]
pub fn writer_options_from_encode_input(input: &StreamEncodeInput) -> WriterOptions {
    WriterOptions {
        compression: input.compression.clone(),
        row_group_size: input.row_group_size.max(1),
        data_page_row_count_limit: input.data_page_row_count_limit,
        bloom_filter_false_positive_rate: input.bloom_filter_false_positive_rate,
        ..WriterOptions::default()
    }
    .with_statistics_columns(
        [ColdMetadataColumn::Seq.name()]
            .into_iter()
            .chain(input.primary_key_columns.iter().map(String::as_str))
            .chain(
                input
                    .indexed_columns
                    .iter()
                    .map(|column| column.name.as_str()),
            ),
    )
    .with_bloom_filter_columns(
        input
            .bloom_filter_columns
            .iter()
            .cloned()
            .chain(input.primary_key_columns.iter().cloned()),
    )
    // Numeric is stored as text: its row groups' numeric-order bounds go into the footer.
    .with_numeric_bound_columns(
        input
            .parquet_columns
            .iter()
            .filter(|column| column.pg_type == koldstore_parquet::PgType::Numeric && !input.legacy_footer_statistics)
            .map(|column| column.name.clone()),
    )
    .with_legacy_footer_statistics(input.legacy_footer_statistics)
}

/// Input for one streaming flush encode pass.
#[derive(Debug, Clone, PartialEq)]
pub struct StreamEncodeInput {
    /// Managed user table.
    pub table: QualifiedTableName,
    /// Mirror table for the managed table.
    pub mirror: QualifiedTableName,
    /// Primary-key column names.
    pub primary_key_columns: Vec<String>,
    /// SPI bind types aligned with [`Self::primary_key_columns`] (ordered keyset).
    pub primary_key_param_types: Vec<SqlParamType>,
    /// Application column names in catalog order.
    pub base_column_names: Vec<String>,
    /// Parquet schema columns.
    pub parquet_columns: Vec<PgColumn>,
    /// Indexed columns tracked for segment stats.
    pub indexed_columns: Vec<ColumnRef>,
    /// Columns that receive native Parquet Bloom filters (must include PK).
    pub bloom_filter_columns: Vec<String>,
    /// Active cold schema version.
    pub schema_version: u32,
    /// Maximum selected mirror `seq`.
    pub max_seq: i64,
    /// Maximum rows per Parquet segment file.
    pub max_rows_per_file: usize,
    /// SPI page size for mirror fetches (≤ [`crate::FLUSH_MIRROR_FETCH_BATCH_SIZE`]).
    pub fetch_batch_size: i64,
    /// Optional compressed-byte target for each Parquet segment.
    pub target_file_size_bytes: Option<u64>,
    /// Parquet compression codec.
    pub compression: String,
    /// Rows encoded per streaming row group.
    pub row_group_size: usize,
    /// Optional row cap per Parquet data page.
    pub data_page_row_count_limit: Option<usize>,
    /// Optional false-positive probability for Parquet Bloom filters.
    pub bloom_filter_false_positive_rate: Option<f64>,
    /// When set, mirror fetch is restricted to these operation codes.
    pub mirror_ops: Option<Vec<i16>>,
    /// Predicate move policy: boolean SQL over alias `hot` live rows must satisfy.
    pub row_filter: Option<String>,
    /// Ask PostgreSQL to return rows ordered by mirror `order_key`, then PK, then seq.
    pub sort_by_order_key: bool,
    /// Application column name for [`Self::sort_by_order_key`] (Parquet sort metadata).
    pub order_key_column: Option<String>,
    /// Position of the scope column in [`Self::base_column_names`] for a user-scoped table. Rows are
    /// then expected grouped by scope (the flush executor groups each pass) and a segment is closed
    /// whenever the scope changes, so no segment mixes scopes. Delete markers carry no row values and
    /// belong to the table-wide (`None`) group. `None` for tables that are not user-scoped.
    pub scope_column_index: Option<usize>,
    /// The mirror has a `scope_id` column: select it, so a delete marker keeps its row's scope.
    pub mirror_scope: bool,
    /// Test only (failpoint `legacy_footer_statistics`): write the footer statistics of files from
    /// before 2026-12-26, for testing `koldstore.rewrite_cold_segments`.
    pub legacy_footer_statistics: bool,
}

/// Exclusive lower-bound cursor for one mirror flush page fetch.
#[derive(Debug, Clone, PartialEq)]
pub enum MirrorFlushPageCursor {
    /// Unordered / seq-ordered path: continue after this mirror `seq`.
    AfterSeq {
        /// Exclusive lower bound on `seq` (`0` starts the scan).
        after_seq: i64,
    },
    /// Ordered path: continue after `(order_key, primary key…, seq)`.
    AfterOrderKey {
        /// When `None`, fetch the first page (SQL first-page flag).
        after_order_key: Option<Vec<u8>>,
        /// Primary-key values from the previous page's last row (catalog PK order).
        after_pk_values: Vec<CellValue>,
        /// `seq` from the previous page's last row (ignored on the first page).
        after_seq: i64,
    },
}

/// Cursor of the first mirror page of a pass.
#[must_use]
pub fn initial_page_cursor(input: &StreamEncodeInput) -> MirrorFlushPageCursor {
    if input.sort_by_order_key {
        MirrorFlushPageCursor::AfterOrderKey {
            after_order_key: None,
            after_pk_values: Vec::new(),
            after_seq: 0,
        }
    } else {
        MirrorFlushPageCursor::AfterSeq { after_seq: 0 }
    }
}

/// Cursor of the page that follows one ending at `last`. `pk_indices` are the primary-key positions
/// in the row values (`koldstore_parquet::pk_column_indices`).
#[must_use]
pub fn next_page_cursor(
    input: &StreamEncodeInput,
    pk_indices: &[usize],
    last: &FlushMirrorRow,
) -> MirrorFlushPageCursor {
    if input.sort_by_order_key {
        let after_pk_values = pk_indices
            .iter()
            .map(|index| last.values.get(*index).cloned().unwrap_or(CellValue::Null))
            .collect();
        MirrorFlushPageCursor::AfterOrderKey {
            after_order_key: last.order_key.clone(),
            after_pk_values,
            after_seq: last.seq,
        }
    } else {
        MirrorFlushPageCursor::AfterSeq {
            after_seq: last.seq,
        }
    }
}

/// Stable-groups a pass's rows by scope (rows keep their relative order inside a scope), so the
/// encoder can close one segment per scope. Delete markers and rows without a usable scope form the
/// table-wide group.
#[must_use]
pub fn group_rows_by_scope(rows: Vec<FlushMirrorRow>, scope_column_index: usize) -> Vec<FlushMirrorRow> {
    let mut groups: std::collections::BTreeMap<Option<String>, Vec<FlushMirrorRow>> =
        std::collections::BTreeMap::new();
    for row in rows {
        groups.entry(row_scope(&row, scope_column_index)).or_default().push(row);
    }
    groups.into_values().flatten().collect()
}

/// The scope a flushed row belongs to: the text of its scope-column value (a delete marker's is the
/// one the mirror recorded), or `None` for a NULL or empty scope, which cannot name a folder.
#[must_use]
pub fn row_scope(row: &FlushMirrorRow, scope_column_index: usize) -> Option<String> {
    // A delete marker has no row values: its scope is the one the mirror recorded for the row.
    if row.op == 3 {
        return row.scope.clone().filter(|scope| !scope.is_empty());
    }
    let text = match row.values.get(scope_column_index)? {
        CellValue::Utf8(text) => text.clone(),
        CellValue::Int16(value) => value.to_string(),
        CellValue::Int32(value) => value.to_string(),
        CellValue::Int64(value) => value.to_string(),
        CellValue::Bool(value) => value.to_string(),
        _ => return None,
    };
    (!text.is_empty()).then_some(text)
}

/// Accumulates the primary-key membership summary of the segment being written.
///
/// Keys made only of supported types get one: a single column, or several (a composite key). A row's
/// key is its key columns' Sort Key V1 bytes back to back, and the summary is stored on the index row
/// of the *first* key column. `builder` is `None` once anything went wrong for the current segment: a
/// half-filled summary would cause false negatives, so the segment then simply has none.
struct PkSummaryState {
    /// Key columns in primary-key order with their Sort Key types.
    columns: Vec<(String, koldstore_sortkey::SortKeyType)>,
    /// Stable id of the first key column, whose index row carries the summary.
    column_id: koldstore_common::ColumnId,
    builder: Option<koldstore_sortkey::ValueSummaryBuilder>,
}

impl PkSummaryState {
    fn for_input(input: &StreamEncodeInput) -> Option<Self> {
        let first = input.primary_key_columns.first()?;
        let indexed = input
            .indexed_columns
            .iter()
            .find(|column| &column.name == first)?;
        let mut columns = Vec::with_capacity(input.primary_key_columns.len());
        for key in &input.primary_key_columns {
            let column = input
                .parquet_columns
                .iter()
                .find(|column| &column.name == key)?;
            let sort_key_type =
                koldstore_sortkey::SortKeyType::from_type_oid(column.pg_type.type_oid())?;
            if !supports_value_summary(sort_key_type) {
                return None;
            }
            columns.push((key.clone(), sort_key_type));
        }
        Some(Self {
            columns,
            column_id: indexed.column_id,
            builder: Some(koldstore_sortkey::ValueSummaryBuilder::new()),
        })
    }

    fn add_batch(&mut self, batch: &arrow_array::RecordBatch) {
        if let Some(builder) = self.builder.as_mut() {
            let columns: Vec<(&str, koldstore_sortkey::SortKeyType)> = self
                .columns
                .iter()
                .map(|(name, ty)| (name.as_str(), *ty))
                .collect();
            if add_key_columns_to_value_summary(builder, batch, &columns).is_err() {
                self.builder = None;
            }
        }
    }

    /// Finishes the segment's summary (only if it covered exactly `row_count` keys) and resets
    /// the state for the next segment.
    fn finish(&mut self, row_count: usize) -> Option<Vec<u8>> {
        let builder = self.builder.take();
        self.builder = Some(koldstore_sortkey::ValueSummaryBuilder::new());
        let builder = builder?;
        // Oversized segments report len 0 and are skipped by `finish`; any other mismatch means a
        // row was missed, so do not trust the summary.
        (builder.len() == row_count)
            .then(|| builder.finish())
            .flatten()
    }
}

/// Value summary of one non-key segment-statistics column (a regular index or `pruning_columns`) for
/// the segment being written: the distinct values' hashes, so an equality lookup on the column can drop
/// segments that cannot hold the value (`plan_cold_segment_candidates_point`). Stored on the column's
/// own index row. A segment with more distinct values than a summary can hold, or one where any value
/// could not be encoded, gets none (never a wrong one).
struct ColumnSummaryState {
    name: String,
    column_id: koldstore_common::ColumnId,
    sort_key_type: koldstore_sortkey::SortKeyType,
    /// `bpchar`: hash the value without trailing spaces, as its bounds and literals are.
    trim_trailing_spaces: bool,
    hashes: std::collections::HashSet<u64>,
    complete: bool,
}

impl ColumnSummaryState {
    fn for_input(input: &StreamEncodeInput) -> Vec<Self> {
        input
            .indexed_columns
            .iter()
            .filter(|indexed| !input.primary_key_columns.contains(&indexed.name))
            .filter_map(|indexed| {
                let column = input
                    .parquet_columns
                    .iter()
                    .find(|column| column.name == indexed.name)?;
                let sort_key_type =
                    koldstore_sortkey::SortKeyType::from_type_oid_for_bounds(column.pg_type.type_oid())?;
                if !koldstore_parquet::supports_column_value_summary(sort_key_type) {
                    return None;
                }
                Some(Self {
                    name: indexed.name.clone(),
                    column_id: indexed.column_id,
                    sort_key_type,
                    trim_trailing_spaces: column.pg_type == koldstore_parquet::PgType::Bpchar,
                    hashes: std::collections::HashSet::new(),
                    complete: true,
                })
            })
            .collect()
    }

    fn add_batch(&mut self, batch: &arrow_array::RecordBatch) {
        if !self.complete {
            return;
        }
        let added = koldstore_parquet::add_column_value_hashes(
            &mut self.hashes,
            batch,
            &self.name,
            self.sort_key_type,
            self.trim_trailing_spaces,
        );
        if added.is_err() || self.hashes.len() > koldstore_sortkey::SUMMARY_MAX_ROWS {
            self.complete = false;
            self.hashes = std::collections::HashSet::new();
        }
    }

    /// Takes the summary for the segment just closed and resets for the next one.
    fn finish(&mut self) -> Option<Vec<u8>> {
        let hashes = std::mem::take(&mut self.hashes);
        let complete = std::mem::replace(&mut self.complete, true);
        if !complete || hashes.is_empty() {
            return None;
        }
        let mut builder = koldstore_sortkey::ValueSummaryBuilder::new();
        for hash in hashes {
            builder.insert_hash(hash);
        }
        builder.finish_distinct()
    }
}

/// Segment bounds of an indexed `numeric` (or `bpchar`) column, computed from the values as they are
/// written.
///
/// Numeric is stored as text, so Parquet's statistics cannot bound it; the bounds are the minimum and
/// maximum of [`koldstore_sortkey::encode_numeric_key`] over the segment's non-null values. `complete`
/// goes `false` if any value could not be encoded -- then the segment simply has no bounds (never wrong
/// ones).
struct NumericBoundsState {
    name: String,
    column_id: koldstore_common::ColumnId,
    /// A `bpchar` column rather than `numeric`: its key is the value without trailing spaces.
    bpchar: bool,
    min: Option<Vec<u8>>,
    max: Option<Vec<u8>>,
    complete: bool,
}

impl NumericBoundsState {
    fn for_input(input: &StreamEncodeInput) -> Vec<Self> {
        input
            .indexed_columns
            .iter()
            .filter_map(|indexed| {
                let column = input
                    .parquet_columns
                    .iter()
                    .find(|column| column.name == indexed.name)?;
                let bpchar = match column.pg_type {
                    koldstore_parquet::PgType::Numeric => false,
                    koldstore_parquet::PgType::Bpchar => true,
                    _ => return None,
                };
                Some((indexed, bpchar))
            })
            .map(|(indexed, bpchar)| Self {
                name: indexed.name.clone(),
                column_id: indexed.column_id,
                bpchar,
                min: None,
                max: None,
                complete: true,
            })
            .collect()
    }

    fn add_batch(&mut self, batch: &arrow_array::RecordBatch) {
        use arrow_array::Array;

        if !self.complete {
            return;
        }
        let Some(array) = batch.column_by_name(&self.name) else {
            self.complete = false;
            return;
        };
        let Some(strings) = array.as_any().downcast_ref::<arrow_array::StringArray>() else {
            self.complete = false;
            return;
        };
        for row in 0..strings.len() {
            if strings.is_null(row) {
                continue;
            }
            let key = if self.bpchar {
                strings.value(row).trim_end_matches(' ').as_bytes().to_vec()
            } else {
                let Ok(key) = koldstore_sortkey::encode_numeric_key(strings.value(row)) else {
                    self.complete = false;
                    return;
                };
                key
            };
            if self.min.as_ref().is_none_or(|current| key < *current) {
                self.min = Some(key.clone());
            }
            if self.max.as_ref().is_none_or(|current| key > *current) {
                self.max = Some(key);
            }
        }
    }

    /// Takes the bounds for the segment just closed and resets for the next one.
    fn finish(&mut self) -> Option<(Vec<u8>, Vec<u8>)> {
        let bounds = (self.complete).then(|| self.min.take().zip(self.max.take())).flatten();
        self.min = None;
        self.max = None;
        self.complete = true;
        bounds
    }
}

/// Term filter of one indexed `text[]` / `jsonb` column for the segment being written (see
/// `koldstore_parquet::term_filter`). Its bitmap rides on an index row with no min/max bounds.
struct TermFilterState {
    name: String,
    column_id: koldstore_common::ColumnId,
    type_oid: u32,
    kind: koldstore_parquet::TermFilterKind,
    builder: koldstore_parquet::TermFilterBuilder,
}

impl TermFilterState {
    fn for_input(input: &StreamEncodeInput) -> Vec<Self> {
        input
            .indexed_columns
            .iter()
            .filter_map(|indexed| {
                let column = input
                    .parquet_columns
                    .iter()
                    .find(|column| column.name == indexed.name)?;
                let kind = match column.pg_type {
                    koldstore_parquet::PgType::TextArray => {
                        koldstore_parquet::TermFilterKind::TextArray
                    }
                    koldstore_parquet::PgType::Jsonb => koldstore_parquet::TermFilterKind::Jsonb,
                    koldstore_parquet::PgType::Tsvector => {
                        koldstore_parquet::TermFilterKind::Tsvector
                    }
                    _ => return None,
                };
                Some(Self {
                    name: indexed.name.clone(),
                    column_id: indexed.column_id,
                    type_oid: column.pg_type.type_oid(),
                    kind,
                    builder: koldstore_parquet::TermFilterBuilder::new(kind),
                })
            })
            .collect()
    }

    fn add_batch(&mut self, batch: &arrow_array::RecordBatch) {
        self.builder.add_batch(batch, &self.name);
    }

    /// Takes the filter for the segment just closed and resets for the next one.
    fn finish(&mut self, row_count: usize) -> Option<Vec<u8>> {
        let builder = std::mem::replace(
            &mut self.builder,
            koldstore_parquet::TermFilterBuilder::new(self.kind),
        );
        builder.finish(row_count)
    }
}

/// Distance sketch of one indexed `vector` column for the segment being written (see
/// `koldstore_parquet::vector_sketch`). Like a term filter, it rides on an index row with no bounds.
struct VectorSketchState {
    name: String,
    column_id: koldstore_common::ColumnId,
    builder: koldstore_parquet::VectorSketchBuilder,
}

impl VectorSketchState {
    fn for_input(input: &StreamEncodeInput) -> Vec<Self> {
        input
            .indexed_columns
            .iter()
            .filter(|indexed| {
                input.parquet_columns.iter().any(|column| {
                    column.name == indexed.name
                        && column.pg_type == koldstore_parquet::PgType::Vector
                })
            })
            .map(|indexed| Self {
                name: indexed.name.clone(),
                column_id: indexed.column_id,
                builder: koldstore_parquet::VectorSketchBuilder::new(),
            })
            .collect()
    }

    fn add_batch(&mut self, batch: &arrow_array::RecordBatch) {
        self.builder.add_batch(batch, &self.name);
    }

    /// Takes the sketch for the segment just closed and resets for the next one.
    fn finish(&mut self) -> Option<Vec<u8>> {
        std::mem::replace(
            &mut self.builder,
            koldstore_parquet::VectorSketchBuilder::new(),
        )
        .finish()
    }
}

/// Accumulates the tuple-level key bounds of a composite primary key for the segment being written
/// (see `koldstore_parquet::key_bounds`). Single-column keys do not need it: their column bounds are
/// already exact. `builder` is `None` once anything went wrong, and the segment then has no tuple
/// bounds (readers fall back to the per-column box test).
struct KeyBoundsState {
    columns: Vec<(String, koldstore_sortkey::SortKeyType)>,
    column_id: koldstore_common::ColumnId,
    builder: Option<koldstore_parquet::KeyBoundsBuilder>,
}

impl KeyBoundsState {
    fn for_input(input: &StreamEncodeInput) -> Option<Self> {
        if input.primary_key_columns.len() < 2 {
            return None;
        }
        let first = input.primary_key_columns.first()?;
        let indexed = input
            .indexed_columns
            .iter()
            .find(|column| &column.name == first)?;
        let mut columns = Vec::with_capacity(input.primary_key_columns.len());
        for key in &input.primary_key_columns {
            let column = input.parquet_columns.iter().find(|column| &column.name == key)?;
            // The tuple encodes text as its raw bytes; equal `bpchar` keys can differ in trailing
            // spaces, so such a key gets no tuple bounds (its per-column bounds are trimmed).
            if column.pg_type == koldstore_parquet::PgType::Bpchar {
                return None;
            }
            let ty = koldstore_sortkey::SortKeyType::from_type_oid_for_bounds(column.pg_type.type_oid())?;
            if !koldstore_parquet::supports_key_bounds(ty) {
                return None;
            }
            columns.push((key.clone(), ty));
        }
        Some(Self {
            columns,
            column_id: indexed.column_id,
            builder: Some(koldstore_parquet::KeyBoundsBuilder::new()),
        })
    }

    fn add_batch(&mut self, batch: &arrow_array::RecordBatch) {
        if let Some(builder) = self.builder.as_mut() {
            let columns: Vec<(&str, koldstore_sortkey::SortKeyType)> =
                self.columns.iter().map(|(name, ty)| (name.as_str(), *ty)).collect();
            if builder.add_batch(batch, &columns).is_err() {
                self.builder = None;
            }
        }
    }

    fn finish(&mut self, row_count: usize) -> Option<(Vec<u8>, Vec<u8>)> {
        let builder = self.builder.take();
        self.builder = Some(koldstore_parquet::KeyBoundsBuilder::new());
        builder?.finish(row_count)
    }
}

struct SegmentBuilder {
    options: WriterOptions,
    split_policy: SegmentSplitPolicy,
    writer: Option<StreamingParquetSegmentWriter>,
    row_count: usize,
    parquet_columns: Vec<PgColumn>,
    indexed_columns: Vec<ColumnRef>,
    primary_key_columns: Vec<String>,
    pk_summary: Option<PkSummaryState>,
    key_bounds: Option<KeyBoundsState>,
    numeric_bounds: Vec<NumericBoundsState>,
    column_summaries: Vec<ColumnSummaryState>,
    term_filters: Vec<TermFilterState>,
    vector_sketches: Vec<VectorSketchState>,
}

impl SegmentBuilder {
    fn new(input: &StreamEncodeInput) -> Self {
        let mut sorting_columns = Vec::new();
        if input.sort_by_order_key {
            if let Some(order_key) = input.order_key_column.as_deref() {
                sorting_columns.push(SortingColumnSpec::ascending(order_key));
            }
            for pk in &input.primary_key_columns {
                if input
                    .order_key_column
                    .as_deref()
                    .is_none_or(|order_key| order_key != pk)
                {
                    sorting_columns.push(SortingColumnSpec::ascending(pk));
                }
            }
        }
        // Mirror fetch / encode always writes ascending `seq` for unsorted passes,
        // and still records seq as a trailing sort key for ordered passes.
        sorting_columns.push(SortingColumnSpec::ascending(ColdMetadataColumn::Seq.name()));

        let options = writer_options_from_encode_input(input).with_sorting_columns(sorting_columns);
        Self {
            options,
            split_policy: SegmentSplitPolicy::new(
                input.target_file_size_bytes,
                input.max_rows_per_file,
            ),
            writer: None,
            row_count: 0,
            parquet_columns: input.parquet_columns.clone(),
            indexed_columns: input.indexed_columns.clone(),
            primary_key_columns: input.primary_key_columns.clone(),
            pk_summary: PkSummaryState::for_input(input),
            key_bounds: KeyBoundsState::for_input(input),
            numeric_bounds: NumericBoundsState::for_input(input),
            column_summaries: ColumnSummaryState::for_input(input),
            term_filters: TermFilterState::for_input(input),
            vector_sketches: VectorSketchState::for_input(input),
        }
    }

    fn remaining_rows(&self, max_rows_per_file: usize) -> usize {
        max_rows_per_file.max(1).saturating_sub(self.row_count)
    }

    fn push_batch(&mut self, batch: ColdRecordBatch) -> Result<bool, String> {
        let batch_row_count = batch.batch.num_rows();
        let writer = if let Some(writer) = self.writer.as_mut() {
            writer
        } else {
            self.writer.insert(
                StreamingParquetSegmentWriter::try_new(batch.batch.schema(), self.options.clone())
                    .map_err(|error| error.to_string())?,
            )
        };
        writer
            .write_batch(&batch.batch)
            .map_err(|error| error.to_string())?;
        if let Some(summary) = self.pk_summary.as_mut() {
            summary.add_batch(&batch.batch);
        }
        if let Some(bounds) = self.key_bounds.as_mut() {
            bounds.add_batch(&batch.batch);
        }
        for state in &mut self.numeric_bounds {
            state.add_batch(&batch.batch);
        }
        for state in &mut self.column_summaries {
            state.add_batch(&batch.batch);
        }
        for state in &mut self.term_filters {
            state.add_batch(&batch.batch);
        }
        for state in &mut self.vector_sketches {
            state.add_batch(&batch.batch);
        }
        self.row_count = self.row_count.saturating_add(batch_row_count);
        // PERFORMANCE: drop Arrow immediately after encode so uncompressed row
        // groups never sit beside the growing compressed Parquet buffer.
        drop(batch);
        Ok(self
            .split_policy
            .should_close(writer.current_bytes(), self.row_count))
    }

    fn finish_segment(&mut self) -> Result<Option<FlushWriteChunk>, String> {
        let Some(writer) = self.writer.take() else {
            return Ok(None);
        };
        let encoded = writer
            .finish_with_metadata()
            .map_err(|error| error.to_string())?;
        let mut packed_metadata = extract_packed_segment_metadata(
            encoded.metadata.as_ref(),
            &self.parquet_columns,
            &self.indexed_columns,
            &self.primary_key_columns,
        )?;
        if let Some(state) = self.pk_summary.as_mut() {
            let column_id = state.column_id;
            if let Some(summary) = state.finish(self.row_count) {
                if let Some(index) = packed_metadata
                    .column_indexes
                    .iter_mut()
                    .find(|index| index.column_id == column_id)
                {
                    index.value_summary = Some(summary);
                }
            }
        }
        if let Some(state) = self.key_bounds.as_mut() {
            let column_id = state.column_id;
            if let Some((key_min, key_max)) = state.finish(self.row_count) {
                if let Some(index) = packed_metadata
                    .column_indexes
                    .iter_mut()
                    .find(|index| index.column_id == column_id)
                {
                    index.key_min = Some(key_min);
                    index.key_max = Some(key_max);
                }
            }
        }
        for state in &mut self.numeric_bounds {
            let column_id = state.column_id;
            if let Some((min, max)) = state.finish() {
                if let Some(index) = packed_metadata
                    .column_indexes
                    .iter_mut()
                    .find(|index| index.column_id == column_id)
                {
                    index.min_value = Some(min);
                    index.max_value = Some(max);
                }
            }
        }
        for state in &mut self.column_summaries {
            let column_id = state.column_id;
            if let Some(summary) = state.finish() {
                if let Some(index) = packed_metadata
                    .column_indexes
                    .iter_mut()
                    .find(|index| index.column_id == column_id)
                {
                    index.value_summary = Some(summary);
                }
            }
        }
        let row_group_count = packed_metadata.row_group_count;
        for state in &mut self.term_filters {
            if let Some(summary) = state.finish(self.row_count) {
                packed_metadata
                    .column_indexes
                    .push(koldstore_parquet::PackedColumnIndex {
                        column_id: state.column_id,
                        type_oid: state.type_oid,
                        codec_version: koldstore_sortkey::CODEC_VERSION,
                        min_value: None,
                        max_value: None,
                        row_group_min_values: vec![None; row_group_count],
                        row_group_max_values: vec![None; row_group_count],
                        row_group_null_counts: vec![None; row_group_count],
                        value_summary: Some(summary),
                        key_min: None,
                        key_max: None,
                    });
            }
        }
        for state in &mut self.vector_sketches {
            if let Some(summary) = state.finish() {
                packed_metadata
                    .column_indexes
                    .push(koldstore_parquet::PackedColumnIndex {
                        column_id: state.column_id,
                        type_oid: koldstore_parquet::PgType::Vector.type_oid(),
                        codec_version: koldstore_sortkey::CODEC_VERSION,
                        min_value: None,
                        max_value: None,
                        row_group_min_values: vec![None; row_group_count],
                        row_group_max_values: vec![None; row_group_count],
                        row_group_null_counts: vec![None; row_group_count],
                        value_summary: Some(summary),
                        key_min: None,
                        key_max: None,
                    });
            }
        }
        let chunk = FlushWriteChunk::from_encoded(encoded, packed_metadata);
        self.row_count = 0;
        Ok(Some(chunk))
    }
}

/// Outcome of streaming mirror rows into Parquet segment chunks.
#[derive(Debug, Clone, PartialEq)]
pub struct StreamEncodeOutcome {
    /// Inclusive upper bound of flushed mirror `seq` values.
    pub max_seq: i64,
    /// Number of mirror rows streamed from the fetch callback.
    pub rows_written: usize,
}

struct ChunkBuilder {
    parquet_columns: Vec<PgColumn>,
    batch_builder: CleanColdRecordBatchBuilder,
}

impl ChunkBuilder {
    fn new(parquet_columns: &[PgColumn]) -> Result<Self, String> {
        Ok(Self {
            parquet_columns: parquet_columns.to_vec(),
            batch_builder: CleanColdRecordBatchBuilder::new(parquet_columns)?,
        })
    }

    fn push_row(
        &mut self,
        row: &FlushMirrorRow,
        primary_key_columns: &[String],
        schema_version: u32,
    ) -> Result<(), String> {
        self.batch_builder.push_typed_row(
            &row.values,
            primary_key_columns,
            row.seq,
            row.op,
            schema_version,
        )
    }

    fn len(&self) -> usize {
        self.batch_builder.row_count()
    }

    fn take_batch(&mut self) -> Result<ColdRecordBatch, String> {
        let cold_batch = std::mem::replace(
            &mut self.batch_builder,
            CleanColdRecordBatchBuilder::new(&self.parquet_columns)?,
        )
        .finish()?;
        Ok(cold_batch)
    }
}

/// Streams mirror rows through `fetch_batch` and invokes `write_chunk` per segment.
///
/// Ordered mode never buffers the full selection in Rust: PostgreSQL returns pages
/// already sorted, and each page is encoded immediately.
///
/// # Errors
///
/// Returns an error when selection planning, encoding, or a chunk write fails.
pub fn stream_flush_chunks<F, W>(
    input: &StreamEncodeInput,
    mut fetch_batch: F,
    mut write_chunk: W,
) -> Result<StreamEncodeOutcome, String>
where
    F: FnMut(&SqlStatement, i64, &MirrorFlushPageCursor) -> Result<Vec<FlushMirrorRow>, String>,
    W: FnMut(FlushWriteChunk) -> Result<(), String>,
{
    let selection = crate::ops::plan_mirror_flush_selection_batch_with_scope(
        &input.table,
        &input.mirror,
        &input.primary_key_columns,
        &input.base_column_names,
        input.mirror_ops.as_deref(),
        input.sort_by_order_key,
        &input.primary_key_param_types,
        input.mirror_scope,
        input.row_filter.as_deref(),
    )
    .map_err(|error| error.to_string())?;

    let pk_indices =
        koldstore_parquet::pk_column_indices(&input.base_column_names, &input.primary_key_columns)?;
    let mut cursor = initial_page_cursor(input);
    let mut rows_written = 0_usize;
    let mut max_seq = 0_i64;
    let mut chunk_builder = ChunkBuilder::new(&input.parquet_columns)?;
    let mut segment_builder = SegmentBuilder::new(input);
    // Scope of the segment being built (user-scoped tables): the outer `None` means no row yet.
    let mut current_scope: Option<Option<String>> = None;

    loop {
        let batch = fetch_batch(&selection.statement, input.max_seq, &cursor)?;
        if batch.is_empty() {
            break;
        }
        let batch_len = batch.len();
        if input.sort_by_order_key && batch.iter().any(|row| row.order_key.is_none()) {
            return Err("configured segment order key is missing from a mirror row".to_string());
        }
        for row in &batch {
            max_seq = max_seq.max(row.seq);
            if let Some(index) = input.scope_column_index {
                let scope = row_scope(row, index);
                if current_scope.as_ref().is_some_and(|current| *current != scope) {
                    // A different scope starts: close the segment so none mixes scopes.
                    if chunk_builder.len() > 0 {
                        let cold_batch = chunk_builder.take_batch()?;
                        let _ = segment_builder.push_batch(cold_batch)?;
                    }
                    if let Some(mut chunk) = segment_builder.finish_segment()? {
                        chunk.scope = current_scope.clone().flatten();
                        write_chunk(chunk)?;
                    }
                }
                current_scope = Some(scope);
            }
            chunk_builder.push_row(row, &input.primary_key_columns, input.schema_version)?;
            rows_written += 1;
            let row_group_limit = input.row_group_size.max(1).min(
                segment_builder
                    .remaining_rows(input.max_rows_per_file)
                    .max(1),
            );
            if chunk_builder.len() >= row_group_limit {
                let cold_batch = chunk_builder.take_batch()?;
                if segment_builder.push_batch(cold_batch)? {
                    if let Some(mut chunk) = segment_builder.finish_segment()? {
                        chunk.scope = current_scope.clone().flatten();
                        write_chunk(chunk)?;
                    }
                }
            }
        }
        let Some(last) = batch.last() else {
            break;
        };
        cursor = next_page_cursor(input, &pk_indices, last);
        if (batch_len as i64) < input.fetch_batch_size {
            break;
        }
    }

    if chunk_builder.len() > 0 {
        let cold_batch = chunk_builder.take_batch()?;
        let _ = segment_builder.push_batch(cold_batch)?;
    }
    if let Some(mut chunk) = segment_builder.finish_segment()? {
        chunk.scope = current_scope.clone().flatten();
        write_chunk(chunk)?;
    }

    Ok(StreamEncodeOutcome {
        max_seq,
        rows_written,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use koldstore_common::{ColumnId, ColumnRef};
    use koldstore_parquet::{CellValue, PgType};
    use koldstore_sortkey::{SortKeyType, SortKeyValue, decode_sort_key, encode_sort_key};

    fn input(target_file_size_bytes: Option<u64>, max_rows_per_file: usize) -> StreamEncodeInput {
        StreamEncodeInput {
            table: QualifiedTableName::parse("app.items").unwrap(),
            mirror: QualifiedTableName::parse("koldstore.items__cl").unwrap(),
            primary_key_columns: vec!["id".to_string()],
            primary_key_param_types: vec![SqlParamType::BigInt],
            base_column_names: vec!["id".to_string(), "body".to_string()],
            parquet_columns: vec![
                PgColumn::new("id", PgType::Int8, false),
                PgColumn::new("body", PgType::Text, true),
            ],
            indexed_columns: vec![ColumnRef::new(ColumnId::from_attnum(1), "id")],
            bloom_filter_columns: vec!["id".to_string()],
            schema_version: 1,
            max_seq: 5,
            max_rows_per_file,
            fetch_batch_size: i64::try_from(max_rows_per_file.max(1)).unwrap_or(1),
            target_file_size_bytes,
            compression: "zstd".to_string(),
            row_group_size: 1,
            data_page_row_count_limit: None,
            bloom_filter_false_positive_rate: None,
            mirror_ops: None,
            row_filter: None,
            sort_by_order_key: false,
            order_key_column: None,
            scope_column_index: None,
            mirror_scope: false,
            legacy_footer_statistics: false,
        }
    }

    fn rows() -> Vec<FlushMirrorRow> {
        (1..=5)
            .map(|seq| FlushMirrorRow {
                seq,
                op: 1,
                values: vec![CellValue::Int64(seq), CellValue::Utf8("payload".repeat(20))],
                order_key: None,
                scope: None,
            })
            .collect()
    }

    fn run(input: StreamEncodeInput) -> (StreamEncodeOutcome, Vec<usize>) {
        let mut fetched = false;
        let mut segment_rows = Vec::new();
        let outcome = stream_flush_chunks(
            &input,
            |_, _, _| {
                if fetched {
                    Ok(Vec::new())
                } else {
                    fetched = true;
                    Ok(rows())
                }
            },
            |chunk| {
                segment_rows.push(chunk.row_count());
                Ok(())
            },
        )
        .unwrap();
        (outcome, segment_rows)
    }

    #[test]
    fn row_cap_splits_only_the_selected_rows() {
        let (outcome, segment_rows) = run(input(None, 2));

        assert_eq!(outcome.rows_written, 5);
        assert_eq!(segment_rows, vec![2, 2, 1]);
    }

    #[test]
    fn writer_options_include_configured_bloom_columns_and_force_pk() {
        let mut encode_input = input(None, 10);
        encode_input.bloom_filter_columns = vec!["body".to_string()];
        let options = writer_options_from_encode_input(&encode_input);
        assert_eq!(options.bloom_filter_columns, vec!["body", "id"]);
        assert!(options.statistics_columns.contains(&"seq".to_string()));
        assert!(options.statistics_columns.contains(&"id".to_string()));
    }

    #[test]
    fn compressed_size_target_closes_segments_without_filling_past_selection() {
        let (outcome, segment_rows) = run(input(Some(1), 100));

        assert_eq!(outcome.rows_written, 5);
        assert_eq!(segment_rows, vec![1, 1, 1, 1, 1]);
    }

    #[test]
    fn streamed_chunk_carries_footer_derived_packed_metadata() {
        let mut encode_input = input(None, 100);
        encode_input.row_group_size = 2;
        let mut fetched = false;
        let mut packed = None;

        stream_flush_chunks(
            &encode_input,
            |_, _, _| {
                if fetched {
                    Ok(Vec::new())
                } else {
                    fetched = true;
                    Ok(rows())
                }
            },
            |chunk| {
                packed = Some(chunk.packed_metadata.clone());
                Ok(())
            },
        )
        .unwrap();

        let packed = packed.unwrap();
        assert_eq!(packed.row_group_count, 3);
        assert_eq!(packed.row_group_row_counts, vec![2, 2, 1]);
        assert_eq!(packed.row_group_min_seqs, vec![1, 3, 5]);
        assert_eq!(packed.row_group_max_seqs, vec![2, 4, 5]);
        let id = &packed.column_indexes[0];
        assert_eq!(id.column_id, ColumnId::from_attnum(1));
        assert_eq!(
            id.row_group_min_values
                .iter()
                .map(|value| {
                    decode_sort_key(SortKeyType::Int8, value.as_deref().unwrap()).unwrap()
                })
                .collect::<Vec<_>>(),
            vec![
                SortKeyValue::Int8(1),
                SortKeyValue::Int8(3),
                SortKeyValue::Int8(5),
            ]
        );
        // The single-column bigint PK carries a membership summary covering exactly the segment's
        // keys, hashed through the same Sort Key bytes the planner probes with.
        let summary = id
            .value_summary
            .as_deref()
            .expect("single bigint PK gets a summary");
        for key in [1_i64, 2, 3, 4, 5] {
            let probe = encode_sort_key(&SortKeyValue::Int8(key)).unwrap();
            assert!(
                koldstore_sortkey::summary_may_contain(summary, &probe),
                "key {key}"
            );
        }
        assert!(summary.len() <= koldstore_sortkey::SUMMARY_MAX_BYTES);
    }

    fn packed_for(mut encode_input: StreamEncodeInput) -> koldstore_parquet::PackedSegmentMetadata {
        encode_input.row_group_size = 2;
        let mut fetched = false;
        let mut packed = None;
        stream_flush_chunks(
            &encode_input,
            |_, _, _| {
                if fetched {
                    Ok(Vec::new())
                } else {
                    fetched = true;
                    Ok(rows())
                }
            },
            |chunk| {
                packed = Some(chunk.packed_metadata.clone());
                Ok(())
            },
        )
        .unwrap();
        packed.unwrap()
    }

    #[test]
    fn a_composite_key_with_an_unsupported_column_gets_no_summary() {
        let mut encode_input = input(None, 100);
        encode_input.primary_key_columns = vec!["id".to_string(), "body".to_string()];
        encode_input.primary_key_param_types = vec![SqlParamType::BigInt, SqlParamType::Text];
        let packed = packed_for(encode_input);
        assert!(
            packed
                .column_indexes
                .iter()
                .all(|index| index.value_summary.is_none())
        );
    }

    #[test]
    fn a_composite_key_summary_covers_the_key_columns_in_order_on_the_first_columns_index_row() {
        let mut encode_input = input(None, 100);
        encode_input.primary_key_columns = vec!["id".to_string(), "region".to_string()];
        encode_input.primary_key_param_types = vec![SqlParamType::BigInt, SqlParamType::Integer];
        encode_input.base_column_names = vec!["id".to_string(), "region".to_string()];
        encode_input.parquet_columns = vec![
            PgColumn::new("id", PgType::Int8, false),
            PgColumn::new("region", PgType::Int4, false),
        ];
        encode_input.indexed_columns = vec![
            ColumnRef::new(ColumnId::from_attnum(1), "id"),
            ColumnRef::new(ColumnId::from_attnum(2), "region"),
        ];
        let mut fetched = false;
        let mut packed = None;
        stream_flush_chunks(
            &encode_input,
            |_, _, _| {
                if fetched {
                    return Ok(Vec::new());
                }
                fetched = true;
                Ok((1..=5)
                    .map(|seq| FlushMirrorRow {
                        seq,
                        op: 1,
                        values: vec![CellValue::Int64(seq), CellValue::Int32(i32::try_from(seq).unwrap() * 10)],
                        order_key: None,
                        scope: None,
                    })
                    .collect())
            },
            |chunk| {
                packed = Some(chunk.packed_metadata.clone());
                Ok(())
            },
        )
        .unwrap();
        let packed = packed.unwrap();

        let first = packed
            .column_indexes
            .iter()
            .find(|index| index.column_id == ColumnId::from_attnum(1))
            .unwrap();
        let second = packed
            .column_indexes
            .iter()
            .find(|index| index.column_id == ColumnId::from_attnum(2))
            .unwrap();
        assert!(second.value_summary.is_none(), "only the first key column's row carries the summary");
        let summary = first.value_summary.as_ref().expect("composite key of supported types gets a summary");
        let key = |id: i64, region: i32| {
            let mut bytes = encode_sort_key(&SortKeyValue::Int8(id)).unwrap();
            bytes.extend(encode_sort_key(&SortKeyValue::Int4(region)).unwrap());
            bytes
        };
        for seq in 1..=5_i64 {
            assert!(
                koldstore_sortkey::summary_may_contain(summary, &key(seq, i32::try_from(seq).unwrap() * 10)),
                "row {seq}"
            );
        }
    }

    #[test]
    fn a_summary_is_dropped_when_it_does_not_cover_every_row() {
        let mut state = PkSummaryState::for_input(&input(None, 100)).unwrap();
        // Two values collected but the segment holds three rows: never trust it.
        let mut builder = koldstore_sortkey::ValueSummaryBuilder::new();
        builder.insert(&encode_sort_key(&SortKeyValue::Int8(1)).unwrap());
        builder.insert(&encode_sort_key(&SortKeyValue::Int8(2)).unwrap());
        state.builder = Some(builder);
        assert!(state.finish(3).is_none());
        // And the state is reset for the next segment.
        assert!(state.builder.is_some());
    }

    #[test]
    fn ordered_flush_streams_pages_without_buffering_all_rows() {
        let mut encode_input = input(None, 100);
        encode_input.sort_by_order_key = true;
        encode_input.order_key_column = Some("body".to_string());
        encode_input.fetch_batch_size = 1;
        encode_input.max_seq = 3;

        // Postgres-ordered pages of size 1: order_key 5 then 10/pk2 then 10/pk3.
        let pages = [
            FlushMirrorRow {
                seq: 3,
                op: 1,
                values: vec![CellValue::Int64(1), CellValue::Utf8("a".into())],
                order_key: Some(vec![5]),
                scope: None,
            },
            FlushMirrorRow {
                seq: 2,
                op: 1,
                values: vec![CellValue::Int64(2), CellValue::Utf8("b".into())],
                order_key: Some(vec![10]),
                scope: None,
            },
            FlushMirrorRow {
                seq: 1,
                op: 1,
                values: vec![CellValue::Int64(3), CellValue::Utf8("c".into())],
                order_key: Some(vec![10]),
                scope: None,
            },
        ];
        let mut page_idx = 0_usize;
        let mut seen_cursors = Vec::new();
        let mut peak_batch = 0_usize;

        let outcome = stream_flush_chunks(
            &encode_input,
            |statement, max_seq, cursor| {
                assert_eq!(max_seq, 3);
                assert!(statement.sql.contains("ORDER BY mirror.\"order_key\""));
                assert!(statement
                    .sql
                    .contains("($2::boolean OR (mirror.\"order_key\""));
                seen_cursors.push(cursor.clone());
                let batch = pages
                    .get(page_idx)
                    .cloned()
                    .map(|row| vec![row])
                    .unwrap_or_default();
                page_idx += 1;
                peak_batch = peak_batch.max(batch.len());
                Ok(batch)
            },
            |_| Ok(()),
        )
        .unwrap();

        assert_eq!(outcome.rows_written, 3);
        assert_eq!(outcome.max_seq, 3);
        assert_eq!(peak_batch, 1, "ordered path must stream one page at a time");
        assert!(seen_cursors.len() >= 3);
        assert!(matches!(
            seen_cursors.first(),
            Some(MirrorFlushPageCursor::AfterOrderKey {
                after_order_key: None,
                ..
            })
        ));
        assert!(matches!(
            seen_cursors.get(1),
            Some(MirrorFlushPageCursor::AfterOrderKey {
                after_order_key: Some(key),
                after_seq: 3,
                ..
            }) if key.as_slice() == [5]
        ));
    }

    #[test]
    fn ordered_flush_rejects_missing_order_key() {
        let mut encode_input = input(None, 100);
        encode_input.sort_by_order_key = true;
        encode_input.order_key_column = Some("body".to_string());

        let error = stream_flush_chunks(
            &encode_input,
            |_, _, _| {
                Ok(vec![FlushMirrorRow {
                    seq: 1,
                    op: 1,
                    values: vec![CellValue::Int64(1), CellValue::Utf8("x".into())],
                    order_key: None,
                    scope: None,
                }])
            },
            |_| Ok(()),
        )
        .unwrap_err();
        assert!(error.contains("order key is missing"));
    }

    #[test]
    fn scoped_rows_are_cut_into_one_segment_per_scope() {
        let mut encode_input = input(None, 1000);
        encode_input.scope_column_index = Some(1);
        let row = |seq: i64, op: i16, body: &str| FlushMirrorRow {
            seq,
            op,
            values: vec![
                CellValue::Int64(seq),
                if op == 3 { CellValue::Null } else { CellValue::Utf8(body.to_string()) },
            ],
            order_key: None,
            // a delete marker has no values: the mirror recorded the scope of the row it deleted
            scope: (op == 3).then(|| "bob".to_string()),
        };
        // grouped by scope (as the flush executor groups a pass): the delete marker follows its scope
        let pass = vec![row(1, 1, "alice"), row(2, 2, "alice"), row(3, 1, "bob"), row(4, 3, ""), row(5, 1, "")];
        let mut served = false;
        let mut scopes = Vec::new();
        let mut counts = Vec::new();
        stream_flush_chunks(
            &encode_input,
            |_, _, _| {
                if served {
                    return Ok(Vec::new());
                }
                served = true;
                Ok(pass.clone())
            },
            |chunk| {
                scopes.push(chunk.scope.clone());
                counts.push(chunk.row_count());
                Ok(())
            },
        )
        .unwrap();
        // the empty scope value of seq 5 is table-wide
        assert_eq!(scopes, vec![Some("alice".to_string()), Some("bob".to_string()), None]);
        assert_eq!(counts, vec![2, 2, 1]);
    }
}
