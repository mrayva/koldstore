//! Arrow/Parquet schema, reader, writer, footer, and pruning helpers.

pub mod batch_builder;
pub mod export_read;
pub mod footer;
pub mod footer_cache;
pub mod object_reader;
pub mod page_prune;
pub mod pg_type_codec;
pub mod prune;
pub mod reader;
pub mod schema;
pub mod temporal;
pub mod key_bounds;
pub mod term_filter;
pub mod vector_sketch;
pub mod value_summary;
pub mod writer;

pub use batch_builder::{
    pk_column_indices, CleanColdRecordBatchBuilder, ColdRecordBatch, FlushMirrorRow,
};
pub use export_read::read_export_file_rows;
pub use footer::{
    decode_numeric_row_group_bounds, extract_packed_segment_metadata, footer_statistics_current, prune_row_groups_by_column_ranges, ColumnStats,
    FooterSummary, PackedColumnIndex, NUMERIC_ROW_GROUP_BOUNDS_KEY,
    PackedSegmentMetadata, RowGroupStats, SegmentFooterMetadata,
};
pub use footer_cache as parquet_footer_cache;
pub use koldstore_common::{canonical_postgres_type_name, CellValue};
pub use koldstore_schema::{PgIntegerArrayOid, PgType, SchemaError};
pub use object_reader::{read_object_footer, ObjectStoreParquetReader, ObjectStoreReadSnapshot, ObjectStoreReadStats};
pub use page_prune::{row_selection_for_equality_values, PagePruneDecision};
pub use pg_type_codec::{
    arrow_array_for_column, arrow_array_from_json, arrow_data_type, cell_from_arrow_cell,
    json_bool, json_from_arrow_cell, json_i16, json_i64, jsonb_cell_to_utf8, pg_bytea_hex,
};
pub use prune::{select_row_groups_for_pk_values, PruneDecision, RowGroupPruner};
pub use reader::{
    clean_cold_row_to_common, footer_row_groups_matching, read_clean_cold_rows_from_object_store,
    read_clean_cold_rows_from_object_store_async, read_clean_cold_rows_from_object_store_with_size,
    read_clean_cold_rows_from_object_store_with_stats, read_clean_cold_rows_with_options,
    BloomPruneMode, CleanColdRow, ColumnRange, PageIndexPruneMode, ParquetProfileMode, ParquetReadOptions, RowGroupSample,
    ParquetReadProfile, ParquetReadRequest,
};
pub use schema::{build_clean_arrow_schema, ColdMetadataColumn, PgColumn};
pub use key_bounds::{
    KeyBoundsBuilder, frame_component, rebuild_key_bounds_from_parquet, supports_key_bounds,
};
pub use term_filter::{
    RebuiltColumnSummary, TermClauses, TermFilterBuilder, TermFilterKind, array_contains_clauses, array_overlap_clauses,
    jsonb_contains_clauses, jsonb_exists_clauses, parse_tsvector_lexemes, rebuild_term_filter_from_parquet, term_hash, tsquery_clauses,
};
pub use vector_sketch::{
    KnnMetric, VectorSketch, rebuild_vector_sketch_from_parquet, VectorSketchBuilder, knn_excluded, parse_vector_text,
};
pub use value_summary::{
    RebuiltDistinctSummary, RebuiltSummary, add_column_to_value_summary, add_key_columns_to_value_summary,
    rebuild_column_summary_from_parquet, rebuild_value_summary_from_parquet,
    supports_value_summary, add_column_value_hashes, supports_column_value_summary,
};
pub use writer::{
    encode_parquet_segment_bytes, plan_clean_cold_record, record_batch_from_clean_cold_records,
    validate_finalized_parquet_segment, validate_parquet_bytes, CleanColdRecordPlan,
    EncodedParquetSegment, ParquetSegmentWriter, ParquetValidation, SegmentMetadataInput,
    SegmentSplitPolicy, SegmentWritePlan, SortingColumnSpec, StreamingParquetSegmentWriter,
    StreamingRowGroupPlan, WriterOptions,
};
