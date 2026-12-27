use std::collections::BTreeMap;

use koldstore_common::SeqId;
use koldstore_parquet::{FooterSummary, ParquetReadOptions, RowGroupPruner, RowGroupStats};
use serde_json::json;

#[test]
fn reader_options_capture_projection_seq_range_and_pk_values() {
    let options = ParquetReadOptions::new()
        .with_columns(["id", "seq"])
        .with_row_groups([1, 3])
        .with_clean_seq_range(SeqId::new(10).unwrap(), SeqId::new(20).unwrap())
        .with_pk_values("id", ["42"]);

    assert_eq!(options.columns, vec!["id", "seq"]);
    assert_eq!(options.row_groups.as_ref().unwrap(), &vec![1, 3]);
    assert_eq!(options.seq_range.as_ref().unwrap().min.get(), 10);
    assert_eq!(options.pk_values.as_ref().unwrap().values, vec!["42"]);
}

#[test]
fn reader_options_capture_clean_schema_metadata_projection_and_seq_cursor() {
    let options = ParquetReadOptions::new()
        .with_clean_change_metadata()
        .with_seq_range("seq", SeqId::new(10).unwrap(), SeqId::new(20).unwrap());

    assert_eq!(
        options.columns,
        vec!["seq", "op", "deleted", "schema_version"]
    );
    assert_eq!(options.seq_range.as_ref().unwrap().column, "seq");
}

#[test]
fn reader_request_builds_direct_object_store_projection_and_row_group_selection() {
    let request = koldstore_parquet::ParquetReadRequest::new(
        "s3://bucket/app/items/batch-1.parquet",
        ParquetReadOptions::new()
            .with_columns(["id", "status"])
            .with_row_groups([0, 2])
            .with_pk_values("id", ["42"]),
    );

    assert_eq!(request.object_path, "s3://bucket/app/items/batch-1.parquet");
    assert_eq!(request.options.columns, vec!["id", "status"]);
    assert_eq!(request.options.row_groups, Some(vec![0, 2]));
    assert!(request.uses_footer_before_columns());
    assert!(request.uses_pk_bloom_checks());
}

#[test]
fn row_group_pruner_skips_non_overlapping_seq_ranges() {
    let footer = FooterSummary {
        row_groups: vec![
            RowGroupStats {
                row_group: 0,
                min_seq: Some(1),
                max_seq: Some(9),
            },
            RowGroupStats {
                row_group: 1,
                min_seq: Some(10),
                max_seq: Some(20),
            },
        ],
    };

    let decision =
        RowGroupPruner.prune_seq_range(&footer, SeqId::new(10).unwrap(), SeqId::new(20).unwrap());

    assert_eq!(decision.selected_row_groups, vec![1]);
    assert_eq!(decision.skipped_row_groups, 1);
}

#[test]
fn row_group_pruner_uses_pk_bloom_may_contain_metadata() {
    let footer = FooterSummary {
        row_groups: vec![
            RowGroupStats {
                row_group: 0,
                min_seq: Some(1),
                max_seq: Some(10),
            },
            RowGroupStats {
                row_group: 1,
                min_seq: Some(11),
                max_seq: Some(20),
            },
            RowGroupStats {
                row_group: 2,
                min_seq: Some(21),
                max_seq: Some(30),
            },
        ],
    };
    let bloom_values = BTreeMap::from([
        (0, vec!["1".to_string(), "2".to_string()]),
        (1, vec!["42".to_string()]),
    ]);

    let decision = RowGroupPruner.prune_pk_values(&footer, &bloom_values, ["42"]);

    assert_eq!(decision.selected_row_groups, vec![1, 2]);
    assert_eq!(decision.skipped_row_groups, 1);
}

#[test]
fn pk_point_lookup_prunes_row_groups_via_stats_and_bloom() {
    use std::sync::Arc;

    use arrow_array::{BooleanArray, Int16Array, Int64Array, RecordBatch, UInt32Array};
    use arrow_schema::{DataType, Field, Schema};
    use koldstore_parquet::{
        ParquetSegmentWriter, PgColumn, PgType, WriterOptions, read_clean_cold_rows_with_options,
        select_row_groups_for_pk_values,
    };

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("pk-prune.parquet");

    // Three row groups of 2 ids each: [1,2], [3,4], [5,6].
    let ids = vec![1_i64, 2, 3, 4, 5, 6];
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("seq", DataType::Int64, false),
        Field::new("op", DataType::Int16, false),
        Field::new("deleted", DataType::Boolean, false),
        Field::new("schema_version", DataType::UInt32, false),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int64Array::from(ids.clone())),
            Arc::new(Int64Array::from(ids.clone())),
            Arc::new(Int16Array::from(vec![1_i16; ids.len()])),
            Arc::new(BooleanArray::from(vec![false; ids.len()])),
            Arc::new(UInt32Array::from(vec![1_u32; ids.len()])),
        ],
    )
    .unwrap();

    let writer = ParquetSegmentWriter::new(
        WriterOptions {
            row_group_size: 2,
            ..WriterOptions::default()
        }
        .with_statistics_columns(["id", "seq"])
        .with_bloom_filter_columns(["id"]),
    );
    let file = std::fs::File::create(&path).unwrap();
    let metadata = writer
        .write_record_batches(file, schema, vec![batch])
        .unwrap();
    assert_eq!(metadata.num_row_groups(), 3);

    let decision = select_row_groups_for_pk_values(&path, "id", &["4".to_string()]).unwrap();
    assert_eq!(
        decision.selected_row_groups,
        vec![1],
        "id=4 should keep only the middle row group"
    );
    assert_eq!(decision.skipped_row_groups, 2);

    let columns = vec![PgColumn::new("id", PgType::Int8, false)];
    let rows = read_clean_cold_rows_with_options(
        &path,
        &columns,
        &["id".to_string()],
        &ParquetReadOptions::new()
            .with_columns(["id"])
            .with_pk_values("id", ["4"]),
    )
    .unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].pk_json["id"], json!(4));
}

#[test]
fn object_store_pk_point_lookup_uses_footer_first_range_reads() {
    use std::sync::Arc;

    use arrow_array::{BooleanArray, Int16Array, Int64Array, RecordBatch, UInt32Array};
    use arrow_schema::{DataType, Field, Schema};
    use koldstore_parquet::{
        ParquetSegmentWriter, PgColumn, PgType, WriterOptions,
        read_clean_cold_rows_from_object_store,
    };
    use koldstore_storage::{ObjectStoreClient, StorageClient};

    let ids = vec![1_i64, 2, 3, 4, 5, 6];
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("seq", DataType::Int64, false),
        Field::new("op", DataType::Int16, false),
        Field::new("deleted", DataType::Boolean, false),
        Field::new("schema_version", DataType::UInt32, false),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int64Array::from(ids.clone())),
            Arc::new(Int64Array::from(ids.clone())),
            Arc::new(Int16Array::from(vec![1_i16; ids.len()])),
            Arc::new(BooleanArray::from(vec![false; ids.len()])),
            Arc::new(UInt32Array::from(vec![1_u32; ids.len()])),
        ],
    )
    .unwrap();

    let writer = ParquetSegmentWriter::new(
        WriterOptions {
            row_group_size: 2,
            ..WriterOptions::default()
        }
        .with_statistics_columns(["id", "seq"])
        .with_bloom_filter_columns(["id"]),
    );
    let mut encoded = Vec::new();
    writer
        .write_record_batches(&mut encoded, schema, vec![batch])
        .unwrap();

    let client = ObjectStoreClient::in_memory();
    let key = "segments/pk-prune.parquet";
    client
        .put(key, &encoded, koldstore_storage::PutPrecondition::Overwrite)
        .unwrap();

    let columns = vec![PgColumn::new("id", PgType::Int8, false)];
    let rows = read_clean_cold_rows_from_object_store(
        client.store(),
        key,
        &columns,
        &["id".to_string()],
        &ParquetReadOptions::new()
            .with_columns(["id"])
            .with_pk_values("id", ["4"]),
    )
    .unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].pk_json["id"], json!(4));
}
#[test]
fn object_store_pk_point_lookup_reads_less_than_full_file_via_ranges() {
    use std::sync::Arc;

    use arrow_array::{BooleanArray, Int16Array, Int64Array, RecordBatch, UInt32Array};
    use arrow_schema::{DataType, Field, Schema};
    use koldstore_parquet::{
        ObjectStoreReadStats, ParquetSegmentWriter, PgColumn, PgType, WriterOptions,
        read_clean_cold_rows_from_object_store_with_stats,
    };
    use koldstore_storage::{ObjectStoreClient, StorageClient};

    let ids = vec![1_i64, 2, 3, 4, 5, 6];
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("seq", DataType::Int64, false),
        Field::new("op", DataType::Int16, false),
        Field::new("deleted", DataType::Boolean, false),
        Field::new("schema_version", DataType::UInt32, false),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int64Array::from(ids.clone())),
            Arc::new(Int64Array::from(ids.clone())),
            Arc::new(Int16Array::from(vec![1_i16; ids.len()])),
            Arc::new(BooleanArray::from(vec![false; ids.len()])),
            Arc::new(UInt32Array::from(vec![1_u32; ids.len()])),
        ],
    )
    .unwrap();
    let writer = ParquetSegmentWriter::new(
        WriterOptions {
            row_group_size: 2,
            ..WriterOptions::default()
        }
        .with_statistics_columns(["id", "seq"])
        .with_bloom_filter_columns(["id"]),
    );
    let mut encoded = Vec::new();
    writer
        .write_record_batches(&mut encoded, schema, vec![batch])
        .unwrap();
    let file_size = encoded.len() as u64;

    let client = ObjectStoreClient::in_memory();
    let key = "segments/pk-prune-stats.parquet";
    client
        .put(key, &encoded, koldstore_storage::PutPrecondition::Overwrite)
        .unwrap();

    let io = Arc::new(ObjectStoreReadStats::default());
    let columns = vec![PgColumn::new("id", PgType::Int8, false)];
    let rows = read_clean_cold_rows_from_object_store_with_stats(
        client.store(),
        key,
        Some(file_size),
        Some(Arc::clone(&io)),
        &columns,
        &["id".to_string()],
        &ParquetReadOptions::new()
            .with_columns(["id"])
            .with_pk_values("id", ["4"]),
    )
    .unwrap()
    .0;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].pk_json["id"], json!(4));

    let (range_calls, bytes_read) = io.snapshot();
    assert!(
        range_calls >= 1,
        "footer/column data must go through ObjectStore range APIs"
    );
    assert!(
        bytes_read < file_size,
        "range reads ({bytes_read}) must be strictly less than full file ({file_size}); \
         min/max prune should skip other row groups without downloading them"
    );
}

#[test]
fn object_store_read_profile_reports_footer_first_and_bloom_skip() {
    use std::sync::Arc;

    use arrow_array::{BooleanArray, Int16Array, Int64Array, RecordBatch, UInt32Array};
    use arrow_schema::{DataType, Field, Schema};
    use koldstore_parquet::{
        BloomPruneMode, ParquetProfileMode, ParquetSegmentWriter, PgColumn, PgType, WriterOptions,
        read_clean_cold_rows_from_object_store_with_size,
    };
    use koldstore_storage::{ObjectStoreClient, StorageClient};

    let ids = vec![1_i64, 2, 3, 4, 5, 6];
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("seq", DataType::Int64, false),
        Field::new("op", DataType::Int16, false),
        Field::new("deleted", DataType::Boolean, false),
        Field::new("schema_version", DataType::UInt32, false),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int64Array::from(ids.clone())),
            Arc::new(Int64Array::from(ids.clone())),
            Arc::new(Int16Array::from(vec![1_i16; ids.len()])),
            Arc::new(BooleanArray::from(vec![false; ids.len()])),
            Arc::new(UInt32Array::from(vec![1_u32; ids.len()])),
        ],
    )
    .unwrap();
    let writer = ParquetSegmentWriter::new(
        WriterOptions {
            row_group_size: 2,
            ..WriterOptions::default()
        }
        .with_statistics_columns(["id", "seq"])
        .with_bloom_filter_columns(["id"]),
    );
    let mut encoded = Vec::new();
    writer
        .write_record_batches(&mut encoded, schema, vec![batch])
        .unwrap();
    let file_size = encoded.len() as u64;
    let client = ObjectStoreClient::in_memory();
    let key = "segments/profile.parquet";
    client
        .put(key, &encoded, koldstore_storage::PutPrecondition::Overwrite)
        .unwrap();

    let (_rows, profile) = read_clean_cold_rows_from_object_store_with_size(
        client.store(),
        key,
        Some(file_size),
        &[PgColumn::new("id", PgType::Int8, false)],
        &["id".to_string()],
        &ParquetReadOptions::new()
            .with_columns(["id"])
            .with_pk_values("id", ["4"])
            .with_profile_mode(ParquetProfileMode::Counts),
    )
    .unwrap();

    assert!(profile.footer_first);
    assert_eq!(profile.row_groups_total, 3);
    assert_eq!(profile.row_groups_selected, vec![1]);
    assert_eq!(profile.row_groups_skipped, 2);
    assert!(profile.stats_pruned);
    assert_eq!(profile.bloom, BloomPruneMode::SkippedAfterStats);
    assert_eq!(profile.bloom_filters_fetched, 0);
    assert!(profile.bytes_read < file_size);
    assert!(!profile.footer_cache_hit);
    assert!(profile.format_io_summary().contains("footer-first"));
    assert!(profile.format_row_groups_summary().contains("selected=[1]"));
    assert!(profile
        .format_bloom_summary()
        .contains("skipped_after_stats"));

    // Non-PK reads use Skip footers and populate the cache.
    let (_rows_full, profile_full) = read_clean_cold_rows_from_object_store_with_size(
        client.store(),
        key,
        Some(file_size),
        &[PgColumn::new("id", PgType::Int8, false)],
        &["id".to_string()],
        &ParquetReadOptions::new()
            .with_columns(["id"])
            .with_profile_mode(ParquetProfileMode::Counts),
    )
    .unwrap();
    assert!(!profile_full.footer_cache_hit);

    let (_rows2, profile2) = read_clean_cold_rows_from_object_store_with_size(
        client.store(),
        key,
        Some(file_size),
        &[PgColumn::new("id", PgType::Int8, false)],
        &["id".to_string()],
        &ParquetReadOptions::new()
            .with_columns(["id"])
            .with_profile_mode(ParquetProfileMode::Counts),
    )
    .unwrap();
    assert!(
        profile2.footer_cache_hit,
        "second non-PK read of the same segment must reuse cached Skip footer metadata"
    );
    assert!(profile2.format_io_summary().contains("footer_cache=hit"));

    let (missing_rows, missing_profile) = read_clean_cold_rows_from_object_store_with_size(
        client.store(),
        key,
        Some(file_size),
        &[PgColumn::new("id", PgType::Int8, false)],
        &["id".to_string()],
        &ParquetReadOptions::new()
            .with_columns(["id"])
            .with_row_groups([0, 1, 2])
            .with_pk_values("id", ["7"])
            .with_profile_mode(ParquetProfileMode::Counts),
    )
    .unwrap();
    assert!(missing_rows.is_empty());
    assert_eq!(
        missing_profile.row_groups_selected,
        Vec::<usize>::new(),
        "footer stats must refine catalog-selected row groups"
    );
    assert_eq!(missing_profile.row_groups_skipped, 3);
    assert!(missing_profile.stats_pruned);

    let (unprofiled_rows, unprofiled) = read_clean_cold_rows_from_object_store_with_size(
        client.store(),
        key,
        Some(file_size),
        &[PgColumn::new("id", PgType::Int8, false)],
        &["id".to_string()],
        &ParquetReadOptions::new()
            .with_columns(["id"])
            .with_profile_mode(ParquetProfileMode::Disabled),
    )
    .unwrap();
    assert_eq!(unprofiled_rows.len(), 6);
    assert_eq!(unprofiled, Default::default());
}

#[test]
fn object_store_pk_probe_applies_page_index_row_selection() {
    use std::sync::Arc;

    use arrow_array::{BooleanArray, Int16Array, Int64Array, RecordBatch, UInt32Array};
    use arrow_schema::{DataType, Field, Schema};
    use koldstore_parquet::{
        PageIndexPruneMode, ParquetProfileMode, ParquetSegmentWriter, PgColumn, PgType,
        WriterOptions, read_clean_cold_rows_from_object_store_with_size,
    };
    use koldstore_storage::{ObjectStoreClient, StorageClient};

    // One large row group with tiny data pages so page-index pruning can skip
    // pages inside the surviving row group.
    let ids: Vec<i64> = (1..=64).collect();
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("seq", DataType::Int64, false),
        Field::new("op", DataType::Int16, false),
        Field::new("deleted", DataType::Boolean, false),
        Field::new("schema_version", DataType::UInt32, false),
    ]));
    let mut batches = Vec::new();
    for chunk in ids.chunks(8) {
        let chunk = chunk.to_vec();
        batches.push(
            RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(Int64Array::from(chunk.clone())),
                    Arc::new(Int64Array::from(chunk.clone())),
                    Arc::new(Int16Array::from(vec![1_i16; chunk.len()])),
                    Arc::new(BooleanArray::from(vec![false; chunk.len()])),
                    Arc::new(UInt32Array::from(vec![1_u32; chunk.len()])),
                ],
            )
            .unwrap(),
        );
    }
    let writer = ParquetSegmentWriter::new(
        WriterOptions {
            row_group_size: 64,
            data_page_row_count_limit: Some(8),
            ..WriterOptions::default()
        }
        .with_statistics_columns(["id", "seq"])
        .with_bloom_filter_columns(["id"]),
    );
    let mut encoded = Vec::new();
    writer
        .write_record_batches(&mut encoded, schema, batches)
        .unwrap();
    let file_size = encoded.len() as u64;
    let client = ObjectStoreClient::in_memory();
    let key = "segments/page-index.parquet";
    client
        .put(key, &encoded, koldstore_storage::PutPrecondition::Overwrite)
        .unwrap();

    let (rows, profile) = read_clean_cold_rows_from_object_store_with_size(
        client.store(),
        key,
        Some(file_size),
        &[PgColumn::new("id", PgType::Int8, false)],
        &["id".to_string()],
        &ParquetReadOptions::new()
            .with_columns(["id"])
            .with_pk_values("id", ["50"])
            .with_profile_mode(ParquetProfileMode::Counts),
    )
    .unwrap();

    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].pk_json["id"], json!(50));
    assert_eq!(profile.page_index, PageIndexPruneMode::Applied);
    assert!(profile.pages_total > 1, "expected multiple data pages");
    assert!(
        profile.pages_skipped > 0,
        "page-index prune should skip non-matching pages (total={}, selected={}, skipped={})",
        profile.pages_total,
        profile.pages_selected,
        profile.pages_skipped
    );
    assert!(profile.format_page_index_summary().contains("applied"));
    assert!(profile.bytes_read < file_size);
}

/// A 16-bit primary key is stored as Parquet INT32 with 16-bit logical annotation; a point lookup must
/// still find its row (regression guard for smallint primary keys).
#[test]
fn smallint_pk_point_lookup_finds_rows_via_stats_and_bloom() {
    use std::sync::Arc;

    use arrow_array::{BooleanArray, Int16Array, Int64Array, RecordBatch, UInt32Array};
    use arrow_schema::{DataType, Field, Schema};
    use koldstore_parquet::{
        ParquetSegmentWriter, PgColumn, PgType, WriterOptions, read_clean_cold_rows_with_options,
        select_row_groups_for_pk_values,
    };

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("smallint-pk.parquet");
    let ids = vec![1_i16, 2, 3, 4, 5, 6];
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int16, false),
        Field::new("seq", DataType::Int64, false),
        Field::new("op", DataType::Int16, false),
        Field::new("deleted", DataType::Boolean, false),
        Field::new("schema_version", DataType::UInt32, false),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int16Array::from(ids.clone())),
            Arc::new(Int64Array::from(vec![1_i64, 2, 3, 4, 5, 6])),
            Arc::new(Int16Array::from(vec![1_i16; ids.len()])),
            Arc::new(BooleanArray::from(vec![false; ids.len()])),
            Arc::new(UInt32Array::from(vec![1_u32; ids.len()])),
        ],
    )
    .unwrap();
    let writer = ParquetSegmentWriter::new(
        WriterOptions {
            row_group_size: 2,
            ..WriterOptions::default()
        }
        .with_statistics_columns(["id", "seq"])
        .with_bloom_filter_columns(["id"]),
    );
    let file = std::fs::File::create(&path).unwrap();
    let metadata = writer
        .write_record_batches(file, schema, vec![batch])
        .unwrap();
    assert_eq!(metadata.num_row_groups(), 3);

    let decision = select_row_groups_for_pk_values(&path, "id", &["4".to_string()]).unwrap();
    assert_eq!(decision.selected_row_groups, vec![1], "row group holding id 4");
    let columns = vec![PgColumn::new("id", PgType::Int2, false)];
    let rows = read_clean_cold_rows_with_options(
        &path,
        &columns,
        &["id".to_string()],
        &ParquetReadOptions::new()
            .with_columns(["id"])
            .with_pk_values("id", ["4"]),
    )
    .unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].pk_json["id"], json!(4));
}

#[test]
fn footer_column_ranges_prune_row_groups_of_columns_without_segment_statistics() {
    use std::sync::Arc;

    use arrow_array::{BooleanArray, Int16Array, Int32Array, Int64Array, RecordBatch, StringArray, UInt32Array};
    use arrow_schema::{DataType, Field, Schema};
    use koldstore_parquet::{
        prune_row_groups_by_column_ranges, read_clean_cold_rows_with_options, ColumnRange, ParquetSegmentWriter,
        PgColumn, PgType, WriterOptions,
    };
    use koldstore_sortkey::{encode_sort_key, SortKeyType, SortKeyValue};

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("footer-ranges.parquet");
    // Three row groups of 2 rows: grp 10/11, 20/21, 30/31; code a/a, b/b, c/c. Only id and seq
    // are segment-statistics columns; grp and code get footer (chunk) statistics only.
    let ids = vec![1_i64, 2, 3, 4, 5, 6];
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("grp", DataType::Int32, false),
        Field::new("code", DataType::Utf8, false),
        Field::new("seq", DataType::Int64, false),
        Field::new("op", DataType::Int16, false),
        Field::new("deleted", DataType::Boolean, false),
        Field::new("schema_version", DataType::UInt32, false),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int64Array::from(ids.clone())),
            Arc::new(Int32Array::from(vec![10, 11, 20, 21, 30, 31])),
            Arc::new(StringArray::from(vec!["a", "a", "b", "b", "c", "c"])),
            Arc::new(Int64Array::from(ids.clone())),
            Arc::new(Int16Array::from(vec![1_i16; ids.len()])),
            Arc::new(BooleanArray::from(vec![false; ids.len()])),
            Arc::new(UInt32Array::from(vec![1_u32; ids.len()])),
        ],
    )
    .unwrap();
    let writer = ParquetSegmentWriter::new(
        WriterOptions { row_group_size: 2, ..WriterOptions::default() }.with_statistics_columns(["id", "seq"]),
    );
    let metadata = writer
        .write_record_batches(std::fs::File::create(&path).unwrap(), schema, vec![batch])
        .unwrap();
    assert_eq!(metadata.num_row_groups(), 3);
    let int4 = |value: i32| Some(encode_sort_key(&SortKeyValue::Int4(value)).unwrap());
    let text = |value: &str| Some(encode_sort_key(&SortKeyValue::Text(value.to_string())).unwrap());
    let all = [0, 1, 2];
    let range = |column: &str, sort_key_type, lower, upper| ColumnRange {
        column: column.to_string(),
        sort_key_type,
        lower,
        upper,
    };

    // grp BETWEEN 15 AND 25: only the middle row group.
    let grp = range("grp", SortKeyType::Int4, int4(15), int4(25));
    assert_eq!(prune_row_groups_by_column_ranges(&metadata, &all, std::slice::from_ref(&grp)), vec![1]);
    // grp >= 31 and grp < 0: the last row group, then none.
    assert_eq!(prune_row_groups_by_column_ranges(&metadata, &all, &[range("grp", SortKeyType::Int4, int4(31), None)]), vec![2]);
    assert!(prune_row_groups_by_column_ranges(&metadata, &all, &[range("grp", SortKeyType::Int4, None, int4(-1))]).is_empty());
    // Only the row groups passed in are considered.
    assert_eq!(prune_row_groups_by_column_ranges(&metadata, &[0, 2], std::slice::from_ref(&grp)), Vec::<usize>::new());
    // code = 'b': the middle row group. Text ranges compare bytes (the planner passes them only for
    // byte-ordered collations): code BETWEEN 'b' AND 'bz' -> the middle group, code > 'b' -> the last.
    assert_eq!(prune_row_groups_by_column_ranges(&metadata, &all, &[range("code", SortKeyType::Text, text("b"), text("b"))]), vec![1]);
    assert_eq!(prune_row_groups_by_column_ranges(&metadata, &all, &[range("code", SortKeyType::Text, text("b"), text("bz"))]), vec![1]);
    assert_eq!(prune_row_groups_by_column_ranges(&metadata, &all, &[range("code", SortKeyType::Text, text("b\u{1}"), None)]), vec![2]);
    // An unknown column, or a type whose statistics do not map, keeps every row group.
    assert_eq!(prune_row_groups_by_column_ranges(&metadata, &all, &[range("missing", SortKeyType::Int4, int4(15), int4(25))]), all.to_vec());
    assert_eq!(prune_row_groups_by_column_ranges(&metadata, &all, &[range("grp", SortKeyType::Int8, Some(encode_sort_key(&SortKeyValue::Int8(15)).unwrap()), None)]), all.to_vec());

    // The local reader applies them too.
    let rows = read_clean_cold_rows_with_options(
        &path,
        &[PgColumn::new("id", PgType::Int8, false)],
        &["id".to_string()],
        &ParquetReadOptions::new().with_columns(["id"]).with_column_range(grp),
    )
    .unwrap();
    let mut read: Vec<i64> = rows.iter().map(|row| row.pk_json["id"].as_i64().unwrap()).collect();
    read.sort_unstable();
    assert_eq!(read, vec![3, 4]);
}

#[test]
fn streaming_writer_records_numeric_row_group_bounds_in_numeric_order() {
    use std::sync::Arc;

    use arrow_array::{Int64Array, RecordBatch, StringArray};
    use arrow_schema::{DataType, Field, Schema};
    use koldstore_parquet::{
        decode_numeric_row_group_bounds, prune_row_groups_by_column_ranges, ColumnRange,
        StreamingParquetSegmentWriter, WriterOptions,
    };
    use koldstore_sortkey::{encode_numeric_key, SortKeyType};

    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("amount", DataType::Utf8, true),
    ]));
    // Row groups (one per batch): 9/10.5, 100/-3, null/null, 2/NaN. As text "10.5" < "9", so
    // Parquet's own statistics could not prune by value.
    let batches = [
        (vec![1_i64, 2], vec![Some("9"), Some("10.5")]),
        (vec![3, 4], vec![Some("100"), Some("-3")]),
        (vec![5, 6], vec![None, None]),
        (vec![7, 8], vec![Some("2.00"), Some("NaN")]),
    ];
    let mut writer = StreamingParquetSegmentWriter::try_new(
        schema.clone(),
        WriterOptions::default().with_numeric_bound_columns(["amount", "missing"]),
    )
    .unwrap();
    for (ids, amounts) in batches {
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Int64Array::from(ids)), Arc::new(StringArray::from(amounts))],
        )
        .unwrap();
        writer.write_batch(&batch).unwrap();
    }
    let metadata = writer.finish_with_metadata().unwrap().metadata;
    assert_eq!(metadata.num_row_groups(), 4);
    let bounds = decode_numeric_row_group_bounds(&metadata).unwrap();
    assert_eq!(bounds.keys().collect::<Vec<_>>(), vec!["amount"]);
    let key = |text: &str| encode_numeric_key(text).unwrap();
    assert_eq!(bounds["amount"][0], Some((key("9"), key("10.5"))));
    assert_eq!(bounds["amount"][1], Some((key("-3"), key("100"))));

    let all = [0, 1, 2, 3];
    let range = |lower: Option<&str>, upper: Option<&str>| ColumnRange {
        column: "amount".to_string(),
        sort_key_type: SortKeyType::Numeric,
        lower: lower.map(key),
        upper: upper.map(key),
    };
    let prune = |range: ColumnRange| prune_row_groups_by_column_ranges(&metadata, &all, &[range]);
    // amount BETWEEN 10 AND 11: the first group (9..10.5, which text order would put outside), the
    // second (-3..100) and the last (2..NaN); never the all-null group.
    assert_eq!(prune(range(Some("10"), Some("11"))), vec![0, 1, 3]);
    // amount = 2 (written as 2.00): the second and last groups; amount < 0: the second.
    assert_eq!(prune(range(Some("2"), Some("2"))), vec![1, 3]);
    assert_eq!(prune(range(Some("10.6"), Some("99"))), vec![1, 3]);
    assert_eq!(prune(range(None, Some("-0.5"))), vec![1]);
    // amount > 1000: NaN sorts above every number, as in PostgreSQL.
    assert_eq!(prune(range(Some("1000.01"), None)), vec![3]);
}

#[test]
fn footer_statistics_current_tells_files_from_before_and_after_2026_12_26_apart() {
    use std::sync::Arc;

    use arrow_array::{Int64Array, RecordBatch, StringArray};
    use arrow_schema::{DataType, Field, Schema};
    use koldstore_parquet::{footer_statistics_current, StreamingParquetSegmentWriter, WriterOptions};

    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("note", DataType::Utf8, true),
        Field::new("amount", DataType::Utf8, true),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int64Array::from(vec![1_i64, 2])),
            Arc::new(StringArray::from(vec![Some("a"), None])),
            Arc::new(StringArray::from(vec![Some("1.5"), Some("2")])),
        ],
    )
    .unwrap();
    let write = |options: WriterOptions| {
        let mut writer = StreamingParquetSegmentWriter::try_new(schema.clone(), options).unwrap();
        writer.write_batch(&batch).unwrap();
        writer.finish_with_metadata().unwrap().metadata
    };
    let base = WriterOptions::default().with_statistics_columns(["id"]).with_numeric_bound_columns(["amount"]);
    let current = write(base.clone());
    assert!(footer_statistics_current(&current, &["amount"]));
    // Old files: statistics only for the statistics columns, no numeric bounds.
    let legacy = write(base.clone().with_legacy_footer_statistics(true).with_numeric_bound_columns(Vec::<String>::new()));
    assert!(!footer_statistics_current(&legacy, &[]));
    // Chunk statistics but no numeric bounds (written between the two changes): stale only for a
    // table with a numeric column in the file.
    let no_numeric = write(base.with_numeric_bound_columns(Vec::<String>::new()));
    assert!(footer_statistics_current(&no_numeric, &[]));
    assert!(footer_statistics_current(&no_numeric, &["missing"]));
    assert!(!footer_statistics_current(&no_numeric, &["amount"]));
}
