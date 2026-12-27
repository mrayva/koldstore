//! Parquet footer summaries and packed catalog metadata extraction.

use std::collections::BTreeMap;

use koldstore_common::{ColumnId, ColumnRef};
use koldstore_sortkey::{
    encode_sort_key, encode_sort_key_pg_text, unix_days_to_pg, unix_micros_to_pg, SortKeyType,
    SortKeyValue, CODEC_VERSION,
};
use parquet::file::metadata::ParquetMetaData;
use parquet::file::statistics::Statistics;
use serde::{Deserialize, Serialize};

use crate::schema::{ColdMetadataColumn, PgColumn};

type PackedSortKeyBounds = (Vec<u8>, Vec<u8>);

/// Min/max stats for one column.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ColumnStats {
    pub min: serde_json::Value,
    pub max: serde_json::Value,
}

/// Row-group statistics.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RowGroupStats {
    pub row_group: usize,
    pub min_seq: Option<i64>,
    pub max_seq: Option<i64>,
}

/// File footer summary.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct FooterSummary {
    pub row_groups: Vec<RowGroupStats>,
}

/// Segment-level metadata extracted from a written Parquet footer.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SegmentFooterMetadata {
    /// Minimum `_seq`.
    pub min_seq: i64,
    /// Maximum `_seq`.
    pub max_seq: i64,
    /// Segment row count.
    pub row_count: u64,
    /// Final object byte size.
    pub byte_size: u64,
    /// Schema version written into the segment.
    pub schema_version: u32,
    /// Column stats used for manifest and local pruning metadata.
    pub column_stats: BTreeMap<String, ColumnStats>,
}

/// Packed row-group bounds for one safely indexable application column.
///
/// Every row-group vector is positionally aligned: index `n` describes Parquet
/// row group `n`. A missing bound means either a proven all-null group or
/// unavailable statistics; [`Self::row_group_null_counts`] distinguishes them.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PackedColumnIndex {
    /// Stable PostgreSQL attribute number.
    pub column_id: ColumnId,
    /// PostgreSQL type OID used to interpret Sort Key V1 bytes.
    pub type_oid: u32,
    /// Persisted Sort Key codec version.
    pub codec_version: i16,
    /// Inclusive segment lower bound when every value-bearing row group is known.
    pub min_value: Option<Vec<u8>>,
    /// Inclusive segment upper bound when every value-bearing row group is known.
    pub max_value: Option<Vec<u8>>,
    /// Per-row-group inclusive lower bounds.
    pub row_group_min_values: Vec<Option<Vec<u8>>>,
    /// Per-row-group inclusive upper bounds.
    pub row_group_max_values: Vec<Option<Vec<u8>>>,
    /// Per-row-group null counts; `None` means the footer did not report one.
    pub row_group_null_counts: Vec<Option<i64>>,
    /// Optional membership bitmap over this column's values (see `koldstore_sortkey::summary`).
    /// Filled by the flush writer, not derivable from the footer; `None` never prunes.
    #[serde(default)]
    pub value_summary: Option<Vec<u8>>,
    /// Lexicographic minimum of the whole composite primary-key tuple of the segment (framed Sort Key
    /// V1 bytes, see `key_bounds`). Carried by the first key column's row of a composite key only.
    #[serde(default)]
    pub key_min: Option<Vec<u8>>,
    /// Lexicographic maximum of the key tuple; see [`Self::key_min`].
    #[serde(default)]
    pub key_max: Option<Vec<u8>>,
}

/// Footer-derived metadata persisted beside one immutable cold segment.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PackedSegmentMetadata {
    /// Total logical rows reported by the finalized footer.
    pub row_count: i64,
    /// Inclusive segment minimum SeqId derived from row-group minima.
    pub min_seq: i64,
    /// Inclusive segment maximum SeqId derived from row-group maxima.
    pub max_seq: i64,
    /// Number of non-empty Parquet row groups.
    pub row_group_count: usize,
    /// Logical rows in each row group.
    pub row_group_row_counts: Vec<i64>,
    /// Required minimum SeqId for each row group.
    pub row_group_min_seqs: Vec<i64>,
    /// Required maximum SeqId for each row group.
    pub row_group_max_seqs: Vec<i64>,
    /// Packed bounds for supported indexed application columns.
    pub column_indexes: Vec<PackedColumnIndex>,
}

/// Extracts compact catalog metadata from the finalized Parquet footer.
///
/// Supported indexed columns are encoded directly into Sort Key V1 bytes.
/// Unsupported types are omitted. Required non-null primary-key columns and
/// the internal SeqId column must have exact min/max statistics in every row
/// group or extraction fails.
///
/// # Errors
///
/// Returns an error for an empty file, missing/malformed SeqId statistics,
/// missing indexed catalog columns, physical-type mismatches, or incomplete
/// required primary-key statistics.
pub fn extract_packed_segment_metadata(
    metadata: &ParquetMetaData,
    columns: &[PgColumn],
    indexed_columns: &[ColumnRef],
    primary_key_columns: &[String],
) -> Result<PackedSegmentMetadata, String> {
    if metadata.num_row_groups() == 0 {
        return Err("cold segment footer contains no row groups".to_string());
    }

    let seq_column_index = parquet_column_index(metadata, ColdMetadataColumn::Seq.name())
        .ok_or_else(|| "cold segment footer is missing required `seq` column".to_string())?;
    let mut row_group_row_counts = Vec::with_capacity(metadata.num_row_groups());
    let mut row_group_min_seqs = Vec::with_capacity(metadata.num_row_groups());
    let mut row_group_max_seqs = Vec::with_capacity(metadata.num_row_groups());
    for (row_group_id, row_group) in metadata.row_groups().iter().enumerate() {
        let row_count = row_group.num_rows();
        if row_count <= 0 {
            return Err(format!(
                "cold segment row group {row_group_id} has non-positive row count {row_count}"
            ));
        }
        let statistics = row_group
            .column(seq_column_index)
            .statistics()
            .ok_or_else(|| {
                format!(
                    "cold segment row group {row_group_id} is missing required `seq` statistics"
                )
            })?;
        let (min_seq, max_seq) = exact_i64_bounds(statistics).ok_or_else(|| {
            format!(
                "cold segment row group {row_group_id} has incomplete required `seq` statistics"
            )
        })?;
        if min_seq <= 0 || min_seq > max_seq {
            return Err(format!(
                "cold segment row group {row_group_id} has invalid `seq` bounds {min_seq}..={max_seq}"
            ));
        }
        row_group_row_counts.push(row_count);
        row_group_min_seqs.push(min_seq);
        row_group_max_seqs.push(max_seq);
    }

    let mut column_indexes = Vec::with_capacity(indexed_columns.len());
    for indexed_column in indexed_columns {
        let column = columns
            .iter()
            .find(|column| column.name == indexed_column.name)
            .ok_or_else(|| {
                format!(
                    "indexed column `{}` is missing from Parquet catalog columns",
                    indexed_column.name
                )
            })?;
        let type_oid = column.pg_type.type_oid();
        let Some(sort_key_type) = SortKeyType::from_type_oid_for_bounds(type_oid) else {
            continue;
        };
        let column_index = parquet_column_index(metadata, &column.name).ok_or_else(|| {
            format!(
                "cold segment footer is missing indexed column `{}`",
                column.name
            )
        })?;
        // A text key's bounds are best-effort: Parquet truncates long string statistics (still valid
        // bounds) and a missing one only means the segment is not pruned by it, so never fail a flush.
        let required = !column.nullable
            && sort_key_type.is_order_column_type()
            && primary_key_columns
                .iter()
                .any(|primary_key| primary_key == &column.name);
        column_indexes.push(extract_column_index(
            metadata,
            column_index,
            indexed_column.column_id,
            type_oid,
            sort_key_type,
            required,
            &column.name,
            &row_group_row_counts,
        )?);
    }

    let row_count = row_group_row_counts
        .iter()
        .try_fold(0_i64, |total, count| {
            total
                .checked_add(*count)
                .ok_or_else(|| "cold segment footer row count exceeds bigint range".to_string())
        })?;
    let min_seq = row_group_min_seqs
        .iter()
        .copied()
        .min()
        .expect("non-empty row-group metadata");
    let max_seq = row_group_max_seqs
        .iter()
        .copied()
        .max()
        .expect("non-empty row-group metadata");

    Ok(PackedSegmentMetadata {
        row_count,
        min_seq,
        max_seq,
        row_group_count: metadata.num_row_groups(),
        row_group_row_counts,
        row_group_min_seqs,
        row_group_max_seqs,
        column_indexes,
    })
}

#[allow(clippy::too_many_arguments)]
fn extract_column_index(
    metadata: &ParquetMetaData,
    column_index: usize,
    column_id: ColumnId,
    type_oid: u32,
    sort_key_type: SortKeyType,
    required: bool,
    column_name: &str,
    row_group_row_counts: &[i64],
) -> Result<PackedColumnIndex, String> {
    let mut row_group_min_values = Vec::with_capacity(metadata.num_row_groups());
    let mut row_group_max_values = Vec::with_capacity(metadata.num_row_groups());
    let mut row_group_null_counts = Vec::with_capacity(metadata.num_row_groups());
    let mut segment_bounds_complete = true;

    for (row_group_id, row_group) in metadata.row_groups().iter().enumerate() {
        let statistics = row_group.column(column_index).statistics();
        let null_count = statistics
            .and_then(Statistics::null_count_opt)
            .map(|count| i64::try_from(count).map_err(|error| error.to_string()))
            .transpose()?;
        if null_count.is_some_and(|count| count < 0 || count > row_group_row_counts[row_group_id]) {
            return Err(format!(
                "cold segment row group {row_group_id} has invalid `{column_name}` null count"
            ));
        }
        // `numeric` is stored as text, so its Parquet statistics order digits as strings: no use. Its
        // segment bounds are computed from the values at flush time (see koldstore-flush); the
        // per-row-group bounds stay unknown and the row groups are simply not narrowed.
        // `bpchar` likewise: its statistics are of the padded text, its bounds of the trimmed value.
        let bounds = if sort_key_type == SortKeyType::Numeric || type_oid == 1042 {
            None
        } else {
            statistics
                .map(|statistics| exact_sort_key_bounds(sort_key_type, statistics))
                .transpose()?
                .flatten()
        };
        let all_null = null_count == Some(row_group_row_counts[row_group_id]);
        if all_null && bounds.is_some() {
            return Err(format!(
                "cold segment row group {row_group_id} has `{column_name}` bounds for an all-null column"
            ));
        }
        if bounds.is_none() && !all_null {
            segment_bounds_complete = false;
            if required {
                return Err(format!(
                    "cold segment row group {row_group_id} has incomplete required `{column_name}` statistics"
                ));
            }
        }
        let (min_value, max_value) = bounds.unzip();
        row_group_min_values.push(min_value);
        row_group_max_values.push(max_value);
        row_group_null_counts.push(null_count);
    }

    let min_value = segment_bounds_complete
        .then(|| row_group_min_values.iter().filter_map(Clone::clone).min())
        .flatten();
    let max_value = segment_bounds_complete
        .then(|| row_group_max_values.iter().filter_map(Clone::clone).max())
        .flatten();

    Ok(PackedColumnIndex {
        column_id,
        type_oid,
        codec_version: CODEC_VERSION,
        min_value,
        max_value,
        row_group_min_values,
        row_group_max_values,
        row_group_null_counts,
        value_summary: None,
        key_min: None,
        key_max: None,
    })
}

/// The row groups of `selected` that footer statistics cannot rule out for every range: a row group
/// is skipped when its column's min/max lies wholly outside a range. A column without statistics,
/// with inexact ones, or of a type whose statistics do not map to Sort Key bytes keeps the row group.
/// Text ranges compare UTF-8 bytes: the caller passes a text range only when its collation orders
/// bytes (before 2026-12-26 only equalities were applied). `numeric` uses the footer's
/// [`NUMERIC_ROW_GROUP_BOUNDS_KEY`] bounds, not Parquet's statistics of its text.
#[must_use]
pub fn prune_row_groups_by_column_ranges(
    metadata: &ParquetMetaData,
    selected: &[usize],
    ranges: &[crate::reader::ColumnRange],
) -> Vec<usize> {
    let numeric = ranges
        .iter()
        .any(|range| range.sort_key_type == SortKeyType::Numeric)
        .then(|| decode_numeric_row_group_bounds(metadata))
        .flatten()
        .unwrap_or_default();
    let columns: Vec<(Option<usize>, &crate::reader::ColumnRange)> = ranges
        .iter()
        .map(|range| (parquet_column_index(metadata, &range.column), range))
        .collect();
    selected
        .iter()
        .copied()
        .filter(|&row_group| {
            columns.iter().all(|(column_index, range)| {
                if range.sort_key_type == SortKeyType::Numeric {
                    // Parquet's statistics are of the text; flush's footer bounds are in numeric order.
                    let Some(Some((min, max))) =
                        numeric.get(&range.column).and_then(|groups| groups.get(row_group))
                    else {
                        return true;
                    };
                    return range.lower.as_ref().is_none_or(|lower| max >= lower)
                        && range.upper.as_ref().is_none_or(|upper| min <= upper);
                }
                let Some(column_index) = column_index else {
                    return true;
                };
                let Some(statistics) = metadata
                    .row_groups()
                    .get(row_group)
                    .and_then(|group| group.columns().get(*column_index))
                    .and_then(|chunk| chunk.statistics())
                else {
                    return true;
                };
                let Ok(Some((min, max))) = exact_sort_key_bounds(range.sort_key_type, statistics) else {
                    return true;
                };
                range.lower.as_ref().is_none_or(|lower| max >= *lower)
                    && range.upper.as_ref().is_none_or(|upper| min <= *upper)
            })
        })
        .collect()
}

/// Footer key-value entry holding each `numeric` column's row-group bounds in numeric order (the keys of
/// `koldstore_sortkey::encode_numeric_key`): JSON `{"column": [["<hex min>", "<hex max>"] | null, ...]}`,
/// one entry per row group. Written by flush since 2026-12-26; files without it are not pruned by it.
pub const NUMERIC_ROW_GROUP_BOUNDS_KEY: &str = "koldstore.numeric_row_group_bounds";

type RowGroupBounds = Vec<Option<(Vec<u8>, Vec<u8>)>>;

/// Encodes [`NUMERIC_ROW_GROUP_BOUNDS_KEY`]'s value.
#[must_use]
pub fn encode_numeric_row_group_bounds<'a>(
    columns: impl IntoIterator<Item = (&'a str, &'a [Option<(Vec<u8>, Vec<u8>)>])>,
) -> String {
    fn hex(bytes: &[u8]) -> String {
        bytes.iter().map(|byte| format!("{byte:02x}")).collect()
    }
    let object: serde_json::Map<String, serde_json::Value> = columns
        .into_iter()
        .map(|(column, groups)| {
            let groups = groups
                .iter()
                .map(|bounds| match bounds {
                    Some((min, max)) => serde_json::json!([hex(min), hex(max)]),
                    None => serde_json::Value::Null,
                })
                .collect();
            (column.to_string(), serde_json::Value::Array(groups))
        })
        .collect();
    serde_json::Value::Object(object).to_string()
}

/// Decodes [`NUMERIC_ROW_GROUP_BOUNDS_KEY`] from a file's footer; `None` when absent or malformed.
/// A column whose list does not have one entry per row group is left out.
#[must_use]
pub fn decode_numeric_row_group_bounds(
    metadata: &ParquetMetaData,
) -> Option<BTreeMap<String, RowGroupBounds>> {
    fn unhex(text: &str) -> Option<Vec<u8>> {
        if text.len() % 2 != 0 {
            return None;
        }
        (0..text.len())
            .step_by(2)
            .map(|index| u8::from_str_radix(text.get(index..index + 2)?, 16).ok())
            .collect()
    }
    let value = metadata
        .file_metadata()
        .key_value_metadata()?
        .iter()
        .find(|entry| entry.key == NUMERIC_ROW_GROUP_BOUNDS_KEY)?
        .value
        .as_deref()?;
    let parsed: serde_json::Value = serde_json::from_str(value).ok()?;
    let row_groups = metadata.num_row_groups();
    let mut columns = BTreeMap::new();
    for (column, groups) in parsed.as_object()? {
        let Some(groups) = groups.as_array() else {
            continue;
        };
        if groups.len() != row_groups {
            continue;
        }
        let bounds: RowGroupBounds = groups
            .iter()
            .map(|group| {
                let pair = group.as_array()?;
                Some((unhex(pair.first()?.as_str()?)?, unhex(pair.get(1)?.as_str()?)?))
            })
            .collect();
        columns.insert(column.clone(), bounds);
    }
    Some(columns)
}

/// Whether a segment file carries the footer statistics flush writes since 2026-12-26: row-group
/// (chunk) min/max for every top-level column, and numeric-order bounds
/// ([`NUMERIC_ROW_GROUP_BOUNDS_KEY`]) for each of `numeric_columns` (physical names) the file holds.
/// Files written before then are rewritten by `koldstore.rewrite_cold_segments` to get them.
#[must_use]
pub fn footer_statistics_current(metadata: &ParquetMetaData, numeric_columns: &[&str]) -> bool {
    let schema = metadata.file_metadata().schema_descr();
    let top_level: Vec<usize> = (0..schema.num_columns())
        .filter(|index| schema.column(*index).path().parts().len() == 1)
        .collect();
    let chunk_statistics = metadata.row_groups().iter().all(|group| {
        group.num_rows() == 0
            || top_level
                .iter()
                .all(|index| group.columns().get(*index).is_some_and(|chunk| chunk.statistics().is_some()))
    });
    if !chunk_statistics {
        return false;
    }
    let present: Vec<&str> = numeric_columns
        .iter()
        .copied()
        .filter(|name| parquet_column_index(metadata, name).is_some())
        .collect();
    if present.is_empty() {
        return true;
    }
    let Some(bounds) = decode_numeric_row_group_bounds(metadata) else {
        return false;
    };
    present.iter().all(|name| bounds.contains_key(*name))
}

fn parquet_column_index(metadata: &ParquetMetaData, column_name: &str) -> Option<usize> {
    metadata
        .file_metadata()
        .schema_descr()
        .columns()
        .iter()
        .position(|column| column.name() == column_name)
}

fn exact_i64_bounds(statistics: &Statistics) -> Option<(i64, i64)> {
    if !statistics.min_is_exact() || !statistics.max_is_exact() {
        return None;
    }
    match statistics {
        Statistics::Int64(values) => values.min_opt().copied().zip(values.max_opt().copied()),
        _ => None,
    }
}

fn exact_sort_key_bounds(
    sort_key_type: SortKeyType,
    statistics: &Statistics,
) -> Result<Option<PackedSortKeyBounds>, String> {
    if sort_key_type == SortKeyType::Text {
        // Parquet string statistics are the UTF-8 bytes themselves. Long values are truncated (the
        // minimum to a prefix, the maximum to an incremented prefix): inexact, but still a valid lower
        // and upper bound, which is all equality pruning needs.
        return Ok(match statistics {
            Statistics::ByteArray(values) => values
                .min_opt()
                .zip(values.max_opt())
                .map(|(min, max)| (min.data().to_vec(), max.data().to_vec())),
            _ => None,
        });
    }
    if !statistics.min_is_exact() || !statistics.max_is_exact() {
        return Ok(None);
    }
    let values = match (sort_key_type, statistics) {
        (SortKeyType::Bool, Statistics::Boolean(values)) => values
            .min_opt()
            .copied()
            .zip(values.max_opt().copied())
            .map(|(min, max)| (SortKeyValue::Bool(min), SortKeyValue::Bool(max))),
        (SortKeyType::Int2, Statistics::Int32(values)) => values
            .min_opt()
            .copied()
            .zip(values.max_opt().copied())
            .map(|(min, max)| -> Result<_, String> {
                Ok((
                    SortKeyValue::Int2(i16::try_from(min).map_err(|error| error.to_string())?),
                    SortKeyValue::Int2(i16::try_from(max).map_err(|error| error.to_string())?),
                ))
            })
            .transpose()?,
        (SortKeyType::Int4, Statistics::Int32(values)) => values
            .min_opt()
            .copied()
            .zip(values.max_opt().copied())
            .map(|(min, max)| (SortKeyValue::Int4(min), SortKeyValue::Int4(max))),
        (SortKeyType::Int8, Statistics::Int64(values)) => values
            .min_opt()
            .copied()
            .zip(values.max_opt().copied())
            .map(|(min, max)| (SortKeyValue::Int8(min), SortKeyValue::Int8(max))),
        (SortKeyType::Date, Statistics::Int32(values)) => values
            .min_opt()
            .copied()
            .zip(values.max_opt().copied())
            .map(|(min, max)| {
                (
                    SortKeyValue::Date(unix_days_to_pg(min)),
                    SortKeyValue::Date(unix_days_to_pg(max)),
                )
            }),
        (SortKeyType::Timestamp, Statistics::Int64(values)) => values
            .min_opt()
            .copied()
            .zip(values.max_opt().copied())
            .map(|(min, max)| {
                (
                    SortKeyValue::Timestamp(unix_micros_to_pg(min)),
                    SortKeyValue::Timestamp(unix_micros_to_pg(max)),
                )
            }),
        (SortKeyType::Timestamptz, Statistics::Int64(values)) => values
            .min_opt()
            .copied()
            .zip(values.max_opt().copied())
            .map(|(min, max)| {
                (
                    SortKeyValue::Timestamptz(unix_micros_to_pg(min)),
                    SortKeyValue::Timestamptz(unix_micros_to_pg(max)),
                )
            }),
        (SortKeyType::Uuid, Statistics::ByteArray(values)) => {
            let Some((min, max)) = values.min_opt().zip(values.max_opt()) else {
                return Ok(None);
            };
            let min = std::str::from_utf8(min.data())
                .map_err(|error| format!("invalid UUID footer minimum: {error}"))?;
            let max = std::str::from_utf8(max.data())
                .map_err(|error| format!("invalid UUID footer maximum: {error}"))?;
            return Ok(Some((
                encode_sort_key_pg_text(SortKeyType::Uuid, min)
                    .map_err(|error| error.to_string())?,
                encode_sort_key_pg_text(SortKeyType::Uuid, max)
                    .map_err(|error| error.to_string())?,
            )));
        }
        _ => {
            return Err(format!(
                "Parquet statistics physical type does not match Sort Key type {sort_key_type:?}"
            ));
        }
    };

    values
        .map(|(min, max)| {
            Ok((
                encode_sort_key(&min).map_err(|error| error.to_string())?,
                encode_sort_key(&max).map_err(|error| error.to_string())?,
            ))
        })
        .transpose()
}

impl FooterSummary {
    /// Returns segment-level sequence and commit bounds from row groups.
    #[must_use]
    pub fn segment_bounds(&self) -> Option<(i64, i64)> {
        let min_seq = self.row_groups.iter().filter_map(|rg| rg.min_seq).min()?;
        let max_seq = self.row_groups.iter().filter_map(|rg| rg.max_seq).max()?;
        Some((min_seq, max_seq))
    }
}

impl SegmentFooterMetadata {
    /// Extracts segment metadata from footer row-group stats.
    #[must_use]
    pub fn from_footer(
        footer: &FooterSummary,
        row_count: u64,
        byte_size: u64,
        schema_version: u32,
        column_stats: Vec<(String, ColumnStats)>,
    ) -> Option<Self> {
        let (min_seq, max_seq) = footer.segment_bounds()?;

        Some(Self {
            min_seq,
            max_seq,
            row_count,
            byte_size,
            schema_version,
            column_stats: column_stats.into_iter().collect(),
        })
    }
}
