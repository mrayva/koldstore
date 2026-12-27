//! Cold Parquet load and segment pruning for KoldMergeScan.

use std::collections::{BTreeMap, HashMap};
use std::time::Instant;

use crate::object_store::open_managed_object_store_client;
use koldstore_catalog::{preferred_segment_index_access, SegmentIndexLookupShape};
use koldstore_common::{ColdRow, ColumnId, ColumnRef, SeqId};
use koldstore_merge::scan::plan::{
    group_segments_newest_first, retain_pre_merge_cold_prune_predicates,
    validate_prune_predicates_indexed, ColdPruneColumnPolicy, SegmentPrunePredicate,
    SegmentStatsHint,
};
use koldstore_merge::scan::ColdProjectionPlan;
use koldstore_parquet::{
    clean_cold_row_to_common, read_clean_cold_rows_from_object_store_with_size, ParquetProfileMode,
    ParquetReadOptions, PgColumn,
};
use pgrx::pg_sys;

use super::profile::{elapsed_ms, ColdReadProfile, ProfileCollectionMode, SegmentReadProfile};
use super::qual::{
    footer_text_range_predicates, segment_prune_predicates, segment_term_predicates, session_scope_equality,
};
use super::with_hook_disabled;

/// Returns whether safe bounds prove that no active cold segment can match.
///
/// Planner calls pass no parameters and therefore consider constants only.
/// Executor calls may resolve external prepared-statement parameters.
/// Unsupported or mutable columns produce no proof, while missing/incomplete
/// catalog statistics conservatively retain KoldMergeScan.
///
/// # Safety
///
/// `qual` must be a planner-owned expression list for `scanrelid`.
pub(super) unsafe fn cold_side_proven_empty(
    table_oid: pg_sys::Oid,
    scanrelid: pg_sys::Index,
    snapshot: &koldstore_catalog::ManagedTableSnapshot,
    catalog: &koldstore_migrate::ExistingTableCatalog,
    qual: *mut pg_sys::List,
    manifest_generation: u64,
    params: pg_sys::ParamListInfo,
) -> Result<bool, String> {
    let predicates = retain_pre_merge_cold_prune_predicates(
        unsafe { segment_prune_predicates(scanrelid, qual, catalog, params) },
        |column_id| {
            let column = catalog.column_by_attnum(column_id)?;
            Some(cold_prune_column_policy(
                column,
                snapshot.scope_column_id,
                snapshot.segment_order_column_id,
            ))
        },
    );
    let encoded_bounds = encode_prune_predicate_bounds(catalog, &predicates)?;

    let mut candidate_columns = encoded_bounds.keys().copied().collect::<Vec<_>>();
    candidate_columns.sort_by_key(|column_id| {
        let preferred = snapshot
            .segment_order_column_id
            .is_some_and(|id| id.get() == *column_id);
        (!preferred, *column_id)
    });

    for column_id in candidate_columns {
        let Some(column) = catalog.column_by_attnum(column_id) else {
            continue;
        };
        let key = crate::catalog::cache::ColdColumnBoundsCacheKey::new(
            table_oid.to_u32(),
            manifest_generation,
            column_id,
            column.pg_type.type_oid(),
        );
        let Some(cold_bounds) = crate::catalog::cache::cached_cold_column_bounds(key)? else {
            continue;
        };
        let Some((lower, upper)) = encoded_bounds.get(&column_id) else {
            continue;
        };
        if lower
            .as_deref()
            .is_some_and(|value| value > cold_bounds.max_value.as_ref())
            || upper
                .as_deref()
                .is_some_and(|value| value < cold_bounds.min_value.as_ref())
        {
            return Ok(true);
        }
    }

    Ok(false)
}

/// Which Parquet application-column set a cold open should load.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ColdReadPhase {
    /// Order key + PK for OrderedProgressive compete (before body hydrate).
    Compete,
    /// Full emit projection (GeneralMerge / UnorderedHotFirst / fail-open).
    Full,
}

/// Lazily opens safe newest-first segment groups for one CustomScan.
#[derive(Debug)]
pub(super) struct ColdRowStream {
    /// The managed table (for the values of columns added after a segment was written).
    table_oid: pg_sys::Oid,
    client: koldstore_storage::ObjectStoreClient,
    segment_groups: Vec<Vec<SegmentStatsHint>>,
    next_group: usize,
    projection_columns: Vec<ColumnRef>,
    /// Ordered compete/body split; absent when one full open is cheaper.
    late_projection: Option<ColdProjectionPlan>,
    /// Cached migration catalog (shared; avoid cloning column metadata).
    catalog: std::sync::Arc<koldstore_migrate::ExistingTableCatalog>,
    primary_key_columns: Vec<ColumnRef>,
    schema_version: i32,
    pk_probe: Option<(ColumnRef, Vec<String>)>,
    /// Bounds checked against each row group's footer statistics (see [`footer_column_ranges`]).
    footer_ranges: Vec<FooterRange>,
    /// No primary key is stored in more than one active segment (see [`cold_pk_ranges_disjoint`]).
    pk_ranges_disjoint: bool,
    /// Inclusive range of the integer primary keys in the active segments (see [`cold_integer_key_range`]).
    integer_key_range: Option<(i64, i64)>,
    /// `TABLESAMPLE SYSTEM`: read only a sample of each segment's row groups (see
    /// [`Self::enable_row_group_sample`]).
    row_group_sample: Option<koldstore_parquet::RowGroupSample>,
    /// `TABLESAMPLE SYSTEM` over overlapping keys: the segment hints already name the sampled row
    /// groups, plus shadow-only ones (see [`sample_overlapping_row_groups`]).
    row_groups_presampled: bool,
    /// The segment groups as planned, before [`Self::enable_row_group_sample`] replaced them.
    unsampled_groups: Option<Vec<Vec<SegmentStatsHint>>>,
    /// The manifest the segments were planned from (key bounds for the overlapping sample).
    manifest: std::sync::Arc<crate::catalog::cache::CachedManifestScanContext>,
}

type ColdBatch = (Vec<ColdRow>, Vec<SegmentReadProfile>);
type PackedRowGroupSpiRow = (
    uuid::Uuid,
    i16,
    i32,
    Vec<i64>,
    Vec<Option<Vec<u8>>>,
    Vec<Option<Vec<u8>>>,
    Vec<Option<i64>>,
);
type SegmentIndexCandidateSpiRow = (
    uuid::Uuid,
    SegmentStatsHint,
    i16,
    std::sync::Arc<crate::catalog::cache::CachedPackedRowGroupIndex>,
);

/// Borrowed PostgreSQL/catalog inputs for planning one lazy cold stream.
pub(super) struct ColdStreamPlanRequest<'a> {
    pub(super) table_oid: pg_sys::Oid,
    pub(super) scanrelid: pg_sys::Index,
    pub(super) snapshot: &'a koldstore_catalog::ManagedTableSnapshot,
    pub(super) catalog: &'a std::sync::Arc<koldstore_migrate::ExistingTableCatalog>,
    pub(super) qual: *mut pg_sys::List,
    pub(super) projected_columns: &'a [&'a koldstore_migrate::order::CatalogColumn],
    pub(super) params: pg_sys::ParamListInfo,
    pub(super) profile_mode: ProfileCollectionMode,
    pub(super) knn: Option<&'a super::knn::KnnHint>,
}

/// Inputs for decoding one catalog-selected group of cold segments.
struct ColdSegmentReadRequest<'a> {
    table_oid: pg_sys::Oid,
    client: &'a koldstore_storage::ObjectStoreClient,
    segment_hints: &'a [SegmentStatsHint],
    projected_columns: &'a [ColumnRef],
    catalog_columns: &'a [koldstore_migrate::order::CatalogColumn],
    primary_key_columns: &'a [ColumnRef],
    current_schema_version: i32,
    pk_probe: Option<&'a (ColumnRef, Vec<String>)>,
    footer_ranges: &'a [FooterRange],
    row_group_sample: Option<koldstore_parquet::RowGroupSample>,
    profile_mode: ProfileCollectionMode,
}

/// A bound on a column the catalog keeps no statistics for, checked against row-group footer
/// statistics when a segment is read.
#[derive(Debug, Clone)]
struct FooterRange {
    column: ColumnRef,
    sort_key_type: koldstore_sortkey::SortKeyType,
    lower: Option<Vec<u8>>,
    upper: Option<Vec<u8>>,
}

impl ColdRowStream {
    /// True when the active segments' primary-key ranges do not overlap, so no key can have an older
    /// version in another cold segment and cold identities need not be retained while merging.
    #[must_use]
    pub(super) fn table_oid(&self) -> pg_sys::Oid {
        self.table_oid
    }

    pub(super) fn pk_ranges_disjoint(&self) -> bool {
        self.pk_ranges_disjoint
    }

    /// Whether only a sample of the row groups is read (see [`Self::enable_row_group_sample`]).
    pub(super) fn row_group_sampled(&self) -> bool {
        self.row_group_sample.is_some() || self.row_groups_presampled
    }

    /// Reads only `sample`'s share of each segment's row groups, for `TABLESAMPLE SYSTEM`. When
    /// every key has a single cold version (see `pk_ranges_disjoint`) the reader applies the sample.
    /// Otherwise skipping the row group with a key's newest version could let an older one
    /// through, so the sampled row groups are chosen here, together with the newer row groups that
    /// may hide one of their keys, which are read as delete markers only (see
    /// [`sample_overlapping_row_groups`]); when the key bounds that needs are missing, nothing is
    /// sampled here and the scan's filter samples row by row. Returns whether the sample is in
    /// effect.
    pub(super) fn enable_row_group_sample(&mut self, sample: koldstore_parquet::RowGroupSample) -> bool {
        if self.row_group_sampled() {
            return true;
        }
        if self.pk_ranges_disjoint {
            self.row_group_sample = Some(sample);
            return true;
        }
        // Footer ranges the reader would still apply could skip a shadow row group.
        if !self.footer_ranges.is_empty() || self.next_group != 0 {
            return false;
        }
        let segments: Vec<SegmentStatsHint> = self.segment_groups.iter().flatten().cloned().collect();
        let sampled = match sample_overlapping_row_groups(
            self.table_oid,
            &self.manifest,
            self.catalog.as_ref(),
            &segments,
            sample,
        ) {
            Ok(Some(sampled)) => sampled,
            Ok(None) => return false,
            Err(error) => {
                pgrx::debug1!("koldstore: TABLESAMPLE SYSTEM samples row by row: {error}");
                return false;
            }
        };
        let Ok(groups) = group_segments_newest_first(sampled) else {
            return false;
        };
        self.unsampled_groups = Some(std::mem::replace(&mut self.segment_groups, groups));
        self.row_groups_presampled = true;
        true
    }

    /// Undoes [`Self::enable_row_group_sample`]: every planned row group is read again.
    pub(super) fn disable_row_group_sample(&mut self) {
        if let Some(groups) = self.unsampled_groups.take() {
            self.segment_groups = groups;
        }
        self.row_group_sample = None;
        self.row_groups_presampled = false;
        self.next_group = 0;
    }

    /// Inclusive range every cold key of this scan lies in, for a single integer primary key.
    #[must_use]
    pub(super) fn integer_key_range(&self) -> Option<(i64, i64)> {
        self.integer_key_range
    }

    /// Enables compete-then-body opens for OrderedProgressive when beneficial.
    ///
    /// Returns `true` when late materialization is armed. Narrow projections
    /// (compete ≈ full) fail open to a single Full open.
    pub(super) fn enable_late_materialization(&mut self, leading_column: &ColumnRef) -> bool {
        self.late_projection = ColdProjectionPlan::for_ordered(
            &self.projection_columns,
            &self.primary_key_columns,
            leading_column,
        );
        self.late_projection.is_some()
    }

    /// True when OrderedProgressive should compete before hydrating body columns.
    #[must_use]
    pub(super) fn late_materialization_enabled(&self) -> bool {
        self.late_projection.is_some()
    }

    /// Application columns loaded during the compete phase (when armed).
    #[must_use]
    pub(super) fn compete_projection_names(&self) -> Vec<String> {
        self.late_projection
            .as_ref()
            .map(|plan| {
                plan.compete()
                    .iter()
                    .map(|column| column.name.clone())
                    .collect()
            })
            .unwrap_or_default()
    }

    /// Application body columns hydrated after compete (when armed).
    #[must_use]
    pub(super) fn body_projection_names(&self) -> Vec<String> {
        self.late_projection.as_ref().map_or_else(Vec::new, |plan| {
            plan.body()
                .iter()
                .map(|column| column.name.clone())
                .collect()
        })
    }

    /// Reads the next overlapping segment group and closes every reader before
    /// returning its decoded rows.
    pub(super) fn next_batch(
        &mut self,
        phase: ColdReadPhase,
        profile_mode: ProfileCollectionMode,
    ) -> Result<Option<ColdBatch>, String> {
        let Some(group) = self.segment_groups.get(self.next_group) else {
            return Ok(None);
        };
        self.next_group += 1;
        let projected = self.columns_for_phase(phase);
        let (rows, profiles) = cold_rows_from_segments(ColdSegmentReadRequest {
            table_oid: self.table_oid,
            client: &self.client,
            segment_hints: group,
            projected_columns: projected,
            catalog_columns: &self.catalog.columns,
            primary_key_columns: &self.primary_key_columns,
            current_schema_version: self.schema_version,
            pk_probe: self.pk_probe.as_ref(),
            footer_ranges: &self.footer_ranges,
            row_group_sample: self.row_group_sample,
            profile_mode,
        })?;
        Ok(Some((rows, profiles)))
    }

    fn columns_for_phase(&self, phase: ColdReadPhase) -> &[ColumnRef] {
        match phase {
            ColdReadPhase::Full => &self.projection_columns,
            ColdReadPhase::Compete => self
                .late_projection
                .as_ref()
                .map(ColdProjectionPlan::compete)
                .unwrap_or(&self.projection_columns),
        }
    }

    /// Columns for a body hydrate open: body ∪ primary key (for join).
    fn body_read_columns(&self) -> Vec<ColumnRef> {
        self.late_projection.as_ref().map_or_else(Vec::new, |plan| {
            plan.body_with_primary_key(&self.primary_key_columns)
        })
    }

    /// Reads one body-hydrate group using body∪PK projection.
    pub(super) fn next_body_batch(
        &mut self,
        profile_mode: ProfileCollectionMode,
    ) -> Result<Option<ColdBatch>, String> {
        let Some(group) = self.segment_groups.get(self.next_group) else {
            return Ok(None);
        };
        self.next_group += 1;
        let projected = self.body_read_columns();
        let (rows, profiles) = cold_rows_from_segments(ColdSegmentReadRequest {
            table_oid: self.table_oid,
            client: &self.client,
            segment_hints: group,
            projected_columns: &projected,
            catalog_columns: &self.catalog.columns,
            primary_key_columns: &self.primary_key_columns,
            current_schema_version: self.schema_version,
            pk_probe: self.pk_probe.as_ref(),
            footer_ranges: &self.footer_ranges,
            row_group_sample: self.row_group_sample,
            profile_mode,
        })?;
        Ok(Some((rows, profiles)))
    }

    /// Rewinds catalog-owned segment descriptors for PostgreSQL rescan or body hydrate.
    pub(super) fn reset(&mut self) {
        self.next_group = 0;
    }

    /// True when catalog still has unopened segment groups for this scan.
    #[must_use]
    pub(super) fn has_pending_segments(&self) -> bool {
        self.next_group < self.segment_groups.len()
    }

    /// Intersects planned row groups with order-frontier competitive groups.
    ///
    /// Missing order-index rows leave the hint unchanged. An empty competitive
    /// set marks the segment with `selected_row_groups = Some([])` so open is skipped.
    pub(super) fn apply_competitive_row_groups(
        &mut self,
        table_oid: pg_sys::Oid,
        scope_key: &str,
        sort_order_id: i32,
        direction: koldstore_merge::scan::OrderDirection,
        hot_key: Option<&[u8]>,
    ) -> Result<(), String> {
        for group in &mut self.segment_groups {
            // A shadow-only read must keep every row group that may hide a sampled key.
            for hint in group.iter_mut().filter(|hint| !hint.shadow_only) {
                let Some(selected) = super::cold_frontier::competitive_row_groups_for_path(
                    table_oid,
                    scope_key,
                    sort_order_id,
                    &hint.object_path,
                    direction,
                    hot_key,
                )?
                else {
                    continue;
                };
                hint.selected_row_groups = Some(match hint.selected_row_groups.take() {
                    Some(existing) => {
                        koldstore_merge::scan::intersect_row_group_selections(existing, selected)
                    }
                    None => selected,
                });
            }
        }
        Ok(())
    }
}

/// Prepares a cold stream without opening or decoding a Parquet file.
pub(super) fn prepare_cold_row_stream(
    request: ColdStreamPlanRequest<'_>,
) -> Result<(ColdReadProfile, Option<ColdRowStream>), String> {
    with_hook_disabled(|| {
        let Some(planned) = plan_cold_segments(&request)? else {
            return Ok((
                if request.profile_mode.collects_counts() {
                    ColdReadProfile::empty("(none)")
                } else {
                    ColdReadProfile::disabled()
                },
                None,
            ));
        };

        let mut profile = planned.profile;
        profile.segments_opened = 0;
        if planned.segments.is_empty() {
            return Ok((profile, None));
        }
        if crate::guc::cold_reads_mode() == crate::settings::ColdReadsMode::Off {
            return Err("cold reads are disabled by koldstore.cold_reads".to_string());
        }

        let client = open_managed_object_store_client(
            &planned.manifest.storage_type,
            &planned.manifest.base_path,
            &planned.manifest.credentials,
            &planned.manifest.config,
        )
        .map_err(|error| error.to_string())?;
        let (segments, footer_ranges) = if planned.footer_needs_restore && !planned.footer_ranges.is_empty() {
            let segments = footer_prune_overlapping(
                request.table_oid,
                &planned.manifest,
                request.catalog.as_ref(),
                &client,
                planned.segments,
                &planned.footer_ranges,
                request.snapshot.schema_version,
            )?;
            if segments.is_empty() {
                return Ok((profile, None));
            }
            (segments, Vec::new())
        } else {
            (planned.segments, planned.footer_ranges)
        };
        let segment_groups = group_segments_newest_first(segments).map_err(|error| error.to_string())?;
        Ok((
            profile,
            Some(ColdRowStream {
                table_oid: request.table_oid,
                client,
                segment_groups,
                next_group: 0,
                projection_columns: planned.projection_columns,
                late_projection: None,
                catalog: std::sync::Arc::clone(request.catalog),
                primary_key_columns: request.snapshot.primary_key_columns.clone(),
                schema_version: request.snapshot.schema_version,
                pk_probe: planned.pk_probe,
                footer_ranges,
                pk_ranges_disjoint: planned.pk_ranges_disjoint,
                integer_key_range: planned.integer_key_range,
                row_group_sample: None,
                row_groups_presampled: false,
                unsampled_groups: None,
                manifest: planned.manifest,
            }),
        ))
    })
}

struct PlannedColdSegments {
    profile: ColdReadProfile,
    /// Shared manifest/storage context (credentials, config, path).
    manifest: std::sync::Arc<crate::catalog::cache::CachedManifestScanContext>,
    segments: Vec<SegmentStatsHint>,
    projection_columns: Vec<ColumnRef>,
    pk_probe: Option<(ColumnRef, Vec<String>)>,
    footer_ranges: Vec<FooterRange>,
    /// `footer_ranges` may hide a newer version of a key (overlapping keys): apply them through
    /// [`footer_prune_overlapping`] before reading, not in the reader.
    footer_needs_restore: bool,
    pk_ranges_disjoint: bool,
    integer_key_range: Option<(i64, i64)>,
}

fn plan_cold_segments(
    request: &ColdStreamPlanRequest<'_>,
) -> Result<Option<PlannedColdSegments>, String> {
    let ColdStreamPlanRequest {
        table_oid,
        scanrelid,
        snapshot,
        catalog,
        qual,
        projected_columns,
        params,
        profile_mode,
        knn,
    } = request;
    let catalog = catalog.as_ref();
    let scope_column_id = snapshot.scope_column_id;
    let segment_order_column_id = snapshot.segment_order_column_id;
    let all_predicates = unsafe { segment_prune_predicates(*scanrelid, *qual, catalog, *params) };
    let projection_columns = projection_columns(projected_columns, &snapshot.primary_key_columns);
    let mut requested_columns = projection_columns.clone();
    requested_columns.extend(all_predicates.iter().filter_map(|predicate| {
        catalog
            .column_by_attnum(predicate.column_id)
            .map(|column| ColumnRef::new(column.column_id, column.name.clone()))
    }));
    requested_columns.sort_by_key(|column| column.column_id);
    requested_columns.dedup_by_key(|column| column.column_id);
    let manifest_started = profile_mode.collects_timing().then(Instant::now);
    let Some(manifest_stats) =
        crate::catalog::cache::cached_manifest_scan_context(*table_oid, &requested_columns)?
    else {
        return Ok(None);
    };
    let manifest_read_ms = manifest_started.map(elapsed_ms);
    let mut indexed_filter_column_ids = catalog
        .primary_key
        .columns
        .iter()
        .chain(catalog.indexed_columns.iter())
        .map(|column| column.column_id.get())
        .collect::<Vec<_>>();
    if let Some(column_id) = scope_column_id {
        indexed_filter_column_ids.push(column_id.get());
    }
    if let Some(column_id) = segment_order_column_id {
        indexed_filter_column_ids.push(column_id.get());
    }
    indexed_filter_column_ids.sort_unstable();
    indexed_filter_column_ids.dedup();
    // When no key is stored in two active segments, every key has exactly one cold version, so pruning
    // a segment by ANY column that has segment statistics cannot hide a newer version and resurrect an
    // older one -- the reason pruning is otherwise limited to columns whose values never change (key,
    // scope, order). Hot rows are always read in full and still mask cold ones. Such a column (one with a
    // regular index or listed in `pruning_columns`) is then treated like an immutable one.
    //
    // A user-scoped scan that is restricted to certain scopes (by a predicate on the scope column or the
    // session's `koldstore.user_id` under row-level security) can only return rows of those scopes, and a
    // key lives in exactly one scope, so its candidate segments are those scopes' plus the table-wide ones
    // (delete markers, rows from before scoping). Disjointness is judged over that set alone.
    let scopes = scope_column_id.and_then(|scope_column| {
        let session = unsafe { session_scope_equality(*scanrelid, *qual, catalog, scope_column) };
        scope_filter_values(&all_predicates, scope_column, session)
    });
    let in_scope = |segment: &SegmentStatsHint| match (&scopes, &segment.scope_id) {
        (Some(scopes), Some(scope)) => scopes.contains(scope),
        _ => true,
    };
    let scoped_segment_count = manifest_stats.segments.iter().filter(|segment| in_scope(segment)).count();
    let pk_ranges_disjoint = scoped_segment_count > 1
        && cold_pk_ranges_disjoint(
            *table_oid,
            manifest_stats.generation,
            catalog,
            scoped_segment_count,
            scopes.as_deref(),
        );
    // One segment stores each key once, which is all the condition asks: with a single segment in
    // scope its other statistics columns prune too (term filters and vector sketches below already
    // took this case).
    let single_version = pk_ranges_disjoint || scoped_segment_count <= 1;
    // Columns listed in `pruning_columns` get segment statistics too, but are not indexes, so the
    // catalog above does not know them. Looked up only when a predicate needs them.
    if single_version
        && all_predicates
            .iter()
            .any(|predicate| !indexed_filter_column_ids.contains(&predicate.column_id))
    {
        indexed_filter_column_ids.extend(stats_column_ids(*table_oid, manifest_stats.generation));
        indexed_filter_column_ids.sort_unstable();
        indexed_filter_column_ids.dedup();
    }
    // Columns without segment statistics can still skip row groups by their footer statistics, under
    // the same single-version condition; so can text ranges under a byte-ordered collation, which
    // segment statistics never take.
    // With overlapping keys they apply only through the restore rule, once the segments are known
    // (`footer_prune_overlapping`).
    let footer_needs_restore = !single_version && scope_column_id.is_none();
    let footer_ranges = if single_version || footer_needs_restore {
        let text_ranges = unsafe { footer_text_range_predicates(*scanrelid, *qual, catalog, *params) };
        footer_column_ranges(catalog, &all_predicates, &text_ranges, &indexed_filter_column_ids)?
    } else {
        Vec::new()
    };
    // Kept for the overlapping-keys lookup below, which may use every statistics column.
    let relaxable_predicates = (!single_version && scope_column_id.is_none()).then(|| all_predicates.clone());
    let prune_predicates = retain_pre_merge_cold_prune_predicates(all_predicates, |column_id| {
        let column = catalog.column_by_attnum(column_id)?;
        let mut policy = cold_prune_column_policy(column, scope_column_id, segment_order_column_id);
        if single_version && indexed_filter_column_ids.contains(&column_id) {
            policy.is_order_column = true;
        }
        Some(policy)
    });
    validate_prune_predicates_indexed(&prune_predicates, &indexed_filter_column_ids)
        .map_err(|error| error.to_string())?;
    let segments_considered = manifest_stats.segments.len();
    let index_started = profile_mode.collects_timing().then(Instant::now);
    let resolved = resolve_segment_index_candidates(
        *table_oid,
        manifest_stats.generation,
        catalog,
        segment_order_column_id,
        scope_column_id,
        &prune_predicates,
        profile_mode.collects_counts(),
    )?;
    let SegmentIndexCandidateResolution {
        candidates: indexed_candidates,
        shape: segment_index_lookup_shape,
        column_id: index_column_id,
        column_name: index_column_name,
        plan: segment_index_plan,
        query: segment_index_query,
    } = resolved;
    let segment_index_lookup_ms = indexed_candidates
        .as_ref()
        .and(index_started)
        .map(elapsed_ms);
    let segment_index_candidate_segments = indexed_candidates
        .as_ref()
        .map(|candidates| candidates.len());
    let mut segments = indexed_candidates
        .map(|candidates| candidates.to_vec())
        .unwrap_or_else(|| manifest_stats.segments.clone());
    // Segments of other scopes cannot hold a row this scan may return (counted as catalog-pruned).
    segments.retain(|segment| in_scope(segment));
    // Some key is stored in two segments: prune by the other statistics columns where that cannot
    // let an older version through (see `relax_overlapping_prune`).
    if let Some(all_predicates) = relaxable_predicates {
        segments = relax_overlapping_prune(
            &RelaxRequest {
                table_oid: *table_oid,
                manifest_generation: manifest_stats.generation,
                table_prefix: &manifest_stats.table_prefix,
                catalog,
                scope_column_id,
                segment_order_column_id,
                collect_profile: profile_mode.collects_counts(),
            },
            all_predicates,
            segments,
        )?;
    }
    // Term filters on `text[]` / `jsonb` columns prune under the same single-version-per-key condition as
    // any other mutable column. Only a segment that carries a filter can be excluded, so no column needs to
    // be known as indexed here.
    if single_version {
        let term_predicates = unsafe { segment_term_predicates(*scanrelid, *qual, catalog, *params) };
        for predicate in &term_predicates {
            let excluded = term_filter_excluded_paths(*table_oid, predicate)?;
            if !excluded.is_empty() {
                segments.retain(|segment| !path_in_excluded(&segment.object_path, &excluded));
            }
        }
    }
    // Nearest-neighbour queries: a segment whose vector ball cannot reach the closest rows is skipped. The
    // hint only exists for a filter-free single-table shape; the same single-version condition applies.
    if let Some(hint) = knn.filter(|_| single_version && qual.is_null()) {
        let excluded = knn_excluded_paths(*table_oid, &snapshot.mirror_relation, hint, &segments)?;
        if !excluded.is_empty() {
            segments.retain(|segment| !path_in_excluded(&segment.object_path, &excluded));
        }
    }
    // `koldstore.analyze_table` reads a sample of row groups: only those, and no other segment.
    // The sample names segments by their catalog path, which reads join to the table prefix.
    if let Some(sample) = super::cold_sample(*table_oid) {
        let by_object_path: std::collections::HashMap<String, &Vec<usize>> = sample
            .row_groups
            .iter()
            .map(|(path, groups)| {
                (koldstore_storage::join_object_key(&manifest_stats.table_prefix, path), groups)
            })
            .collect();
        segments.retain_mut(|segment| {
            let Some(chosen) = by_object_path.get(&segment.object_path) else {
                return false;
            };
            let chosen = match segment.selected_row_groups.take() {
                Some(selected) => chosen.iter().copied().filter(|group| selected.contains(group)).collect(),
                None => (*chosen).clone(),
            };
            let keep = !chosen.is_empty();
            segment.selected_row_groups = Some(chosen);
            keep
        });
    }
    let segments_pruned_catalog_index = segments_considered.saturating_sub(segments.len());
    let pk_probe = pk_equality_values(&prune_predicates, &snapshot.primary_key_columns);
    let profile = if profile_mode.collects_counts() {
        ColdReadProfile {
            manifest_path: manifest_stats.manifest_path(),
            storage_type: manifest_stats.storage_type.clone(),
            base_path: manifest_stats.base_path.clone(),
            manifest_read_ms,
            segments_considered,
            segments_pruned_catalog_index,
            segments_opened: segments.len(),
            compete_opens: 0,
            body_opens: 0,
            compete_columns: Vec::new(),
            body_columns: Vec::new(),
            segment_index_order_column_id: index_column_id,
            segment_index_order_column: index_column_name,
            segment_index_lookup_shape: Some(segment_index_lookup_shape),
            segment_index_plan,
            segment_index_lookup_ms,
            segment_index_candidate_segments,
            cold_segments_query: koldstore_catalog::queries::plan_in_sync_manifest_scan_context()
                .ok()
                .map(|statement| statement.sql),
            segment_index_query,
            pk_probe: pk_probe
                .as_ref()
                .map(|(column, values)| (column.name.clone(), values.clone())),
            projected_columns: projection_columns
                .iter()
                .map(|column| column.name.clone())
                .collect(),
            segments: Vec::new(),
        }
    } else {
        ColdReadProfile::disabled()
    };
    // Too many segments to compare pairwise: no footer pruning while keys overlap.
    let (footer_needs_restore, footer_ranges) = if footer_needs_restore && segments.len() > MAX_RELAX_SEGMENTS {
        (false, Vec::new())
    } else {
        (footer_needs_restore, footer_ranges)
    };
    Ok(Some(PlannedColdSegments {
        profile,
        manifest: std::sync::Arc::clone(&manifest_stats),
        segments,
        projection_columns,
        pk_probe,
        footer_needs_restore,
        footer_ranges,
        // A single segment stores each key once, so its rows need no cross-segment dedup either.
        pk_ranges_disjoint: single_version,
        integer_key_range: scope_column_id
            .is_none()
            .then(|| cold_integer_key_range(*table_oid, manifest_stats.generation, catalog))
            .flatten(),
    }))
}

/// The lowest and highest key in the active cold segments, for a table whose primary key is one
/// `smallint` / `integer` / `bigint` column and that is not user-scoped. A hot row whose key lies
/// outside it has no cold version, so the merge need not remember it (`koldstore.max_merge_seen_keys`
/// then only counts hot keys inside the cold range). `None` -- remember every hot key -- when any
/// active segment lacks bounds, or on any catalog error. Cached per manifest generation.
fn cold_integer_key_range(
    table_oid: pg_sys::Oid,
    manifest_generation: u64,
    catalog: &koldstore_migrate::ExistingTableCatalog,
) -> Option<(i64, i64)> {
    use koldstore_sortkey::{SortKeyType, SortKeyValue};

    let [key] = catalog.primary_key.columns.as_slice() else {
        return None;
    };
    let column = catalog.column_by_id(key.column_id)?;
    let type_oid = column.pg_type.type_oid();
    let sort_type = SortKeyType::from_type_oid_for_bounds(type_oid)?;
    // `money` has Int8 bounds but is not an integer key.
    if column.pg_type == koldstore_schema::PgType::Money
        || !matches!(sort_type, SortKeyType::Int2 | SortKeyType::Int4 | SortKeyType::Int8)
    {
        return None;
    }
    let cache_key = crate::catalog::cache::ColdColumnBoundsCacheKey::new(
        table_oid.to_u32(),
        manifest_generation,
        key.column_id.get(),
        type_oid,
    );
    let bounds = crate::catalog::cache::cached_cold_column_bounds(cache_key).ok()??;
    let as_i64 = |bytes: &[u8]| match koldstore_sortkey::decode_sort_key(sort_type, bytes).ok()? {
        SortKeyValue::Int2(value) => Some(i64::from(value)),
        SortKeyValue::Int4(value) => Some(i64::from(value)),
        SortKeyValue::Int8(value) => Some(value),
        _ => None,
    };
    Some((as_i64(&bounds.min_value)?, as_i64(&bounds.max_value)?))
}

/// Most clauses sent to the catalog per predicate; dropping clauses only weakens the prune.
const MAX_TERM_CLAUSES: usize = 16;

/// Relative paths of active segments whose term filter rules the predicate out.
fn term_filter_excluded_paths(
    table_oid: pg_sys::Oid,
    predicate: &super::qual::SegmentTermPredicate,
) -> Result<Vec<String>, String> {
    let probes = predicate
        .clauses
        .iter()
        .take(MAX_TERM_CLAUSES)
        .enumerate()
        .flat_map(|(clause, terms)| {
            terms.iter().map(move |term| {
                serde_json::json!({ "hash": koldstore_parquet::term_hash(term), "clause": clause })
            })
        })
        .collect::<Vec<_>>();
    if probes.is_empty() {
        return Ok(Vec::new());
    }
    let statement = koldstore_catalog::queries::plan_term_filter_excluded_segments().map_err(|error| error.to_string())?;
    let args = [
        pgrx::datum::DatumWithOid::from(table_oid),
        pgrx::datum::DatumWithOid::from(i32::from(predicate.column_id)),
        pgrx::datum::DatumWithOid::from(pgrx::JsonB(serde_json::Value::Array(probes))),
    ];
    crate::catalog::owner::with_extension_owner(|| {
        crate::spi::execute_prepared(&statement, &args, |tuples| {
            let mut out = Vec::new();
            for tuple in tuples {
                if let Some(path) = tuple.get::<String>(1)? {
                    out.push(path);
                }
            }
            Ok(out)
        })
        .map_err(|error| error.to_string())
    })?
}

/// Relative paths of the candidate `segments` that provably hold none of the `hint.rows` nearest rows.
fn knn_excluded_paths(
    table_oid: pg_sys::Oid,
    mirror: &koldstore_common::TableName,
    hint: &super::knn::KnnHint,
    segments: &[SegmentStatsHint],
) -> Result<Vec<String>, String> {
    if segments.len() < 2 {
        return Ok(Vec::new());
    }
    let loaded = super::knn::load_sketches(table_oid, hint.column_id)?;
    // Segments without a sketch are never excluded and never counted.
    let sketches = loaded
        .iter()
        .map(|(_, sketch)| sketch.clone())
        .collect::<Vec<_>>();
    if sketches.iter().all(Option::is_none) {
        return Ok(Vec::new());
    }
    let needed = hint
        .rows
        .saturating_add(super::knn::masking_rows_bound(table_oid, mirror)?);
    let candidate = |path: &str| {
        segments.iter().any(|segment| path_in_excluded(&segment.object_path, &[path.to_owned()]))
    };
    // Only candidate segments take part: others are already out of the scan.
    let (paths, sketches): (Vec<_>, Vec<_>) = loaded
        .into_iter()
        .filter(|(path, _)| candidate(path))
        .map(|(path, sketch)| (path, sketch))
        .unzip();
    Ok(koldstore_parquet::knn_excluded(&sketches, &hint.query, hint.metric, needed)
        .into_iter()
        .map(|index| paths[index].clone())
        .collect())
}

/// Whether a segment's full object path ends in one of the catalog-relative `excluded` paths (the full
/// path is the table prefix, empty or ending in `/`, followed by the relative one).
fn path_in_excluded(object_path: &str, excluded: &[String]) -> bool {
    excluded.iter().any(|path| {
        object_path
            .strip_suffix(path.as_str())
            .is_some_and(|head| head.is_empty() || head.ends_with('/'))
    })
}

/// Result of choosing a prune column and loading catalog index candidates.
struct SegmentIndexCandidateResolution {
    candidates: Option<std::sync::Arc<[SegmentStatsHint]>>,
    shape: SegmentIndexLookupShape,
    column_id: Option<i16>,
    column_name: Option<String>,
    plan: Option<String>,
    /// SPI SQL text for the cold_segment_index lookup, when one ran.
    query: Option<String>,
}

/// Result of one SPI segment-index candidate lookup for a fixed column.
struct SegmentIndexCandidateLoad {
    candidates: Option<std::sync::Arc<[SegmentStatsHint]>>,
    shape: SegmentIndexLookupShape,
    plan: Option<String>,
    /// SPI SQL text executed for this lookup.
    query: Option<String>,
}

/// Builds the pre-merge prune policy for one catalog column.
fn cold_prune_column_policy(
    column: &koldstore_migrate::order::CatalogColumn,
    scope_column_id: Option<ColumnId>,
    segment_order_column_id: Option<ColumnId>,
) -> ColdPruneColumnPolicy {
    ColdPruneColumnPolicy {
        is_primary_key: column.is_primary_key,
        is_scope: scope_column_id.is_some_and(|id| id == column.column_id),
        is_order_column: segment_order_column_id.is_some_and(|id| id == column.column_id),
        sort_key_indexable: koldstore_sortkey::SortKeyType::from_type_oid_for_bounds(
            column.pg_type.type_oid(),
        )
        .is_some(),
    }
}

/// A point lookup on a composite primary key: every key column has an equality predicate.
struct CompositeKeyProbe<'a> {
    /// The first key column, whose index row carries the composite key's summary.
    first_column: &'a koldstore_migrate::order::CatalogColumn,
    /// `summary_hash` of the key columns' Sort Key V1 bytes back to back, in key order.
    hash: i64,
}

/// Recognises `WHERE a = $1 AND b = $2 ...` covering every column of a composite primary key whose
/// columns all support value summaries (the same encoding flush hashes), so the lookup can use the
/// summary stored on the first key column's index row. `None` for anything else, including
/// single-column keys, which keep their existing path.
fn composite_key_probe<'a>(
    catalog: &'a koldstore_migrate::ExistingTableCatalog,
    predicates: &[SegmentPrunePredicate],
) -> Option<CompositeKeyProbe<'a>> {
    let key_columns = &catalog.primary_key.columns;
    if key_columns.len() < 2 {
        return None;
    }
    let mut key = Vec::new();
    let mut first_column = None;
    for key_column in key_columns {
        let column = catalog.column_by_id(key_column.column_id)?;
        let ty = koldstore_sortkey::SortKeyType::from_type_oid(column.pg_type.type_oid())?;
        if !koldstore_parquet::supports_value_summary(ty) {
            return None;
        }
        let predicate = predicates.iter().find(|predicate| {
            predicate.column_id == column.column_id.get()
                && predicate.min.is_some()
                && predicate.min == predicate.max
        })?;
        let value = predicate.min.as_ref()?;
        if value.sort_key_type() != ty {
            return None;
        }
        key.extend(koldstore_sortkey::encode_sort_key(value).ok()?);
        first_column.get_or_insert(column);
    }
    Some(CompositeKeyProbe {
        first_column: first_column?,
        hash: i64::try_from(koldstore_sortkey::summary_hash(&key)).ok()?,
    })
}

/// Picks a Sort Key–allowlisted prune column and asks Postgres for candidates.
///
/// Prefers the configured `segment_order_column_id` when it has a range/equality
/// predicate; otherwise uses the first allowlisted prune predicate. Falls back
/// to the full active segment list when no indexable predicate exists.
fn resolve_segment_index_candidates(
    table_oid: pg_sys::Oid,
    manifest_generation: u64,
    catalog: &koldstore_migrate::ExistingTableCatalog,
    segment_order_column_id: Option<ColumnId>,
    scope_column_id: Option<ColumnId>,
    predicates: &[SegmentPrunePredicate],
    collect_profile: bool,
) -> Result<SegmentIndexCandidateResolution, String> {
    let preferred = segment_order_column_id.and_then(|column_id| {
        catalog.column_by_id(column_id).filter(|column| {
            koldstore_sortkey::SortKeyType::from_type_oid_for_bounds(column.pg_type.type_oid()).is_some()
                && predicates
                    .iter()
                    .any(|predicate| predicate.column_id == column.column_id.get())
        })
    });
    // Which column drives the catalog lookup. The scope column is handled by the scope filter (a
    // segment's `scope_id`), so a predicate on any other column is the more selective driver when one
    // exists; the scope column only drives when it is all there is.
    let bounds_column = |predicate: &SegmentPrunePredicate| {
        catalog.column_by_attnum(predicate.column_id).filter(|column| {
            koldstore_sortkey::SortKeyType::from_type_oid_for_bounds(column.pg_type.type_oid()).is_some()
        })
    };
    let scope_column = scope_column_id.map(ColumnId::get);
    let column = preferred.or_else(|| {
        predicates
            .iter()
            .filter(|predicate| Some(predicate.column_id) != scope_column)
            .find_map(bounds_column)
            .or_else(|| predicates.iter().find_map(bounds_column))
    });
    // A full composite-key equality probes the summary on the first key column's index row, whatever
    // column the range logic would otherwise have picked: the first column's equality bounds still
    // apply (it is part of the key), and the summary covers the whole key.
    let composite = composite_key_probe(catalog, predicates);
    let composite_hash = composite.as_ref().map(|probe| probe.hash);
    let column = composite.map(|probe| probe.first_column).or(column);
    let Some(column) = column else {
        let order_name = collect_profile.then(|| {
            segment_order_column_id.and_then(|column_id| {
                catalog
                    .column_by_id(column_id)
                    .map(|column| column.name.clone())
            })
        });
        return Ok(SegmentIndexCandidateResolution {
            candidates: None,
            shape: SegmentIndexLookupShape::AllActive,
            column_id: segment_order_column_id.map(ColumnId::get),
            column_name: order_name.flatten(),
            plan: None,
            query: None,
        });
    };
    // `col IN (a, b, ...)` on a key column: look each value up on its own (so the row-group bounds,
    // and for a single-column key the value summary, apply per value) and keep the union of the
    // segments. For a composite key a lookup of one column never probes the summary (it hashes the
    // whole key), but the column's bounds and the other predicates still narrow each lookup. A long
    // list falls back to the `[min, max]` range the predicate also carries.
    if let Some(list) = predicates.iter().find(|predicate| {
        predicate.column_id == column.column_id.get()
            && predicate.any_of.len() >= 2
            && predicate.any_of.len() <= MAX_UNION_POINT_LOOKUPS
    }) {
        {
            let mut union: Option<std::collections::BTreeMap<String, SegmentStatsHint>> =
                Some(std::collections::BTreeMap::new());
            let mut first_plan = None;
            let mut first_query = None;
            for value in &list.any_of {
                let point_predicates = predicates
                    .iter()
                    .map(|predicate| {
                        if std::ptr::eq(predicate, list) {
                            SegmentPrunePredicate::equality(
                                predicate.column_id,
                                predicate.column.clone(),
                                value.clone(),
                            )
                        } else {
                            predicate.clone()
                        }
                    })
                    .collect::<Vec<_>>();
                let loaded = load_segment_index_candidates(
                    table_oid,
                    manifest_generation,
                    catalog,
                    column,
                    &point_predicates,
                    collect_profile,
                    None,
                )?;
                first_plan = first_plan.or(loaded.plan);
                first_query = first_query.or(loaded.query);
                match (union.as_mut(), loaded.candidates) {
                    (Some(merged), Some(candidates)) => {
                        for candidate in candidates.iter() {
                            merged
                                .entry(candidate.object_path.clone())
                                .and_modify(|existing| {
                                    existing.selected_row_groups = union_row_groups(
                                        existing.selected_row_groups.take(),
                                        candidate.selected_row_groups.clone(),
                                    );
                                })
                                .or_insert_with(|| candidate.clone());
                        }
                    }
                    // one value could not be narrowed: the union is every segment
                    _ => union = None,
                }
            }
            let candidates = union.map(|merged| {
                let list: Vec<SegmentStatsHint> = merged.into_values().collect();
                std::sync::Arc::<[SegmentStatsHint]>::from(list)
            });
            return Ok(SegmentIndexCandidateResolution {
                candidates,
                shape: SegmentIndexLookupShape::BoundedRange,
                column_id: Some(column.column_id.get()),
                column_name: collect_profile.then(|| column.name.clone()),
                plan: first_plan,
                query: first_query,
            });
        }
    }
    let loaded = load_segment_index_candidates(
        table_oid,
        manifest_generation,
        catalog,
        column,
        predicates,
        collect_profile,
        composite_hash,
    )?;
    Ok(SegmentIndexCandidateResolution {
        candidates: loaded.candidates,
        shape: loaded.shape,
        column_id: Some(column.column_id.get()),
        column_name: collect_profile.then(|| column.name.clone()),
        plan: loaded.plan,
        query: loaded.query,
    })
}

thread_local! {
    /// `(table oid, manifest generation)` -> the table's segment-statistics columns.
    static STATS_COLUMNS_CACHE: std::cell::RefCell<HashMap<(u32, u64), Vec<i16>>> =
        std::cell::RefCell::new(HashMap::new());
    /// `(table oid, manifest generation)` -> whether the table's active segments have disjoint key ranges.
    static PK_DISJOINT_CACHE: std::cell::RefCell<HashMap<(u32, u64, u64), bool>> =
        std::cell::RefCell::new(HashMap::new());
    /// `(table oid, manifest generation)` -> each active segment's path and key bounds.
    static KEY_BOXES_CACHE: std::cell::RefCell<HashMap<(u32, u64), Option<std::rc::Rc<Vec<SegmentKeyBox>>>>> =
        std::cell::RefCell::new(HashMap::new());
}

/// The columns flush writes segment statistics for (`options.cold_metadata.stats_columns`: the
/// primary key plus `pruning_columns`, or the indexed columns when none were listed). Pruning by
/// such a column is safe on key-disjoint segments even if the list changed since some segments were
/// written: a segment without statistics for the column is always kept as a candidate. Empty on any
/// error (no extra pruning). Cached per manifest generation.
fn stats_column_ids(table_oid: pg_sys::Oid, manifest_generation: u64) -> Vec<i16> {
    let key = (table_oid.to_u32(), manifest_generation);
    if let Some(cached) = STATS_COLUMNS_CACHE.with(|cache| cache.borrow().get(&key).cloned()) {
        return cached;
    }
    let ids = crate::catalog::owner::with_extension_owner(|| {
        pgrx::Spi::connect(|client| {
            client
                .select(
                    "SELECT (c->>'column_id')::smallint FROM koldstore.schemas s, \
                     jsonb_array_elements(COALESCE(s.options->'cold_metadata'->'stats_columns', '[]')) c \
                     WHERE s.table_oid = $1 AND s.active",
                    None,
                    &[pgrx::datum::DatumWithOid::from(table_oid)],
                )?
                .map(|row| row.get::<i16>(1))
                .collect::<Result<Vec<_>, _>>()
        })
    })
    .ok()
    .and_then(Result::ok)
    .map(|ids| ids.into_iter().flatten().collect::<Vec<i16>>())
    .unwrap_or_default();
    STATS_COLUMNS_CACHE.with(|cache| {
        let mut cache = cache.borrow_mut();
        if cache.len() >= 512 {
            cache.clear();
        }
        cache.insert(key, ids.clone());
    });
    ids
}

/// Whether no primary key can be stored in two active cold segments.
///
/// A merged read keeps every cold key it has seen so that an older version in another segment is
/// masked; at millions of rows that is hundreds of megabytes and trips `koldstore.max_merge_seen_keys`.
/// When the active segments' key ranges (the single-column primary key's min/max in
/// `cold_segment_index`) do not overlap, no such older version exists and the keys need not be kept.
/// Updated or re-flushed keys make ranges overlap, in which case the exact (retaining) path is used.
/// Composite keys, keys without a Sort Key encoding, scoped (per-user) tables, segments lacking an
/// index row or with unknown bounds all answer `false`. Cached per manifest generation.
fn cold_pk_ranges_disjoint(
    table_oid: pg_sys::Oid,
    manifest_generation: u64,
    catalog: &koldstore_migrate::ExistingTableCatalog,
    active_segments: usize,
    scopes: Option<&[String]>,
) -> bool {
    let scope_hash = scopes.map_or(0, |scopes| {
        // 0 is "no scope restriction"; an empty or any other scope list hashes to a distinct, stable value.
        let mut sorted = scopes.to_vec();
        sorted.sort();
        koldstore_common::stable_name_hash(&sorted.join("\u{1f}")) | 1
    });
    let key = (table_oid.to_u32(), manifest_generation, scope_hash);
    if let Some(cached) = PK_DISJOINT_CACHE.with(|cache| cache.borrow().get(&key).copied()) {
        return cached;
    }
    let computed = compute_cold_pk_ranges_disjoint(table_oid, catalog, active_segments, scopes).unwrap_or(false);
    PK_DISJOINT_CACHE.with(|cache| {
        let mut cache = cache.borrow_mut();
        if cache.len() >= 512 {
            cache.clear();
        }
        cache.insert(key, computed);
    });
    computed
}

/// The scopes a user-scoped scan is restricted to, or `None` when it is not restricted: the scopes
/// every predicate on the scope column allows (equalities and value lists), intersected, together with
/// the session's `koldstore.user_id` when the row-level-security policy contributes it. An empty list
/// (contradictory predicates) is a valid answer: only table-wide segments can then matter.
fn scope_filter_values(
    predicates: &[SegmentPrunePredicate],
    scope_column: ColumnId,
    session: Option<String>,
) -> Option<Vec<String>> {
    let mut sets: Vec<Vec<String>> = Vec::new();
    for predicate in predicates.iter().filter(|predicate| predicate.column_id == scope_column.get()) {
        let values: Vec<&koldstore_sortkey::SortKeyValue> = if !predicate.any_of.is_empty() {
            predicate.any_of.iter().collect()
        } else if predicate.is_equality() {
            predicate.min.iter().collect()
        } else {
            continue;
        };
        let texts: Option<Vec<String>> = values.into_iter().map(scope_text).collect();
        if let Some(texts) = texts {
            sets.push(texts);
        }
    }
    sets.extend(session.map(|value| vec![value]));
    let mut sets = sets.into_iter();
    let mut result = sets.next()?;
    for set in sets {
        result.retain(|value| set.contains(value));
    }
    result.sort();
    result.dedup();
    Some(result)
}

/// A scope value as the text a segment's `scope_id` holds (what flush wrote for the same value).
fn scope_text(value: &koldstore_sortkey::SortKeyValue) -> Option<String> {
    use koldstore_sortkey::SortKeyValue;
    match value {
        SortKeyValue::Text(text) if !text.is_empty() => Some(text.clone()),
        SortKeyValue::Int2(number) => Some(number.to_string()),
        SortKeyValue::Int4(number) => Some(number.to_string()),
        SortKeyValue::Int8(number) => Some(number.to_string()),
        SortKeyValue::Bool(flag) => Some(flag.to_string()),
        _ => None,
    }
}

/// Upper bound on first-column-overlapping segment pairs the disjointness check examines; past it the
/// layout is treated as possibly overlapping (the exact retaining path is always correct).
const MAX_DISJOINT_PAIR_CHECKS: usize = 2_000_000;

fn compute_cold_pk_ranges_disjoint(
    table_oid: pg_sys::Oid,
    catalog: &koldstore_migrate::ExistingTableCatalog,
    active_segments: usize,
    scopes: Option<&[String]>,
) -> Result<bool, String> {
    use pgrx::datum::DatumWithOid;

    let key_columns = &catalog.primary_key.columns;
    if key_columns.is_empty() {
        return Ok(false);
    }
    // Every key column needs a bounds encoding, or its interval cannot be compared.
    for key in key_columns {
        let Some(column) = catalog.column_by_id(key.column_id) else {
            return Ok(false);
        };
        if koldstore_sortkey::SortKeyType::from_type_oid_for_bounds(column.pg_type.type_oid()).is_none() {
            return Ok(false);
        }
    }
    let statement = koldstore_catalog::queries::plan_active_segment_key_boxes().map_err(|error| error.to_string())?;
    let args = [
        DatumWithOid::from(table_oid),
        DatumWithOid::from(key_columns.iter().map(|key| key.column_id.get()).collect::<Vec<i16>>()),
        DatumWithOid::from(i32::from(koldstore_sortkey::CODEC_VERSION)),
        DatumWithOid::from(scopes.map(|scopes| pgrx::JsonB(serde_json::json!(scopes)))),
    ];
    type Boxed = (Vec<Option<Vec<u8>>>, Vec<Option<Vec<u8>>>, i64, Option<Vec<u8>>, Option<Vec<u8>>);
    let rows: Vec<Boxed> = crate::catalog::owner::with_extension_owner(|| {
        crate::spi::execute_prepared(&statement, &args, |tuples| {
            let to_vec = |array: Option<pgrx::Array<&[u8]>>| -> Vec<Option<Vec<u8>>> {
                array
                    .map(|array| array.iter().map(|value| value.map(<[u8]>::to_vec)).collect())
                    .unwrap_or_default()
            };
            let mut out = Vec::new();
            for tuple in tuples {
                out.push((
                    to_vec(tuple.get::<pgrx::Array<&[u8]>>(1)?),
                    to_vec(tuple.get::<pgrx::Array<&[u8]>>(2)?),
                    tuple.get::<i64>(3)?.unwrap_or(0),
                    tuple.get::<Vec<u8>>(4)?,
                    tuple.get::<Vec<u8>>(5)?,
                ));
            }
            Ok(out)
        })
        .map_err(|error| error.to_string())
    })??;
    if rows.len() != active_segments || rows.iter().any(|(_, _, scoped, _, _)| *scoped != 0) {
        return Ok(false); // a segment is missing from the listing, or the table is scoped
    }
    let mut boxes = Vec::with_capacity(rows.len());
    for (mins, maxs, _, key_min, key_max) in rows {
        // A segment lacking an index row (or bounds) for any key column may hold any key there.
        if mins.len() != key_columns.len() || maxs.len() != key_columns.len() {
            return Ok(false);
        }
        let mut bounds = Vec::with_capacity(mins.len());
        for (min, max) in mins.into_iter().zip(maxs) {
            let (Some(min), Some(max)) = (min, max) else {
                return Ok(false);
            };
            bounds.push((min, max));
        }
        // Composite keys only; the tuple interval is an independent proof of disjointness (see
        // `SegmentRange::may_share_keys`).
        let tuple = if key_columns.len() > 1 { key_min.zip(key_max) } else { None };
        boxes.push(koldstore_flush::compaction::SegmentRange { row_count: 0, bounds, tuple });
    }
    Ok(koldstore_flush::compaction::keys_disjoint(&boxes, MAX_DISJOINT_PAIR_CHECKS).unwrap_or(false))
}

/// Footer-statistics bounds for the predicates on columns without segment statistics
/// (`stats_column_ids` lists those with them). Only types whose Parquet statistics map exactly to
/// Sort Key bytes take part, text only as `text` / `varchar` (equality, or a range from
/// `text_ranges`, whose collation orders bytes): a printed-text type's form can differ between
/// PostgreSQL versions, and `money` depends on `lc_monetary`. `numeric` uses the bounds flush writes
/// into the footer instead of Parquet's statistics (of its text). Text ranges and numeric apply on
/// statistics columns too: their row groups have no catalog bounds in a usable order.
fn footer_column_ranges(
    catalog: &koldstore_migrate::ExistingTableCatalog,
    predicates: &[SegmentPrunePredicate],
    text_ranges: &[SegmentPrunePredicate],
    stats_column_ids: &[i16],
) -> Result<Vec<FooterRange>, String> {
    use koldstore_sortkey::SortKeyType;

    let mut eligible: Vec<(SegmentPrunePredicate, ColumnRef, SortKeyType)> = Vec::new();
    let text_range_columns: Vec<i16> = text_ranges.iter().map(|predicate| predicate.column_id).collect();
    for predicate in predicates.iter().chain(text_ranges) {
        let Some(column) = catalog.column_by_attnum(predicate.column_id) else {
            continue;
        };
        if stats_column_ids.contains(&predicate.column_id)
            && !text_range_columns.contains(&predicate.column_id)
            && column.pg_type != koldstore_schema::PgType::Numeric
        {
            continue;
        }
        let type_oid = column.pg_type.type_oid();
        let Some(sort_key_type) = SortKeyType::from_type_oid_for_bounds(type_oid) else {
            continue;
        };
        let exact = match sort_key_type {
            SortKeyType::Bool
            | SortKeyType::Int2
            | SortKeyType::Int4
            | SortKeyType::Int8
            | SortKeyType::Date
            | SortKeyType::Timestamp
            | SortKeyType::Timestamptz
            | SortKeyType::Uuid => column.pg_type != koldstore_schema::PgType::Money,
            SortKeyType::Text => {
                type_oid == pg_sys::TEXTOID.to_u32() || type_oid == pg_sys::VARCHAROID.to_u32()
            }
            // Stored as text; flush writes each row group's numeric-order bounds into the footer
            // (`koldstore_parquet::NUMERIC_ROW_GROUP_BOUNDS_KEY`).
            SortKeyType::Numeric => true,
        };
        if exact {
            eligible.push((predicate.clone(), ColumnRef::new(column.column_id, column.name.clone()), sort_key_type));
        }
    }
    if eligible.is_empty() {
        return Ok(Vec::new());
    }
    let predicates: Vec<SegmentPrunePredicate> = eligible.iter().map(|(predicate, _, _)| predicate.clone()).collect();
    let bounds = encode_prune_predicate_bounds(catalog, &predicates)?;
    let mut ranges: Vec<FooterRange> = Vec::new();
    for (predicate, column, sort_key_type) in eligible {
        if ranges.iter().any(|range| range.column.column_id == column.column_id) {
            continue;
        }
        let Some((lower, upper)) = bounds.get(&predicate.column_id).cloned() else {
            continue;
        };
        if lower.is_some() || upper.is_some() {
            ranges.push(FooterRange { column, sort_key_type, lower, upper });
        }
    }
    Ok(ranges)
}

/// Inputs of [`relax_overlapping_prune`] that come from the scan.
struct RelaxRequest<'a> {
    table_oid: pg_sys::Oid,
    manifest_generation: u64,
    table_prefix: &'a str,
    catalog: &'a koldstore_migrate::ExistingTableCatalog,
    scope_column_id: Option<ColumnId>,
    segment_order_column_id: Option<ColumnId>,
    collect_profile: bool,
}

/// Most segments the overlapping-keys check runs on (it compares segments pairwise).
const MAX_RELAX_SEGMENTS: usize = 2048;

/// Prunes by every statistics column while some key is stored in two active segments.
///
/// Normally only columns whose values never change (key, scope, segment order) prune then: skipping
/// a segment by a changing column could hide the newest version of a key and let an older version,
/// in a segment that is read, take its place. That can only happen when a read segment holds an
/// older version of a key the skipped segment holds. So: look the segments up again with every
/// statistics column (`candidates`, a subset of what `safe` reads, or with fewer row groups), then
/// read again every row group this skipped whose key bounds meet those of a row group that is read
/// in a segment that may be older (its lowest `seq` is below the skipped one's highest), until no
/// more change ([`restore_row_groups`]). Old segments from successive flushes have disjoint keys and
/// stay skipped; of a re-flushed segment, whose keys span the table, only the row groups next to the
/// keys that are read come back. Without row-group key bounds, a whole segment is read again instead
/// ([`restore_segments`]).
///
/// Returns `safe` unchanged when no statistics predicate adds anything, a segment has no key bounds,
/// or there are too many segments.
fn relax_overlapping_prune(
    request: &RelaxRequest<'_>,
    all_predicates: Vec<SegmentPrunePredicate>,
    safe: Vec<SegmentStatsHint>,
) -> Result<Vec<SegmentStatsHint>, String> {
    let RelaxRequest { table_oid, manifest_generation, table_prefix, catalog, scope_column_id, segment_order_column_id, collect_profile } =
        *request;
    if safe.len() < 2 || safe.len() > MAX_RELAX_SEGMENTS {
        return Ok(safe);
    }
    let stats_ids = stats_column_ids(table_oid, manifest_generation);
    let mut extra = false;
    let relaxed_predicates = retain_pre_merge_cold_prune_predicates(all_predicates, |column_id| {
        let column = catalog.column_by_attnum(column_id)?;
        let mut policy = cold_prune_column_policy(column, scope_column_id, segment_order_column_id);
        let base = policy.allows_predicate();
        let is_stats = catalog.indexed_columns.iter().any(|indexed| indexed.column_id.get() == column_id)
            || stats_ids.contains(&column_id);
        if is_stats {
            policy.is_order_column = true;
        }
        extra |= !base && policy.allows_predicate();
        Some(policy)
    });
    if !extra {
        return Ok(safe);
    }
    let relaxed = resolve_segment_index_candidates(
        table_oid,
        manifest_generation,
        catalog,
        segment_order_column_id,
        scope_column_id,
        &relaxed_predicates,
        collect_profile,
    )?;
    let Some(candidates) = relaxed.candidates else {
        return Ok(safe);
    };
    let narrowed: HashMap<&str, &SegmentStatsHint> =
        candidates.iter().map(|hint| (hint.object_path.as_str(), hint)).collect();
    // What each safe segment becomes under the narrower lookup: `None` = skipped entirely.
    let proposed: Vec<Option<Option<Vec<usize>>>> = safe
        .iter()
        .map(|hint| {
            let narrow = narrowed.get(hint.object_path.as_str())?;
            Some(intersect_row_groups(hint.selected_row_groups.clone(), narrow.selected_row_groups.clone()))
        })
        .collect();
    restore_overlap(table_oid, manifest_generation, table_prefix, catalog, safe, proposed)
}

/// Applies a pruning that is only safe per key to segments whose keys overlap: `proposed` says what
/// each of `safe` would become (`None` = skipped, `Some(None)` = every selected row group), and a
/// skipped row group (or segment) comes back if a read one in a segment that may be older may hold
/// one of its keys ([`restore_row_groups`], else [`restore_segments`]). Returns `safe` unchanged
/// when a segment has no key bounds.
fn restore_overlap(
    table_oid: pg_sys::Oid,
    manifest_generation: u64,
    table_prefix: &str,
    catalog: &koldstore_migrate::ExistingTableCatalog,
    safe: Vec<SegmentStatsHint>,
    proposed: Vec<Option<Option<Vec<usize>>>>,
) -> Result<Vec<SegmentStatsHint>, String> {
    let Some(boxes) = active_segment_key_boxes(table_oid, manifest_generation, catalog)? else {
        return Ok(safe);
    };
    let mut keyed = Vec::with_capacity(safe.len());
    for hint in &safe {
        let Some(key_box) = boxes
            .iter()
            .find(|key_box| koldstore_storage::join_object_key(table_prefix, &key_box.path) == hint.object_path)
        else {
            return Ok(safe);
        };
        keyed.push(key_box);
    }

    let older_neighbours = older_neighbour_lists(&safe, &keyed);
    let segment_ids: Vec<uuid::Uuid> = keyed.iter().map(|key_box| key_box.segment_id).collect();
    if let Some(groups) = row_group_key_boxes(table_oid, manifest_generation, catalog, &segment_ids)? {
        if let Some(restored) = restore_row_groups(&safe, &proposed, &older_neighbours, &groups) {
            return Ok(safe
                .into_iter()
                .zip(restored)
                .filter_map(|(mut hint, read)| {
                    hint.selected_row_groups = read?;
                    Some(hint)
                })
                .collect());
        }
    }
    Ok(restore_segments(safe, proposed, &older_neighbours))
}

/// `TABLESAMPLE SYSTEM` over segments whose keys overlap: each segment's row groups that `sample`
/// keeps (as the reader keeps them when keys do not overlap), and, by the restore rule
/// ([`restore_row_groups`]), the newer row groups that may hold a newer version of one of their
/// keys. Those are returned as separate shadow-only hints, whose rows are read as delete markers: a
/// key is then in the sample exactly when the row group holding its newest version is, and an
/// older version in a sampled row group is never returned in its place. `None` when row-group key
/// bounds are not available (the caller samples row by row).
fn sample_overlapping_row_groups(
    table_oid: pg_sys::Oid,
    manifest: &crate::catalog::cache::CachedManifestScanContext,
    catalog: &koldstore_migrate::ExistingTableCatalog,
    segments: &[SegmentStatsHint],
    sample: koldstore_parquet::RowGroupSample,
) -> Result<Option<Vec<SegmentStatsHint>>, String> {
    if segments.iter().any(|hint| hint.scope_id.is_some() || hint.shadow_only) {
        return Ok(None);
    }
    let Some(boxes) = active_segment_key_boxes(table_oid, manifest.generation, catalog)? else {
        return Ok(None);
    };
    let mut keyed = Vec::with_capacity(segments.len());
    for hint in segments {
        let Some(key_box) = boxes.iter().find(|key_box| {
            koldstore_storage::join_object_key(&manifest.table_prefix, &key_box.path) == hint.object_path
        }) else {
            return Ok(None);
        };
        keyed.push(key_box);
    }
    let segment_ids: Vec<uuid::Uuid> = keyed.iter().map(|key_box| key_box.segment_id).collect();
    let Some(groups) = row_group_key_boxes(table_oid, manifest.generation, catalog, &segment_ids)? else {
        return Ok(None);
    };
    let older_neighbours = older_neighbour_lists(segments, &keyed);
    let mut sampled_groups = Vec::with_capacity(segments.len());
    let mut proposed = Vec::with_capacity(segments.len());
    for (hint, boxes) in segments.iter().zip(&groups) {
        let candidates: Vec<usize> = match &hint.selected_row_groups {
            Some(selected) => selected.clone(),
            None => (0..boxes.len()).collect(),
        };
        let kept = sample.for_segment(&hint.object_path).retain(&candidates);
        proposed.push((!kept.is_empty()).then(|| Some(kept.clone())));
        sampled_groups.push(kept);
    }
    let Some(read) = restore_row_groups(segments, &proposed, &older_neighbours, &groups) else {
        return Ok(None);
    };
    let mut hints = Vec::new();
    for (((hint, boxes), sampled), read) in segments.iter().zip(&groups).zip(sampled_groups).zip(read) {
        let read: Vec<usize> = match read {
            None => Vec::new(),
            Some(None) => (0..boxes.len()).collect(),
            Some(Some(read)) => read,
        };
        let shadow: Vec<usize> = read.into_iter().filter(|group| !sampled.contains(group)).collect();
        if !sampled.is_empty() {
            let mut sampled_hint = hint.clone();
            sampled_hint.selected_row_groups = Some(sampled);
            hints.push(sampled_hint);
        }
        if !shadow.is_empty() {
            let mut shadow_hint = hint.clone();
            shadow_hint.selected_row_groups = Some(shadow);
            shadow_hint.shadow_only = true;
            hints.push(shadow_hint);
        }
    }
    Ok(Some(hints))
}

/// For each segment, the segments that may hold an older version of one of its keys: those that
/// may share keys with it (by key bounds) and may be older (lowest `seq` below its highest). A
/// segment is never compared with itself: a flush or compaction stores each key once per segment.
fn older_neighbour_lists(segments: &[SegmentStatsHint], keyed: &[&SegmentKeyBox]) -> Vec<Vec<usize>> {
    (0..segments.len())
        .map(|index| {
            (0..segments.len())
                .filter(|&other| {
                    other != index
                        && segments[other].min_seq < segments[index].max_seq
                        && keyed[other].range.may_share_keys(&keyed[index].range)
                })
                .collect()
        })
        .collect()
}

/// Footer-statistics pruning for segments whose keys overlap: reads each segment's footer (cached
/// for the read that follows), keeps the row groups `footer_ranges` cannot rule out, and restores
/// those that may hide a newer version of a key read elsewhere ([`restore_overlap`]). The reader is
/// then given no footer ranges: applying them again would undo the restore.
#[allow(clippy::too_many_arguments)]
fn footer_prune_overlapping(
    table_oid: pg_sys::Oid,
    manifest: &crate::catalog::cache::CachedManifestScanContext,
    catalog: &koldstore_migrate::ExistingTableCatalog,
    client: &koldstore_storage::ObjectStoreClient,
    segments: Vec<SegmentStatsHint>,
    footer_ranges: &[FooterRange],
    current_schema_version: i32,
) -> Result<Vec<SegmentStatsHint>, String> {
    let store = client.store();
    let mut proposed = Vec::with_capacity(segments.len());
    for hint in &segments {
        let mut ranges = Vec::with_capacity(footer_ranges.len());
        for range in footer_ranges {
            // A column added after the segment was written is NULL there: no statistics to use.
            if let Some(physical) = physical_name_for_segment(&range.column, hint, current_schema_version)? {
                ranges.push(koldstore_parquet::ColumnRange {
                    column: physical,
                    sort_key_type: range.sort_key_type,
                    lower: range.lower.clone(),
                    upper: range.upper.clone(),
                });
            }
        }
        let kept = koldstore_parquet::footer_row_groups_matching(
            std::sync::Arc::clone(&store),
            &hint.object_path,
            hint.byte_size,
            hint.selected_row_groups.as_deref(),
            &ranges,
            client.timeout(),
        )?;
        proposed.push((!kept.is_empty()).then_some(Some(kept)));
    }
    restore_overlap(table_oid, manifest.generation, &manifest.table_prefix, catalog, segments, proposed)
}

/// An active segment's relative path, id and primary-key bounds.
struct SegmentKeyBox {
    path: String,
    segment_id: uuid::Uuid,
    range: koldstore_flush::compaction::SegmentRange,
}

/// Per key column `(min, max)` of one row group (`None`: unknown, so unbounded).
type RowGroupKeyBox = Vec<(Option<Vec<u8>>, Option<Vec<u8>>)>;

/// Most row-group box comparisons [`restore_row_groups`] makes in one pass before it gives up
/// (the caller then restores whole segments).
const MAX_ROW_GROUP_BOX_CHECKS: usize = 4_000_000;

/// The key bounds of every row group of each segment (in `segment_ids` order), from the catalog's
/// per-row-group statistics of the key columns; `None` when a segment lacks them for some key
/// column, or its key columns disagree on the row-group count.
fn row_group_key_boxes(
    table_oid: pg_sys::Oid,
    manifest_generation: u64,
    catalog: &koldstore_migrate::ExistingTableCatalog,
    segment_ids: &[uuid::Uuid],
) -> Result<Option<Vec<Vec<RowGroupKeyBox>>>, String> {
    let key_columns: Vec<_> = catalog
        .primary_key
        .columns
        .iter()
        .filter_map(|key| catalog.column_by_id(key.column_id))
        .collect();
    if key_columns.len() != catalog.primary_key.columns.len() {
        return Ok(None);
    }
    let column_ids: Vec<i16> = key_columns.iter().map(|column| column.column_id.get()).collect();
    let column_codecs: Vec<i16> = key_columns
        .iter()
        .map(|column| crate::catalog::index_codec(column.pg_type.type_oid(), true))
        .collect();
    let indexes = packed_row_group_indexes(table_oid, manifest_generation, segment_ids, &column_ids, &column_codecs)?;
    let mut segments = Vec::with_capacity(segment_ids.len());
    for segment_id in segment_ids {
        let mut per_column = Vec::with_capacity(column_ids.len());
        for column_id in &column_ids {
            let Some(index) = indexes.get(&(*segment_id, *column_id)) else {
                return Ok(None);
            };
            per_column.push(index);
        }
        let count = per_column[0].row_group_count;
        if per_column.iter().any(|index| {
            index.row_group_count != count
                || index.row_group_min_values.len() != count
                || index.row_group_max_values.len() != count
        }) {
            return Ok(None);
        }
        segments.push(
            (0..count)
                .map(|group| {
                    per_column
                        .iter()
                        .map(|index| {
                            (index.row_group_min_values[group].clone(), index.row_group_max_values[group].clone())
                        })
                        .collect()
                })
                .collect(),
        );
    }
    Ok(Some(segments))
}

/// True when the two row groups may hold a common key: their bounds intersect on every key column.
fn row_group_boxes_meet(left: &RowGroupKeyBox, right: &RowGroupKeyBox) -> bool {
    left.iter().zip(right).all(|((left_min, left_max), (right_min, right_max))| {
        let below = matches!((left_min, right_max), (Some(min), Some(max)) if min > max);
        let above = matches!((right_min, left_max), (Some(min), Some(max)) if min > max);
        !below && !above
    })
}

/// The row-group form of the restore rule: a row group the narrower lookup skipped is read again
/// only if its key bounds meet those of a row group that is read in a segment that may hold an
/// older version of its keys (`older_neighbours`), until no more change. A key stored in a skipped
/// row group and in a read row group lies inside both row groups' bounds, so every other skipped
/// row group can stay skipped. Returns each segment's row groups to read (`None` = skip the
/// segment, `Some(None)` = all of them), or `None` when a segment's row-group count does not match
/// its selection or the comparisons would exceed [`MAX_ROW_GROUP_BOX_CHECKS`].
#[allow(clippy::type_complexity)]
fn restore_row_groups(
    safe: &[SegmentStatsHint],
    proposed: &[Option<Option<Vec<usize>>>],
    older_neighbours: &[Vec<usize>],
    groups: &[Vec<RowGroupKeyBox>],
) -> Option<Vec<Option<Option<Vec<usize>>>>> {
    let mask = |count: usize, selection: Option<&Vec<usize>>| -> Option<Vec<bool>> {
        match selection {
            None => Some(vec![true; count]),
            Some(selected) => {
                let mut mask = vec![false; count];
                for &group in selected {
                    *mask.get_mut(group)? = true;
                }
                Some(mask)
            }
        }
    };
    let mut allowed = Vec::with_capacity(safe.len());
    let mut read = Vec::with_capacity(safe.len());
    for ((hint, proposal), boxes) in safe.iter().zip(proposed).zip(groups) {
        allowed.push(mask(boxes.len(), hint.selected_row_groups.as_ref())?);
        read.push(match proposal {
            None => vec![false; boxes.len()],
            Some(selection) => mask(boxes.len(), selection.as_ref())?,
        });
    }
    loop {
        let mut checks = 0usize;
        let mut restored = false;
        for index in 0..safe.len() {
            for group in 0..groups[index].len() {
                if !allowed[index][group] || read[index][group] {
                    continue;
                }
                let shadows_a_read_row_group = older_neighbours[index].iter().any(|&other| {
                    groups[other].iter().enumerate().any(|(other_group, other_box)| {
                        read[other][other_group] && {
                            checks += 1;
                            row_group_boxes_meet(&groups[index][group], other_box)
                        }
                    })
                });
                if checks > MAX_ROW_GROUP_BOX_CHECKS {
                    return None;
                }
                if shadows_a_read_row_group {
                    read[index][group] = true;
                    restored = true;
                }
            }
        }
        if !restored {
            break;
        }
    }
    Some(
        safe.iter()
            .zip(read)
            .map(|(hint, read)| {
                if !read.iter().any(|&group| group) {
                    return None;
                }
                if hint.selected_row_groups.is_none() && read.iter().all(|&group| group) {
                    return Some(None);
                }
                Some(Some(read.iter().enumerate().filter(|(_, &group)| group).map(|(group, _)| group).collect()))
            })
            .collect(),
    )
}

/// The segment form of the restore rule, when row-group key bounds are not available: a segment
/// the narrower lookup changed is read again, with its original row groups, if some segment that
/// is read may hold an older version of one of its keys, until no more change.
fn restore_segments(
    safe: Vec<SegmentStatsHint>,
    mut proposed: Vec<Option<Option<Vec<usize>>>>,
    older_neighbours: &[Vec<usize>],
) -> Vec<SegmentStatsHint> {
    let mut changed_by_relax: Vec<bool> = safe
        .iter()
        .zip(&proposed)
        .map(|(hint, proposal)| match proposal {
            None => true,
            Some(groups) => groups != &hint.selected_row_groups,
        })
        .collect();
    loop {
        let mut restored = false;
        for index in 0..safe.len() {
            if !changed_by_relax[index] {
                continue;
            }
            if older_neighbours[index].iter().any(|&other| proposed[other].is_some()) {
                proposed[index] = Some(safe[index].selected_row_groups.clone());
                changed_by_relax[index] = false;
                restored = true;
            }
        }
        if !restored {
            break;
        }
    }
    safe.into_iter()
        .zip(proposed)
        .filter_map(|(mut hint, proposal)| {
            hint.selected_row_groups = proposal?;
            Some(hint)
        })
        .collect()
}

/// Row groups both selections keep; `None` (no narrowing) yields to the other.
fn intersect_row_groups(left: Option<Vec<usize>>, right: Option<Vec<usize>>) -> Option<Vec<usize>> {
    match (left, right) {
        (Some(left), Some(right)) => Some(left.into_iter().filter(|group| right.contains(group)).collect()),
        (Some(groups), None) | (None, Some(groups)) => Some(groups),
        (None, None) => None,
    }
}

/// Each active table-wide segment's relative path and primary-key bounds, or `None` when the key
/// has no bounds encoding, the table is scoped, or a segment lacks bounds. Cached per manifest
/// generation.
fn active_segment_key_boxes(
    table_oid: pg_sys::Oid,
    manifest_generation: u64,
    catalog: &koldstore_migrate::ExistingTableCatalog,
) -> Result<Option<std::rc::Rc<Vec<SegmentKeyBox>>>, String> {
    use pgrx::datum::DatumWithOid;

    let cache_key = (table_oid.to_u32(), manifest_generation);
    if let Some(cached) = KEY_BOXES_CACHE.with(|cache| cache.borrow().get(&cache_key).cloned()) {
        return Ok(cached);
    }
    let key_columns = &catalog.primary_key.columns;
    let encodable = !key_columns.is_empty()
        && key_columns.iter().all(|key| {
            catalog.column_by_id(key.column_id).is_some_and(|column| {
                koldstore_sortkey::SortKeyType::from_type_oid_for_bounds(column.pg_type.type_oid()).is_some()
            })
        });
    let computed = if encodable {
        let statement =
            koldstore_catalog::queries::plan_active_segment_key_boxes().map_err(|error| error.to_string())?;
        let args = [
            DatumWithOid::from(table_oid),
            DatumWithOid::from(key_columns.iter().map(|key| key.column_id.get()).collect::<Vec<i16>>()),
            DatumWithOid::from(i32::from(koldstore_sortkey::CODEC_VERSION)),
            DatumWithOid::from(None::<pgrx::JsonB>),
        ];
        type Boxed = (
            Vec<Option<Vec<u8>>>,
            Vec<Option<Vec<u8>>>,
            i64,
            Option<Vec<u8>>,
            Option<Vec<u8>>,
            Option<String>,
            Option<uuid::Uuid>,
        );
        let rows: Vec<Boxed> = crate::catalog::owner::with_extension_owner(|| {
            crate::spi::execute_prepared(&statement, &args, |tuples| {
                let to_vec = |array: Option<pgrx::Array<&[u8]>>| -> Vec<Option<Vec<u8>>> {
                    array
                        .map(|array| array.iter().map(|value| value.map(<[u8]>::to_vec)).collect())
                        .unwrap_or_default()
                };
                let mut out = Vec::new();
                for tuple in tuples {
                    out.push((
                        to_vec(tuple.get::<pgrx::Array<&[u8]>>(1)?),
                        to_vec(tuple.get::<pgrx::Array<&[u8]>>(2)?),
                        tuple.get::<i64>(3)?.unwrap_or(0),
                        tuple.get::<Vec<u8>>(4)?,
                        tuple.get::<Vec<u8>>(5)?,
                        tuple.get::<String>(6)?,
                        tuple.get::<pgrx::Uuid>(7)?.map(crate::spi::uuid_from_pgrx),
                    ));
                }
                Ok(out)
            })
            .map_err(|error| error.to_string())
        })??;
        let mut boxes = Vec::with_capacity(rows.len());
        let mut complete = !rows.iter().any(|(_, _, scoped, _, _, _, _)| *scoped != 0);
        for (mins, maxs, _, key_min, key_max, path, segment_id) in rows {
            let (Some(path), Some(segment_id), true, true) =
                (path, segment_id, mins.len() == key_columns.len(), maxs.len() == key_columns.len())
            else {
                complete = false;
                break;
            };
            let bounds: Option<Vec<(Vec<u8>, Vec<u8>)>> =
                mins.into_iter().zip(maxs).map(|(min, max)| min.zip(max)).collect();
            let Some(bounds) = bounds else {
                complete = false;
                break;
            };
            let tuple = if key_columns.len() > 1 { key_min.zip(key_max) } else { None };
            boxes.push(SegmentKeyBox {
                path,
                segment_id,
                range: koldstore_flush::compaction::SegmentRange { row_count: 0, bounds, tuple },
            });
        }
        complete.then(|| std::rc::Rc::new(boxes))
    } else {
        None
    };
    KEY_BOXES_CACHE.with(|cache| {
        let mut cache = cache.borrow_mut();
        if cache.len() >= 64 {
            cache.clear();
        }
        cache.insert(cache_key, computed.clone());
    });
    Ok(computed)
}

/// A value list longer than this is pruned by its `[min, max]` range instead of one catalog lookup
/// per value.
const MAX_UNION_POINT_LOOKUPS: usize = 64;

/// Union of two segments' selected row groups; `None` (no row-group narrowing) wins.
fn union_row_groups(left: Option<Vec<usize>>, right: Option<Vec<usize>>) -> Option<Vec<usize>> {
    match (left, right) {
        (Some(mut left), Some(right)) => {
            left.extend(right);
            left.sort_unstable();
            left.dedup();
            Some(left)
        }
        _ => None,
    }
}

fn load_segment_index_candidates(
    table_oid: pg_sys::Oid,
    manifest_generation: u64,
    catalog: &koldstore_migrate::ExistingTableCatalog,
    column: &koldstore_migrate::order::CatalogColumn,
    predicates: &[SegmentPrunePredicate],
    collect_profile: bool,
    composite_hash: Option<i64>,
) -> Result<SegmentIndexCandidateLoad, String> {
    use pgrx::datum::DatumWithOid;

    let encoded_bounds = encode_prune_predicate_bounds(catalog, predicates)?;
    let (lower, upper) = encoded_bounds
        .get(&column.column_id.get())
        .cloned()
        .unwrap_or((None, None));
    // A single value (`WHERE col = $1`): besides the min/max overlap, drop segments whose stored
    // value summary proves they cannot hold it. Only columns whose summaries can exist take this
    // path; the label stays `bounded_range` and the saving shows up in the existing
    // "Segments Pruned by Catalog Index" counter.
    // A summary hashes the whole primary key and lives on the first key column's index row. A value
    // for one column therefore only matches it when that column *is* the whole key; for a composite
    // key only a lookup that names every key column (`composite_hash`) may use it. Testing a partial
    // key, or one column of a composite key, against it would drop segments that hold the row.
    let is_whole_key = catalog.primary_key.columns.len() == 1
        && catalog
            .primary_key
            .columns
            .first()
            .is_some_and(|key| key.column_id == column.column_id);
    // A non-key column with segment statistics carries a summary of its own distinct values (flush
    // writes one for the supported types), so a single value of it may probe that. Such a column is only
    // reached here while no key is stored in two active segments (see `plan_cold_segments`), the same
    // condition that lets its min/max prune.
    let is_key_column = catalog
        .primary_key
        .columns
        .iter()
        .any(|key| key.column_id == column.column_id);
    let point_hash = match (&lower, &upper) {
        (Some(low), Some(high))
            if low == high
                && koldstore_sortkey::SortKeyType::from_type_oid(column.pg_type.type_oid())
                    .is_some_and(koldstore_parquet::supports_value_summary) =>
        {
            composite_hash.or_else(|| {
                (is_whole_key || !is_key_column)
                    .then(|| i64::try_from(koldstore_sortkey::summary_hash(low)).ok())
                    .flatten()
            })
        }
        (Some(low), Some(high))
            if low == high
                && !is_key_column
                && koldstore_sortkey::SortKeyType::from_type_oid_for_bounds(column.pg_type.type_oid())
                    .is_some_and(koldstore_parquet::supports_column_value_summary) =>
        {
            i64::try_from(koldstore_sortkey::summary_hash(low)).ok()
        }
        _ => None,
    };
    let (statement, shape) = match (&lower, &upper) {
        (Some(_), Some(_)) if point_hash.is_some() => (
            koldstore_catalog::queries::plan_cold_segment_candidates_point(),
            SegmentIndexLookupShape::BoundedRange,
        ),
        (Some(_), Some(_)) => (
            koldstore_catalog::queries::plan_cold_segment_candidates_closed_range(),
            SegmentIndexLookupShape::BoundedRange,
        ),
        (Some(_), None) => (
            koldstore_catalog::queries::plan_cold_segment_candidates_lower_bound(),
            SegmentIndexLookupShape::LowerBound,
        ),
        (None, Some(_)) => (
            koldstore_catalog::queries::plan_cold_segment_candidates_upper_bound(),
            SegmentIndexLookupShape::UpperBound,
        ),
        (None, None) => {
            return Ok(SegmentIndexCandidateLoad {
                candidates: None,
                shape: SegmentIndexLookupShape::AllActive,
                plan: None,
                query: None,
            })
        }
    };
    let statement = statement.map_err(|error| error.to_string())?;
    let query = collect_profile.then(|| statement.sql.clone());
    let plan = collect_profile.then(|| preferred_segment_index_access(shape).to_string());

    let cache_key = crate::catalog::cache::SegmentIndexCandidateCacheKey::new(
        table_oid.to_u32(),
        manifest_generation,
        column.column_id.get(),
        column.pg_type.type_oid(),
        crate::catalog::index_codec(column.pg_type.type_oid(), is_key_column),
        lower
            .as_ref()
            .map(|value| std::sync::Arc::<[u8]>::from(value.as_slice())),
        upper
            .as_ref()
            .map(|value| std::sync::Arc::<[u8]>::from(value.as_slice())),
        composite_hash,
    );
    if let Some(cached) = crate::catalog::cache::cached_segment_index_candidates(&cache_key) {
        return Ok(SegmentIndexCandidateLoad {
            candidates: Some(refine_and_keep_nonempty(
                table_oid,
                manifest_generation,
                catalog,
                cached.candidates.to_vec(),
                &encoded_bounds,
            )?),
            shape: cached.shape,
            plan,
            query,
        });
    }

    let mut args = vec![
        DatumWithOid::from(table_oid),
        DatumWithOid::from(""),
        DatumWithOid::from(i32::from(column.column_id.get())),
        DatumWithOid::from(pg_sys::Oid::from(column.pg_type.type_oid())),
        DatumWithOid::from(i32::from(crate::catalog::index_codec(
            column.pg_type.type_oid(),
            is_key_column,
        ))),
    ];
    if let Some(value) = &lower {
        args.push(DatumWithOid::from(value.clone()));
    }
    if let Some(value) = &upper {
        args.push(DatumWithOid::from(value.clone()));
    }
    if let Some(hash) = point_hash {
        args.push(DatumWithOid::from(hash));
    }

    // Report the index PostgreSQL is expected to prefer for this bound shape.
    // The SQL never forces an index (no HINT / BitmapAnd); the planner may still
    // choose seq_scan or BitmapAnd when cheaper. SPI EXPLAIN is intentionally
    // avoided here — nested EXPLAIN is rejected inside non-volatile function
    // contexts during ordinary SELECTs.
    crate::catalog::cache::record_segment_index_candidate_spi_load();

    let loaded_candidates: Vec<SegmentIndexCandidateSpiRow> =
        crate::catalog::owner::with_extension_owner(|| {
            crate::spi::execute_prepared(&statement, &args, |tuples| {
                tuples
                    .into_iter()
                    .map(|tuple| {
                        let object_path = tuple
                            .get::<String>(1)?
                            .ok_or_else(|| missing_candidate_field("path"))?;
                        let byte_size = tuple
                            .get::<i64>(2)?
                            .and_then(|value| u64::try_from(value).ok());
                        let schema_version = tuple
                            .get::<i32>(3)?
                            .ok_or_else(|| missing_candidate_field("schema_version"))?;
                        let min_seq_raw = tuple
                            .get::<i64>(4)?
                            .ok_or_else(|| missing_candidate_field("min_seq"))?;
                        let max_seq_raw = tuple
                            .get::<i64>(5)?
                            .ok_or_else(|| missing_candidate_field("max_seq"))?;
                        let physical_names = tuple
                            .get::<String>(6)?
                            .map(|json| serde_json::from_str(&json).unwrap_or_default())
                            .unwrap_or_default();
                        let segment_id = tuple
                            .get::<pgrx::Uuid>(7)?
                            .map(crate::spi::uuid_from_pgrx)
                            .ok_or_else(|| missing_candidate_field("segment_id"))?;
                        let column_id = tuple
                            .get::<i16>(8)?
                            .ok_or_else(|| missing_candidate_field("column_id"))?;
                        let row_group_count = tuple
                            .get::<i32>(9)?
                            .and_then(|value| usize::try_from(value).ok())
                            .ok_or_else(|| missing_candidate_field("row_group_count"))?;
                        let row_group_row_counts = tuple
                            .get::<Vec<i64>>(10)?
                            .ok_or_else(|| missing_candidate_field("row_group_row_counts"))?;
                        let row_group_min_values = tuple
                            .get::<pgrx::Array<&[u8]>>(11)?
                            .ok_or_else(|| missing_candidate_field("row_group_min_values"))?
                            .iter()
                            .map(|value| value.map(<[u8]>::to_vec))
                            .collect::<Vec<_>>();
                        let row_group_max_values = tuple
                            .get::<pgrx::Array<&[u8]>>(12)?
                            .ok_or_else(|| missing_candidate_field("row_group_max_values"))?
                            .iter()
                            .map(|value| value.map(<[u8]>::to_vec))
                            .collect::<Vec<_>>();
                        let row_group_null_counts = tuple
                            .get::<Vec<Option<i64>>>(13)?
                            .ok_or_else(|| missing_candidate_field("row_group_null_counts"))?;
                        let scope_id = tuple.get::<String>(14)?;
                        let min_seq = SeqId::new(min_seq_raw).map_err(|error| {
                            pgrx::spi::SpiError::DatumError(
                                pgrx::datum::TryFromDatumError::NoSuchAttributeName(format!(
                                    "invalid min_seq {min_seq_raw}: {error}"
                                )),
                            )
                        })?;
                        let max_seq = SeqId::new(max_seq_raw).map_err(|error| {
                            pgrx::spi::SpiError::DatumError(
                                pgrx::datum::TryFromDatumError::NoSuchAttributeName(format!(
                                    "invalid max_seq {max_seq_raw}: {error}"
                                )),
                            )
                        })?;
                        Ok((
                            segment_id,
                            SegmentStatsHint {
                                object_path,
                                schema_version,
                                physical_names,
                                byte_size,
                                min_seq,
                                max_seq,
                                selected_row_groups: None,
                                scope_id,
                                shadow_only: false,
                            },
                            column_id,
                            std::sync::Arc::new(crate::catalog::cache::CachedPackedRowGroupIndex {
                                row_group_count,
                                row_group_row_counts: row_group_row_counts.into(),
                                row_group_min_values: row_group_min_values.into(),
                                row_group_max_values: row_group_max_values.into(),
                                row_group_null_counts: row_group_null_counts.into(),
                            }),
                        ))
                    })
                    .collect()
            })
            .map_err(|error| error.to_string())
        })??;
    let mut candidates = Vec::with_capacity(loaded_candidates.len());
    for (segment_id, hint, column_id, packed_index) in loaded_candidates {
        let key = crate::catalog::cache::PackedRowGroupCacheKey::new(
            table_oid.to_u32(),
            manifest_generation,
            segment_id,
            column_id,
        );
        crate::catalog::cache::cache_packed_row_group_index(key, Some(packed_index));
        candidates.push((segment_id, hint));
    }
    // Cached before refinement: the key names only this column's bounds, while refinement also
    // applies every other predicate's (a cached narrowed list once made `id > 25` reuse the row
    // groups `id > 25 AND status = 'x'` had kept, and return too few rows).
    crate::catalog::cache::cache_segment_index_candidates(
        cache_key,
        std::sync::Arc::new(crate::catalog::cache::CachedSegmentIndexCandidates {
            shape,
            candidates: candidates.clone().into(),
        }),
    );
    Ok(SegmentIndexCandidateLoad {
        candidates: Some(refine_and_keep_nonempty(
            table_oid,
            manifest_generation,
            catalog,
            candidates,
            &encoded_bounds,
        )?),
        shape,
        plan,
        query,
    })
}

/// [`refine_candidate_row_groups`], then drops the segments left with no row group.
fn refine_and_keep_nonempty(
    table_oid: pg_sys::Oid,
    manifest_generation: u64,
    catalog: &koldstore_migrate::ExistingTableCatalog,
    candidates: Vec<(uuid::Uuid, SegmentStatsHint)>,
    encoded_bounds: &EncodedPredicateBounds,
) -> Result<std::sync::Arc<[SegmentStatsHint]>, String> {
    Ok(refine_candidate_row_groups(table_oid, manifest_generation, catalog, candidates, encoded_bounds)?
        .into_iter()
        .filter(|candidate| {
            candidate
                .selected_row_groups
                .as_ref()
                .is_none_or(|row_groups| !row_groups.is_empty())
        })
        .collect::<Vec<_>>()
        .into())
}

type EncodedPredicateBounds = BTreeMap<i16, (Option<Vec<u8>>, Option<Vec<u8>>)>;

fn encode_prune_predicate_bounds(
    catalog: &koldstore_migrate::ExistingTableCatalog,
    predicates: &[SegmentPrunePredicate],
) -> Result<EncodedPredicateBounds, String> {
    let mut bounds = EncodedPredicateBounds::new();
    for predicate in predicates {
        let Some(column) = catalog.column_by_attnum(predicate.column_id) else {
            continue;
        };
        let Some(expected) =
            koldstore_sortkey::SortKeyType::from_type_oid_for_bounds(column.pg_type.type_oid())
        else {
            continue;
        };
        let entry = bounds.entry(predicate.column_id).or_default();
        if let Some(value) = predicate.min.as_ref() {
            if value.sort_key_type() != expected {
                return Err(format!(
                    "prune lower bound type mismatch for column `{}`",
                    predicate.column
                ));
            }
            let encoded =
                koldstore_sortkey::encode_sort_key(value).map_err(|error| error.to_string())?;
            if entry.0.as_ref().is_none_or(|current| encoded > *current) {
                entry.0 = Some(encoded);
            }
        }
        if let Some(value) = predicate.max.as_ref() {
            if value.sort_key_type() != expected {
                return Err(format!(
                    "prune upper bound type mismatch for column `{}`",
                    predicate.column
                ));
            }
            let encoded =
                koldstore_sortkey::encode_sort_key(value).map_err(|error| error.to_string())?;
            if entry.1.as_ref().is_none_or(|current| encoded < *current) {
                entry.1 = Some(encoded);
            }
        }
    }
    Ok(bounds)
}

/// The packed row-group index of each `(segment, column)` pair, from the cache or one SPI load
/// (`column_codecs[i]`: the codec expected for `column_ids[i]`). A pair the catalog has no index
/// for is left out.
fn packed_row_group_indexes(
    table_oid: pg_sys::Oid,
    manifest_generation: u64,
    segment_ids: &[uuid::Uuid],
    column_ids: &[i16],
    column_codecs: &[i16],
) -> Result<BTreeMap<(uuid::Uuid, i16), std::sync::Arc<crate::catalog::cache::CachedPackedRowGroupIndex>>, String> {
    use pgrx::datum::DatumWithOid;

    let table_oid_u32 = table_oid.to_u32();
    let mut packed_indexes = BTreeMap::new();
    let mut missing_segments = BTreeMap::new();
    for segment_id in segment_ids {
        for &column_id in column_ids {
            let key = crate::catalog::cache::PackedRowGroupCacheKey::new(
                table_oid_u32,
                manifest_generation,
                *segment_id,
                column_id,
            );
            match crate::catalog::cache::cached_packed_row_group_index(&key) {
                Some(Some(index)) => {
                    packed_indexes.insert((*segment_id, column_id), index);
                }
                Some(None) => {}
                None => {
                    missing_segments.insert(*segment_id, ());
                }
            }
        }
    }

    if !missing_segments.is_empty() {
        let statement = koldstore_catalog::queries::plan_cold_segment_candidate_row_group_indexes()
            .map_err(|error| error.to_string())?;
        let args = [
            DatumWithOid::from(table_oid),
            DatumWithOid::from(""),
            DatumWithOid::from(
                missing_segments
                    .keys()
                    .copied()
                    .map(crate::spi::uuid_to_pgrx)
                    .collect::<Vec<_>>(),
            ),
            DatumWithOid::from(column_ids.to_vec()),
            DatumWithOid::from(column_codecs.to_vec()),
        ];
        crate::catalog::cache::record_packed_row_group_spi_load();
        let packed_rows: Vec<PackedRowGroupSpiRow> =
            crate::catalog::owner::with_extension_owner(|| {
                crate::spi::execute_prepared(&statement, &args, |tuples| {
                    tuples
                        .into_iter()
                        .map(|tuple| {
                            Ok((
                                tuple
                                    .get::<pgrx::Uuid>(1)?
                                    .map(crate::spi::uuid_from_pgrx)
                                    .ok_or_else(|| missing_candidate_field("segment_id"))?,
                                tuple
                                    .get::<i16>(2)?
                                    .ok_or_else(|| missing_candidate_field("column_id"))?,
                                tuple
                                    .get::<i32>(3)?
                                    .ok_or_else(|| missing_candidate_field("row_group_count"))?,
                                tuple.get::<Vec<i64>>(4)?.ok_or_else(|| {
                                    missing_candidate_field("row_group_row_counts")
                                })?,
                                tuple
                                    .get::<pgrx::Array<&[u8]>>(5)?
                                    .ok_or_else(|| missing_candidate_field("row_group_min_values"))?
                                    .iter()
                                    .map(|value| value.map(<[u8]>::to_vec))
                                    .collect(),
                                tuple
                                    .get::<pgrx::Array<&[u8]>>(6)?
                                    .ok_or_else(|| missing_candidate_field("row_group_max_values"))?
                                    .iter()
                                    .map(|value| value.map(<[u8]>::to_vec))
                                    .collect(),
                                tuple.get::<Vec<Option<i64>>>(7)?.ok_or_else(|| {
                                    missing_candidate_field("row_group_null_counts")
                                })?,
                            ))
                        })
                        .collect()
                })
                .map_err(|error| error.to_string())
            })??;

        for (
            segment_id,
            column_id,
            row_group_count,
            row_group_row_counts,
            row_group_min_values,
            row_group_max_values,
            row_group_null_counts,
        ) in packed_rows
        {
            if !missing_segments.contains_key(&segment_id) {
                return Err(format!(
                    "packed row-group metadata returned unknown segment `{segment_id}`"
                ));
            }
            let index = std::sync::Arc::new(crate::catalog::cache::CachedPackedRowGroupIndex {
                row_group_count: usize::try_from(row_group_count)
                    .map_err(|error| error.to_string())?,
                row_group_row_counts: row_group_row_counts.into(),
                row_group_min_values: row_group_min_values.into(),
                row_group_max_values: row_group_max_values.into(),
                row_group_null_counts: row_group_null_counts.into(),
            });
            let key = crate::catalog::cache::PackedRowGroupCacheKey::new(
                table_oid_u32,
                manifest_generation,
                segment_id,
                column_id,
            );
            crate::catalog::cache::cache_packed_row_group_index(key, Some(index.clone()));
            packed_indexes.insert((segment_id, column_id), index);
        }

        for (segment_id, ()) in missing_segments {
            for &column_id in column_ids {
                if packed_indexes.contains_key(&(segment_id, column_id)) {
                    continue;
                }
                let key = crate::catalog::cache::PackedRowGroupCacheKey::new(
                    table_oid_u32,
                    manifest_generation,
                    segment_id,
                    column_id,
                );
                crate::catalog::cache::cache_packed_row_group_index(key, None);
            }
        }
    }

    Ok(packed_indexes)
}

fn refine_candidate_row_groups(
    table_oid: pg_sys::Oid,
    manifest_generation: u64,
    catalog: &koldstore_migrate::ExistingTableCatalog,
    mut candidates: Vec<(uuid::Uuid, SegmentStatsHint)>,
    encoded_bounds: &EncodedPredicateBounds,
) -> Result<Vec<SegmentStatsHint>, String> {
    if candidates.is_empty() || encoded_bounds.is_empty() {
        return Ok(candidates.into_iter().map(|(_, hint)| hint).collect());
    }
    let segment_ids = candidates
        .iter()
        .map(|(segment_id, _)| *segment_id)
        .collect::<Vec<_>>();
    let column_ids = encoded_bounds.keys().copied().collect::<Vec<_>>();
    // Each column's row-group bounds are only comparable when written with the codec this server
    // expects for it (printed text: by this major).
    let column_codecs = column_ids
        .iter()
        .map(|&column_id| {
            catalog.column_by_attnum(column_id).map_or(koldstore_sortkey::CODEC_VERSION, |column| {
                crate::catalog::index_codec(column.pg_type.type_oid(), column.is_primary_key)
            })
        })
        .collect::<Vec<_>>();
    let candidate_positions = candidates
        .iter()
        .enumerate()
        .map(|(position, (segment_id, _))| (*segment_id, position))
        .collect::<BTreeMap<_, _>>();
    let packed_indexes =
        packed_row_group_indexes(table_oid, manifest_generation, &segment_ids, &column_ids, &column_codecs)?;

    for ((segment_id, column_id), index) in packed_indexes {
        let Some((lower, upper)) = encoded_bounds.get(&column_id) else {
            continue;
        };
        let Some(&position) = candidate_positions.get(&segment_id) else {
            continue;
        };
        let selected = koldstore_catalog::select_packed_row_groups(
            index.row_group_count,
            &index.row_group_row_counts,
            &index.row_group_min_values,
            &index.row_group_max_values,
            &index.row_group_null_counts,
            lower.as_deref(),
            upper.as_deref(),
        )?;
        let hint = &mut candidates[position].1;
        let retained = hint
            .selected_row_groups
            .get_or_insert_with(|| (0..index.row_group_count).collect());
        retained.retain(|row_group_id| selected.binary_search(row_group_id).is_ok());
    }

    Ok(candidates.into_iter().map(|(_, hint)| hint).collect())
}

fn missing_candidate_field(name: &str) -> pgrx::spi::SpiError {
    pgrx::spi::SpiError::DatumError(pgrx::datum::TryFromDatumError::NoSuchAttributeName(
        name.to_string(),
    ))
}

/// Planned cold profile for EXPLAIN without opening Parquet files.
pub(super) fn planned_cold_read_profile(table_oid: pg_sys::Oid) -> Result<ColdReadProfile, String> {
    with_hook_disabled(|| {
        let Some(manifest_stats) =
            crate::catalog::cache::cached_manifest_scan_context(table_oid, &[])?
        else {
            return Ok(ColdReadProfile::empty("(none)"));
        };
        let snapshot = crate::catalog::cache::managed_table_snapshot(table_oid)
            .map_err(|error| error.to_string())?;
        let segment_index_order_column_id = snapshot
            .as_ref()
            .and_then(|snapshot| snapshot.segment_order_column_id)
            .map(ColumnId::get);
        Ok(ColdReadProfile {
            manifest_path: manifest_stats.manifest_path(),
            storage_type: manifest_stats.storage_type.clone(),
            base_path: manifest_stats.base_path.clone(),
            manifest_read_ms: None,
            segments_considered: manifest_stats.segments.len(),
            segments_pruned_catalog_index: 0,
            segments_opened: manifest_stats.segments.len(),
            compete_opens: 0,
            body_opens: 0,
            compete_columns: Vec::new(),
            body_columns: Vec::new(),
            segment_index_order_column_id,
            segment_index_order_column: None,
            segment_index_lookup_shape: segment_index_order_column_id
                .map(|_| SegmentIndexLookupShape::AllActive),
            segment_index_plan: None,
            segment_index_lookup_ms: None,
            segment_index_candidate_segments: None,
            cold_segments_query: koldstore_catalog::queries::plan_in_sync_manifest_scan_context()
                .ok()
                .map(|statement| statement.sql),
            segment_index_query: None,
            pk_probe: None,
            projected_columns: Vec::new(),
            segments: manifest_stats
                .segments
                .iter()
                .map(|segment| SegmentReadProfile {
                    object_path: segment.object_path.clone(),
                    row_count: 0,
                    reader_pool_wait_ms: None,
                    read_ms: None,
                    byte_size: segment.byte_size,
                    parquet: None,
                })
                .collect(),
        })
    })
}

fn projection_columns(
    projected: &[&koldstore_migrate::order::CatalogColumn],
    primary_key_columns: &[ColumnRef],
) -> Vec<ColumnRef> {
    let mut columns = projected
        .iter()
        .map(|column| ColumnRef::new(column.column_id, column.name.clone()))
        .collect::<Vec<_>>();
    for pk in primary_key_columns {
        if !columns
            .iter()
            .any(|column| column.column_id == pk.column_id)
        {
            columns.push(pk.clone());
        }
    }
    columns
}

/// Extracts a single-column PK equality probe for Parquet bloom/min-max pruning.
///
/// Only fires for single-column PKs with an equality predicate (`min == max`).
/// Composite PKs keep the conservative full-segment read until multi-column
/// bloom probing is wired.
fn pk_equality_values(
    predicates: &[SegmentPrunePredicate],
    primary_key_columns: &[ColumnRef],
) -> Option<(ColumnRef, Vec<String>)> {
    if primary_key_columns.len() != 1 {
        return None;
    }
    let pk = &primary_key_columns[0];
    let predicate = predicates.iter().find(|predicate| {
        predicate.column_id == pk.column_id.get()
            && predicate.min.is_some()
            && predicate.max.is_some()
            && predicate.min == predicate.max
    })?;
    let value = predicate.min.as_ref()?;
    let literal = match value {
        koldstore_sortkey::SortKeyValue::Bool(flag) => flag.to_string(),
        koldstore_sortkey::SortKeyValue::Int2(n) => n.to_string(),
        koldstore_sortkey::SortKeyValue::Int4(n) => n.to_string(),
        koldstore_sortkey::SortKeyValue::Int8(n) => n.to_string(),
        // The probe is compared with Parquet statistics and bloom filters, which hold the Arrow
        // (Unix-epoch) physical value, not the PostgreSQL-epoch one the sort key carries.
        koldstore_sortkey::SortKeyValue::Date(n) => koldstore_sortkey::pg_days_to_unix(*n).to_string(),
        koldstore_sortkey::SortKeyValue::Timestamp(n) | koldstore_sortkey::SortKeyValue::Timestamptz(n) => {
            koldstore_sortkey::pg_micros_to_unix(*n).to_string()
        }
        koldstore_sortkey::SortKeyValue::Uuid(uuid) => uuid.to_string(),
        // The Parquet-level bloom / row-level probe is typed per Arrow column and has no string
        // form; a text key is pruned by segment and row-group bounds only.
        koldstore_sortkey::SortKeyValue::Text(_) | koldstore_sortkey::SortKeyValue::Numeric(_) => return None,
    };
    Some((pk.clone(), vec![literal]))
}

fn cold_rows_from_segments(
    request: ColdSegmentReadRequest<'_>,
) -> Result<(Vec<ColdRow>, Vec<SegmentReadProfile>), String> {
    read_cold_segments_with(request, |row, pk_names| {
        clean_cold_row_to_common(row, pk_names)
    })
}

/// Reads every row of the requested segments as [`koldstore_parquet::CleanColdRow`]s with logical
/// column names and the mirror operation code (which [`ColdRow`] drops). Compaction rewrites
/// segments from these, so an update stays an update and its history metadata is preserved.
pub(crate) fn read_clean_rows_of_segments(
    table_oid: pg_sys::Oid,
    client: &koldstore_storage::ObjectStoreClient,
    segment_hints: &[SegmentStatsHint],
    catalog: &koldstore_migrate::ExistingTableCatalog,
    current_schema_version: i32,
) -> Result<Vec<koldstore_parquet::CleanColdRow>, String> {
    let projected_columns = catalog
        .columns
        .iter()
        .map(|column| ColumnRef::new(column.column_id, column.name.clone()))
        .collect::<Vec<_>>();
    let primary_key_columns = catalog
        .columns
        .iter()
        .filter(|column| column.is_primary_key)
        .map(|column| ColumnRef::new(column.column_id, column.name.clone()))
        .collect::<Vec<_>>();
    let (rows, _) = read_cold_segments_with(
        ColdSegmentReadRequest {
            table_oid,
            client,
            segment_hints,
            projected_columns: &projected_columns,
            catalog_columns: &catalog.columns,
            primary_key_columns: &primary_key_columns,
            current_schema_version,
            pk_probe: None,
            footer_ranges: &[],
            row_group_sample: None,
            profile_mode: ProfileCollectionMode::Disabled,
        },
        |row, _| Ok(row),
    )?;
    Ok(rows)
}

fn read_cold_segments_with<T>(
    request: ColdSegmentReadRequest<'_>,
    mut convert: impl FnMut(koldstore_parquet::CleanColdRow, &[String]) -> Result<T, String>,
) -> Result<(Vec<T>, Vec<SegmentReadProfile>), String> {
    let ColdSegmentReadRequest {
        table_oid,
        client,
        segment_hints,
        projected_columns,
        catalog_columns,
        primary_key_columns,
        current_schema_version,
        pk_probe,
        footer_ranges,
        row_group_sample,
        profile_mode,
    } = request;
    // One ObjectStore client for all segments (filesystem or S3). Parquet reads
    // are footer-first with range GETs — no full-object download. Known
    // `byte_size` enables bounded footer ranges (avoids suffix GETs on S3).
    let store = client.store();
    let catalog_by_id = catalog_columns
        .iter()
        .map(|column| (column.column_id, column))
        .collect::<HashMap<_, _>>();
    let logical_pk_names = primary_key_columns
        .iter()
        .map(|column| column.name.clone())
        .collect::<Vec<_>>();
    // Values for columns a segment predates: PostgreSQL's own "missing value" for a column added
    // with a constant default (`attmissingval`), else NULL -- what a heap row of that age reads.
    let mut missing_values: Option<HashMap<String, koldstore_common::CellValue>> = None;
    let mut rows = Vec::new();
    let mut segments = if profile_mode.collects_counts() {
        Vec::with_capacity(segment_hints.len())
    } else {
        Vec::new()
    };
    for hint in segment_hints {
        // Columns added after a segment was written have no physical field in
        // that schema version; omit them from the Parquet projection and fill
        // NULL after remap. Renames keep the same column_id with a different
        // physical name in historical_schema.
        let physical_names = projected_columns
            .iter()
            .filter_map(|column| {
                physical_name_for_segment(column, hint, current_schema_version)
                    .transpose()
                    .map(|result| result.map(|physical_name| (column.clone(), physical_name)))
            })
            .collect::<Result<Vec<_>, String>>()?;
        let missing_logical_names = projected_columns
            .iter()
            .filter(|column| {
                !physical_names
                    .iter()
                    .any(|(present, _)| present.column_id == column.column_id)
            })
            .map(|column| column.name.clone())
            .collect::<Vec<_>>();
        let columns = physical_names
            .iter()
            .map(|(column, physical_name)| {
                let catalog_column = catalog_by_id.get(&column.column_id).ok_or_else(|| {
                    format!(
                        "catalog is missing projected column_id {}",
                        column.column_id
                    )
                })?;
                Ok(PgColumn::new(
                    physical_name.clone(),
                    catalog_column.pg_type,
                    true,
                ))
            })
            .collect::<Result<Vec<_>, String>>()?;
        let physical_pk_names = primary_key_columns
            .iter()
            .map(|column| {
                physical_name_for_segment(column, hint, current_schema_version)?.ok_or_else(|| {
                    format!(
                        "schema version {} is missing primary-key column_id {}",
                        hint.schema_version, column.column_id
                    )
                })
            })
            .collect::<Result<Vec<_>, _>>()?;
        let mut options = ParquetReadOptions::new()
            .with_columns(columns.iter().map(|column| column.name.clone()))
            .with_timeout(client.timeout())
            .with_profile_mode(match profile_mode {
                ProfileCollectionMode::Disabled => ParquetProfileMode::Disabled,
                ProfileCollectionMode::Counts => ParquetProfileMode::Counts,
                ProfileCollectionMode::CountsAndTiming => ParquetProfileMode::CountsAndTiming,
            });
        if let Some(row_groups) = &hint.selected_row_groups {
            options = options.with_row_groups(row_groups.iter().copied());
        }
        for range in footer_ranges {
            // A column added after the segment was written is NULL there: no statistics to use.
            if let Some(physical) = physical_name_for_segment(&range.column, hint, current_schema_version)? {
                options = options.with_column_range(koldstore_parquet::ColumnRange {
                    column: physical,
                    sort_key_type: range.sort_key_type,
                    lower: range.lower.clone(),
                    upper: range.upper.clone(),
                });
            }
        }
        if let Some(sample) = row_group_sample {
            options = options.with_row_group_sample(sample.for_segment(&hint.object_path));
        }
        if let Some((pk_column, values)) = pk_probe {
            let physical_pk = physical_name_for_segment(pk_column, hint, current_schema_version)?
                .ok_or_else(|| {
                format!(
                    "schema version {} is missing primary-key column_id {}",
                    hint.schema_version, pk_column.column_id
                )
            })?;
            options = options.with_pk_values(physical_pk, values.iter().cloned());
        }
        let started = profile_mode.collects_timing().then(Instant::now);
        let permit_started = profile_mode.collects_timing().then(Instant::now);
        let _permit = crate::merge_scan::reader_pool::try_acquire_parquet_reader_permit(
            crate::guc::max_open_parquet_readers(),
        )?;
        let reader_pool_wait_ms = permit_started.map(elapsed_ms);
        let (segment_rows, parquet_profile) = read_clean_cold_rows_from_object_store_with_size(
            std::sync::Arc::clone(&store),
            &hint.object_path,
            hint.byte_size,
            &columns,
            &physical_pk_names,
            &options,
        )?;
        if profile_mode.collects_counts() {
            segments.push(SegmentReadProfile {
                object_path: hint.object_path.clone(),
                row_count: segment_rows.len(),
                reader_pool_wait_ms,
                read_ms: started.map(elapsed_ms),
                byte_size: hint.byte_size.or(parquet_profile.file_size),
                parquet: Some(parquet_profile),
            });
        }
        let missing_values = if missing_logical_names.is_empty() {
            None
        } else {
            if missing_values.is_none() {
                missing_values = Some(super::missing::column_missing_values(
                    table_oid,
                    catalog_columns,
                )?);
            }
            missing_values.as_ref()
        };
        for mut row in segment_rows {
            if hint.shadow_only {
                row.deleted = true;
            }
            remap_json_to_logical_names(&mut row.pk_json, &physical_names);
            remap_row_to_logical_names(&mut row.row_image, &physical_names);
            fill_missing_logical_values(&mut row.row_image, &missing_logical_names, missing_values);
            rows.push(convert(row, &logical_pk_names)?);
        }
    }
    Ok((rows, segments))
}

/// Resolves the Parquet field name for a logical column in one segment schema.
///
/// Returns `Ok(None)` when the column was added after the segment was written.
///
/// # Errors
///
/// Returns an error when a renamed/historical column ID is expected but the
/// segment schema map is incomplete for a non-current schema version.
fn physical_name_for_segment(
    column: &ColumnRef,
    hint: &SegmentStatsHint,
    current_schema_version: i32,
) -> Result<Option<String>, String> {
    Ok(koldstore_merge::scan::physical_name_for_segment_column(
        column.column_id.get(),
        &column.name,
        hint,
        current_schema_version,
    )
    .map(str::to_string))
}

// Both remaps take every renamed value out before putting any back: renaming one column at a time
// let a rename onto a name another column still had in the segment (two key columns swapping names,
// `a` -> `b` and `b` -> `a`) overwrite that column's value, and the second rename then found nothing.
fn remap_json_to_logical_names(
    value: &mut serde_json::Value,
    physical_names: &[(ColumnRef, String)],
) {
    let Some(object) = value.as_object_mut() else {
        return;
    };
    let moved = physical_names
        .iter()
        .filter(|(column, physical_name)| *physical_name != column.name)
        .filter_map(|(column, physical_name)| {
            object
                .remove(physical_name)
                .map(|value| (column.name.clone(), value))
        })
        .collect::<Vec<_>>();
    object.extend(moved);
}

fn remap_row_to_logical_names(
    image: &mut koldstore_common::RowImage,
    physical_names: &[(ColumnRef, String)],
) {
    let cells = image.cells_mut();
    let moved = physical_names
        .iter()
        .filter(|(column, physical_name)| *physical_name != column.name)
        .filter_map(|(column, physical_name)| {
            cells
                .remove(physical_name)
                .map(|value| (column.name.clone(), value))
        })
        .collect::<Vec<_>>();
    cells.extend(moved);
}

fn fill_missing_logical_values(
    image: &mut koldstore_common::RowImage,
    missing_names: &[String],
    values: Option<&HashMap<String, koldstore_common::CellValue>>,
) {
    for name in missing_names {
        if !image.contains_key(name) {
            let value = values
                .and_then(|values| values.get(name))
                .cloned()
                .unwrap_or(koldstore_common::CellValue::Null);
            image.insert(name.clone(), value);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use koldstore_catalog::{preferred_segment_index_access, SegmentIndexLookupShape};
    use koldstore_common::{ColumnId, ColumnRef, SeqId};
    use koldstore_merge::scan::plan::SegmentStatsHint;
    use koldstore_schema::PgType;
    use koldstore_sortkey::SortKeyType;

    use super::{cold_prune_column_policy, physical_name_for_segment};

    #[test]
    fn scope_prune_policy_matches_stable_column_id_after_rename() {
        let column = koldstore_migrate::order::CatalogColumn::bigint(4, "renamed_tenant");

        let policy = cold_prune_column_policy(&column, Some(ColumnId::from_attnum(4)), None);

        assert!(policy.is_scope);
    }

    #[test]
    fn text_like_types_are_not_sort_key_indexable() {
        assert!(SortKeyType::from_type_oid(PgType::Text.type_oid()).is_none());
        assert!(SortKeyType::from_type_oid(PgType::TextArray.type_oid()).is_none());
        assert!(SortKeyType::from_type_oid(PgType::Int8.type_oid()).is_some());
        assert!(SortKeyType::from_type_oid(PgType::Uuid.type_oid()).is_some());
        assert!(SortKeyType::from_type_oid(PgType::Timestamptz.type_oid()).is_some());
    }

    #[test]
    fn segment_index_preferred_access_matches_bound_shape() {
        assert_eq!(
            preferred_segment_index_access(SegmentIndexLookupShape::LowerBound),
            "max_idx"
        );
        assert_eq!(
            preferred_segment_index_access(SegmentIndexLookupShape::UpperBound),
            "min_idx"
        );
        assert_eq!(
            preferred_segment_index_access(SegmentIndexLookupShape::BoundedRange),
            "bitmap_and_or_single"
        );
    }

    #[test]
    fn historical_segment_resolves_physical_name_by_stable_column_id() {
        let column = ColumnRef::new(ColumnId::from_attnum(7), "renamed_body");
        let hint = SegmentStatsHint {
            object_path: "app/items/old.parquet".to_string(),
            schema_version: 1,
            physical_names: BTreeMap::from([(7, "body".to_string())]),
            byte_size: None,
            min_seq: SeqId::new(1).unwrap(),
            max_seq: SeqId::new(10).unwrap(),
            selected_row_groups: None,
            scope_id: None,
            shadow_only: false,
        };

        assert_eq!(
            physical_name_for_segment(&column, &hint, 2).unwrap(),
            Some("body".to_string())
        );
        let added = ColumnRef::new(ColumnId::from_attnum(9), "note");
        assert_eq!(physical_name_for_segment(&added, &hint, 2).unwrap(), None);
    }

    #[test]
    fn remap_handles_columns_that_swapped_names() {
        // Written as (a = 1, b = 2, v = 3); then `a` and `b` swapped names.
        let column = |attnum, name: &str, physical: &str| {
            let id = ColumnId::from_attnum(attnum);
            (ColumnRef::new(id, name), physical.to_string())
        };
        let physical_names = vec![
            column(1, "b", "a"),
            column(2, "a", "b"),
            column(3, "v", "v"),
        ];
        let mut pk = serde_json::json!({"a": 1, "b": 2});
        super::remap_json_to_logical_names(&mut pk, &physical_names);
        assert_eq!(pk, serde_json::json!({"b": 1, "a": 2}));

        use koldstore_common::CellValue::Int64;
        let mut image = koldstore_common::RowImage::default();
        for (name, value) in [("a", 1), ("b", 2), ("v", 3)] {
            image.cells_mut().insert(name.to_string(), Int64(value));
        }
        super::remap_row_to_logical_names(&mut image, &physical_names);
        for (name, value) in [("b", 1), ("a", 2), ("v", 3)] {
            assert_eq!(image.cells_mut().get(name), Some(&Int64(value)));
        }
    }
}
