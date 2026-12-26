-- pg-koldstore extension bootstrap catalog fragment.
--
-- This file is embedded via `pgrx::extension_sql_file!(..., bootstrap)` and is
-- NOT the packaged `koldstore--<default_version>.sql` install script (pgrx
-- generates that from Rust + this fragment). Packaged extension version comes
-- from `koldstore.control` (`default_version = '@CARGO_VERSION@'`).
--
-- During development, edit this file directly for catalog DDL changes. Do not
-- add `koldstore--<from>--<to>.sql` upgrade edges until a supported upgrade
-- path is intentionally introduced for a release.
--
-- This fragment owns catalog DDL only. SQL-callable behavior is implemented
-- in Rust/pgrx modules and exposed by pgrx extension generation.
-- The koldstore schema must exist before this catalog block creates typed
-- objects under it. pgrx also emits a schema marker so schema-qualified Rust
-- functions can be generated.

CREATE SCHEMA IF NOT EXISTS koldstore;
GRANT USAGE ON SCHEMA koldstore TO PUBLIC;

CREATE TABLE IF NOT EXISTS koldstore.storage (
  id text PRIMARY KEY,
  name text NOT NULL UNIQUE,
  storage_type text NOT NULL CHECK (storage_type IN ('filesystem', 's3', 'gcs', 'azure')),
  base_path text NOT NULL,
  credentials jsonb NOT NULL DEFAULT '{}'::jsonb,
  config jsonb NOT NULL DEFAULT '{}'::jsonb,
  regular_path_tmpl text NOT NULL DEFAULT '{namespace}/{tableName}/',
  scoped_path_tmpl text NOT NULL DEFAULT '{namespace}/{tableName}/{scopeId}/',
  created_at timestamptz NOT NULL DEFAULT now(),
  updated_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS koldstore.schemas (
  id uuid PRIMARY KEY,
  table_oid oid NOT NULL,
  version integer NOT NULL,
  active boolean NOT NULL DEFAULT true,
  table_type text NOT NULL CHECK (table_type IN ('shared', 'user')),
  columns jsonb NOT NULL DEFAULT '[]'::jsonb,
  primary_key jsonb NOT NULL,
  scope_column name,
  mirror_relation regclass,
  primary_key_shape jsonb NOT NULL DEFAULT '[]'::jsonb,
  initialization_state text NOT NULL DEFAULT 'not_started'
    CHECK (initialization_state IN (
      'not_started',
      'backfilling',
      'catching_up',
      'complete',
      'failed'
    )),
  -- WAL insert LSN recorded when the table entered the publication (activation boundary).
  activation_lsn pg_lsn,
  indexed_columns jsonb NOT NULL DEFAULT '[]'::jsonb,
  type_matrix jsonb NOT NULL DEFAULT '{}'::jsonb,
  options jsonb NOT NULL DEFAULT '{}'::jsonb,
  storage_id text REFERENCES koldstore.storage(id),
  last_flush_seq bigint NOT NULL DEFAULT 0,
  last_flush_at timestamptz,
  created_at timestamptz NOT NULL DEFAULT now(),
  updated_at timestamptz NOT NULL DEFAULT now(),
  UNIQUE (table_oid, version)
);

CREATE UNIQUE INDEX IF NOT EXISTS schemas_one_active_per_table_idx
  ON koldstore.schemas (table_oid)
  WHERE active;

-- Publications are database-scoped runtime infrastructure rather than
-- extension members. Provision after catalog tables exist so CREATE EXTENSION
-- under session/shared preload cannot trip the merge-scan planner hook (it
-- probes koldstore.schemas) while the IF EXISTS publication check is planned.
DO $koldstore_publication$
BEGIN
  IF NOT EXISTS (
    SELECT 1
    FROM pg_catalog.pg_publication
    WHERE pubname = 'koldstore_async_mirror'
  ) THEN
    CREATE PUBLICATION koldstore_async_mirror;
  END IF;
END
$koldstore_publication$;

-- Logical decoding is acknowledged one fence after mirror apply. Persisting
-- the applied LSN first makes a crash retry duplicates instead of losing rows.
CREATE TABLE IF NOT EXISTS koldstore.async_mirror_state (
  database_oid oid PRIMARY KEY,
  applied_lsn pg_lsn NOT NULL,
  -- Durable floor for WAL-applied seq allocation (restart / clock regression safe).
  seq_high_watermark bigint NOT NULL DEFAULT 0,
  updated_at timestamptz NOT NULL DEFAULT now()
);

-- Async source transactions only write the heap; logical decoding and mirror
-- writes run in the always-on database worker. Hot/mirror row counters are
-- updated by the WAL applier. The worker is started at async activation,
-- auto-restarted by postmaster on crash, and re-ensured after postmaster
-- restart (shared_preload launcher and/or the first backend transaction).

CREATE TABLE IF NOT EXISTS koldstore.manifest (
  table_oid oid NOT NULL,
  scope_key text NOT NULL DEFAULT '',
  etag text,
  -- Monotonic CAS generation: flush activate bumps with WHERE generation = $expected.
  generation bigint NOT NULL DEFAULT 0,
  sync_state text NOT NULL CHECK (sync_state IN ('in_sync', 'pending_write', 'syncing', 'stale', 'error')),
  segment_count integer NOT NULL DEFAULT 0,
  max_seq bigint NOT NULL DEFAULT 0,
  -- PERFORMANCE: O(1) row accounting for describe/flush logging (see table_counters.rs).
  hot_row_count bigint NOT NULL DEFAULT 0,
  mirror_row_count bigint NOT NULL DEFAULT 0,
  cold_row_count bigint NOT NULL DEFAULT 0,
  last_error text,
  updated_at timestamptz NOT NULL DEFAULT now(),
  -- Highest seq compaction dropped; changes_since refuses older cursors.
  history_floor_seq bigint NOT NULL DEFAULT 0,
  PRIMARY KEY (table_oid, scope_key)
);

CREATE INDEX IF NOT EXISTS manifest_dirty_idx
  ON koldstore.manifest (sync_state, updated_at, table_oid, scope_key)
  WHERE sync_state IN ('pending_write', 'stale', 'error');

CREATE INDEX IF NOT EXISTS manifest_scope_lookup_idx
  ON koldstore.manifest (scope_key, table_oid)
  WHERE scope_key <> '';

CREATE TABLE IF NOT EXISTS koldstore.jobs (
  id uuid PRIMARY KEY,
  table_oid oid,
  scope_key text NOT NULL DEFAULT '',
  job_type text NOT NULL,
  status text NOT NULL CHECK (status IN ('pending', 'running', 'dry_run', 'completed', 'cancelled', 'error')),
  phase text NOT NULL DEFAULT 'pending',
  flush_seq_upper_bound bigint,
  checkpoint_seq bigint NOT NULL DEFAULT 0,
  batches_completed integer NOT NULL DEFAULT 0,
  rows_processed bigint NOT NULL DEFAULT 0,
  rows_flushed bigint NOT NULL DEFAULT 0,
  progress_current bigint NOT NULL DEFAULT 0,
  progress_total bigint NOT NULL DEFAULT 0,
  attempts integer NOT NULL DEFAULT 0,
  -- Fences job progress mutations across reclaim: a stale executor cannot
  -- mutate a job after a new attempt_token is claimed.
  attempt_token uuid,
  error_trace text,
  payload jsonb NOT NULL DEFAULT '{}'::jsonb,
  cancel_requested_at timestamptz,
  available_at timestamptz NOT NULL DEFAULT now(),
  started_at timestamptz,
  finished_at timestamptz,
  created_at timestamptz NOT NULL DEFAULT now(),
  updated_at timestamptz NOT NULL DEFAULT now()
);
-- Terminal jobs (completed/cancelled/error) are purged by the flush coordinator
-- (and koldstore.purge_old_jobs) after koldstore.job_retention_days (default 30;
-- 0 disables). Jobs still referenced by pending cold segments are never deleted.

CREATE INDEX IF NOT EXISTS jobs_pending_idx
  ON koldstore.jobs (table_oid, scope_key, status, updated_at)
  WHERE status IN ('pending', 'running');

CREATE UNIQUE INDEX IF NOT EXISTS jobs_one_active_flush_per_scope_idx
  ON koldstore.jobs (table_oid, scope_key)
  WHERE job_type = 'flush' AND status IN ('pending', 'running');

CREATE UNIQUE INDEX IF NOT EXISTS jobs_one_active_migration_per_table_idx
  ON koldstore.jobs (table_oid)
  WHERE job_type IN ('migrate_backfill') AND status IN ('pending', 'running');

CREATE UNIQUE INDEX IF NOT EXISTS jobs_one_active_table_work_idx
  ON koldstore.jobs (table_oid)
  WHERE job_type IN ('flush', 'migrate_backfill') AND status IN ('pending', 'running');

-- Cross-session cancel signal for session-owned flush / cooperative cancel.
-- Peers write here instead of contending for the jobs row lock held by the
-- owning flush executor while a job is running.
CREATE TABLE IF NOT EXISTS koldstore.table_cancel_requests (
  table_oid oid PRIMARY KEY,
  requested_at timestamptz NOT NULL DEFAULT now()
);

-- Options applied to partitions created or attached under a managed partitioned table
-- (docs/decisions/008-partitioned-inherited-table-support.md, sixth slice).
CREATE TABLE IF NOT EXISTS koldstore.partition_templates (
  parent_oid oid PRIMARY KEY,
  template_id uuid NOT NULL DEFAULT gen_random_uuid(),
  options jsonb NOT NULL,
  auto_manage boolean NOT NULL DEFAULT true,
  created_at timestamptz NOT NULL DEFAULT now()
);

-- Backups the operator still wants restorable: cold objects retired (compaction) or dropped after a
-- backup's taken_at are kept until it is unregistered (koldstore.register_backup).
CREATE TABLE IF NOT EXISTS koldstore.backups (
  name text PRIMARY KEY,
  taken_at timestamptz NOT NULL DEFAULT now(),
  registered_at timestamptz NOT NULL DEFAULT now()
);

-- Object prefix pinned per table so ALTER TABLE ... RENAME / SET SCHEMA and ALTER SCHEMA ... RENAME never
-- relocate published cold objects. No row = derive the prefix from the current schema/table name.
CREATE TABLE IF NOT EXISTS koldstore.table_prefix_pins (
  table_oid oid PRIMARY KEY,
  prefix text NOT NULL
);

-- Keys a leader re-inserted after deleting them, until the leader flushes the new row. The delete marker
-- is overwritten by the insert's mirror row, but a follower that does not replicate the leader's hot
-- rows must keep masking the old cold row; the leader publishes these as markers (peer_prune.rs).
CREATE TABLE IF NOT EXISTS koldstore.reinserted_keys (
  table_oid oid NOT NULL,
  key jsonb NOT NULL,
  PRIMARY KEY (table_oid, key)
);

-- Keys a committed transaction hydrated (moved from cold storage back to the heap), until the async
-- mirror applies that transaction. A read hides cold versions of such a key with seq <= seq_bound, so
-- a committed DELETE or UPDATE of a cold row is not undone by its stale cold copy in the meantime.
CREATE TABLE IF NOT EXISTS koldstore.pending_cold_masks (
  table_oid oid NOT NULL,
  key jsonb NOT NULL,
  source_xid bigint NOT NULL,
  seq_bound bigint NOT NULL
);
CREATE INDEX IF NOT EXISTS pending_cold_masks_table_idx ON koldstore.pending_cold_masks (table_oid);
CREATE INDEX IF NOT EXISTS pending_cold_masks_xid_idx ON koldstore.pending_cold_masks (source_xid);

-- Cold-tier metadata koldstore.prepare_dump() stores for the next hot-only pg_dump. Dumped (as
-- extension configuration) only while koldstore.dump_cold_as_metadata is on, so a dump carries it
-- exactly when it carries hot rows only; koldstore.restore_from_dump() replays it after a restore.
CREATE TABLE IF NOT EXISTS koldstore.dump_metadata (
  table_name text PRIMARY KEY,
  metadata jsonb NOT NULL,
  fingerprint text NOT NULL,
  prepared_at timestamptz NOT NULL DEFAULT now()
);
REVOKE ALL ON koldstore.dump_metadata FROM PUBLIC;
SELECT pg_catalog.pg_extension_config_dump(
  'koldstore.dump_metadata',
  'WHERE pg_catalog.current_setting(''koldstore.dump_cold_as_metadata'', true) = ''on'''
);

-- One row per table koldstore.analyze_table() has stored planner statistics for: what the
-- maintenance worker compares against to decide when to refresh them. Not dumped: after a restore
-- the statistics tables have no row here and are dropped (table oids change).
CREATE TABLE IF NOT EXISTS koldstore.table_statistics (
  table_oid oid PRIMARY KEY,
  analyzed_at timestamptz NOT NULL DEFAULT now(),
  sample_rows integer,
  total_rows double precision NOT NULL,
  change_count bigint NOT NULL,
  cold_live_share double precision
);
-- The share of the stored cold row versions that were live at analyze time (the rest superseded
-- or deleted since their flush); the planner scales the cold row count by it.
ALTER TABLE koldstore.table_statistics ADD COLUMN IF NOT EXISTS cold_live_share double precision;
REVOKE ALL ON koldstore.table_statistics FROM PUBLIC;

CREATE TABLE IF NOT EXISTS koldstore.cold_segments (
  segment_id uuid PRIMARY KEY,
  table_oid oid NOT NULL,
  scope_key text NOT NULL DEFAULT '',
  path text NOT NULL,
  batch_number integer NOT NULL,
  min_seq bigint NOT NULL,
  max_seq bigint NOT NULL,
  row_count bigint NOT NULL,
  byte_size bigint NOT NULL,
  schema_version integer NOT NULL,
  row_group_count integer NOT NULL CHECK (row_group_count > 0),
  row_group_row_counts bigint[] NOT NULL,
  row_group_min_seqs bigint[] NOT NULL,
  row_group_max_seqs bigint[] NOT NULL,
  status text NOT NULL CHECK (status IN ('pending', 'active', 'compacted', 'deleted', 'history')),
  -- Object identity from publish (sha256 hex + backend etag). Set at pending insert.
  checksum text NOT NULL,
  object_etag text,
  -- Writer identity for interrupted-pass recovery (job → attempt → pass → ordinal).
  writer_job_id uuid,
  writer_attempt_token uuid,
  pass_id uuid,
  segment_ordinal integer,
  -- Scope this segment's rows belong to (user-scoped tables, see ADR-010). NULL means table-wide.
  scope_id text,
  created_at timestamptz NOT NULL DEFAULT now(),
  -- Manifest generation at which compaction retired the segment (status 'compacted').
  retired_generation bigint,
  CHECK (min_seq > 0 AND min_seq <= max_seq),
  CHECK (row_count > 0),
  CHECK (byte_size > 0),
  CHECK (cardinality(row_group_row_counts) = row_group_count),
  CHECK (cardinality(row_group_min_seqs) = row_group_count),
  CHECK (cardinality(row_group_max_seqs) = row_group_count),
  CHECK (array_position(row_group_row_counts, NULL) IS NULL),
  CHECK (array_position(row_group_min_seqs, NULL) IS NULL),
  CHECK (array_position(row_group_max_seqs, NULL) IS NULL),
  CHECK (0 < ALL (row_group_row_counts)),
  CHECK (
    (writer_job_id IS NULL AND writer_attempt_token IS NULL AND pass_id IS NULL AND segment_ordinal IS NULL)
    OR (writer_job_id IS NOT NULL AND writer_attempt_token IS NOT NULL AND pass_id IS NOT NULL AND segment_ordinal IS NOT NULL AND segment_ordinal >= 0)
  )
);

CREATE INDEX IF NOT EXISTS cold_segments_active_scope_seq_idx
  ON koldstore.cold_segments (table_oid, scope_key, min_seq, max_seq)
  INCLUDE (segment_id, path, row_count, byte_size, schema_version, object_etag, checksum)
  WHERE status = 'active';

-- Pending expiry / recovery: find stale uploading rows without a full table scan.
CREATE INDEX IF NOT EXISTS cold_segments_pending_created_idx
  ON koldstore.cold_segments (table_oid, created_at)
  WHERE status = 'pending';

-- Deterministic interrupted-pass recovery: one ordinal per job/pass.
CREATE UNIQUE INDEX IF NOT EXISTS cold_segments_writer_pass_ordinal_uidx
  ON koldstore.cold_segments (writer_job_id, pass_id, segment_ordinal)
  WHERE writer_job_id IS NOT NULL AND pass_id IS NOT NULL AND segment_ordinal IS NOT NULL;

CREATE INDEX IF NOT EXISTS cold_segments_writer_job_pending_idx
  ON koldstore.cold_segments (writer_job_id, pass_id, status)
  WHERE status = 'pending' AND writer_job_id IS NOT NULL;

-- Query-path bounds use the persisted KoldStore Sort Key V1 bytea codec.
CREATE TABLE IF NOT EXISTS koldstore.cold_segment_index (
    segment_id uuid NOT NULL
        REFERENCES koldstore.cold_segments(segment_id) ON DELETE CASCADE,
    table_oid oid NOT NULL,
    scope_key text NOT NULL DEFAULT '',
    column_id smallint NOT NULL,
    type_oid oid NOT NULL,
    codec_version smallint NOT NULL,
    min_value bytea,
    max_value bytea,
    row_group_min_values bytea[] NOT NULL,
    row_group_max_values bytea[] NOT NULL,
    row_group_null_counts bigint[] NOT NULL,
    -- Membership bitmap over this column's values in the segment, built by koldstore-sortkey.
    -- NULL means "cannot prune". Lets point lookups skip segments that cannot hold the key.
    value_summary bytea,
    -- Lexicographic min/max of the whole composite primary-key tuple (framed Sort Key V1 bytes,
    -- see koldstore-parquet key_bounds). Carried by the first key column's row of a composite key only.
    key_min bytea,
    key_max bytea,
    PRIMARY KEY (segment_id, column_id),
    CHECK ((min_value IS NULL) = (max_value IS NULL)),
    CHECK (min_value IS NULL OR min_value <= max_value),
    CHECK (cardinality(row_group_min_values) = cardinality(row_group_max_values)),
    CHECK (cardinality(row_group_min_values) = cardinality(row_group_null_counts))
);

CREATE INDEX IF NOT EXISTS cold_segment_index_min_idx
ON koldstore.cold_segment_index (
    table_oid, scope_key, column_id, type_oid, codec_version, min_value
) INCLUDE (max_value, segment_id);

CREATE INDEX IF NOT EXISTS cold_segment_index_max_idx
ON koldstore.cold_segment_index (
    table_oid, scope_key, column_id, type_oid, codec_version, max_value
) INCLUDE (min_value, segment_id);

-- Composite order bounds for progressive OrderedProgressive frontiers.
-- sort_order_id currently mirrors the leading order column_id (PK or configured
-- segment-order column). min/max_composite_key start as that column's Sort Key
-- V1 bound; multi-column composite encoding can refine later without a new table.
CREATE TABLE IF NOT EXISTS koldstore.cold_segment_order_index (
    segment_id uuid NOT NULL
        REFERENCES koldstore.cold_segments(segment_id) ON DELETE CASCADE,
    table_oid oid NOT NULL,
    scope_key text NOT NULL DEFAULT '',
    sort_order_id integer NOT NULL,
    codec_version smallint NOT NULL,
    min_composite_key bytea,
    max_composite_key bytea,
    row_group_min_composite_keys bytea[] NOT NULL,
    row_group_max_composite_keys bytea[] NOT NULL,
    physically_sorted boolean NOT NULL,
    bounds_exact boolean NOT NULL,
    PRIMARY KEY (segment_id, sort_order_id),
    CHECK ((min_composite_key IS NULL) = (max_composite_key IS NULL)),
    CHECK (
        min_composite_key IS NULL
        OR min_composite_key <= max_composite_key
    ),
    CHECK (
        cardinality(row_group_min_composite_keys)
        = cardinality(row_group_max_composite_keys)
    )
);

CREATE INDEX IF NOT EXISTS cold_segment_order_index_min_idx
ON koldstore.cold_segment_order_index (
    table_oid, scope_key, sort_order_id, codec_version, min_composite_key
) INCLUDE (max_composite_key, segment_id);

CREATE INDEX IF NOT EXISTS cold_segment_order_index_max_idx
ON koldstore.cold_segment_order_index (
    table_oid, scope_key, sort_order_id, codec_version, max_composite_key
) INCLUDE (min_composite_key, segment_id);

-- NOTE: Do not add per-PK catalog tables (e.g. exact cold_pk_hints). Cold
-- presence is discovered via Sort Key V1 bounds in cold_segment_index and
-- Parquet stats/bloom, so catalog size stays O(segments × indexed columns).
-- Ordered frontiers use cold_segment_order_index (O(segments × sort orders)).

-- PERFORMANCE: maintain O(1) row counters on koldstore.manifest (see table_counters.rs).
CREATE OR REPLACE FUNCTION koldstore.internal_ensure_manifest_row(p_table_oid oid)
RETURNS void
LANGUAGE sql
SECURITY DEFINER
SET search_path = pg_catalog, koldstore
AS $$
  INSERT INTO koldstore.manifest (
    table_oid,
    scope_key,
    sync_state
  )
  VALUES (p_table_oid, '', 'pending_write')
  ON CONFLICT (table_oid, scope_key) DO NOTHING;
$$;

CREATE OR REPLACE FUNCTION koldstore.internal_bump_row_counts(
  p_table_oid oid,
  p_hot_delta bigint,
  p_mirror_delta bigint
)
RETURNS void
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, koldstore
AS $$
BEGIN
  -- Used by commit-time counter flush and maintenance paths. DML capture triggers should call
  -- koldstore.internal_record_row_count_delta instead (in-memory, no per-row manifest IO).
  -- After a successful flush (`in_sync`), subsequent DML dirties the catalog sync_state to
  -- `pending_write` so operators and flush eligibility see hot changes.
  PERFORM koldstore.internal_ensure_manifest_row(p_table_oid);
  UPDATE koldstore.manifest
  SET
    hot_row_count = GREATEST(0, hot_row_count + p_hot_delta),
    mirror_row_count = GREATEST(0, mirror_row_count + p_mirror_delta),
    sync_state = CASE
      WHEN sync_state = 'in_sync' THEN 'pending_write'
      ELSE sync_state
    END,
    updated_at = now()
  WHERE table_oid = p_table_oid
    AND scope_key = '';
END;
$$;

CREATE OR REPLACE FUNCTION koldstore.internal_apply_flush_row_counts(
  p_table_oid oid,
  p_mirror_pruned bigint,
  p_hot_pruned bigint,
  p_cold_rows_added bigint
)
RETURNS void
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, koldstore
AS $$
BEGIN
  PERFORM koldstore.internal_ensure_manifest_row(p_table_oid);
  UPDATE koldstore.manifest
  SET
    mirror_row_count = GREATEST(0, mirror_row_count - p_mirror_pruned),
    hot_row_count = GREATEST(0, hot_row_count - p_hot_pruned),
    cold_row_count = GREATEST(0, cold_row_count + p_cold_rows_added),
    updated_at = now()
  WHERE table_oid = p_table_oid
    AND scope_key = '';
END;
$$;

CREATE OR REPLACE FUNCTION koldstore.internal_refresh_row_counts(
  p_table_oid oid,
  p_hot_rows bigint,
  p_mirror_rows bigint
)
RETURNS void
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, koldstore
AS $$
BEGIN
  PERFORM koldstore.internal_ensure_manifest_row(p_table_oid);
  UPDATE koldstore.manifest
  SET
    hot_row_count = GREATEST(0, p_hot_rows),
    mirror_row_count = GREATEST(0, p_mirror_rows),
    updated_at = now()
  WHERE table_oid = p_table_oid
    AND scope_key = '';
END;
$$;

-- Row-counter maintenance is the extension's own; callers run it as the extension owner.
REVOKE ALL ON FUNCTION koldstore.internal_ensure_manifest_row(oid) FROM PUBLIC;
REVOKE ALL ON FUNCTION koldstore.internal_bump_row_counts(oid, bigint, bigint) FROM PUBLIC;
REVOKE ALL ON FUNCTION koldstore.internal_apply_flush_row_counts(oid, bigint, bigint, bigint) FROM PUBLIC;
REVOKE ALL ON FUNCTION koldstore.internal_refresh_row_counts(oid, bigint, bigint) FROM PUBLIC;

REVOKE ALL ON
  koldstore.storage,
  koldstore.schemas,
  koldstore.manifest,
  koldstore.jobs,
  koldstore.table_cancel_requests,
  koldstore.partition_templates,
  koldstore.backups,
  koldstore.table_prefix_pins,
  koldstore.reinserted_keys,
  koldstore.pending_cold_masks,
  koldstore.cold_segments,
  koldstore.cold_segment_index,
  koldstore.cold_segment_order_index
FROM PUBLIC;
