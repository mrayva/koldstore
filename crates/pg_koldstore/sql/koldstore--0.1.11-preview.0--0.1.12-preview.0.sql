-- koldstore 0.1.11-preview.0 -> 0.1.12-preview.0
--
-- pgrx only generates full install snapshots (koldstore--<version>.sql); this
-- upgrade script is hand-written and installed alongside them by `cargo pgrx
-- install`. It was derived by diffing the pg_catalog contents of a real 0.1.11
-- install against a real 0.1.12 one (functions, tables, columns, constraints,
-- indexes, triggers, ACLs): the catalog tables are unchanged, four functions
-- were added, and manage_table() gained three optional trailing parameters.
--
-- Keep the CREATE FUNCTION statements below identical to what pgrx generates
-- for the same functions in the 0.1.12 snapshot.

-- Cold-row write helpers (upstream issue #122).
CREATE FUNCTION koldstore."hydrate_pk"(
	"table_name" regclass,
	"pk" jsonb
) RETURNS jsonb
STRICT SECURITY DEFINER
LANGUAGE c
AS 'MODULE_PATHNAME', 'hydrate_pk_pg_wrapper';

CREATE FUNCTION koldstore."update_row"(
	"table_name" regclass,
	"pk" jsonb,
	"patch" jsonb,
	"lookup_cold" bool DEFAULT true
) RETURNS jsonb
STRICT SECURITY DEFINER
LANGUAGE c
AS 'MODULE_PATHNAME', 'update_row_pg_wrapper';

CREATE FUNCTION koldstore."delete_row"(
	"table_name" regclass,
	"pk" jsonb,
	"lookup_cold" bool DEFAULT true
) RETURNS jsonb
STRICT SECURITY DEFINER
LANGUAGE c
AS 'MODULE_PATHNAME', 'delete_row_pg_wrapper';

CREATE FUNCTION koldstore."purge_where"(
	"table_name" regclass,
	"predicate" TEXT
) RETURNS jsonb
STRICT
LANGUAGE c
AS 'MODULE_PATHNAME', 'purge_where_pg_wrapper';

-- Backing function of the per-table BEFORE INSERT guard trigger.
CREATE FUNCTION koldstore."_cold_insert_guard_check"(
	"table_oid" oid,
	"row" jsonb,
	"table_name" TEXT
) RETURNS void
STRICT
LANGUAGE c
AS 'MODULE_PATHNAME', 'cold_insert_guard_check_pg_wrapper';

-- Backing function of the unique-constraint half of the per-table guard trigger.
CREATE FUNCTION koldstore."_cold_unique_guard_check"(
	"table_oid" oid,
	"new_row" jsonb,
	"old_row" jsonb,
	"specs" jsonb,
	"table_name" TEXT
) RETURNS void
LANGUAGE c
AS 'MODULE_PATHNAME', 'cold_unique_guard_check_pg_wrapper';

-- Backing function of the parent-side guard trigger for outbound foreign keys.
CREATE FUNCTION koldstore."_cold_fk_parent_guard_check"(
	"child_oid" oid,
	"parent_oid" oid,
	"fk_cols" jsonb,
	"ref_cols" jsonb,
	"old_row" jsonb,
	"new_row" jsonb,
	"constraint_name" TEXT
) RETURNS void
LANGUAGE c
AS 'MODULE_PATHNAME', 'cold_fk_parent_guard_check_pg_wrapper';

-- Child-side guard trigger for inbound foreign keys: hydrates a cold-only parent row.
CREATE FUNCTION koldstore."_cold_fk_child_hydrate"(
	"parent_oid" oid,
	"fk_cols" jsonb,
	"ref_cols" jsonb,
	"new_row" jsonb
) RETURNS void
STRICT
LANGUAGE c
AS 'MODULE_PATHNAME', 'cold_fk_child_hydrate_pg_wrapper';

-- Cold segments with status 'history' hold the superseded versions compaction retains for
-- changes_since (koldstore.cdc_retention_seconds); no query plan reads them.
ALTER TABLE koldstore.cold_segments DROP CONSTRAINT IF EXISTS cold_segments_status_check;
ALTER TABLE koldstore.cold_segments ADD CONSTRAINT cold_segments_status_check
  CHECK (status = ANY (ARRAY['pending'::text, 'active'::text, 'compacted'::text, 'deleted'::text, 'history'::text]));

-- Installs the BEFORE INSERT guard trigger on tables managed under 0.1.11.
CREATE FUNCTION koldstore."internal_attach_insert_guards"() RETURNS bigint
STRICT
LANGUAGE c
AS 'MODULE_PATHNAME', 'internal_attach_insert_guards_wrapper';

-- manage_table() gained the parquet_* tuning parameters, and later (same
-- 0.1.12 cycle) allow_fk_hot_only. The argument list changed, so it cannot be
-- replaced in place.
DROP FUNCTION koldstore."manage_table"(regclass, text, bigint, bigint, bigint, text, text, text, text, bigint, boolean, text, text[], text[]);
CREATE FUNCTION koldstore."manage_table"(
	"table_name" regclass,
	"storage" TEXT,
	"hot_row_limit" bigint,
	"min_flush_rows" bigint DEFAULT 1000,
	"max_rows_per_file" bigint DEFAULT 1000,
	"table_type" TEXT DEFAULT 'shared',
	"scope_column" TEXT DEFAULT NULL,
	"migration_order_by" TEXT DEFAULT NULL,
	"compression" TEXT DEFAULT NULL,
	"target_file_size_mb" bigint DEFAULT NULL,
	"auto_flush" bool DEFAULT true,
	"segment_order_column" TEXT DEFAULT NULL,
	"pruning_columns" TEXT[] DEFAULT NULL,
	"bloom_filter_columns" TEXT[] DEFAULT NULL,
	"parquet_row_group_size" bigint DEFAULT NULL,
	"parquet_data_page_row_count_limit" bigint DEFAULT NULL,
	"parquet_bloom_filter_fpp" double precision DEFAULT NULL,
	"allow_fk_hot_only" bool DEFAULT false
) RETURNS uuid
SECURITY DEFINER
LANGUAGE c
AS 'MODULE_PATHNAME', 'manage_table_pg_wrapper';

SELECT koldstore."internal_attach_insert_guards"();

-- Objects created while an extension script runs become members of the
-- extension, but the per-table guard trigger functions belong to their managed
-- table (manage_table creates them outside any script, so unmanage_table can
-- drop them). Detach the ones just created so they behave the same way.
DO $koldstore_detach$
DECLARE
  guard regprocedure;
BEGIN
  FOR guard IN
    SELECT p.oid::regprocedure
    FROM pg_catalog.pg_proc p
    JOIN pg_catalog.pg_depend d ON d.classid = 'pg_catalog.pg_proc'::regclass AND d.objid = p.oid
      AND d.deptype = 'e'
    JOIN pg_catalog.pg_extension e ON e.oid = d.refobjid AND e.extname = 'koldstore'
    WHERE p.pronamespace = 'koldstore'::regnamespace
      AND p.proname LIKE '%\_\_cold\_ins\_guard'
  LOOP
    EXECUTE format('ALTER EXTENSION koldstore DROP FUNCTION %s', guard);
  END LOOP;
END
$koldstore_detach$;

-- Releases before this one left a table's guard functions (insert guard and
-- mirror primary-key guard) behind when the table or its schema was dropped
-- (only unmanage_table removed them). Sweep the ones no trigger uses.
DO $koldstore_sweep$
DECLARE
  orphan regprocedure;
BEGIN
  FOR orphan IN
    SELECT p.oid::regprocedure
    FROM pg_catalog.pg_proc p
    WHERE p.pronamespace = 'koldstore'::regnamespace
      AND (p.proname LIKE '%\_\_cold\_ins\_guard' OR p.proname LIKE '%\_\_cl\_pk\_guard')
      AND p.prorettype = 'pg_catalog.trigger'::regtype
      AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_trigger t WHERE t.tgfoid = p.oid)
  LOOP
    EXECUTE format('DROP FUNCTION %s', orphan);
  END LOOP;
END
$koldstore_sweep$;

-- Spock reconciliation (see koldstore-spock-reconcile.sql).
-- Spock reconciliation for tiered (hot/cold) tables (docs/multi-master.md).
--
-- Spock applies a replicated UPDATE/DELETE straight to the heap. When the target row
-- was already flushed to cold storage on this node the heap has no such row, so
--   * DELETE  -> spock.resolutions gets a `delete_missing` row (change skipped);
--   * UPDATE  -> the whole remote transaction is discarded (spock.exception_behaviour =
--     transdiscard) and every operation of it is logged in spock.exception_log.
-- The nodes then disagree. koldstore.reconcile_spock_conflicts() replays those changes
-- through the cold-row-aware update_row()/delete_row(), once, under its own replication
-- origin so the replay is not forwarded back to nodes that already applied the change.
-- Requires koldstore.capture_replicated_changes = on (otherwise the mirror would not see
-- the replay).

CREATE TABLE IF NOT EXISTS koldstore.spock_reconciled (
  item_key text PRIMARY KEY,           -- txn:<origin>:<xid> or res:<node>:<id>
  status text NOT NULL CHECK (status IN ('replayed', 'skipped', 'failed')),
  detail text,
  reconciled_at timestamptz NOT NULL DEFAULT now()
);

-- Keeps only the primary-key columns of a row object.
CREATE OR REPLACE FUNCTION koldstore.spock_pk_object(rel regclass, obj jsonb) RETURNS jsonb
LANGUAGE sql STABLE SET search_path = pg_catalog AS $$
  SELECT coalesce(jsonb_object_agg(a.attname, obj -> a.attname::text), '{}'::jsonb)
  FROM pg_index i
  JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = ANY (i.indkey)
  WHERE i.indrelid = rel AND i.indisprimary
$$;

-- Spock logs tuples as [{"attname": ..., "value": ..., "atttype": ...}, ...].
CREATE OR REPLACE FUNCTION koldstore.spock_tuple_object(tup jsonb) RETURNS jsonb
LANGUAGE sql IMMUTABLE SET search_path = pg_catalog AS $$
  SELECT CASE WHEN tup IS NULL THEN NULL ELSE
    (SELECT coalesce(jsonb_object_agg(e ->> 'attname', e -> 'value'), '{}'::jsonb)
     FROM jsonb_array_elements(tup) e) END
$$;

-- Applies one replicated operation to `rel`; returns 'applied' or 'skipped'.
CREATE OR REPLACE FUNCTION koldstore.spock_replay_operation(rel regclass, op text, new_obj jsonb, old_obj jsonb)
RETURNS text LANGUAGE plpgsql SET search_path = pg_catalog, koldstore AS $$
DECLARE
  managed boolean := EXISTS (SELECT 1 FROM koldstore.schemas s WHERE s.table_oid = rel::oid AND s.active);
  key_obj jsonb := koldstore.spock_pk_object(rel, coalesce(old_obj, new_obj));
  patch jsonb;
  n bigint;
  outcome jsonb;
BEGIN
  IF op = 'INSERT' THEN
    EXECUTE format('INSERT INTO %s SELECT * FROM jsonb_populate_record(NULL::%s, $1) ON CONFLICT DO NOTHING', rel, rel)
      USING new_obj;
    GET DIAGNOSTICS n = ROW_COUNT;
    RETURN CASE WHEN n > 0 THEN 'applied' ELSE 'skipped' END;
  ELSIF op = 'UPDATE' THEN
    patch := new_obj - ARRAY(SELECT jsonb_object_keys(koldstore.spock_pk_object(rel, new_obj)));
    IF patch = '{}'::jsonb THEN RETURN 'skipped'; END IF;
    IF managed THEN
      outcome := koldstore.update_row(rel, key_obj, patch);
      RETURN CASE WHEN (outcome ->> 'updated')::boolean THEN 'applied' ELSE 'skipped' END;
    END IF;
    EXECUTE format('UPDATE %s t SET %s FROM jsonb_populate_record(NULL::%s, $1) r WHERE %s', rel,
      (SELECT string_agg(format('%I = r.%I', k, k), ', ') FROM jsonb_object_keys(patch) k), rel,
      (SELECT string_agg(format('t.%I = r.%I', k, k), ' AND ') FROM jsonb_object_keys(key_obj) k))
      USING new_obj;
    GET DIAGNOSTICS n = ROW_COUNT;
    RETURN CASE WHEN n > 0 THEN 'applied' ELSE 'skipped' END;
  ELSIF op = 'DELETE' THEN
    IF managed THEN
      outcome := koldstore.delete_row(rel, key_obj);
      RETURN CASE WHEN (outcome ->> 'deleted')::boolean THEN 'applied' ELSE 'skipped' END;
    END IF;
    EXECUTE format('DELETE FROM %s t USING jsonb_populate_record(NULL::%s, $1) r WHERE %s', rel, rel,
      (SELECT string_agg(format('t.%I = r.%I', k, k), ' AND ') FROM jsonb_object_keys(key_obj) k))
      USING key_obj;
    GET DIAGNOSTICS n = ROW_COUNT;
    RETURN CASE WHEN n > 0 THEN 'applied' ELSE 'skipped' END;
  END IF;
  RETURN 'skipped';
END
$$;

-- Replays Spock changes that could not be applied because the row was cold on this node.
-- Returns {"transactions": n, "deletes": n, "failed": n, ...}. Safe to run repeatedly;
-- every item is handled once (see koldstore.spock_reconciled; delete a row there to retry).
CREATE OR REPLACE FUNCTION koldstore.reconcile_spock_conflicts(max_items integer DEFAULT 200)
RETURNS jsonb LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, koldstore
  SET session_replication_role = replica AS $$
DECLARE
  t record;
  o record;
  r record;
  rel regclass;
  origin_name constant text := 'koldstore_reconcile';
  txns int := 0; deletes int := 0; failed int := 0; skipped int := 0; applied int := 0;
  outcome text;
BEGIN
  IF to_regclass('spock.exception_log') IS NULL OR to_regclass('spock.resolutions') IS NULL THEN
    RAISE EXCEPTION 'koldstore.reconcile_spock_conflicts: Spock is not installed in this database';
  END IF;
  IF current_setting('koldstore.capture_replicated_changes', true) IS DISTINCT FROM 'on' THEN
    RAISE EXCEPTION 'koldstore.reconcile_spock_conflicts needs koldstore.capture_replicated_changes = on (restart), otherwise the mirror would not see the replayed changes';
  END IF;
  IF NOT pg_try_advisory_lock(hashtext('koldstore.reconcile_spock_conflicts')) THEN
    RETURN jsonb_build_object('busy', true);
  END IF;
  BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_replication_origin WHERE roname = origin_name) THEN
      PERFORM pg_replication_origin_create(origin_name);
    END IF;
    PERFORM pg_replication_origin_session_setup(origin_name);

    -- 1. discarded transactions: replay every logged operation of each, in order
    FOR t IN
      SELECT e.remote_origin, e.remote_xid, min(e.remote_commit_ts) AS ts
      FROM spock.exception_log e
      WHERE e.error_message LIKE 'logical replication did not find row to be %'
        AND EXISTS (SELECT 1 FROM koldstore.schemas s
                    WHERE s.table_oid = to_regclass(format('%I.%I', e.table_schema, e.table_name))::oid AND s.active)
        AND NOT EXISTS (SELECT 1 FROM koldstore.spock_reconciled x
                        WHERE x.item_key = 'txn:' || e.remote_origin || ':' || e.remote_xid)
      GROUP BY e.remote_origin, e.remote_xid
      ORDER BY min(e.remote_commit_ts)
      LIMIT max_items
    LOOP
      BEGIN
        FOR o IN
          SELECT DISTINCT ON (command_counter) *
          FROM spock.exception_log
          WHERE remote_origin = t.remote_origin AND remote_xid = t.remote_xid
            AND operation IN ('INSERT', 'UPDATE', 'DELETE')
          ORDER BY command_counter, retry_errored_at DESC
        LOOP
          rel := to_regclass(format('%I.%I', o.table_schema, o.table_name));
          IF rel IS NULL THEN
            RAISE EXCEPTION 'table %.% does not exist on this node', o.table_schema, o.table_name;
          END IF;
          outcome := koldstore.spock_replay_operation(rel, o.operation,
            koldstore.spock_tuple_object(o.remote_new_tup), koldstore.spock_tuple_object(o.remote_old_tup));
          IF outcome = 'applied' THEN applied := applied + 1; ELSE skipped := skipped + 1; END IF;
        END LOOP;
        INSERT INTO koldstore.spock_reconciled (item_key, status)
          VALUES ('txn:' || t.remote_origin || ':' || t.remote_xid, 'replayed');
        txns := txns + 1;
      EXCEPTION WHEN OTHERS THEN
        INSERT INTO koldstore.spock_reconciled (item_key, status, detail)
          VALUES ('txn:' || t.remote_origin || ':' || t.remote_xid, 'failed', SQLERRM)
          ON CONFLICT (item_key) DO NOTHING;
        failed := failed + 1;
      END;
    END LOOP;

    -- 2. skipped deletes of rows that are cold here
    FOR r IN
      SELECT c.id, c.node_name, c.relname, c.remote_tuple
      FROM spock.resolutions c
      WHERE c.conflict_type = 'delete_missing'
        AND EXISTS (SELECT 1 FROM koldstore.schemas s WHERE s.table_oid = to_regclass(c.relname)::oid AND s.active)
        AND NOT EXISTS (SELECT 1 FROM koldstore.spock_reconciled x WHERE x.item_key = 'res:' || c.node_name || ':' || c.id)
      ORDER BY c.log_time
      LIMIT max_items
    LOOP
      BEGIN
        outcome := koldstore.spock_replay_operation(to_regclass(r.relname), 'DELETE', NULL, r.remote_tuple::jsonb);
        INSERT INTO koldstore.spock_reconciled (item_key, status)
          VALUES ('res:' || r.node_name || ':' || r.id, CASE WHEN outcome = 'applied' THEN 'replayed' ELSE 'skipped' END);
        deletes := deletes + 1;
      EXCEPTION WHEN OTHERS THEN
        INSERT INTO koldstore.spock_reconciled (item_key, status, detail)
          VALUES ('res:' || r.node_name || ':' || r.id, 'failed', SQLERRM)
          ON CONFLICT (item_key) DO NOTHING;
        failed := failed + 1;
      END;
    END LOOP;

    PERFORM pg_replication_origin_session_reset();
  EXCEPTION WHEN OTHERS THEN
    PERFORM pg_replication_origin_session_reset();
    PERFORM pg_advisory_unlock(hashtext('koldstore.reconcile_spock_conflicts'));
    RAISE;
  END;
  PERFORM pg_advisory_unlock(hashtext('koldstore.reconcile_spock_conflicts'));
  RETURN jsonb_build_object('transactions', txns, 'deletes', deletes, 'operations_applied', applied,
                            'operations_skipped', skipped, 'failed', failed);
END
$$;

REVOKE ALL ON FUNCTION koldstore.reconcile_spock_conflicts(integer) FROM PUBLIC;

-- Backup support: catalog manifest of cold-tier references, and validation of them against storage.
CREATE FUNCTION koldstore."backup_manifest"(
	"table_name" regclass DEFAULT NULL
) RETURNS jsonb
SECURITY DEFINER
LANGUAGE c
AS 'MODULE_PATHNAME', 'backup_manifest_pg_wrapper';

CREATE FUNCTION koldstore."validate_cold_storage"(
	"table_name" regclass DEFAULT NULL,
	"deep" bool DEFAULT false
) RETURNS jsonb
SECURITY DEFINER
LANGUAGE c
AS 'MODULE_PATHNAME', 'validate_cold_storage_pg_wrapper';

-- Cold-object retention (docs/backup-and-operations.md).
--
-- With koldstore.cold_object_retention_seconds > 0, DROP TABLE and unmanage_table(drop_cold)
-- do not delete the table's cold objects at commit. They record each object key here, in the
-- dropping transaction (so an abort discards the rows, exactly like the catalog changes), and
-- leave the objects in place. koldstore.purge_deferred_cold_objects() deletes them once the
-- window has passed, which keeps a backup taken before the DROP restorable for that long.

CREATE TABLE IF NOT EXISTS koldstore.deferred_cold_deletes (
  id bigserial PRIMARY KEY,
  storage_id text NOT NULL,            -- koldstore.storage.id the object lives in
  table_oid oid NOT NULL,              -- the dropped / unmanaged table
  object_key text NOT NULL,
  staged_at timestamptz NOT NULL DEFAULT now(),
  UNIQUE (storage_id, object_key)
);
CREATE INDEX IF NOT EXISTS deferred_cold_deletes_staged_idx
  ON koldstore.deferred_cold_deletes (staged_at, id);
REVOKE ALL ON koldstore.deferred_cold_deletes FROM PUBLIC;

CREATE FUNCTION koldstore."purge_deferred_cold_objects"(
	"batch_limit" INT DEFAULT 1000,
	"older_than_seconds" INT DEFAULT NULL,
	"dry_run" bool DEFAULT false
) RETURNS jsonb
SECURITY DEFINER
LANGUAGE c
AS 'MODULE_PATHNAME', 'purge_deferred_cold_objects_pg_wrapper';

-- Point-lookup segment pruning: per-segment membership bitmap of the primary-key values.
ALTER TABLE koldstore.cold_segment_index ADD COLUMN IF NOT EXISTS value_summary bytea;

-- Managed partitioned tables: the options applied to partitions created or attached later.
CREATE TABLE IF NOT EXISTS koldstore.partition_templates (
  parent_oid oid PRIMARY KEY,
  template_id uuid NOT NULL DEFAULT gen_random_uuid(),
  options jsonb NOT NULL,
  auto_manage boolean NOT NULL DEFAULT true,
  created_at timestamptz NOT NULL DEFAULT now()
);
REVOKE ALL ON koldstore.partition_templates FROM PUBLIC;

CREATE FUNCTION koldstore."set_partition_auto_manage"(
	"table_name" regclass,
	"enabled" bool
) RETURNS bool
STRICT SECURITY DEFINER
LANGUAGE c
AS 'MODULE_PATHNAME', 'set_partition_auto_manage_pg_wrapper';

-- Segment compaction: rewrite overlapping / small cold segments, reap retired objects later.
CREATE FUNCTION koldstore."compact_table"(
	"table_name" regclass,
	"max_rows" bigint DEFAULT 500000,
	"grace_seconds" INT DEFAULT 600
) RETURNS jsonb
STRICT SECURITY DEFINER
LANGUAGE c
AS 'MODULE_PATHNAME', 'compact_table_pg_wrapper';

-- Rewrite cold segments written without the current footer statistics (2026-12-26).
CREATE FUNCTION koldstore."rewrite_cold_segments"(
	"table_name" regclass,
	"max_rows" bigint DEFAULT 500000,
	"grace_seconds" INT DEFAULT 600
) RETURNS jsonb
STRICT SECURITY DEFINER
LANGUAGE c
AS 'MODULE_PATHNAME', 'rewrite_cold_segments_pg_wrapper';

-- TABLESAMPLE over hot + cold data: the merge scan's sampling clause.
CREATE FUNCTION koldstore."tablesample_keep"(
	"key_hash" bigint,
	"percent" real
) RETURNS bool
IMMUTABLE PARALLEL SAFE
LANGUAGE c
AS 'MODULE_PATHNAME', 'tablesample_keep_wrapper';

CREATE FUNCTION koldstore."tablesample_seed"(
	"salt" bigint
) RETURNS bigint
STABLE STRICT PARALLEL SAFE
LANGUAGE c
AS 'MODULE_PATHNAME', 'tablesample_seed_wrapper';

CREATE FUNCTION koldstore."tablesample_keep_system"(
	"key_hash" bigint,
	"percent" real,
	"salt" bigint
) RETURNS bool
STABLE PARALLEL SAFE
LANGUAGE c
AS 'MODULE_PATHNAME', 'tablesample_keep_system_wrapper';

CREATE FUNCTION koldstore."tablesample_keep_rows"(
	"key_hash" bigint,
	"percent" real,
	"salt" bigint,
	"rows" bigint
) RETURNS bool
STABLE PARALLEL SAFE
LANGUAGE c
AS 'MODULE_PATHNAME', 'tablesample_keep_rows_wrapper';

CREATE FUNCTION koldstore."tablesample_rows_limit"(
	"rows" bigint
) RETURNS bigint
IMMUTABLE PARALLEL SAFE
LANGUAGE c
AS 'MODULE_PATHNAME', 'tablesample_rows_limit_wrapper';

CREATE FUNCTION koldstore."reap_compacted_segments"(
	"table_name" regclass,
	"grace_seconds" INT DEFAULT 600
) RETURNS bigint
STRICT SECURITY DEFINER
LANGUAGE c
AS 'MODULE_PATHNAME', 'reap_compacted_segments_pg_wrapper';

-- Backup registry: cold objects replaced by compaction (or dropped with a table) after a registered
-- backup was taken are kept until the backup is unregistered.
CREATE TABLE IF NOT EXISTS koldstore.backups (
  name text PRIMARY KEY,
  taken_at timestamptz NOT NULL DEFAULT now(),
  registered_at timestamptz NOT NULL DEFAULT now()
);
REVOKE ALL ON koldstore.backups FROM PUBLIC;

-- Object prefix pinned per table so renames / schema moves never relocate published cold objects.
CREATE TABLE IF NOT EXISTS koldstore.table_prefix_pins (
  table_oid oid PRIMARY KEY,
  prefix text NOT NULL
);
REVOKE ALL ON koldstore.table_prefix_pins FROM PUBLIC;

-- Keys a leader re-inserted after deleting them, until it flushes the new row (published as markers).
CREATE TABLE IF NOT EXISTS koldstore.reinserted_keys (
  table_oid oid NOT NULL,
  key jsonb NOT NULL,
  PRIMARY KEY (table_oid, key)
);
REVOKE ALL ON koldstore.reinserted_keys FROM PUBLIC;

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
REVOKE ALL ON koldstore.pending_cold_masks FROM PUBLIC;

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

CREATE FUNCTION koldstore."prepare_dump"(
	"tables" TEXT[] DEFAULT NULL
) RETURNS jsonb
SECURITY DEFINER
LANGUAGE c
AS 'MODULE_PATHNAME', 'prepare_dump_pg_wrapper';

CREATE FUNCTION koldstore."restore_from_dump"(
	"tables" TEXT[] DEFAULT NULL
) RETURNS jsonb
SECURITY DEFINER
LANGUAGE c
AS 'MODULE_PATHNAME', 'restore_from_dump_pg_wrapper';

CREATE FUNCTION koldstore."register_backup"(
	"name" TEXT,
	"taken_at" timestamptz DEFAULT now()
) RETURNS timestamptz
STRICT SECURITY DEFINER
LANGUAGE c
AS 'MODULE_PATHNAME', 'register_backup_pg_wrapper';

CREATE FUNCTION koldstore."unregister_backup"(
	"name" TEXT
) RETURNS bool
STRICT SECURITY DEFINER
LANGUAGE c
AS 'MODULE_PATHNAME', 'unregister_backup_pg_wrapper';

-- Exact segment disjointness for composite primary keys: the lexicographic min/max of the key tuple.
ALTER TABLE koldstore.cold_segment_index ADD COLUMN IF NOT EXISTS key_min bytea;
ALTER TABLE koldstore.cold_segment_index ADD COLUMN IF NOT EXISTS key_max bytea;

-- Compaction collapses a key's cold history; the highest seq it dropped, so changes_since can refuse cursors
-- that would silently miss the dropped versions.
ALTER TABLE koldstore.manifest ADD COLUMN IF NOT EXISTS history_floor_seq bigint NOT NULL DEFAULT 0;

-- Scoped cold storage (ADR-010, slice 1): the scope a segment's rows belong to; NULL = table-wide.
ALTER TABLE koldstore.cold_segments ADD COLUMN IF NOT EXISTS scope_id text;

-- Delete markers follow their row's scope (ADR-010): the mirror of a user-scoped table records each row's
-- scope. Existing scoped mirrors get the column; their publication column list picks up the scope column
-- the next time the table is (re)managed.
DO $$
DECLARE r record;
BEGIN
  FOR r IN SELECT s.mirror_relation::regclass AS mirror FROM koldstore.schemas s
           WHERE s.active AND s.mirror_relation IS NOT NULL AND (s.options->>'scope_column_id') IS NOT NULL
  LOOP
    EXECUTE format('ALTER TABLE %s ADD COLUMN IF NOT EXISTS scope_id text', r.mirror);
  END LOOP;
END
$$;

-- Cold-tier metadata for logical dumps: export on the source, import on the restored table.
CREATE FUNCTION koldstore."export_table_metadata"(
	"table_name" regclass
) RETURNS jsonb
STRICT SECURITY DEFINER
LANGUAGE c
AS 'MODULE_PATHNAME', 'export_table_metadata_pg_wrapper';

CREATE FUNCTION koldstore."import_table_metadata"(
	"table_name" regclass,
	"metadata" jsonb
) RETURNS bigint
STRICT SECURITY DEFINER
LANGUAGE c
AS 'MODULE_PATHNAME', 'import_table_metadata_pg_wrapper';

-- Brings a table that adopted a leader's cold tier up to date with a newer export.
CREATE FUNCTION koldstore."sync_table_metadata"(
	"table_name" regclass,
	"metadata" jsonb
) RETURNS jsonb
STRICT SECURITY DEFINER
LANGUAGE c
AS 'MODULE_PATHNAME', 'sync_table_metadata_pg_wrapper';

-- Leader side: publish the cold-tier catalog next to the table prefix; follower side: pull it.
CREATE FUNCTION koldstore."publish_leader_catalog"(
	"table_name" regclass
) RETURNS jsonb
STRICT SECURITY DEFINER
LANGUAGE c
AS 'MODULE_PATHNAME', 'publish_leader_catalog_pg_wrapper';

CREATE FUNCTION koldstore."sync_from_leader"(
	"table_name" regclass
) RETURNS jsonb
STRICT SECURITY DEFINER
LANGUAGE c
AS 'MODULE_PATHNAME', 'sync_from_leader_pg_wrapper';

-- Deletes a follower's hot rows that exactly match the leader's cold segments.
CREATE FUNCTION koldstore."prune_follower_hot"(
	"table_name" regclass
) RETURNS jsonb
STRICT SECURITY DEFINER
LANGUAGE c
AS 'MODULE_PATHNAME', 'prune_follower_hot_pg_wrapper';

-- Marks a table as a follower of a leader's cold tier (no own flush, compaction or reaping).
CREATE FUNCTION koldstore."set_table_follower"(
	"table_name" regclass,
	"enabled" bool
) RETURNS bool
STRICT SECURITY DEFINER
LANGUAGE c
AS 'MODULE_PATHNAME', 'set_table_follower_pg_wrapper';

-- Marks a table as the tiering leader whose catalog the catalog sync worker publishes.
CREATE FUNCTION koldstore."set_table_leader"(
	"table_name" regclass,
	"enabled" bool
) RETURNS bool
STRICT SECURITY DEFINER
LANGUAGE c
AS 'MODULE_PATHNAME', 'set_table_leader_pg_wrapper';

-- Applies a change KoldStore cannot apply in place (primary key, narrowing type) to a table with
-- cold data: rehydrate, run the caller's DDL, manage again.
CREATE FUNCTION koldstore."rebuild_table"(
	"table_name" regclass,
	"ddl" TEXT
) RETURNS uuid
STRICT SECURITY DEFINER
LANGUAGE c
AS 'MODULE_PATHNAME', 'rebuild_table_pg_wrapper';

CREATE FUNCTION koldstore."alter_table"(
	"table_name" regclass,
	"hot_row_limit" bigint DEFAULT NULL,
	"min_flush_rows" bigint DEFAULT NULL,
	"max_rows_per_file" bigint DEFAULT NULL,
	"auto_flush" bool DEFAULT NULL
) RETURNS jsonb
SECURITY DEFINER
LANGUAGE c
AS 'MODULE_PATHNAME', 'alter_table_pg_wrapper';

CREATE FUNCTION koldstore."metrics"() RETURNS text
STRICT SECURITY DEFINER
LANGUAGE c
AS 'MODULE_PATHNAME', 'metrics_pg_wrapper';

CREATE FUNCTION koldstore."export_table"(
	"table_name" regclass,
	"storage" TEXT,
	"prefix" TEXT DEFAULT NULL,
	"max_rows_per_file" bigint DEFAULT NULL
) RETURNS jsonb
SECURITY DEFINER
LANGUAGE c
AS 'MODULE_PATHNAME', 'export_table_pg_wrapper';

CREATE FUNCTION koldstore."import_table"(
	"table_name" regclass,
	"storage" TEXT,
	"prefix" TEXT,
	"on_conflict" TEXT DEFAULT 'error'
) RETURNS jsonb
STRICT SECURITY DEFINER
LANGUAGE c
AS 'MODULE_PATHNAME', 'import_table_pg_wrapper';

-- SQL-object maintenance functions the fresh-install snapshot carries.
CREATE FUNCTION koldstore."rebuild_segment_summaries"(
	"table_name" regclass DEFAULT NULL,
	"dry_run" bool DEFAULT false,
	"max_segments" INT DEFAULT 100
) RETURNS jsonb
SECURITY DEFINER
LANGUAGE c
AS 'MODULE_PATHNAME', 'rebuild_segment_summaries_pg_wrapper';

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

-- Planner statistics covering cold rows (stored in koldstore_stats, created on first use).
CREATE FUNCTION koldstore."analyze_table"(
	"table_name" regclass,
	"sample_rows" INT DEFAULT NULL
) RETURNS jsonb
SECURITY DEFINER
LANGUAGE c
AS 'MODULE_PATHNAME', 'analyze_table_pg_wrapper';

CREATE FUNCTION koldstore."clear_table_statistics"(
	"table_name" regclass
) RETURNS bool
STRICT
SECURITY DEFINER
LANGUAGE c
AS 'MODULE_PATHNAME', 'clear_table_statistics_pg_wrapper';

CREATE FUNCTION koldstore."sync_sql_objects"(
	"dry_run" bool DEFAULT true,
	"drop_unexpected" bool DEFAULT false
) RETURNS jsonb
STRICT
LANGUAGE c
AS 'MODULE_PATHNAME', 'sync_sql_objects_pg_wrapper';

CREATE FUNCTION koldstore."validate_sql_objects"() RETURNS jsonb
STRICT
LANGUAGE c
AS 'MODULE_PATHNAME', 'validate_sql_objects_pg_wrapper';

CREATE FUNCTION koldstore."acquire_leader_lease"(
	"table_name" regclass,
	"ttl_seconds" int DEFAULT 30
) RETURNS jsonb
STRICT SECURITY DEFINER
LANGUAGE c
AS 'MODULE_PATHNAME', 'acquire_leader_lease_pg_wrapper';

CREATE FUNCTION koldstore."wait_for_publication"(
	"table_name" regclass,
	"publication" bigint,
	"timeout_ms" int DEFAULT 10000
) RETURNS jsonb
STRICT SECURITY DEFINER
LANGUAGE c
AS 'MODULE_PATHNAME', 'wait_for_publication_pg_wrapper';

CREATE FUNCTION koldstore."wait_for_replication"(
	"table_name" regclass,
	"lsn" TEXT,
	"timeout_ms" int DEFAULT 10000,
	"spock_node_id" TEXT DEFAULT NULL
) RETURNS jsonb
SECURITY DEFINER
LANGUAGE c
AS 'MODULE_PATHNAME', 'wait_for_replication_pg_wrapper';

CREATE FUNCTION koldstore."publish_for_followers"(
	"table_name" regclass
) RETURNS jsonb
STRICT SECURITY DEFINER
LANGUAGE c
AS 'MODULE_PATHNAME', 'publish_for_followers_pg_wrapper';

CREATE FUNCTION koldstore."leader_lease_status"(
	"table_name" regclass
) RETURNS jsonb
STRICT SECURITY DEFINER
LANGUAGE c
AS 'MODULE_PATHNAME', 'leader_lease_status_pg_wrapper';

CREATE FUNCTION koldstore."release_leader_lease"(
	"table_name" regclass
) RETURNS bool
STRICT SECURITY DEFINER
LANGUAGE c
AS 'MODULE_PATHNAME', 'release_leader_lease_pg_wrapper';

CREATE FUNCTION koldstore."renew_leader_lease"(
	"table_name" regclass
) RETURNS jsonb
STRICT SECURITY DEFINER
LANGUAGE c
AS 'MODULE_PATHNAME', 'renew_leader_lease_pg_wrapper';

-- Manifest generation at which a compaction stopped listing the segment; the reaper deletes it
-- once every live follower has acknowledged that generation, however far the leader has moved on.
ALTER TABLE koldstore.cold_segments ADD COLUMN IF NOT EXISTS retired_generation bigint;

-- Row-counter maintenance is the extension's own; callers run it as the extension owner.
REVOKE ALL ON FUNCTION koldstore.internal_ensure_manifest_row(oid) FROM PUBLIC;
REVOKE ALL ON FUNCTION koldstore.internal_bump_row_counts(oid, bigint, bigint) FROM PUBLIC;
REVOKE ALL ON FUNCTION koldstore.internal_apply_flush_row_counts(oid, bigint, bigint, bigint) FROM PUBLIC;
REVOKE ALL ON FUNCTION koldstore.internal_refresh_row_counts(oid, bigint, bigint) FROM PUBLIC;
