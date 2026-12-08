-- A role with no rights on a managed table must not read its rows or status,
-- pause mirroring, or change its row counters.
\set VERBOSITY terse
\set ON_ERROR_STOP off
SET client_min_messages = warning;
DROP ROLE IF EXISTS sqlreg_stranger;
CREATE ROLE sqlreg_stranger;
GRANT USAGE ON SCHEMA sqlreg TO sqlreg_stranger;
CREATE TABLE sqlreg.priv (id bigint PRIMARY KEY, secret text);
INSERT INTO sqlreg.priv SELECT i, 'secret' || i FROM generate_series(1, 20) i;
SELECT koldstore.manage_table(table_name => 'sqlreg.priv'::regclass, storage => 'sqlreg_fs',
  hot_row_limit => 5, min_flush_rows => 1, migration_order_by => 'id') IS NOT NULL AS managed;
SELECT sqlreg.flush_table('sqlreg.priv'::regclass) IS NOT NULL AS flushed;

SET ROLE sqlreg_stranger;
SELECT count(*) FROM koldstore.changes_since('sqlreg.priv'::regclass);
SELECT koldstore.table_status('sqlreg.priv'::regclass);
SELECT koldstore.verify_table_integrity('sqlreg.priv'::regclass);
SELECT koldstore.internal_set_async_mirror_ensure_paused(true);
SELECT koldstore.internal_ensure_async_mirror_worker();
SELECT koldstore.internal_run_flush_scheduler_tick();
SELECT koldstore.internal_record_row_count_delta('sqlreg.priv'::regclass::oid, 1000, 1000);
SELECT koldstore.internal_bump_row_counts('sqlreg.priv'::regclass::oid, 1000, 1000);
SELECT koldstore.internal_apply_flush_row_counts('sqlreg.priv'::regclass::oid, 0, 0, 1000);
SELECT koldstore.internal_refresh_row_counts('sqlreg.priv'::regclass::oid, 1000, 1000);
SELECT koldstore.internal_ensure_manifest_row('sqlreg.priv'::regclass::oid);
RESET ROLE;

-- The owner keeps access.
ALTER TABLE sqlreg.priv OWNER TO sqlreg_stranger;
SET ROLE sqlreg_stranger;
SELECT count(*) AS changes FROM koldstore.changes_since('sqlreg.priv'::regclass);
SELECT (koldstore.table_status('sqlreg.priv'::regclass)) IS NOT NULL AS status;
SELECT (koldstore.verify_table_integrity('sqlreg.priv'::regclass)->>'ok')::boolean AS integrity;
SELECT koldstore.delete_row('sqlreg.priv'::regclass, '{"id": 1}') IS NOT NULL AS deleted;
RESET ROLE;

-- The counter update that purge_where queues still lands at COMMIT.
BEGIN;
SELECT koldstore.purge_where('sqlreg.priv'::regclass, 'id <= 3') IS NOT NULL AS purged;
COMMIT;
SELECT koldstore.wait_for_async_mirror() IS NOT NULL AS mirrored;
SELECT count(*) AS remaining FROM sqlreg.priv;
