-- TRUNCATE removes every row without delete events, so koldstore.changes_since refuses every cursor
-- from before it -- a fully caught-up one included -- with the "predates compaction or TRUNCATE"
-- error, and a consumer resyncs with since_seq => 0. Holds for rows still in the change-log mirror
-- (never flushed) and for flushed cold rows, before and after the applier reaches the TRUNCATE.

\set VERBOSITY terse
\set ON_ERROR_STOP off

CREATE FUNCTION sqlreg.cdc_refused(rel regclass, cursor_seq bigint) RETURNS text
LANGUAGE plpgsql AS $$
BEGIN
  PERFORM count(*) FROM koldstore.changes_since(rel, cursor_seq, 10000);
  RETURN 'accepted';
EXCEPTION WHEN OTHERS THEN
  RETURN CASE WHEN SQLERRM LIKE '%predates compaction or TRUNCATE%' THEN 'refused' ELSE SQLERRM END;
END
$$;

-- Rows only in the mirror (never flushed).
CREATE TABLE sqlreg.cst (id bigint PRIMARY KEY, v int);
INSERT INTO sqlreg.cst SELECT g, g FROM generate_series(1, 20) g;
SELECT koldstore.manage_table(
  table_name => 'sqlreg.cst'::regclass, storage => 'sqlreg_fs', hot_row_limit => 5,
  min_flush_rows => 1, max_rows_per_file => 1000, migration_order_by => 'id', auto_flush => false
) IS NOT NULL AS managed;
INSERT INTO sqlreg.cst SELECT g, g FROM generate_series(21, 25) g;
SELECT koldstore.wait_for_async_mirror() IS NOT NULL AS fenced;
SELECT max(seq) AS cursor FROM koldstore.changes_since('sqlreg.cst'::regclass, 0, 10000) \gset
SELECT sqlreg.cdc_refused('sqlreg.cst'::regclass, :cursor) AS before_truncate;
TRUNCATE sqlreg.cst;
SELECT sqlreg.cdc_refused('sqlreg.cst'::regclass, :cursor) AS caught_up_cursor,
       sqlreg.cdc_refused('sqlreg.cst'::regclass, :cursor - 1) AS older_cursor,
       sqlreg.cdc_refused('sqlreg.cst'::regclass, 0) AS resync;
SELECT koldstore.wait_for_async_mirror() IS NOT NULL AS fenced;
SELECT sqlreg.cdc_refused('sqlreg.cst'::regclass, :cursor) AS caught_up_after_apply;
INSERT INTO sqlreg.cst VALUES (100, 100);
SELECT koldstore.wait_for_async_mirror() IS NOT NULL AS fenced;
SELECT seq AS resumed, pk FROM koldstore.changes_since('sqlreg.cst'::regclass, 0, 10000) \gset
SELECT :'pk' AS resynced_key, sqlreg.cdc_refused('sqlreg.cst'::regclass, :resumed) AS resumed_cursor;

-- TRUNCATE then INSERT in one transaction: the new row is reported after a resync.
BEGIN;
TRUNCATE sqlreg.cst;
INSERT INTO sqlreg.cst VALUES (200, 200);
COMMIT;
SELECT koldstore.wait_for_async_mirror() IS NOT NULL AS fenced;
SELECT sqlreg.cdc_refused('sqlreg.cst'::regclass, :resumed) AS cursor_before_second_truncate;
SELECT pk, deleted FROM koldstore.changes_since('sqlreg.cst'::regclass, 0, 10000);

-- Flushed cold rows.
CREATE TABLE sqlreg.csc (id bigint PRIMARY KEY, v int);
INSERT INTO sqlreg.csc SELECT g, g FROM generate_series(1, 50) g;
SELECT koldstore.manage_table(
  table_name => 'sqlreg.csc'::regclass, storage => 'sqlreg_fs', hot_row_limit => 5,
  min_flush_rows => 1, max_rows_per_file => 1000, migration_order_by => 'id', auto_flush => false
) IS NOT NULL AS managed;
SELECT sqlreg.flush_table('sqlreg.csc'::regclass) IS NOT NULL AS flushed;
SELECT koldstore.wait_for_async_mirror() IS NOT NULL AS fenced;
SELECT max(seq) AS cold_cursor FROM koldstore.changes_since('sqlreg.csc'::regclass, 0, 10000) \gset
SELECT sqlreg.cdc_refused('sqlreg.csc'::regclass, :cold_cursor) AS cold_before_truncate;
TRUNCATE sqlreg.csc;
SELECT sqlreg.cdc_refused('sqlreg.csc'::regclass, :cold_cursor) AS cold_caught_up_cursor;
SELECT count(*) AS cold_resync_rows FROM koldstore.changes_since('sqlreg.csc'::regclass, 0, 10000);
