-- State koldstore keeps for the session or the transaction survives errors correctly.
-- Before 2026-12-25:
--   * an error inside koldstore.update_row (here a CHECK violation) left the cold-DML guards
--     suspended for the rest of the session, so an INSERT of an existing cold key went through
--     and silently replaced the row;
--   * a DROP TABLE rolled back to a savepoint, or caught by a PL/pgSQL EXCEPTION block, still
--     deleted the table's cold Parquet objects at commit: the table stayed, its cold rows were
--     gone and every read failed with "object not found". unmanage_table likewise.

\set VERBOSITY terse
\set ON_ERROR_STOP off

CREATE TABLE sqlreg.ess (id int PRIMARY KEY, v int CHECK (v < 100));
INSERT INTO sqlreg.ess SELECT g, g FROM generate_series(1, 10) g;
SELECT koldstore.manage_table(
  table_name => 'sqlreg.ess'::regclass, storage => 'sqlreg_fs', hot_row_limit => 1, min_flush_rows => 1,
  max_rows_per_file => 1000, migration_order_by => 'id', auto_flush => false
) IS NOT NULL AS ess_managed;
SELECT koldstore.wait_for_async_mirror() IS NOT NULL AS ess_caught_up;
SELECT sqlreg.flush_table('sqlreg.ess'::regclass) IS NOT NULL AS ess_flushed;
SELECT (koldstore.table_status('sqlreg.ess'::regclass) ->> 'cold_row_count')::int AS ess_cold_rows;

-- An existing cold key is refused...
INSERT INTO sqlreg.ess VALUES (3, 1);
-- ...also after update_row fails in this session.
SELECT koldstore.update_row('sqlreg.ess'::regclass, '{"id": 4}'::jsonb, '{"v": 500}'::jsonb);
INSERT INTO sqlreg.ess VALUES (3, 1);
SELECT v AS row_3_value FROM sqlreg.ess WHERE id = 3;
-- And after update_row fails inside a block that catches the error.
DO $$ BEGIN
  PERFORM koldstore.update_row('sqlreg.ess'::regclass, '{"id": 5}'::jsonb, '{"v": 600}'::jsonb);
EXCEPTION WHEN check_violation THEN NULL;
END $$;
INSERT INTO sqlreg.ess VALUES (5, 1);
SELECT v AS row_5_value FROM sqlreg.ess WHERE id = 5;

-- DROP TABLE rolled back to a savepoint keeps the cold objects.
BEGIN;
SAVEPOINT before_drop;
DROP TABLE sqlreg.ess;
ROLLBACK TO SAVEPOINT before_drop;
COMMIT;
SELECT count(*) AS rows_after_rolled_back_drop, sum(v) AS sum_after_rolled_back_drop FROM sqlreg.ess;

-- So does one caught by an EXCEPTION block.
DO $$ BEGIN
  BEGIN
    DROP TABLE sqlreg.ess;
    RAISE division_by_zero;
  EXCEPTION WHEN division_by_zero THEN NULL;
  END;
END $$;
SELECT count(*) AS rows_after_caught_drop FROM sqlreg.ess;

-- And unmanage_table rolled back to a savepoint.
BEGIN;
SAVEPOINT before_unmanage;
SELECT koldstore.unmanage_table('sqlreg.ess'::regclass) IS NOT NULL AS unmanaged_in_savepoint;
ROLLBACK TO SAVEPOINT before_unmanage;
COMMIT;
SELECT count(*) AS rows_after_rolled_back_unmanage FROM sqlreg.ess;

-- A DROP that commits still removes the objects (checked by the drop cleanup cases); here the
-- table is unmanaged and dropped normally.
SELECT koldstore.unmanage_table('sqlreg.ess'::regclass) IS NOT NULL AS ess_unmanaged;
SELECT count(*) AS rows_after_unmanage FROM sqlreg.ess;
DROP TABLE sqlreg.ess;
