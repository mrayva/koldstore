-- With koldstore.hydrate_take_job_lock on, hydrate-on-write holds the table's job lock until its
-- statement ends. Before 2026-12-26 any statement's end released every such lock, so a query run
-- by a trigger inside the UPDATE released the UPDATE's lock while it was still running. The lock
-- must now last through the trigger's queries, end with its own statement, and end when the
-- statement fails inside a savepoint.

\set VERBOSITY terse
\set ON_ERROR_STOP off

CREATE TABLE sqlreg.hls (id int PRIMARY KEY, kind text NOT NULL);
INSERT INTO sqlreg.hls SELECT g, 'cold' FROM generate_series(1, 20) g;
SELECT koldstore.manage_table(
  table_name => 'sqlreg.hls'::regclass, storage => 'sqlreg_fs', hot_row_limit => 1, min_flush_rows => 1,
  migration_order_by => 'id', auto_flush => false
) IS NOT NULL AS hls_managed;
SELECT koldstore.wait_for_async_mirror() IS NOT NULL AS hls_caught_up;
SELECT sqlreg.flush_table('sqlreg.hls'::regclass) IS NOT NULL AS hls_flushed;

CREATE TABLE sqlreg.hls_other (n int);
INSERT INTO sqlreg.hls_other VALUES (1), (2);
CREATE TABLE sqlreg.hls_seen (id int, holds_lock boolean);

-- This backend holds the job lock of sqlreg.hls (a session advisory lock on namespace 0x4b544a42).
CREATE FUNCTION sqlreg.hls_holds_lock() RETURNS boolean LANGUAGE sql AS $$
  SELECT EXISTS (
    SELECT 1 FROM pg_locks
    WHERE locktype = 'advisory' AND pid = pg_backend_pid() AND granted
      AND classid = 1263815234::oid AND objid = 'sqlreg.hls'::regclass::oid AND objsubid = 1)
$$;

-- Runs two queries of its own, then records whether the UPDATE's job lock survived them.
CREATE FUNCTION sqlreg.hls_trigger() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  PERFORM count(*) FROM sqlreg.hls_other;
  PERFORM n FROM sqlreg.hls_other WHERE n = 2;
  IF NEW.kind = 'fail' THEN
    RAISE EXCEPTION 'hls: failing on purpose';
  END IF;
  INSERT INTO sqlreg.hls_seen VALUES (NEW.id, sqlreg.hls_holds_lock());
  RETURN NEW;
END $$;
CREATE TRIGGER hls_trigger BEFORE UPDATE ON sqlreg.hls FOR EACH ROW EXECUTE FUNCTION sqlreg.hls_trigger();

SET koldstore.hydrate_on_write = on;
SET koldstore.hydrate_take_job_lock = on;

SELECT count(*) AS cold_rows FROM koldstore.cold_segments WHERE table_oid = 'sqlreg.hls'::regclass AND status = 'active';
UPDATE sqlreg.hls SET kind = 'updated' WHERE id BETWEEN 1 AND 3;
SELECT id, holds_lock FROM sqlreg.hls_seen ORDER BY id;
SELECT sqlreg.hls_holds_lock() AS held_after_statement;

-- A hydrating UPDATE that fails inside a savepoint: rolling back to it releases the lock, though
-- the transaction goes on.
BEGIN;
SAVEPOINT s;
UPDATE sqlreg.hls SET kind = 'fail' WHERE id BETWEEN 4 AND 5;
ROLLBACK TO SAVEPOINT s;
SELECT sqlreg.hls_holds_lock() AS held_after_rollback_to_savepoint;
COMMIT;

RESET koldstore.hydrate_take_job_lock;
RESET koldstore.hydrate_on_write;
SELECT count(*) FILTER (WHERE kind = 'updated') AS updated, count(*) AS total FROM sqlreg.hls;

SELECT koldstore.wait_for_async_mirror() IS NOT NULL AS hls_caught_up_before_drop;
DROP TABLE sqlreg.hls;
DROP TABLE sqlreg.hls_other;
DROP TABLE sqlreg.hls_seen;
DROP FUNCTION sqlreg.hls_trigger();
DROP FUNCTION sqlreg.hls_holds_lock();
