-- The merge scan remembers hot primary keys so that their older cold versions are hidden, and
-- koldstore.max_merge_seen_keys caps how many it may remember. For a single integer primary key
-- it now remembers only hot keys inside the cold segments' key range: newer keys than every cold
-- one cannot have a cold version. A table with many hot rows above the cold range scans under a
-- tiny cap; hot rows inside the range (updated or re-inserted cold keys) are still remembered.

\set ON_ERROR_STOP off
\set VERBOSITY terse

CREATE TABLE sqlreg.hkr (id bigint PRIMARY KEY, n int);
INSERT INTO sqlreg.hkr SELECT g, g FROM generate_series(1, 1000) g;
SELECT koldstore.manage_table(
  table_name => 'sqlreg.hkr'::regclass, storage => 'sqlreg_fs', hot_row_limit => 10,
  min_flush_rows => 1, max_rows_per_file => 300, migration_order_by => 'id', auto_flush => false
) IS NOT NULL AS managed;
SELECT sqlreg.flush_table('sqlreg.hkr'::regclass) IS NOT NULL AS flushed;
SELECT koldstore.wait_for_async_mirror() IS NOT NULL AS fenced;
INSERT INTO sqlreg.hkr SELECT g, g FROM generate_series(1001, 1200) g;

CREATE TABLE sqlreg.hkr_ctl AS SELECT * FROM sqlreg.hkr;

SET koldstore.max_merge_seen_keys = 20;
SELECT count(*), sum(n) FROM sqlreg.hkr;
SELECT count(*) FROM sqlreg.hkr WHERE n % 7 = 0;

-- Hot versions of cold keys are still remembered and still hide the cold versions.
SET koldstore.hydrate_on_write = on;
UPDATE sqlreg.hkr SET n = -n WHERE id IN (5, 500, 1000);
UPDATE sqlreg.hkr_ctl SET n = -n WHERE id IN (5, 500, 1000);
DELETE FROM sqlreg.hkr WHERE id = 6;
DELETE FROM sqlreg.hkr_ctl WHERE id = 6;
SELECT koldstore.wait_for_async_mirror() IS NOT NULL AS fenced;
SELECT (SELECT count(*) FROM sqlreg.hkr) = (SELECT count(*) FROM sqlreg.hkr_ctl) AS same_count,
       (SELECT sum(n) FROM sqlreg.hkr) = (SELECT sum(n) FROM sqlreg.hkr_ctl) AS same_sum;
SELECT id, n FROM sqlreg.hkr WHERE id BETWEEN 4 AND 7 ORDER BY id;

-- More hot keys inside the cold range than the cap still fails closed.
SET koldstore.max_merge_seen_keys = 2;
SELECT count(*) FROM sqlreg.hkr;
RESET koldstore.max_merge_seen_keys;
RESET koldstore.hydrate_on_write;
