-- A table whose cold rows sit in one segment stores each key there once, so the merge scan does not
-- remember cold keys and koldstore.max_merge_seen_keys does not limit how many cold rows a scan reads.
-- Hot keys are still remembered (a text composite key has no integer key range to skip them), and hot
-- versions still hide their cold versions.

\set ON_ERROR_STOP off
\set VERBOSITY terse

CREATE TABLE sqlreg.ssr (k text, j int, n int, PRIMARY KEY (k, j));
INSERT INTO sqlreg.ssr SELECT 'k' || (g % 10), g, g FROM generate_series(1, 1000) g;
SELECT koldstore.manage_table(
  table_name => 'sqlreg.ssr'::regclass, storage => 'sqlreg_fs', hot_row_limit => 10,
  min_flush_rows => 1, max_rows_per_file => 100000, migration_order_by => 'j', auto_flush => false
) IS NOT NULL AS managed;
SELECT sqlreg.flush_table('sqlreg.ssr'::regclass) IS NOT NULL AS flushed;
SELECT koldstore.wait_for_async_mirror() IS NOT NULL AS fenced;
SELECT count(*) AS segments FROM koldstore.cold_segments
 WHERE table_oid = 'sqlreg.ssr'::regclass::oid AND status = 'active';

CREATE TABLE sqlreg.ssr_ctl AS SELECT * FROM sqlreg.ssr;

SET koldstore.max_merge_seen_keys = 20;
SELECT count(*), sum(n) FROM sqlreg.ssr;
SELECT count(*) FROM sqlreg.ssr WHERE n % 7 = 0;

-- Hot versions of cold keys hide the cold versions; a few hot keys fit under the cap.
SET koldstore.hydrate_on_write = on;
UPDATE sqlreg.ssr SET n = -n WHERE (k, j) IN (('k5', 5), ('k0', 500), ('k0', 1000));
UPDATE sqlreg.ssr_ctl SET n = -n WHERE (k, j) IN (('k5', 5), ('k0', 500), ('k0', 1000));
DELETE FROM sqlreg.ssr WHERE (k, j) = ('k6', 6);
DELETE FROM sqlreg.ssr_ctl WHERE (k, j) = ('k6', 6);
INSERT INTO sqlreg.ssr VALUES ('new', 1, 1);
INSERT INTO sqlreg.ssr_ctl VALUES ('new', 1, 1);
SELECT koldstore.wait_for_async_mirror() IS NOT NULL AS fenced;
SELECT (SELECT count(*) FROM sqlreg.ssr) = (SELECT count(*) FROM sqlreg.ssr_ctl) AS same_count,
       (SELECT sum(n) FROM sqlreg.ssr) = (SELECT sum(n) FROM sqlreg.ssr_ctl) AS same_sum;
SELECT k, j, n FROM sqlreg.ssr WHERE j BETWEEN 4 AND 7 ORDER BY j;

-- More hot keys than the cap still fails closed.
SET koldstore.max_merge_seen_keys = 2;
SELECT count(*) FROM sqlreg.ssr;
RESET koldstore.max_merge_seen_keys;
RESET koldstore.hydrate_on_write;
