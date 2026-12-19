-- A composite primary key declared in a different order than the table's columns
-- (columns (id, tenant, v), PRIMARY KEY (tenant, id)). The scan must build a hot row's key in key
-- order, as it does for cold and mirror rows, or a hot row and its stale cold copy are both
-- returned. Masks (koldstore.pending_cold_masks) also hide the stale copy, so they are removed here
-- to check the scan's own deduplication -- the state of a database that predates the mask table.

\set VERBOSITY terse
\set ON_ERROR_STOP off

CREATE TABLE sqlreg.cko (id bigint, tenant int, v int NOT NULL DEFAULT 0, PRIMARY KEY (tenant, id));
INSERT INTO sqlreg.cko (id, tenant) SELECT g, 1 + (g % 3) FROM generate_series(1, 1200) g;
SELECT koldstore.manage_table(
  table_name => 'sqlreg.cko'::regclass, storage => 'sqlreg_fs', hot_row_limit => 5,
  min_flush_rows => 1, max_rows_per_file => 1000, migration_order_by => 'id', auto_flush => false
) IS NOT NULL AS managed;
SELECT sqlreg.flush_table('sqlreg.cko'::regclass) IS NOT NULL AS flushed;
SELECT koldstore.wait_for_async_mirror() IS NOT NULL AS fenced;

SET koldstore.hydrate_on_write = on;
UPDATE sqlreg.cko SET v = v + 1 WHERE id IN (3, 590, 1177);
RESET koldstore.hydrate_on_write;
SELECT koldstore.wait_for_async_mirror() IS NOT NULL AS fenced;
DELETE FROM koldstore.pending_cold_masks WHERE table_oid = 'sqlreg.cko'::regclass;

SELECT count(*) AS all_rows, sum(v) AS updates FROM sqlreg.cko;
SELECT count(*) AS tenant_3 FROM sqlreg.cko WHERE tenant = 3;
SELECT id, tenant, v FROM sqlreg.cko WHERE id = 590;
SELECT id, tenant, v FROM sqlreg.cko WHERE tenant = 3 AND id = 590;
SELECT tenant, id, v FROM sqlreg.cko WHERE tenant = 1 ORDER BY tenant, id LIMIT 3;
SELECT tenant, id, v FROM sqlreg.cko WHERE tenant = 2 ORDER BY tenant, id LIMIT 3 OFFSET 195;
SELECT count(*) AS distinct_keys FROM (SELECT DISTINCT tenant, id FROM sqlreg.cko) d;
