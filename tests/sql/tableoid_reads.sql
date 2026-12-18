-- `tableoid` on a managed table with cold data. It used to be refused with every other system
-- column ("cannot materialize PostgreSQL system attribute -6"), which also broke the common
-- `SELECT tableoid::regclass, count(*) FROM parent GROUP BY 1` over a partitioned table. It is the
-- same for every row, cold or hot, so the merge scan now returns it. ctid/xmin/... stay refused:
-- a cold row has none.

\set ON_ERROR_STOP off
\set VERBOSITY terse

CREATE TABLE sqlreg.to_plain (id int PRIMARY KEY, v text);
INSERT INTO sqlreg.to_plain SELECT g, 'v' || g FROM generate_series(1, 20) g;
SELECT koldstore.manage_table(
  table_name => 'sqlreg.to_plain'::regclass, storage => 'sqlreg_fs', hot_row_limit => 2,
  min_flush_rows => 1, max_rows_per_file => 10, migration_order_by => 'id', auto_flush => false
) IS NOT NULL AS plain_managed;
SELECT sqlreg.flush_table('sqlreg.to_plain'::regclass) IS NOT NULL AS plain_flushed;

CREATE TABLE sqlreg.to_part (id int, region text, v text, PRIMARY KEY (id, region)) PARTITION BY LIST (region);
CREATE TABLE sqlreg.to_part_e PARTITION OF sqlreg.to_part FOR VALUES IN ('e');
CREATE TABLE sqlreg.to_part_w PARTITION OF sqlreg.to_part FOR VALUES IN ('w');
INSERT INTO sqlreg.to_part SELECT g, CASE WHEN g % 2 = 0 THEN 'e' ELSE 'w' END, 'v' || g FROM generate_series(1, 20) g;
SELECT koldstore.manage_table(
  table_name => 'sqlreg.to_part_e'::regclass, storage => 'sqlreg_fs', hot_row_limit => 2,
  min_flush_rows => 1, max_rows_per_file => 10, migration_order_by => 'id', auto_flush => false
) IS NOT NULL AS leaf_managed;
SELECT sqlreg.flush_table('sqlreg.to_part_e'::regclass) IS NOT NULL AS leaf_flushed;
SELECT koldstore.wait_for_async_mirror() IS NOT NULL AS fenced;

SELECT tableoid::regclass AS relation, count(*) FROM sqlreg.to_plain GROUP BY 1;
SELECT count(*) AS matching_oid FROM sqlreg.to_plain WHERE tableoid = 'sqlreg.to_plain'::regclass;
SELECT count(*) AS other_oid FROM sqlreg.to_plain WHERE tableoid = 'sqlreg.to_part'::regclass;
SELECT tableoid::regclass AS relation, id FROM sqlreg.to_plain WHERE id = 3;
SELECT string_agg(tableoid::regclass || ':' || id, ',' ORDER BY id) AS first_three
FROM (SELECT tableoid, id FROM sqlreg.to_plain ORDER BY id LIMIT 3) s;
SELECT tableoid::regclass AS relation, count(*) FROM sqlreg.to_part GROUP BY 1 ORDER BY 1;

-- DML filtered by tableoid reaches the cold rows of the right leaf only
SET koldstore.hydrate_on_write = on;
BEGIN;
UPDATE sqlreg.to_part SET v = 'east' WHERE tableoid = 'sqlreg.to_part_e'::regclass AND id <= 6;
DELETE FROM sqlreg.to_part WHERE tableoid = 'sqlreg.to_part_e'::regclass AND id = 8;
SELECT region, count(*) FILTER (WHERE v = 'east') AS east, count(*) AS rows
FROM sqlreg.to_part GROUP BY region ORDER BY region;
ROLLBACK;
RESET koldstore.hydrate_on_write;
-- without hydration: refused only for the managed leaf's cold row
BEGIN;
DELETE FROM sqlreg.to_part WHERE tableoid = 'sqlreg.to_part_e'::regclass AND id = 8;
ROLLBACK;
BEGIN;
DELETE FROM sqlreg.to_part WHERE tableoid = 'sqlreg.to_part_w'::regclass AND id = 9;
ROLLBACK;

-- other system columns are still refused
SELECT ctid FROM sqlreg.to_plain WHERE id = 3;
SELECT xmin FROM sqlreg.to_plain WHERE id = 3;
