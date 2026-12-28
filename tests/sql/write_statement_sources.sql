-- A data-modifying statement that reads a managed table reads its cold rows too.
-- Before 2026-12-25 the planner folded such a source into the statement and read it hot-only,
-- without an error: INSERT ... SELECT copied no cold rows, UPDATE ... FROM, DELETE ... USING and
-- MERGE ... USING skipped the rows whose match was cold, and so did IN / EXISTS sub-selects and
-- CTEs inlined into the statement.

\set VERBOSITY terse
\set ON_ERROR_STOP off

-- 100 rows, all cold; then key 3 updated, key 4 deleted and key 101 added (all hot).
CREATE TABLE sqlreg.wss (id int PRIMARY KEY, v int, gone text, label text);
INSERT INTO sqlreg.wss SELECT g, g, 'x', 'l' || g FROM generate_series(1, 100) g;
ALTER TABLE sqlreg.wss DROP COLUMN gone;
SELECT koldstore.manage_table(
  table_name => 'sqlreg.wss'::regclass, storage => 'sqlreg_fs', hot_row_limit => 1, min_flush_rows => 1,
  max_rows_per_file => 1000, migration_order_by => 'id', auto_flush => false
) IS NOT NULL AS wss_managed;
SELECT koldstore.wait_for_async_mirror() IS NOT NULL AS wss_caught_up;
SELECT sqlreg.flush_table('sqlreg.wss'::regclass) IS NOT NULL AS wss_flushed;
SELECT koldstore.update_row('sqlreg.wss'::regclass, '{"id": 3}'::jsonb, '{"v": 300}'::jsonb) IS NOT NULL AS updated_3;
SELECT koldstore.delete_row('sqlreg.wss'::regclass, '{"id": 4}'::jsonb) IS NOT NULL AS deleted_4;
INSERT INTO sqlreg.wss VALUES (101, 101, 'l101');
SELECT count(*) AS wss_rows, sum(v) AS wss_sum FROM sqlreg.wss;

CREATE TABLE sqlreg.wss_copy (id int PRIMARY KEY, v int);

-- INSERT ... SELECT, whole table and filtered (the filter still reaches the merge scan).
INSERT INTO sqlreg.wss_copy SELECT id, v FROM sqlreg.wss;
SELECT count(*) AS copied, sum(v) AS copied_sum, count(*) FILTER (WHERE id = 4) AS copied_deleted FROM sqlreg.wss_copy;
TRUNCATE sqlreg.wss_copy;
INSERT INTO sqlreg.wss_copy SELECT id, v FROM sqlreg.wss WHERE id BETWEEN 1 AND 10;
SELECT count(*) AS copied_filtered, sum(v) AS copied_filtered_sum FROM sqlreg.wss_copy;
CREATE FUNCTION sqlreg.wss_plan(query text) RETURNS SETOF text LANGUAGE plpgsql AS $$
BEGIN RETURN QUERY EXECUTE 'EXPLAIN (COSTS OFF) ' || query; END $$;
SELECT bool_or(line LIKE '%Custom Scan (KoldMergeScan) on wss%') AS read_by_merge_scan,
       bool_or(line LIKE '%Filter: ((id >= 1) AND (id <= 10))%') AS filter_pushed_down
FROM sqlreg.wss_plan('INSERT INTO sqlreg.wss_copy SELECT id, v FROM sqlreg.wss WHERE id BETWEEN 1 AND 10') AS line;
SELECT bool_or(line LIKE '%Custom Scan (KoldMergeScan) on wss%') AS update_source_by_merge_scan
FROM sqlreg.wss_plan('UPDATE sqlreg.wss_copy c SET v = w.v FROM sqlreg.wss w WHERE w.id = c.id') AS line;
TRUNCATE sqlreg.wss_copy;

-- Inside a data-modifying CTE, and from a CTE inlined into the INSERT.
WITH i AS (INSERT INTO sqlreg.wss_copy SELECT id, v FROM sqlreg.wss RETURNING 1)
SELECT count(*) AS cte_inserted FROM i;
TRUNCATE sqlreg.wss_copy;
WITH s AS (SELECT id, v FROM sqlreg.wss) INSERT INTO sqlreg.wss_copy SELECT * FROM s;
SELECT count(*) AS inlined_cte_copied FROM sqlreg.wss_copy;

-- UPDATE ... FROM, DELETE ... USING, MERGE ... USING, IN and EXISTS sub-selects.
UPDATE sqlreg.wss_copy SET v = 0;
UPDATE sqlreg.wss_copy c SET v = w.v FROM sqlreg.wss w WHERE w.id = c.id;
SELECT count(*) FILTER (WHERE v <> 0) AS updated_from, sum(v) AS updated_sum FROM sqlreg.wss_copy;
INSERT INTO sqlreg.wss_copy VALUES (4, 4), (500, 500);
DELETE FROM sqlreg.wss_copy c USING sqlreg.wss w WHERE w.id = c.id AND w.id <= 50;
SELECT count(*) AS left_after_delete_using, min(id) AS lowest_left FROM sqlreg.wss_copy;
DELETE FROM sqlreg.wss_copy WHERE id IN (SELECT id FROM sqlreg.wss WHERE id <= 75);
SELECT count(*) AS left_after_delete_in FROM sqlreg.wss_copy;
DELETE FROM sqlreg.wss_copy c WHERE EXISTS (SELECT 1 FROM sqlreg.wss w WHERE w.id = c.id);
SELECT array_agg(id ORDER BY id) AS left_after_delete_exists FROM sqlreg.wss_copy;
TRUNCATE sqlreg.wss_copy;
MERGE INTO sqlreg.wss_copy c USING sqlreg.wss w ON w.id = c.id
  WHEN NOT MATCHED THEN INSERT VALUES (w.id, w.v);
SELECT count(*) AS merged, sum(v) AS merged_sum FROM sqlreg.wss_copy;
UPDATE sqlreg.wss_copy SET v = 0 WHERE id <= 10;
MERGE INTO sqlreg.wss_copy c USING sqlreg.wss w ON w.id = c.id
  WHEN MATCHED AND c.v = 0 THEN UPDATE SET v = w.v;
SELECT sum(v) AS merged_update_sum FROM sqlreg.wss_copy;

-- Whole-row references, and a table with a dropped column.
CREATE TABLE sqlreg.wss_json (doc jsonb);
INSERT INTO sqlreg.wss_json SELECT to_jsonb(w) FROM sqlreg.wss w WHERE w.id IN (2, 3);
SELECT doc FROM sqlreg.wss_json ORDER BY doc ->> 'id';

-- Into another managed table, and into the same table.
CREATE TABLE sqlreg.wss2 (id int PRIMARY KEY, v int);
SELECT koldstore.manage_table(
  table_name => 'sqlreg.wss2'::regclass, storage => 'sqlreg_fs', hot_row_limit => 1000, min_flush_rows => 1,
  max_rows_per_file => 1000, migration_order_by => 'id', auto_flush => false
) IS NOT NULL AS wss2_managed;
INSERT INTO sqlreg.wss2 SELECT id, v FROM sqlreg.wss;
SELECT count(*) AS managed_copy FROM sqlreg.wss2;
INSERT INTO sqlreg.wss SELECT id + 1000, v, label FROM sqlreg.wss WHERE id <= 100;
SELECT count(*) AS after_self_insert FROM sqlreg.wss;
DELETE FROM sqlreg.wss WHERE id > 1000;

-- With cold reads switched off the statement fails, as a SELECT does, instead of copying hot rows only.
TRUNCATE sqlreg.wss_copy;
SET koldstore.cold_reads = off;
INSERT INTO sqlreg.wss_copy SELECT id, v FROM sqlreg.wss;
RESET koldstore.cold_reads;
SELECT count(*) AS copied_with_cold_reads_off FROM sqlreg.wss_copy;

-- Row-level security and column privileges of another role apply to the source.
ALTER TABLE sqlreg.wss ENABLE ROW LEVEL SECURITY;
CREATE ROLE sqlreg_wss_role;
GRANT USAGE ON SCHEMA sqlreg TO sqlreg_wss_role;
GRANT SELECT (id, v) ON sqlreg.wss TO sqlreg_wss_role;
GRANT SELECT, INSERT, DELETE ON sqlreg.wss_copy TO sqlreg_wss_role;
CREATE POLICY wss_low ON sqlreg.wss FOR SELECT TO sqlreg_wss_role USING (id <= 20);
TRUNCATE sqlreg.wss_copy;
SET ROLE sqlreg_wss_role;
INSERT INTO sqlreg.wss_copy SELECT id, v FROM sqlreg.wss;
SELECT count(*) AS copied_under_policy, max(id) AS highest_under_policy FROM sqlreg.wss_copy;
INSERT INTO sqlreg.wss_copy SELECT id + 1000, length(label) FROM sqlreg.wss;
RESET ROLE;

-- A whole-row reference to the source (since 2026-12-27; in RETURNING of UPDATE, DELETE and
-- MERGE it failed with attribute N of type record has wrong type before). wss has a dropped column.
TRUNCATE sqlreg.wss_copy;
INSERT INTO sqlreg.wss_copy SELECT g, 0 FROM generate_series(1, 5) g;
WITH u AS (UPDATE sqlreg.wss_copy c SET v = w.v FROM sqlreg.wss w WHERE w.id = c.id RETURNING c.id, w)
SELECT * FROM u ORDER BY id;
WITH m AS (MERGE INTO sqlreg.wss_copy c USING sqlreg.wss w ON c.id = w.id AND w.id <= 2
           WHEN MATCHED THEN UPDATE SET v = -w.v RETURNING c.id, w, row_to_json(w) AS j)
SELECT * FROM m ORDER BY id;
WITH d AS (DELETE FROM sqlreg.wss_copy c USING sqlreg.wss w WHERE w.id = c.id AND w.id >= 3 RETURNING c.id AS copy_id, w.*)
SELECT * FROM d ORDER BY copy_id;
SELECT count(*) AS copied_rows FROM (SELECT w FROM sqlreg.wss w) s;
-- Row locks of a source are refused, as in any read of cold data (dropped without a word before
-- 2026-12-27).
INSERT INTO sqlreg.wss_copy SELECT id, v FROM sqlreg.wss FOR UPDATE;
INSERT INTO sqlreg.wss_copy SELECT w.id, w.v FROM sqlreg.wss w JOIN generate_series(1, 3) gs ON gs = w.id FOR SHARE OF w;

-- Through a partitioned parent whose partition is managed.
CREATE TABLE sqlreg.wssp (id int PRIMARY KEY, v int) PARTITION BY RANGE (id);
CREATE TABLE sqlreg.wssp1 PARTITION OF sqlreg.wssp FOR VALUES FROM (1) TO (1000);
INSERT INTO sqlreg.wssp SELECT g, g FROM generate_series(1, 30) g;
SELECT koldstore.manage_table(table_name => 'sqlreg.wssp1'::regclass, storage => 'sqlreg_fs', hot_row_limit => 1,
  min_flush_rows => 1, migration_order_by => 'id', auto_flush => false) IS NOT NULL AS partition_managed;
SELECT koldstore.wait_for_async_mirror() IS NOT NULL AS wssp_caught_up;
SELECT sqlreg.flush_table('sqlreg.wssp1'::regclass) IS NOT NULL AS partition_flushed;
TRUNCATE sqlreg.wss_copy;
INSERT INTO sqlreg.wss_copy SELECT id, v FROM sqlreg.wssp;
SELECT count(*) AS copied_through_parent FROM sqlreg.wss_copy;
WITH u AS (UPDATE sqlreg.wss_copy c SET v = -p.v FROM sqlreg.wssp p WHERE p.id = c.id AND p.id <= 2
           RETURNING c.id, p, p.tableoid::regclass AS src)
SELECT * FROM u ORDER BY id;

DROP TABLE sqlreg.wssp;
DROP TABLE sqlreg.wss2;
DROP TABLE sqlreg.wss_json;
DROP TABLE sqlreg.wss_copy;
DROP TABLE sqlreg.wss;
REVOKE USAGE ON SCHEMA sqlreg FROM sqlreg_wss_role;
DROP ROLE sqlreg_wss_role;
DROP FUNCTION sqlreg.wss_plan(text);
