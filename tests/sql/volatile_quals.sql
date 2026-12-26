-- A volatile qual (random() < x) on a managed table is evaluated once per row.
-- Before 2026-12-26 a hot row read through the native child plan had the qual applied there and
-- again by the merge scan's own filter: WHERE random() < 0.5 kept about a quarter of the hot rows
-- (cold rows, filtered once, kept half), so a sample over hot and cold rows was skewed.

\set VERBOSITY terse
\set ON_ERROR_STOP off

-- 20000 cold rows (id 1..20000) and 20000 hot rows (id 20001..40000).
CREATE TABLE sqlreg.vq (id int PRIMARY KEY, grp int NOT NULL);
INSERT INTO sqlreg.vq SELECT g, g % 10 FROM generate_series(1, 20000) g;
SELECT koldstore.manage_table(
  table_name => 'sqlreg.vq'::regclass, storage => 'sqlreg_fs', hot_row_limit => 1, min_flush_rows => 1,
  max_rows_per_file => 10000, migration_order_by => 'id', auto_flush => false
) IS NOT NULL AS vq_managed;
SELECT koldstore.wait_for_async_mirror() IS NOT NULL AS vq_caught_up;
SELECT sqlreg.flush_table('sqlreg.vq'::regclass) IS NOT NULL AS vq_flushed;
INSERT INTO sqlreg.vq SELECT g, g % 10 FROM generate_series(20001, 40000) g;
SELECT count(*) FILTER (WHERE id <= 20000) AS cold, count(*) FILTER (WHERE id > 20000) AS hot FROM sqlreg.vq;

-- Half of each, hot and cold alike (standard deviation about 70 rows).
SELECT count(*) FILTER (WHERE id <= 20000) BETWEEN 9500 AND 10500 AS cold_about_half,
       count(*) FILTER (WHERE id > 20000) BETWEEN 9500 AND 10500 AS hot_about_half
FROM sqlreg.vq WHERE random() < 0.5;
-- Ordered reads, and a deterministic qual alongside the volatile one.
SELECT count(*) FILTER (WHERE id > 20000) BETWEEN 9500 AND 10500 AS ordered_hot_about_half
FROM (SELECT id FROM sqlreg.vq WHERE random() < 0.5 ORDER BY id) s;
SELECT count(*) AS grp3_all FROM sqlreg.vq WHERE grp = 3 AND random() < 1.0;
SELECT count(*) FILTER (WHERE id > 20000) BETWEEN 800 AND 1200 AS grp3_hot_about_half
FROM sqlreg.vq WHERE grp = 3 AND random() < 0.5;
-- Never true, never false: on every path, merged scans and primary-key lookups, hot and cold.
SELECT count(*) AS none FROM sqlreg.vq WHERE random() < 0.0;
SELECT count(*) AS all_rows FROM sqlreg.vq WHERE random() < 1.0;
SELECT count(*) AS hot_key_none FROM sqlreg.vq WHERE id = 30000 AND random() < 0.0;
SELECT count(*) AS hot_key_one FROM sqlreg.vq WHERE id = 30000 AND random() < 1.0;
SELECT count(*) AS cold_key_none FROM sqlreg.vq WHERE id = 5 AND random() < 0.0;
SELECT count(*) AS cold_key_one FROM sqlreg.vq WHERE id = 5 AND random() < 1.0;
PREPARE vq_key(int) AS SELECT count(*) FROM sqlreg.vq WHERE id = $1 AND random() < 0.0;
EXECUTE vq_key(30000);
EXECUTE vq_key(5);
DEALLOCATE vq_key;
-- The plan still shows the whole filter.
CREATE FUNCTION sqlreg.vq_plan(query text) RETURNS text LANGUAGE plpgsql AS $$
DECLARE line text; plan text := '';
BEGIN
  FOR line IN EXECUTE query LOOP plan := plan || line || ' '; END LOOP;
  RETURN plan;
END $$;
SELECT sqlreg.vq_plan('EXPLAIN (COSTS OFF) SELECT id FROM sqlreg.vq WHERE grp = 3 AND random() < 0.5')
       ~ 'Filter: .*grp = 3.*random\(\)' AS plan_shows_whole_filter;
-- The merge scan counts the cold rows it removes; the hot child counts its own.
SELECT (regexp_match(p, 'KoldMergeScan[^(]*\(actual rows=([0-9]+)'))[1]::int BETWEEN 19000 AND 21000 AS returned_about_half,
       (regexp_match(p, 'Rows Removed by Filter: ([0-9]+)'))[1]::int BETWEEN 9500 AND 10500 AS cold_removed_about_half
FROM sqlreg.vq_plan('EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF) SELECT id FROM sqlreg.vq WHERE random() < 0.5') p;

-- A managed table with no cold rows yet reads its hot rows through the child plan only.
CREATE TABLE sqlreg.vq_hot (id int PRIMARY KEY);
SELECT koldstore.manage_table(
  table_name => 'sqlreg.vq_hot'::regclass, storage => 'sqlreg_fs', hot_row_limit => 1000000, auto_flush => false
) IS NOT NULL AS vq_hot_managed;
INSERT INTO sqlreg.vq_hot SELECT g FROM generate_series(1, 20000) g;
SELECT count(*) BETWEEN 9500 AND 10500 AS hot_only_about_half FROM sqlreg.vq_hot WHERE random() < 0.5;
SELECT count(*) AS hot_only_none FROM sqlreg.vq_hot WHERE random() < 0.0;

-- A data-modifying statement whose source reads the table filters once too.
CREATE TABLE sqlreg.vq_copy (id int);
WITH copied AS (INSERT INTO sqlreg.vq_copy SELECT id FROM sqlreg.vq WHERE random() < 0.5 RETURNING 1)
SELECT count(*) BETWEEN 19000 AND 21000 AS copied_about_half FROM copied;
SELECT count(*) FILTER (WHERE id <= 20000) BETWEEN 9500 AND 10500 AS copied_cold_about_half,
       count(*) FILTER (WHERE id > 20000) BETWEEN 9500 AND 10500 AS copied_hot_about_half
FROM sqlreg.vq_copy;

SELECT koldstore.wait_for_async_mirror() IS NOT NULL AS caught_up_before_drop;
DROP TABLE sqlreg.vq_copy;
DROP TABLE sqlreg.vq_hot;
DROP TABLE sqlreg.vq;
