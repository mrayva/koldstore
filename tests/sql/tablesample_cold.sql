-- TABLESAMPLE BERNOULLI / SYSTEM over hot + cold data (since 2026-12-27; refused before when cold
-- data could contribute). The merge scan keeps each row with probability percent / 100, decided by
-- a hash of its primary key and the seed, after hot rows have hidden their cold versions. SYSTEM
-- reads only a sample of the cold row groups, also when a key has two cold versions (see the end).

\set VERBOSITY terse
\set ON_ERROR_STOP off

-- 2000 rows flushed cold, then 400 of them updated: their hot versions hide the cold ones.
CREATE TABLE sqlreg.ts (id int PRIMARY KEY, v text NOT NULL);
INSERT INTO sqlreg.ts SELECT g, 'cold' FROM generate_series(1, 2000) g;
SELECT koldstore.manage_table(
  table_name => 'sqlreg.ts'::regclass, storage => 'sqlreg_fs', hot_row_limit => 1, min_flush_rows => 1,
  max_rows_per_file => 1000, migration_order_by => 'id', auto_flush => false
) IS NOT NULL AS managed;
SELECT koldstore.wait_for_async_mirror() IS NOT NULL AS caught_up;
SELECT sqlreg.flush_table('sqlreg.ts'::regclass) IS NOT NULL AS flushed;
SET koldstore.hydrate_on_write = on;
UPDATE sqlreg.ts SET v = 'hot' WHERE id % 5 = 0;
RESET koldstore.hydrate_on_write;
SELECT koldstore.wait_for_async_mirror() IS NOT NULL AS caught_up_again;
SELECT count(*) AS live, count(*) FILTER (WHERE v = 'hot') AS hot FROM sqlreg.ts;

-- 0 and 100 per cent, both methods.
SELECT count(*) AS bernoulli_0 FROM sqlreg.ts TABLESAMPLE BERNOULLI (0);
SELECT count(*) AS bernoulli_100 FROM sqlreg.ts TABLESAMPLE BERNOULLI (100);
SELECT count(*) AS system_100 FROM sqlreg.ts TABLESAMPLE SYSTEM (100);

-- A sample holds current versions only, each key once, and about the requested share.
CREATE TEMP TABLE s1 AS SELECT id, v FROM sqlreg.ts TABLESAMPLE BERNOULLI (30) REPEATABLE (7);
SELECT count(*) BETWEEN 500 AND 700 AS about_30_percent,
       count(*) = count(DISTINCT id) AS keys_unique,
       count(*) FILTER (WHERE v <> CASE WHEN id % 5 = 0 THEN 'hot' ELSE 'cold' END) AS stale_versions,
       count(*) FILTER (WHERE v = 'hot') BETWEEN 80 AND 160 AS hot_rows_sampled_too
FROM s1;

-- REPEATABLE returns the same sample on every run.
SELECT count(*) AS repeatable_differences FROM (
  (SELECT id FROM s1 EXCEPT SELECT id FROM sqlreg.ts TABLESAMPLE BERNOULLI (30) REPEATABLE (7))
  UNION ALL
  (SELECT id FROM sqlreg.ts TABLESAMPLE BERNOULLI (30) REPEATABLE (7) EXCEPT SELECT id FROM s1)
) d;
-- Another seed draws another sample.
SELECT count(*) > 0 AS other_seed_differs FROM (
  SELECT id FROM s1 EXCEPT SELECT id FROM sqlreg.ts TABLESAMPLE BERNOULLI (30) REPEATABLE (8)
) d;
-- Rows keep their place in a REPEATABLE sample when they move from the heap to cold storage.
SELECT sqlreg.flush_table('sqlreg.ts'::regclass) IS NOT NULL AS hot_rows_flushed;
SELECT count(*) AS differences_after_flush FROM (
  (SELECT id FROM s1 EXCEPT SELECT id FROM sqlreg.ts TABLESAMPLE BERNOULLI (30) REPEATABLE (7))
  UNION ALL
  (SELECT id FROM sqlreg.ts TABLESAMPLE BERNOULLI (30) REPEATABLE (7) EXCEPT SELECT id FROM s1)
) d;
-- The flushed hot versions are a second cold version of their keys. SYSTEM still samples cold
-- rows by row group (since 2026-12-27; row by row before), and returns no stale version.
SELECT count(*) = count(DISTINCT id) AS overlap_keys_unique,
       count(*) FILTER (WHERE v <> CASE WHEN id % 5 = 0 THEN 'hot' ELSE 'cold' END) AS overlap_stale
FROM sqlreg.ts TABLESAMPLE SYSTEM (30) REPEATABLE (7);
SELECT count(*) AS overlap_system_100 FROM sqlreg.ts TABLESAMPLE SYSTEM (100);

-- Without REPEATABLE each run, and each execution of a prepared statement, samples anew.
-- (The row counts are random, so the CREATE ... AS statements print nothing.)
\o /dev/null
CREATE TEMP TABLE r1 AS SELECT id FROM sqlreg.ts TABLESAMPLE BERNOULLI (50);
CREATE TEMP TABLE r2 AS SELECT id FROM sqlreg.ts TABLESAMPLE BERNOULLI (50);
\o
SELECT count(*) > 0 AS runs_differ FROM (SELECT id FROM r1 EXCEPT SELECT id FROM r2) d;
-- Two sampled scans of one statement sample independently.
SELECT EXISTS (
  SELECT id FROM sqlreg.ts TABLESAMPLE BERNOULLI (50) EXCEPT SELECT id FROM sqlreg.ts TABLESAMPLE BERNOULLI (50)
) AS scans_in_one_statement_differ;
PREPARE sampled AS SELECT array_agg(id ORDER BY id) AS ids FROM sqlreg.ts TABLESAMPLE BERNOULLI (50);
SET plan_cache_mode = force_generic_plan;
CREATE TEMP TABLE p1 AS EXECUTE sampled;
CREATE TEMP TABLE p2 AS EXECUTE sampled;
SELECT p1.ids <> p2.ids AS prepared_executions_differ FROM p1, p2;
RESET plan_cache_mode;
DEALLOCATE sampled;

-- An exact-key lookup samples its row too, hot or cold.
SELECT count(*) AS cold_key_100 FROM sqlreg.ts TABLESAMPLE BERNOULLI (100) WHERE id = 7;
SELECT count(*) AS cold_key_0 FROM sqlreg.ts TABLESAMPLE BERNOULLI (0) WHERE id = 7;
SET koldstore.hydrate_on_write = on;
UPDATE sqlreg.ts SET v = 'hot again' WHERE id = 1000;
RESET koldstore.hydrate_on_write;
SELECT koldstore.wait_for_async_mirror() IS NOT NULL AS caught_up_after_update;
SELECT count(*) AS updated_key_100 FROM sqlreg.ts TABLESAMPLE BERNOULLI (100) WHERE id = 1000;
SELECT count(*) AS updated_key_0 FROM sqlreg.ts TABLESAMPLE BERNOULLI (0) WHERE id = 1000;
-- A WHERE clause still applies: the sample is of the rows it matches.
SELECT count(*) BETWEEN 1 AND 99 AS filtered_sample FROM sqlreg.ts TABLESAMPLE BERNOULLI (50) WHERE id <= 100;

-- A statement that writes another table samples hot and cold rows alike (before 2026-12-27 it
-- read only the hot rows of a sampled source).
CREATE TABLE sqlreg.ts_copy (id int, v text);
INSERT INTO sqlreg.ts_copy SELECT * FROM sqlreg.ts TABLESAMPLE BERNOULLI (100);
TRUNCATE sqlreg.ts_copy;
INSERT INTO sqlreg.ts_copy SELECT * FROM sqlreg.ts TABLESAMPLE BERNOULLI (30) REPEATABLE (7);
SELECT count(*) AS copied_differences FROM (
  (SELECT id FROM s1 EXCEPT SELECT id FROM sqlreg.ts_copy)
  UNION ALL
  (SELECT id FROM sqlreg.ts_copy EXCEPT SELECT id FROM s1)
) d;
WITH s AS (SELECT * FROM sqlreg.ts TABLESAMPLE BERNOULLI (100)) INSERT INTO sqlreg.ts_copy SELECT * FROM s;
DELETE FROM sqlreg.ts_copy c USING sqlreg.ts t TABLESAMPLE BERNOULLI (100) WHERE t.id = c.id AND t.id <= 1500;
SELECT count(*) AS left_after_delete FROM sqlreg.ts_copy;

-- A partitioned table samples each managed partition.
CREATE TABLE sqlreg.tsp (id int PRIMARY KEY, v text NOT NULL) PARTITION BY RANGE (id);
CREATE TABLE sqlreg.tsp_1 PARTITION OF sqlreg.tsp FOR VALUES FROM (1) TO (1001);
CREATE TABLE sqlreg.tsp_2 PARTITION OF sqlreg.tsp FOR VALUES FROM (1001) TO (2001);
INSERT INTO sqlreg.tsp SELECT g, 'p' FROM generate_series(1, 2000) g;
SELECT koldstore.manage_table(
  table_name => 'sqlreg.tsp'::regclass, storage => 'sqlreg_fs', hot_row_limit => 1, min_flush_rows => 1,
  max_rows_per_file => 1000, migration_order_by => 'id', auto_flush => false
) IS NOT NULL AS tsp_managed;
SELECT koldstore.wait_for_async_mirror() IS NOT NULL AS tsp_caught_up;
SELECT sqlreg.flush_table('sqlreg.tsp_1'::regclass) IS NOT NULL AS tsp_1_flushed;
SELECT count(*) AS partitioned_100 FROM sqlreg.tsp TABLESAMPLE BERNOULLI (100);
SELECT count(*) BETWEEN 500 AND 700 AS partitioned_about_30_percent,
       count(*) FILTER (WHERE id <= 1000) > 0 AS from_cold_partition,
       count(*) FILTER (WHERE id > 1000) > 0 AS from_hot_partition
FROM sqlreg.tsp TABLESAMPLE BERNOULLI (30) REPEATABLE (7);

-- The plan: the sample is a filter of the merge scan, over an unsampled heap scan. (Only the scan
-- and filter lines: the rest names this run's storage directory.)
CREATE FUNCTION sqlreg.ts_plan(query text) RETURNS SETOF text LANGUAGE plpgsql AS $$
DECLARE line text;
BEGIN
  FOR line IN EXECUTE 'EXPLAIN (COSTS OFF) ' || query LOOP
    IF line ~ '(Scan|Filter|Limit|Sort|WindowAgg|Run Condition)' AND line !~ 'Scan Sources|Status|Hot Scan|Cold Scan|Mirror Scan' THEN
      -- A sample without REPEATABLE carries random salts, and SYSTEM_ROWS an estimated percentage.
      IF line ~ 'tablesample_seed' THEN
        line := regexp_replace(line, '''-?[0-9.]+''::(bigint|real)', '''N''::\1', 'g');
      END IF;
      RETURN NEXT line;
    END IF;
  END LOOP;
END $$;
SELECT sqlreg.ts_plan('SELECT * FROM sqlreg.ts TABLESAMPLE BERNOULLI (10) REPEATABLE (1)') AS plan;

-- PostgreSQL's argument errors.
SELECT count(*) FROM sqlreg.ts TABLESAMPLE BERNOULLI (150);
SELECT count(*) FROM sqlreg.ts TABLESAMPLE BERNOULLI (NULL);
SELECT count(*) FROM sqlreg.ts TABLESAMPLE BERNOULLI (10) REPEATABLE (NULL);

-- SYSTEM_TIME still refuses while cold data can contribute.
CREATE EXTENSION IF NOT EXISTS tsm_system_time;
SELECT count(*) FROM sqlreg.ts TABLESAMPLE SYSTEM_TIME (10);

-- SYSTEM by row group (since 2026-12-27): 20000 rows in 4 segments of 80 row groups of 250 rows, no
-- key in two segments. A sampled scan reads only the chosen row groups' cold rows, all of them;
-- hot rows are still sampled one by one, and still hide their cold versions.
CREATE TABLE sqlreg.tss (id int PRIMARY KEY, v text NOT NULL);
INSERT INTO sqlreg.tss SELECT g, 'cold' FROM generate_series(1, 20000) g;
SELECT koldstore.manage_table(
  table_name => 'sqlreg.tss'::regclass, storage => 'sqlreg_fs', hot_row_limit => 1, min_flush_rows => 1,
  max_rows_per_file => 5000, parquet_row_group_size => 250, migration_order_by => 'id', auto_flush => false
) IS NOT NULL AS tss_managed;
SELECT koldstore.wait_for_async_mirror() IS NOT NULL AS tss_caught_up;
SELECT sqlreg.flush_table('sqlreg.tss'::regclass) IS NOT NULL AS tss_flushed;
SET koldstore.hydrate_on_write = on;
UPDATE sqlreg.tss SET v = 'hot' WHERE id % 20 = 0;
DELETE FROM sqlreg.tss WHERE id % 40 = 1;
RESET koldstore.hydrate_on_write;
SELECT koldstore.wait_for_async_mirror() IS NOT NULL AS tss_caught_up_again;
SELECT count(*) AS tss_live, count(*) FILTER (WHERE v = 'hot') AS tss_hot FROM sqlreg.tss;
SELECT count(*) AS tss_system_100 FROM sqlreg.tss TABLESAMPLE SYSTEM (100);
SELECT count(*) AS tss_system_0 FROM sqlreg.tss TABLESAMPLE SYSTEM (0);

-- Row group g holds ids 250 g + 1 .. 250 g + 250; its cold rows are the 250 less 12 or 13 updated
-- (now hot) and 6 or 7 deleted keys. A sampled group returns all of them, any other group none.
\o /dev/null
CREATE TEMP TABLE ss1 AS SELECT id, v FROM sqlreg.tss TABLESAMPLE SYSTEM (25) REPEATABLE (3);
CREATE TEMP TABLE groups AS
  SELECT g, count(*) FILTER (WHERE id % 20 <> 0 AND id % 40 <> 1) AS live_cold
  FROM generate_series(1, 20000) id, LATERAL (SELECT (id - 1) / 250 AS g) x GROUP BY g;
\o
SELECT count(*) BETWEEN 8 AND 35 AS about_25_percent_of_groups,
       count(*) FILTER (WHERE got <> live_cold) AS partial_groups
FROM (
  SELECT g, live_cold, (SELECT count(*) FROM ss1 WHERE v = 'cold' AND (id - 1) / 250 = g) AS got
  FROM groups
) x WHERE got > 0;
SELECT count(*) = count(DISTINCT id) AS keys_unique,
       count(*) FILTER (WHERE v <> CASE WHEN id % 20 = 0 THEN 'hot' ELSE 'cold' END) AS stale_versions,
       count(*) FILTER (WHERE id % 40 = 1) AS deleted_rows,
       count(*) FILTER (WHERE v = 'hot') BETWEEN 150 AND 350 AS hot_rows_sampled_by_row
FROM ss1;
SELECT count(*) AS system_repeatable_differences FROM (
  (SELECT id FROM ss1 EXCEPT SELECT id FROM sqlreg.tss TABLESAMPLE SYSTEM (25) REPEATABLE (3))
  UNION ALL
  (SELECT id FROM sqlreg.tss TABLESAMPLE SYSTEM (25) REPEATABLE (3) EXCEPT SELECT id FROM ss1)
) d;
-- A WHERE clause applies to the sampled rows; ordered reads sample alike.
SELECT count(*) AS where_differences FROM (
  (SELECT id FROM ss1 WHERE id <= 5000 EXCEPT SELECT id FROM sqlreg.tss TABLESAMPLE SYSTEM (25) REPEATABLE (3) WHERE id <= 5000)
  UNION ALL
  (SELECT id FROM sqlreg.tss TABLESAMPLE SYSTEM (25) REPEATABLE (3) WHERE id <= 5000 EXCEPT SELECT id FROM ss1 WHERE id <= 5000)
) d;
SELECT array_agg(id ORDER BY id) = (SELECT array_agg(id ORDER BY id) FROM (SELECT id FROM ss1 ORDER BY id LIMIT 100) f)
  AS ordered_matches
FROM (SELECT id FROM sqlreg.tss TABLESAMPLE SYSTEM (25) REPEATABLE (3) ORDER BY id LIMIT 100) o;

-- The scan reads only the sampled row groups.
CREATE FUNCTION sqlreg.ts_row_groups(query text) RETURNS TABLE (read bigint, total bigint) LANGUAGE plpgsql AS $$
DECLARE line text;
BEGIN
  read := 0; total := 0;
  FOR line IN EXECUTE 'EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF) ' || query LOOP
    IF line ~ 'Row Groups Read:' THEN read := read + substring(line from '(\d+)\s*$')::bigint; END IF;
    IF line ~ 'Row Groups Total:' THEN total := total + substring(line from '(\d+)\s*$')::bigint; END IF;
  END LOOP;
  RETURN NEXT;
END $$;
SELECT total AS row_groups_total, read BETWEEN 8 AND 35 AS reads_about_a_quarter
FROM sqlreg.ts_row_groups('SELECT count(*) FROM sqlreg.tss TABLESAMPLE SYSTEM (25) REPEATABLE (3)');
SELECT read = total AS bernoulli_reads_all
FROM sqlreg.ts_row_groups('SELECT count(*) FROM sqlreg.tss TABLESAMPLE BERNOULLI (25) REPEATABLE (3)');
-- A percentage known only when the scan runs is sampled row by row (like BERNOULLI).
SELECT read = total AS parameter_reads_all
FROM sqlreg.ts_row_groups('SELECT count(*) FROM sqlreg.tss TABLESAMPLE SYSTEM ((SELECT 25::real)) REPEATABLE (3)');
SELECT count(*) AS parameter_matches_bernoulli FROM (
  (SELECT id FROM sqlreg.tss TABLESAMPLE SYSTEM ((SELECT 25::real)) REPEATABLE (3)
   EXCEPT SELECT id FROM sqlreg.tss TABLESAMPLE BERNOULLI (25) REPEATABLE (3))
  UNION ALL
  (SELECT id FROM sqlreg.tss TABLESAMPLE BERNOULLI (25) REPEATABLE (3)
   EXCEPT SELECT id FROM sqlreg.tss TABLESAMPLE SYSTEM ((SELECT 25::real)) REPEATABLE (3))
) d;
-- Without REPEATABLE each run picks its own row groups.
\o /dev/null
CREATE TEMP TABLE sr1 AS SELECT id FROM sqlreg.tss TABLESAMPLE SYSTEM (50);
CREATE TEMP TABLE sr2 AS SELECT id FROM sqlreg.tss TABLESAMPLE SYSTEM (50);
\o
SELECT count(*) > 0 AS system_runs_differ FROM (SELECT id FROM sr1 EXCEPT SELECT id FROM sr2) d;

-- Once the hot versions are flushed, the updated and deleted keys have two cold versions. SYSTEM
-- still reads only the sampled row groups (since 2026-12-27; before, every row group, sampled row
-- by row), plus the newer row groups that may hold a newer version of a sampled key, which are
-- read as delete markers only: a key is in the sample when the row group holding its newest
-- version is. Keys never updated keep their row group, so they are sampled exactly as before.
SELECT sqlreg.flush_table('sqlreg.tss'::regclass) IS NOT NULL AS tss_hot_flushed;
SELECT read < total AS overlapping_reads_fewer
FROM sqlreg.ts_row_groups('SELECT count(*) FROM sqlreg.tss TABLESAMPLE SYSTEM (25) REPEATABLE (3)');
\o /dev/null
CREATE TEMP TABLE ss2 AS SELECT id, v FROM sqlreg.tss TABLESAMPLE SYSTEM (25) REPEATABLE (3);
\o
SELECT count(*) = count(DISTINCT id) AS keys_unique_after_flush,
       count(*) FILTER (WHERE v <> CASE WHEN id % 20 = 0 THEN 'hot' ELSE 'cold' END) AS stale_after_flush,
       count(*) FILTER (WHERE id % 40 = 1) AS deleted_after_flush
FROM ss2;
SELECT count(*) AS unchanged_keys_differences FROM (
  (SELECT id FROM ss1 WHERE v = 'cold' EXCEPT SELECT id FROM ss2 WHERE v = 'cold')
  UNION ALL
  (SELECT id FROM ss2 WHERE v = 'cold' EXCEPT SELECT id FROM ss1 WHERE v = 'cold')
) d;
SELECT count(*) AS repeatable_after_flush_differences FROM (
  (SELECT id FROM ss2 EXCEPT SELECT id FROM sqlreg.tss TABLESAMPLE SYSTEM (25) REPEATABLE (3))
  UNION ALL
  (SELECT id FROM sqlreg.tss TABLESAMPLE SYSTEM (25) REPEATABLE (3) EXCEPT SELECT id FROM ss2)
) d;
SELECT array_agg(id ORDER BY id) = (SELECT array_agg(id ORDER BY id) FROM (SELECT id FROM ss2 ORDER BY id LIMIT 100) f)
  AS ordered_matches_after_flush
FROM (SELECT id FROM sqlreg.tss TABLESAMPLE SYSTEM (25) REPEATABLE (3) ORDER BY id LIMIT 100) o;
SELECT count(*) AS system_100_after_flush FROM sqlreg.tss TABLESAMPLE SYSTEM (100);
SELECT count(*) AS system_0_after_flush FROM sqlreg.tss TABLESAMPLE SYSTEM (0);

-- SYSTEM_ROWS (n) (tsm_system_rows; since 2026-12-27, refused before): n rows taken at random from
-- the current hot and cold rows (all of them when there are fewer), read through a sub-query
-- ordered by random() with LIMIT n. A partitioned table returns n rows from
-- each partition, as PostgreSQL does. (tss now has updated keys in two segments and 500 deleted.)
CREATE EXTENSION IF NOT EXISTS tsm_system_rows;
SELECT count(*) AS rows_10, count(DISTINCT id) AS distinct_10 FROM sqlreg.tss TABLESAMPLE SYSTEM_ROWS (10);
SELECT count(*) AS rows_0 FROM sqlreg.tss TABLESAMPLE SYSTEM_ROWS (0);
SELECT count(*) AS rows_more_than_the_table FROM sqlreg.tss TABLESAMPLE SYSTEM_ROWS (100000);
SELECT count(*) = count(DISTINCT id) AS rows_keys_unique,
       count(*) FILTER (WHERE v <> CASE WHEN id % 20 = 0 THEN 'hot' ELSE 'cold' END) AS rows_stale,
       count(*) FILTER (WHERE id % 40 = 1) AS rows_deleted
FROM sqlreg.tss TABLESAMPLE SYSTEM_ROWS (5000);
-- A WHERE clause applies to the n sampled rows, so fewer can match.
SELECT count(*) BETWEEN 1 AND 999 AS rows_then_filtered FROM sqlreg.tss TABLESAMPLE SYSTEM_ROWS (1000) WHERE id <= 10000;
\o /dev/null
CREATE TEMP TABLE sr3 AS SELECT id FROM sqlreg.tss TABLESAMPLE SYSTEM_ROWS (100);
CREATE TEMP TABLE sr4 AS SELECT id FROM sqlreg.tss TABLESAMPLE SYSTEM_ROWS (100);
\o
SELECT count(*) > 0 AS rows_runs_differ FROM (SELECT id FROM sr3 EXCEPT SELECT id FROM sr4) d;
SELECT tableoid::regclass AS partition, count(*) AS rows_per_partition
FROM sqlreg.tsp TABLESAMPLE SYSTEM_ROWS (10) GROUP BY 1 ORDER BY 1;
PREPARE rows_sample(bigint) AS SELECT count(*) AS prepared_rows FROM sqlreg.tss TABLESAMPLE SYSTEM_ROWS ($1);
EXECUTE rows_sample(12);
EXECUTE rows_sample(-1);
DEALLOCATE rows_sample;
TRUNCATE sqlreg.ts_copy;
INSERT INTO sqlreg.ts_copy SELECT * FROM sqlreg.tss TABLESAMPLE SYSTEM_ROWS (7);
SELECT count(*) AS rows_copied FROM sqlreg.ts_copy;
SELECT sqlreg.ts_plan('SELECT * FROM sqlreg.tss TABLESAMPLE SYSTEM_ROWS (10) WHERE v = ''hot''') AS plan;
SELECT sqlreg.ts_plan('SELECT * FROM sqlreg.tsp TABLESAMPLE SYSTEM_ROWS (10)') AS plan;
-- PostgreSQL's argument errors.
SELECT count(*) FROM sqlreg.tss TABLESAMPLE SYSTEM_ROWS (-1);
SELECT count(*) FROM sqlreg.tss TABLESAMPLE SYSTEM_ROWS (NULL);
SELECT count(*) FROM sqlreg.tss TABLESAMPLE SYSTEM_ROWS (5) REPEATABLE (1);

-- With a constant n, the scan first reads a SYSTEM sample sized for about 2n rows (since
-- 2026-12-27): SYSTEM_ROWS (10) of tss's 19500 rows opens only a few row groups.
SELECT read < total / 2 AS rows_reads_a_sample
FROM sqlreg.ts_row_groups('SELECT count(*) FROM sqlreg.tss TABLESAMPLE SYSTEM_ROWS (10)');
-- When the estimate is too high and the sample returns fewer than n rows, the scan reads every row
-- again, leaving out those already returned. tsr has 20000 cold rows, 18000 of them deleted since.
CREATE TABLE sqlreg.tsr (id int PRIMARY KEY, v text NOT NULL);
INSERT INTO sqlreg.tsr SELECT g, 'cold' FROM generate_series(1, 20000) g;
SELECT koldstore.manage_table(
  table_name => 'sqlreg.tsr'::regclass, storage => 'sqlreg_fs', hot_row_limit => 1, min_flush_rows => 1,
  max_rows_per_file => 5000, parquet_row_group_size => 250, migration_order_by => 'id', auto_flush => false
) IS NOT NULL AS tsr_managed;
SELECT koldstore.wait_for_async_mirror() IS NOT NULL AS tsr_caught_up;
SELECT sqlreg.flush_table('sqlreg.tsr'::regclass) IS NOT NULL AS tsr_flushed;
SET koldstore.hydrate_on_write = on;
SET koldstore.guard_scan_writes = off;
SET koldstore.max_hydrate_rows = 20000;
DELETE FROM sqlreg.tsr WHERE id > 2000;
RESET koldstore.max_hydrate_rows;
RESET koldstore.guard_scan_writes;
RESET koldstore.hydrate_on_write;
SELECT koldstore.wait_for_async_mirror() IS NOT NULL AS tsr_caught_up_again;
SELECT count(*) AS tsr_live FROM sqlreg.tsr;
SELECT count(*) AS short_sample_rows, count(DISTINCT id) AS short_sample_distinct,
       count(*) FILTER (WHERE id > 2000) AS short_sample_deleted
FROM sqlreg.tsr TABLESAMPLE SYSTEM_ROWS (1500);
SELECT read = total AS short_sample_second_pass_reads_all
FROM sqlreg.ts_row_groups('SELECT count(*) FROM sqlreg.tsr TABLESAMPLE SYSTEM_ROWS (1500)');
SELECT count(*) AS all_live_rows FROM sqlreg.tsr TABLESAMPLE SYSTEM_ROWS (3000);
-- Rescanned (the inner side of a nested loop), each pass starts anew.
SET enable_hashjoin = off; SET enable_mergejoin = off; SET enable_material = off;
SELECT g, (SELECT count(*) FROM (SELECT id FROM sqlreg.tsr TABLESAMPLE SYSTEM_ROWS (1500) WHERE id > g - g) s) AS per_row
FROM generate_series(1, 2) g;
RESET enable_hashjoin; RESET enable_mergejoin; RESET enable_material;
-- An n that is not a constant (since 2026-12-27; every row was read before) is evaluated when the
-- scan starts: a parameter of a generic plan, a stable function.
SET plan_cache_mode = force_generic_plan;
PREPARE rows_param(bigint) AS
  SELECT count(*) AS param_rows, count(DISTINCT id) AS param_distinct FROM sqlreg.tss TABLESAMPLE SYSTEM_ROWS ($1);
EXECUTE rows_param(10);
EXECUTE rows_param(0);
EXECUTE rows_param(-1);
SELECT read < total / 2 AS param_reads_a_sample FROM sqlreg.ts_row_groups('EXECUTE rows_param(10)');
PREPARE tsr_param(bigint) AS
  SELECT count(*) AS param_short_rows, count(DISTINCT id) AS param_short_distinct,
         count(*) FILTER (WHERE id > 2000) AS param_short_deleted
  FROM sqlreg.tsr TABLESAMPLE SYSTEM_ROWS ($1);
EXECUTE tsr_param(1500);
DEALLOCATE rows_param;
DEALLOCATE tsr_param;
RESET plan_cache_mode;
SET sqlreg.sample_rows = '12';
SELECT count(*) AS setting_rows
FROM sqlreg.tss TABLESAMPLE SYSTEM_ROWS (current_setting('sqlreg.sample_rows')::bigint);
SELECT read < total / 2 AS setting_reads_a_sample
FROM sqlreg.ts_row_groups('SELECT count(*) FROM sqlreg.tss TABLESAMPLE SYSTEM_ROWS (current_setting(''sqlreg.sample_rows'')::bigint)');
RESET sqlreg.sample_rows;
-- An n taken from an outer row is not known when the scan starts: every row is read. Before
-- 2026-12-27 it failed (plan should not reference subplan's variable).
SELECT g, (SELECT count(*) FROM sqlreg.tss TABLESAMPLE SYSTEM_ROWS (g)) AS outer_rows
FROM generate_series(1, 3) g;
SELECT g, (SELECT count(*) FROM sqlreg.tsr TABLESAMPLE SYSTEM_ROWS (g * 1000)) AS outer_short_rows
FROM generate_series(1, 3) g;
-- A parent samples each of its tables in two passes as well (since 2026-12-27; read whole before).
CREATE TABLE sqlreg.tspl (id int PRIMARY KEY, v text NOT NULL) PARTITION BY RANGE (id);
CREATE TABLE sqlreg.tspl_1 PARTITION OF sqlreg.tspl FOR VALUES FROM (1) TO (10001);
CREATE TABLE sqlreg.tspl_2 PARTITION OF sqlreg.tspl FOR VALUES FROM (10001) TO (20001);
INSERT INTO sqlreg.tspl SELECT g, 'cold' FROM generate_series(1, 20000) g;
SELECT koldstore.manage_table(
  table_name => 'sqlreg.tspl'::regclass, storage => 'sqlreg_fs', hot_row_limit => 1, min_flush_rows => 1,
  max_rows_per_file => 5000, parquet_row_group_size => 250, migration_order_by => 'id', auto_flush => false
) IS NOT NULL AS tspl_managed;
SELECT koldstore.wait_for_async_mirror() IS NOT NULL AS tspl_caught_up;
SELECT sqlreg.flush_table('sqlreg.tspl_1'::regclass) IS NOT NULL AS tspl_1_flushed;
SELECT sqlreg.flush_table('sqlreg.tspl_2'::regclass) IS NOT NULL AS tspl_2_flushed;
SELECT tableoid::regclass AS partition, count(*) AS parent_rows, count(DISTINCT id) AS parent_distinct
FROM sqlreg.tspl TABLESAMPLE SYSTEM_ROWS (10) GROUP BY 1 ORDER BY 1;
SELECT total AS parent_row_groups_total, read < total / 2 AS parent_reads_a_sample
FROM sqlreg.ts_row_groups('SELECT count(*) FROM sqlreg.tspl TABLESAMPLE SYSTEM_ROWS (10)');
SET plan_cache_mode = force_generic_plan;
PREPARE parent_param(bigint) AS
  SELECT tableoid::regclass AS partition, count(*) AS parent_param_rows FROM sqlreg.tspl TABLESAMPLE SYSTEM_ROWS ($1)
  GROUP BY 1 ORDER BY 1;
EXECUTE parent_param(7);
SELECT read < total / 2 AS parent_param_reads_a_sample FROM sqlreg.ts_row_groups('EXECUTE parent_param(7)');
DEALLOCATE parent_param;
RESET plan_cache_mode;
SELECT g, (SELECT count(*) FROM sqlreg.tspl TABLESAMPLE SYSTEM_ROWS (g)) AS parent_outer_rows
FROM generate_series(1, 2) g;

-- tableoid of a managed table read through a sub-query (a sampled one, or a source of a statement
-- that writes): the table's OID, or each row's partition for a parent. Before 2026-12-27 it read 0
-- in a SYSTEM_ROWS sample and failed in a WHERE clause of an INSERT ... SELECT.
SELECT tableoid::regclass AS sampled_table, count(*) FROM sqlreg.tss TABLESAMPLE SYSTEM_ROWS (3) GROUP BY 1;
SELECT g, t.tableoid::regclass AS outer_joined
FROM generate_series(1, 2) g LEFT JOIN sqlreg.tss t TABLESAMPLE SYSTEM_ROWS (1) ON g = 1 ORDER BY g;
CREATE TABLE sqlreg.ts_sources (id int, src regclass);
INSERT INTO sqlreg.ts_sources SELECT id, tableoid FROM sqlreg.tss WHERE tableoid = 'sqlreg.tss'::regclass AND id <= 3;
INSERT INTO sqlreg.ts_sources SELECT id, tableoid FROM sqlreg.tsp WHERE tableoid = 'sqlreg.tsp_1'::regclass AND id <= 2;
INSERT INTO sqlreg.ts_sources SELECT id, tableoid FROM sqlreg.tsp WHERE id IN (5, 1500);
SELECT src, array_agg(id ORDER BY id) AS ids FROM sqlreg.ts_sources GROUP BY 1 ORDER BY 1;
UPDATE sqlreg.ts_sources s SET src = 'sqlreg.tsp'::regclass FROM sqlreg.tsp t
WHERE t.id = s.id AND t.tableoid = 'sqlreg.tsp_2'::regclass;
SELECT src, array_agg(id ORDER BY id) AS ids FROM sqlreg.ts_sources GROUP BY 1 ORDER BY 1;
-- A parent's tableoid together with a whole-row reference (refused before 2026-12-27).
SELECT count(t) AS whole_rows, count(DISTINCT t.tableoid) AS whole_row_tables FROM sqlreg.tsp t TABLESAMPLE SYSTEM_ROWS (1);
-- Row locks of a sample are refused, as in any read of cold data (dropped without a word before
-- 2026-12-27).
SELECT id FROM sqlreg.tss TABLESAMPLE SYSTEM_ROWS (2) FOR UPDATE;
-- Other system columns are refused there, as in any read of cold data (before 2026-12-27 they
-- crashed the server while the query was planned).
SELECT ctid FROM sqlreg.tss TABLESAMPLE SYSTEM_ROWS (2);
SELECT xmin FROM sqlreg.tsp TABLESAMPLE SYSTEM_ROWS (2);
INSERT INTO sqlreg.ts_sources SELECT id, tableoid FROM sqlreg.tsp WHERE ctid IS NOT NULL;
