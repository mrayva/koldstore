-- TABLESAMPLE BERNOULLI / SYSTEM over hot + cold data (since 2026-12-27; refused before when cold
-- data could contribute). The merge scan keeps each row with probability percent / 100, decided by
-- a hash of its primary key and the seed, after hot rows have hidden their cold versions.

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

-- REPEATABLE returns the same sample on every run, and SYSTEM samples like BERNOULLI.
SELECT count(*) AS repeatable_differences FROM (
  (SELECT id FROM s1 EXCEPT SELECT id FROM sqlreg.ts TABLESAMPLE BERNOULLI (30) REPEATABLE (7))
  UNION ALL
  (SELECT id FROM sqlreg.ts TABLESAMPLE BERNOULLI (30) REPEATABLE (7) EXCEPT SELECT id FROM s1)
) d;
SELECT count(*) AS system_matches_bernoulli FROM (
  SELECT id FROM s1 EXCEPT SELECT id FROM sqlreg.ts TABLESAMPLE SYSTEM (30) REPEATABLE (7)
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
    IF line ~ '(Scan|Filter)' AND line !~ 'Scan Sources|Status|Hot Scan|Cold Scan|Mirror Scan' THEN
      RETURN NEXT line;
    END IF;
  END LOOP;
END $$;
SELECT sqlreg.ts_plan('SELECT * FROM sqlreg.ts TABLESAMPLE BERNOULLI (10) REPEATABLE (1)') AS plan;

-- PostgreSQL's argument errors.
SELECT count(*) FROM sqlreg.ts TABLESAMPLE BERNOULLI (150);
SELECT count(*) FROM sqlreg.ts TABLESAMPLE BERNOULLI (NULL);
SELECT count(*) FROM sqlreg.ts TABLESAMPLE BERNOULLI (10) REPEATABLE (NULL);

-- Other sample methods still refuse while cold data can contribute.
CREATE EXTENSION IF NOT EXISTS tsm_system_rows;
SELECT count(*) FROM sqlreg.ts TABLESAMPLE SYSTEM_ROWS (10);
