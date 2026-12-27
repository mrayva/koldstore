-- koldstore.analyze_table on a partitioned table, and the row-group sample of cold rows.
-- Before 2026-12-26 a partitioned table could not be analyzed: statistics were kept per managed
-- partition only, so a read of the parent as a whole (GROUP BY, DISTINCT, joins on it) was
-- estimated from the parent's hot-only inherited statistics, or from defaults. And every analysis
-- read every cold row; now a table with enough cold row groups is sampled by reading a share of
-- them.

\set VERBOSITY terse
\set ON_ERROR_STOP off

CREATE FUNCTION sqlreg.estimate(query text) RETURNS numeric LANGUAGE plpgsql AS $$
DECLARE plan jsonb;
BEGIN
  EXECUTE 'EXPLAIN (FORMAT JSON) ' || query INTO plan;
  RETURN (plan -> 0 -> 'Plan' ->> 'Plan Rows')::numeric;
END $$;

CREATE FUNCTION sqlreg.statistics_tables() RETURNS bigint LANGUAGE sql AS $$
  SELECT count(*) FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
  WHERE n.nspname = 'koldstore_stats' AND c.relkind = 'r'
$$;

-- Three managed partitions of 10000 rows; `day` has 1000 values in each and 3000 in all.
CREATE TABLE sqlreg.csp (id int PRIMARY KEY, day int NOT NULL, kind text NOT NULL) PARTITION BY RANGE (id);
CREATE TABLE sqlreg.csp_1 PARTITION OF sqlreg.csp FOR VALUES FROM (1) TO (10001);
CREATE TABLE sqlreg.csp_2 PARTITION OF sqlreg.csp FOR VALUES FROM (10001) TO (20001);
CREATE TABLE sqlreg.csp_3 PARTITION OF sqlreg.csp FOR VALUES FROM (20001) TO (30001);
INSERT INTO sqlreg.csp SELECT g, (g - 1) / 10, 'k' || (g % 4) FROM generate_series(1, 30000) g;
SELECT koldstore.manage_table(
  table_name => 'sqlreg.csp'::regclass, storage => 'sqlreg_fs', hot_row_limit => 1, min_flush_rows => 1,
  max_rows_per_file => 5000, migration_order_by => 'id', auto_flush => false
) IS NOT NULL AS csp_managed;
SELECT koldstore.wait_for_async_mirror() IS NOT NULL AS csp_caught_up;
SELECT sqlreg.flush_table('sqlreg.csp_1'::regclass) IS NOT NULL AS csp_1_flushed;
SELECT sqlreg.flush_table('sqlreg.csp_2'::regclass) IS NOT NULL AS csp_2_flushed;
SELECT sqlreg.flush_table('sqlreg.csp_3'::regclass) IS NOT NULL AS csp_3_flushed;
-- A fourth partition that is not managed, with 500 rows of 50 new days.
SELECT koldstore.set_partition_auto_manage('sqlreg.csp'::regclass, false) AS auto_manage_paused;
CREATE TABLE sqlreg.csp_4 PARTITION OF sqlreg.csp FOR VALUES FROM (30001) TO (40001);
INSERT INTO sqlreg.csp SELECT g, (g - 1) / 10, 'k' || (g % 4) FROM generate_series(30001, 30500) g;
ANALYZE sqlreg.csp;
SELECT (koldstore.table_status('sqlreg.csp'::regclass) ->> 'cold_row_count')::int AS csp_cold_rows;

-- Before: the parent's inherited statistics come from hot rows only.
SELECT sqlreg.estimate('SELECT day, count(*) FROM sqlreg.csp GROUP BY day') < 1000 AS parent_groups_from_hot_rows;

-- Every managed partition is analyzed, then the parent from all four.
SELECT r ->> 'table' AS analyzed, r ->> 'leaf_partitions' AS leaf_partitions,
       jsonb_array_length(r -> 'partitions') AS partitions_analyzed,
       (SELECT string_agg(p ->> 'table', ', ' ORDER BY p ->> 'table') FROM jsonb_array_elements(r -> 'partitions') p) AS partitions,
       -- 30500 rows; measured from a random sample, so allow its noise.
       (r ->> 'estimated_rows')::numeric BETWEEN 30200 AND 30800 AS estimated_rows_about_30500
FROM koldstore.analyze_table('sqlreg.csp'::regclass) r;
SELECT sqlreg.statistics_tables() AS statistics_tables;
SELECT sqlreg.estimate('SELECT day, count(*) FROM sqlreg.csp GROUP BY day') BETWEEN 2500 AND 3600 AS parent_groups_about_3050;
SELECT sqlreg.estimate('SELECT DISTINCT kind FROM sqlreg.csp') AS parent_distinct_kind;
SELECT sqlreg.estimate('SELECT day, count(*) FROM sqlreg.csp_2 GROUP BY day') BETWEEN 800 AND 1200 AS partition_groups_about_1000;
SELECT sqlreg.estimate('SELECT * FROM sqlreg.csp WHERE kind = ''k1''') BETWEEN 6500 AND 8800 AS parent_kind_about_quarter;
-- ONLY the parent reads no rows; its statistics are for the parent with its partitions.
SELECT sqlreg.estimate('SELECT day, count(*) FROM ONLY sqlreg.csp GROUP BY day') <= 1 AS only_parent_untouched;
SELECT count(*) AS parent_rows, count(DISTINCT day) AS parent_days FROM sqlreg.csp;
SELECT count(*) AS refresh_rows FROM koldstore.table_statistics
WHERE table_oid IN ('sqlreg.csp'::regclass, 'sqlreg.csp_1'::regclass, 'sqlreg.csp_2'::regclass, 'sqlreg.csp_3'::regclass);

-- The parent's statistics survive the orphan sweep of a later analysis.
SELECT koldstore.analyze_table('sqlreg.csp_1'::regclass) IS NOT NULL AS csp_1_reanalyzed;
SELECT sqlreg.statistics_tables() AS statistics_tables_after_sweep;

-- Clearing the parent clears its partitions too.
SELECT koldstore.clear_table_statistics('sqlreg.csp'::regclass) AS cleared;
SELECT sqlreg.statistics_tables() AS statistics_tables_after_clear;
SELECT sqlreg.estimate('SELECT day, count(*) FROM sqlreg.csp GROUP BY day') < 1000 AS parent_groups_from_hot_rows_again;

-- DROP TABLE takes the parent's statistics with it.
SELECT koldstore.analyze_table('sqlreg.csp'::regclass) IS NOT NULL AS reanalyzed;
SELECT sqlreg.statistics_tables() AS statistics_tables_before_drop;
DROP TABLE sqlreg.csp;
SELECT sqlreg.statistics_tables() AS statistics_tables_after_drop;
SELECT count(*) AS refresh_rows_after_drop FROM koldstore.table_statistics;

-- A partitioned table without managed partitions is refused.
CREATE TABLE sqlreg.csp_plain (id int PRIMARY KEY) PARTITION BY RANGE (id);
CREATE TABLE sqlreg.csp_plain_1 PARTITION OF sqlreg.csp_plain FOR VALUES FROM (1) TO (100);
SELECT koldstore.analyze_table('sqlreg.csp_plain'::regclass);
DROP TABLE sqlreg.csp_plain;

-- Row-group sample: 60000 cold rows in 600 row groups of 100; 30000 of them since updated (now
-- hot), and 20000 new hot rows. Live rows: 30000 'cold', 30000 'updated', 20000 'hot'.
CREATE TABLE sqlreg.css (id int PRIMARY KEY, kind text NOT NULL, grp int NOT NULL);
INSERT INTO sqlreg.css SELECT g, 'cold', g % 50 FROM generate_series(1, 60000) g;
SELECT koldstore.manage_table(
  table_name => 'sqlreg.css'::regclass, storage => 'sqlreg_fs', hot_row_limit => 1, min_flush_rows => 1,
  max_rows_per_file => 20000, migration_order_by => 'id', auto_flush => false, parquet_row_group_size => 100
) IS NOT NULL AS css_managed;
SELECT koldstore.wait_for_async_mirror() IS NOT NULL AS css_caught_up;
SELECT sqlreg.flush_table('sqlreg.css'::regclass) IS NOT NULL AS css_flushed;
SET koldstore.hydrate_on_write = on;
UPDATE sqlreg.css SET kind = 'updated' WHERE id BETWEEN 1 AND 5000;
UPDATE sqlreg.css SET kind = 'updated' WHERE id BETWEEN 5001 AND 10000;
UPDATE sqlreg.css SET kind = 'updated' WHERE id BETWEEN 10001 AND 15000;
UPDATE sqlreg.css SET kind = 'updated' WHERE id BETWEEN 15001 AND 20000;
UPDATE sqlreg.css SET kind = 'updated' WHERE id BETWEEN 20001 AND 25000;
UPDATE sqlreg.css SET kind = 'updated' WHERE id BETWEEN 25001 AND 30000;
RESET koldstore.hydrate_on_write;
INSERT INTO sqlreg.css SELECT g, 'hot', g % 50 FROM generate_series(60001, 80000) g;
SELECT kind, count(*) FROM sqlreg.css GROUP BY kind ORDER BY kind;

-- The row estimate counts every cold version (110000), so 800 asked for is about 580 of the 80000
-- live rows, from about 88 of the 600 row groups; every live row equally likely, and no cold
-- version of an updated row. Each row group holds 100 consecutive ids, so it is all 'cold' or
-- all superseded: the 'cold' share varies with the groups drawn, hence the wide bounds.
SELECT r ->> 'row_group_sample' AS row_group_sample, (r ->> 'cold_row_groups')::int AS cold_row_groups,
       (r ->> 'cold_row_groups_read')::int BETWEEN 75 AND 100 AS read_about_88_groups,
       (r ->> 'sampled_rows')::int BETWEEN 450 AND 720 AS sampled_about_580
FROM koldstore.analyze_table('sqlreg.css'::regclass, 800) r;
CREATE FUNCTION sqlreg.kind_share(value text) RETURNS numeric LANGUAGE sql AS $$
  SELECT s.f::numeric FROM pg_stats p,
         unnest(p.most_common_vals::text::text[], p.most_common_freqs) AS s(v, f)
  WHERE p.schemaname = 'koldstore_stats' AND p.tablename = 's' || 'sqlreg.css'::regclass::oid
    AND p.attname = 'kind' AND s.v = value
$$;
SELECT sqlreg.kind_share('cold') BETWEEN 0.25 AND 0.50 AS cold_share_about_375,
       sqlreg.kind_share('updated') BETWEEN 0.27 AND 0.48 AS updated_share_about_375,
       sqlreg.kind_share('hot') BETWEEN 0.18 AND 0.32 AS hot_share_about_25;
SELECT sqlreg.estimate('SELECT DISTINCT grp FROM sqlreg.css') AS distinct_grp;
-- The sample is gone once the analysis ends, also in the same transaction.
BEGIN;
SELECT koldstore.analyze_table('sqlreg.css'::regclass, 800) IS NOT NULL AS analyzed_in_transaction;
SELECT count(*) AS rows_after_sample FROM sqlreg.css;
COMMIT;
SELECT count(*) AS rows_after_commit, count(DISTINCT grp) AS groups_after_commit FROM sqlreg.css;

-- A sample needing half the row groups or more reads every row.
SELECT r ->> 'row_group_sample' AS row_group_sample_for_big_sample,
       (r ->> 'cold_row_groups_read')::int AS groups_read_for_big_sample
FROM koldstore.analyze_table('sqlreg.css'::regclass, 20000) r;

-- The setting switches the row-group sample off: every row is read, same shares.
SET koldstore.cold_statistics_sample_row_groups = off;
SELECT r ? 'row_group_sample' AS row_group_sample_reported, (r ->> 'sampled_rows')::int BETWEEN 450 AND 720 AS sampled_about_580
FROM koldstore.analyze_table('sqlreg.css'::regclass, 800) r;
SELECT sqlreg.kind_share('cold') BETWEEN 0.30 AND 0.45 AS cold_share_about_375,
       sqlreg.kind_share('hot') BETWEEN 0.18 AND 0.32 AS hot_share_about_25;
RESET koldstore.cold_statistics_sample_row_groups;

DROP TABLE sqlreg.css;
SELECT sqlreg.statistics_tables() AS statistics_tables_at_end;
