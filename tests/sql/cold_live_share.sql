-- The planner's cold row count leaves out superseded cold versions once analyze_table has measured
-- the share still live. The stored count sums every active segment's rows: a cold row updated
-- after its flush and flushed again is stored twice until compaction. Before 2026-12-26 the planner
-- added the stored count as it was.

\set VERBOSITY terse
\set ON_ERROR_STOP off

CREATE FUNCTION sqlreg.clv_estimate(query text) RETURNS numeric LANGUAGE plpgsql AS $$
DECLARE plan jsonb;
BEGIN
  EXECUTE 'EXPLAIN (FORMAT JSON) ' || query INTO plan;
  RETURN (plan -> 0 -> 'Plan' ->> 'Plan Rows')::numeric;
END $$;

-- 40000 rows flushed cold, then 20000 of them updated and flushed again: 60000 stored cold
-- versions, 40000 live rows.
CREATE TABLE sqlreg.clv (id int PRIMARY KEY, kind text NOT NULL);
INSERT INTO sqlreg.clv SELECT g, 'cold' FROM generate_series(1, 40000) g;
SELECT koldstore.manage_table(
  table_name => 'sqlreg.clv'::regclass, storage => 'sqlreg_fs', hot_row_limit => 1, min_flush_rows => 1,
  max_rows_per_file => 20000, migration_order_by => 'id', auto_flush => false
) IS NOT NULL AS clv_managed;
SELECT koldstore.wait_for_async_mirror() IS NOT NULL AS clv_caught_up;
SELECT sqlreg.flush_table('sqlreg.clv'::regclass) IS NOT NULL AS clv_flushed;
SET koldstore.hydrate_on_write = on;
UPDATE sqlreg.clv SET kind = 'updated' WHERE id BETWEEN 1 AND 5000;
UPDATE sqlreg.clv SET kind = 'updated' WHERE id BETWEEN 5001 AND 10000;
UPDATE sqlreg.clv SET kind = 'updated' WHERE id BETWEEN 10001 AND 15000;
UPDATE sqlreg.clv SET kind = 'updated' WHERE id BETWEEN 15001 AND 20000;
RESET koldstore.hydrate_on_write;
SELECT koldstore.wait_for_async_mirror() IS NOT NULL AS clv_caught_up_again;
SELECT sqlreg.flush_table('sqlreg.clv'::regclass) IS NOT NULL AS clv_flushed_again;
-- The hot heap's own statistics, as autovacuum would leave them (a never-analyzed empty heap is
-- estimated at ten pages of rows).
ANALYZE sqlreg.clv;
SELECT count(*) AS live_rows, count(*) FILTER (WHERE kind = 'updated') AS updated FROM sqlreg.clv;
SELECT sum(row_count) BETWEEN 59990 AND 60000 AS about_60000_stored
FROM koldstore.cold_segments WHERE table_oid = 'sqlreg.clv'::regclass AND status = 'active' AND scope_key = '';

-- Never analyzed: the stored versions.
SELECT sqlreg.clv_estimate('SELECT * FROM sqlreg.clv') BETWEEN 57000 AND 63000 AS unanalyzed_about_60000;

-- A full read measures the share exactly: two thirds of the stored versions are live.
SELECT round((r ->> 'cold_live_share')::numeric, 2) AS full_share,
       (r ->> 'estimated_rows')::numeric::int BETWEEN 39990 AND 40010 AS full_estimated_40000
FROM koldstore.analyze_table('sqlreg.clv'::regclass, 100000) r;
SELECT round(cold_live_share::numeric, 2) AS recorded_share FROM koldstore.table_statistics
WHERE table_oid = 'sqlreg.clv'::regclass;
SELECT sqlreg.clv_estimate('SELECT * FROM sqlreg.clv') BETWEEN 38000 AND 42000 AS analyzed_about_40000;
-- A range of keys: the cold part is scaled too (half the keys, so about 20000).
SELECT sqlreg.clv_estimate('SELECT * FROM sqlreg.clv WHERE id > 20000') BETWEEN 15000 AND 25000 AS range_about_20000;

-- A sample of 3000 rows measures it within a few percent.
SELECT (r ->> 'cold_live_share')::numeric BETWEEN 0.60 AND 0.73 AS sampled_share_about_two_thirds
FROM koldstore.analyze_table('sqlreg.clv'::regclass, 3000) r;
SELECT sqlreg.clv_estimate('SELECT * FROM sqlreg.clv') BETWEEN 36000 AND 44000 AS sampled_about_40000;

-- Off with the statistics: the GUC, or clearing them.
SET koldstore.use_cold_statistics = off;
SELECT sqlreg.clv_estimate('SELECT * FROM sqlreg.clv') BETWEEN 57000 AND 63000 AS guc_off_about_60000;
RESET koldstore.use_cold_statistics;
SELECT koldstore.clear_table_statistics('sqlreg.clv'::regclass) AS cleared;
SELECT sqlreg.clv_estimate('SELECT * FROM sqlreg.clv') BETWEEN 57000 AND 63000 AS cleared_about_60000;
SELECT count(*) AS state_rows FROM koldstore.table_statistics WHERE table_oid = 'sqlreg.clv'::regclass;

-- An append-only table keeps a share of 1.
CREATE TABLE sqlreg.clv_append (id int PRIMARY KEY);
INSERT INTO sqlreg.clv_append SELECT generate_series(1, 20000);
SELECT koldstore.manage_table(
  table_name => 'sqlreg.clv_append'::regclass, storage => 'sqlreg_fs', hot_row_limit => 1, min_flush_rows => 1,
  migration_order_by => 'id', auto_flush => false
) IS NOT NULL AS append_managed;
SELECT koldstore.wait_for_async_mirror() IS NOT NULL AS append_caught_up;
SELECT sqlreg.flush_table('sqlreg.clv_append'::regclass) IS NOT NULL AS append_flushed;
ANALYZE sqlreg.clv_append;
SELECT round((r ->> 'cold_live_share')::numeric, 2) AS append_share
FROM koldstore.analyze_table('sqlreg.clv_append'::regclass, 100000) r;
SELECT sqlreg.clv_estimate('SELECT * FROM sqlreg.clv_append') BETWEEN 19000 AND 21000 AS append_about_20000;

SELECT koldstore.wait_for_async_mirror() IS NOT NULL AS caught_up_before_drop;
DROP TABLE sqlreg.clv_append;
DROP TABLE sqlreg.clv;
DROP FUNCTION sqlreg.clv_estimate(text);
