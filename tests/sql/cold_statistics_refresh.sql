-- The maintenance worker refreshes statistics stored by koldstore.analyze_table() once the table
-- has changed enough (2026-12-25). Changes the cluster-wide settings for the duration of the case.

\set VERBOSITY terse
\set ON_ERROR_STOP off

ALTER SYSTEM SET koldstore.cold_statistics_refresh_threshold = 100;
ALTER SYSTEM SET koldstore.cold_statistics_refresh_scale_factor = 0;
ALTER SYSTEM SET koldstore.flush_check_interval_seconds = 1;
SELECT pg_reload_conf() AS reloaded;

CREATE FUNCTION sqlreg.csr_estimate(query text) RETURNS numeric LANGUAGE plpgsql AS $$
DECLARE plan jsonb;
BEGIN
  EXECUTE 'EXPLAIN (FORMAT JSON) ' || query INTO plan;
  RETURN (plan -> 0 -> 'Plan' ->> 'Plan Rows')::numeric;
END $$;
-- Waits up to 60 s for the statistics of `tab` to be analyzed after `since`.
CREATE FUNCTION sqlreg.csr_wait(tab regclass, since timestamptz) RETURNS boolean LANGUAGE plpgsql AS $$
BEGIN
  FOR i IN 1..120 LOOP
    IF EXISTS (SELECT 1 FROM koldstore.table_statistics WHERE table_oid = tab AND analyzed_at > since) THEN
      RETURN true;
    END IF;
    PERFORM pg_sleep(0.5);
  END LOOP;
  RETURN false;
END $$;

-- 1000 rows in 100 groups, all cold.
CREATE TABLE sqlreg.csr (id int PRIMARY KEY, grp int NOT NULL);
INSERT INTO sqlreg.csr SELECT g, g % 100 FROM generate_series(1, 1000) g;
SELECT koldstore.manage_table(
  table_name => 'sqlreg.csr'::regclass, storage => 'sqlreg_fs', hot_row_limit => 1, min_flush_rows => 1,
  max_rows_per_file => 5000, migration_order_by => 'id', auto_flush => false
) IS NOT NULL AS csr_managed;
SELECT koldstore.wait_for_async_mirror() IS NOT NULL AS csr_caught_up;
SELECT sqlreg.flush_table('sqlreg.csr'::regclass) IS NOT NULL AS csr_flushed;

-- This session's writes reach the activity counters the refresh compares only once it has been
-- idle (about a second later); publish them first, so they are not counted as later changes.
SELECT pg_stat_force_next_flush() IS NULL AS counters_published;
SELECT (koldstore.analyze_table('sqlreg.csr'::regclass, sample_rows => 50000)) ->> 'sampled_rows' AS sampled;
SELECT sample_rows, total_rows AS total_recorded, change_count >= 0 AS changes_recorded
FROM koldstore.table_statistics WHERE table_oid = 'sqlreg.csr'::regclass;
SELECT sqlreg.csr_estimate('SELECT grp, count(*) FROM sqlreg.csr GROUP BY grp') AS groups_at_first;
SELECT analyzed_at AS first_analyzed FROM koldstore.table_statistics WHERE table_oid = 'sqlreg.csr'::regclass \gset

-- 50 changed rows: under the threshold of 100, left alone.
INSERT INTO sqlreg.csr SELECT g, g FROM generate_series(1001, 1050) g;
SELECT pg_sleep(4);
SELECT analyzed_at = :'first_analyzed' AS unchanged_under_threshold
FROM koldstore.table_statistics WHERE table_oid = 'sqlreg.csr'::regclass;

-- 500 more rows in 500 new groups: refreshed with the same sample size, and the planner sees them.
INSERT INTO sqlreg.csr SELECT g, g FROM generate_series(1051, 1550) g;
SELECT sqlreg.csr_wait('sqlreg.csr'::regclass, :'first_analyzed') AS refreshed;
SELECT sample_rows AS sample_kept, total_rows AS total_updated
FROM koldstore.table_statistics WHERE table_oid = 'sqlreg.csr'::regclass;
SELECT sqlreg.csr_estimate('SELECT grp, count(*) FROM sqlreg.csr GROUP BY grp') AS groups_after_refresh;

-- A statistics table without its row (as after a restore, which does not carry the rows) is
-- dropped by the next pass.
DELETE FROM koldstore.table_statistics WHERE table_oid = 'sqlreg.csr'::regclass;
DO $$ BEGIN
  FOR i IN 1..120 LOOP
    EXIT WHEN to_regclass('koldstore_stats.s' || 'sqlreg.csr'::regclass::oid) IS NULL;
    PERFORM pg_sleep(0.5);
  END LOOP;
END $$;
SELECT to_regclass('koldstore_stats.s' || 'sqlreg.csr'::regclass::oid) IS NULL AS orphan_dropped;
SELECT sqlreg.csr_estimate('SELECT grp, count(*) FROM sqlreg.csr GROUP BY grp') <= 600 AS back_to_hot_statistics;

-- clear_table_statistics removes the row too.
SELECT koldstore.analyze_table('sqlreg.csr'::regclass) IS NOT NULL AS analyzed_again;
SELECT count(*) AS rows_after_analyze FROM koldstore.table_statistics WHERE table_oid = 'sqlreg.csr'::regclass;
SELECT koldstore.clear_table_statistics('sqlreg.csr'::regclass) AS cleared;
SELECT count(*) AS rows_after_clear FROM koldstore.table_statistics WHERE table_oid = 'sqlreg.csr'::regclass;

-- Switched off, nothing is refreshed.
ALTER SYSTEM SET koldstore.cold_statistics_auto_refresh = off;
SELECT pg_reload_conf() AS reloaded_off;
SELECT koldstore.analyze_table('sqlreg.csr'::regclass) IS NOT NULL AS analyzed_for_off;
SELECT analyzed_at AS off_analyzed FROM koldstore.table_statistics WHERE table_oid = 'sqlreg.csr'::regclass \gset
INSERT INTO sqlreg.csr SELECT g, g FROM generate_series(2001, 2500) g;
SELECT pg_sleep(4);
SELECT analyzed_at = :'off_analyzed' AS not_refreshed_when_off
FROM koldstore.table_statistics WHERE table_oid = 'sqlreg.csr'::regclass;

DROP TABLE sqlreg.csr;
SELECT count(*) AS rows_after_drop FROM koldstore.table_statistics;
DROP FUNCTION sqlreg.csr_wait(regclass, timestamptz);
DROP FUNCTION sqlreg.csr_estimate(text);
ALTER SYSTEM RESET koldstore.cold_statistics_auto_refresh;
ALTER SYSTEM RESET koldstore.cold_statistics_refresh_threshold;
ALTER SYSTEM RESET koldstore.cold_statistics_refresh_scale_factor;
ALTER SYSTEM RESET koldstore.flush_check_interval_seconds;
SELECT pg_reload_conf() AS reset;
