-- koldstore.analyze_table on a user-scoped table. Before 2026-12-26 it was refused ("its merged read
-- covers one scope at a time"). Like ANALYZE on a table with row-level security, the statistics now
-- cover every user's rows: the sample runs as the extension owner, which bypasses the scope policy,
-- so it reads every scope's hot rows and cold segments whatever koldstore.user_id is set to.
-- The table is smaller than ANALYZE's sample, so the statistics, and these checks, are exact.

\set VERBOSITY terse
\set ON_ERROR_STOP off

CREATE FUNCTION sqlreg.csu_estimate(query text) RETURNS numeric LANGUAGE plpgsql AS $$
DECLARE plan jsonb;
BEGIN
  EXECUTE 'EXPLAIN (FORMAT JSON) ' || query INTO plan;
  RETURN (plan -> 0 -> 'Plan' ->> 'Plan Rows')::numeric;
END $$;

-- 3000 rows: alice 1500, bob 1000, carol 500; grp has 200 values.
CREATE TABLE sqlreg.csu (id int PRIMARY KEY, owner text NOT NULL, grp int NOT NULL);
INSERT INTO sqlreg.csu
SELECT g, CASE WHEN g % 6 < 3 THEN 'alice' WHEN g % 6 < 5 THEN 'bob' ELSE 'carol' END, g % 200
FROM generate_series(1, 3000) g;
SELECT koldstore.manage_table(
  table_name => 'sqlreg.csu'::regclass, storage => 'sqlreg_fs', hot_row_limit => 1, min_flush_rows => 1,
  table_type => 'user', scope_column => 'owner', migration_order_by => 'id', auto_flush => false
) IS NOT NULL AS csu_managed;
SELECT koldstore.wait_for_async_mirror() IS NOT NULL AS csu_caught_up;
SELECT sqlreg.flush_table('sqlreg.csu'::regclass) IS NOT NULL AS csu_flushed;
SELECT count(DISTINCT scope_id) AS scopes_with_segments
FROM koldstore.cold_segments WHERE table_oid = 'sqlreg.csu'::regclass AND status = 'active';
ANALYZE sqlreg.csu;

-- Analyzed from one user's session: still every scope's rows.
SET koldstore.user_id = 'alice';
SELECT r ->> 'sampled_rows' AS sampled_rows, r ->> 'sample_fraction' AS sample_fraction
FROM koldstore.analyze_table('sqlreg.csu'::regclass) r;
RESET koldstore.user_id;
SELECT sqlreg.csu_estimate('SELECT DISTINCT owner FROM sqlreg.csu') AS distinct_owners;
SELECT sqlreg.csu_estimate('SELECT grp, count(*) FROM sqlreg.csu GROUP BY grp') AS groups;
SELECT sqlreg.csu_estimate($$SELECT * FROM sqlreg.csu WHERE owner = 'alice'$$) AS alice_rows;
SELECT sqlreg.csu_estimate($$SELECT * FROM sqlreg.csu WHERE owner = 'carol'$$) AS carol_rows;
SELECT sqlreg.csu_estimate('SELECT * FROM sqlreg.csu') AS all_rows;
SELECT cold_live_share FROM koldstore.table_statistics WHERE table_oid = 'sqlreg.csu'::regclass;

SELECT koldstore.clear_table_statistics('sqlreg.csu'::regclass) IS NOT NULL AS csu_cleared;
SELECT koldstore.wait_for_async_mirror() IS NOT NULL AS csu_caught_up_before_drop;
DROP TABLE sqlreg.csu;
DROP FUNCTION sqlreg.csu_estimate(text);
