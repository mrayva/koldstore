-- Row estimates for filtered scans over cold data (upstream #124). The cold side used to add
-- every active cold row to the estimate whatever the WHERE clause said. Now open ranges on a
-- column with cold min/max bounds (the key and indexed columns) are interpolated between those
-- bounds, and every other clause gets PostgreSQL's no-statistics default: the hot heap's
-- histogram describes the recent rows, not the cold ones.

\set ON_ERROR_STOP off
\set VERBOSITY terse

CREATE FUNCTION sqlreg.est_rows(query text) RETURNS bigint LANGUAGE plpgsql AS $$
DECLARE plan json;
BEGIN
  EXECUTE 'EXPLAIN (FORMAT JSON) ' || query INTO plan;
  RETURN (plan -> 0 -> 'Plan' ->> 'Plan Rows')::bigint;
END $$;

CREATE FUNCTION sqlreg.actual_rows(query text) RETURNS bigint LANGUAGE plpgsql AS $$
DECLARE n bigint;
BEGIN
  EXECUTE 'SELECT count(*) FROM (' || query || ') s' INTO n;
  RETURN n;
END $$;

CREATE TABLE sqlreg.est (id int PRIMARY KEY, n int, cat int, ts timestamptz);
CREATE INDEX ON sqlreg.est (n);
CREATE INDEX ON sqlreg.est (ts);
INSERT INTO sqlreg.est
  SELECT g, g, g % 50, timestamptz '2020-01-01 00:00+00' + g * interval '1 minute'
  FROM generate_series(1, 20000) g;
SELECT koldstore.manage_table(
  table_name => 'sqlreg.est'::regclass, storage => 'sqlreg_fs', hot_row_limit => 100,
  min_flush_rows => 1, max_rows_per_file => 5000, migration_order_by => 'id', auto_flush => false
) IS NOT NULL AS managed;
SELECT sqlreg.flush_table('sqlreg.est'::regclass) IS NOT NULL AS flushed;
SELECT koldstore.wait_for_async_mirror() IS NOT NULL AS fenced;
ANALYZE sqlreg.est;

-- All rows cold: the estimates are deterministic.
SELECT q AS query, sqlreg.est_rows(q) AS estimate, sqlreg.actual_rows(q) AS actual FROM (VALUES
  ('SELECT * FROM sqlreg.est'),
  ('SELECT * FROM sqlreg.est WHERE id < 2000'),
  ('SELECT * FROM sqlreg.est WHERE n > 15000'),
  ('SELECT * FROM sqlreg.est WHERE n BETWEEN 100 AND 199'),
  ('SELECT * FROM sqlreg.est WHERE n > 50000'),
  ('SELECT * FROM sqlreg.est WHERE ts < ''2020-01-04 00:00+00'''),
  ('SELECT * FROM sqlreg.est WHERE cat = 7'),
  ('SELECT * FROM sqlreg.est WHERE cat > 7'),
  ('SELECT * FROM sqlreg.est WHERE id = 5')
) v(q);

-- Recent rows hot, older rows cold, heap analyzed: an old range is estimated from the cold
-- bounds, although the hot histogram says almost nothing matches.
INSERT INTO sqlreg.est
  SELECT g, g, g % 50, timestamptz '2020-01-01 00:00+00' + g * interval '1 minute'
  FROM generate_series(20001, 22000) g;
ANALYZE sqlreg.est;
SELECT q AS query, a AS actual, e BETWEEN 0.9 * a AND 1.1 * a + 2 AS estimate_close
FROM (VALUES
  ('SELECT * FROM sqlreg.est WHERE ts < ''2020-01-04 00:00+00'''),
  ('SELECT * FROM sqlreg.est WHERE n > 21000'),
  ('SELECT * FROM sqlreg.est WHERE n BETWEEN 5000 AND 5099'),
  ('SELECT * FROM sqlreg.est')
) v(q), LATERAL (SELECT sqlreg.est_rows(q) AS e, sqlreg.actual_rows(q) AS a) r;
