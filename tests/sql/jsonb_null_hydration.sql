-- A jsonb column holding the JSON null literal stays distinct from SQL NULL through flush, cold
-- reads, hydration, a second flush and unmanage_table, also as a jsonb field inside a composite;
-- a json column keeps its exact text (whitespace, key order, duplicate keys).

\set VERBOSITY terse
\set ON_ERROR_STOP off

CREATE TYPE sqlreg.jn_t AS (a int, j jsonb);
CREATE TABLE sqlreg.jn (id bigint PRIMARY KEY, v jsonb, c sqlreg.jn_t, js json, n int);
INSERT INTO sqlreg.jn SELECT g,
  CASE g % 3 WHEN 0 THEN 'null'::jsonb WHEN 1 THEN NULL ELSE '{"k": null}'::jsonb END,
  ROW(g, CASE g % 3 WHEN 0 THEN 'null'::jsonb WHEN 1 THEN NULL ELSE '[null]'::jsonb END)::sqlreg.jn_t,
  CASE g % 3 WHEN 0 THEN ' null ' WHEN 1 THEN NULL ELSE '{ "b" : 1,  "a":[ 2 ], "b": 3 }' END::json, 0
FROM generate_series(1, 60) g;
CREATE TABLE sqlreg.jn_ctl AS SELECT * FROM sqlreg.jn;

SELECT koldstore.manage_table(
  table_name => 'sqlreg.jn'::regclass, storage => 'sqlreg_fs', hot_row_limit => 5,
  min_flush_rows => 1, max_rows_per_file => 20, migration_order_by => 'id', auto_flush => false
) IS NOT NULL AS jn_managed;
SELECT sqlreg.flush_table('sqlreg.jn'::regclass) IS NOT NULL AS jn_flushed;

SELECT id, v IS NULL AS v_sql_null, v::text, (c).j IS NULL AS cj_sql_null, (c).j::text, js::text
FROM sqlreg.jn WHERE id <= 3 ORDER BY id;
SELECT count(*) AS cold_differs FROM sqlreg.jn a JOIN sqlreg.jn_ctl b USING (id)
WHERE a.v IS DISTINCT FROM b.v OR (a.c).j IS DISTINCT FROM (b.c).j OR a.js::text IS DISTINCT FROM b.js::text;

SET koldstore.hydrate_on_write = on;
UPDATE sqlreg.jn SET n = 1 WHERE id <= 30;
UPDATE sqlreg.jn_ctl SET n = 1 WHERE id <= 30;
RESET koldstore.hydrate_on_write;
SELECT count(*) AS hydrated_differs FROM sqlreg.jn a JOIN sqlreg.jn_ctl b USING (id)
WHERE a.v IS DISTINCT FROM b.v OR (a.c).j IS DISTINCT FROM (b.c).j OR a.js::text IS DISTINCT FROM b.js::text OR a.n IS DISTINCT FROM b.n;

SELECT koldstore.wait_for_async_mirror() IS NOT NULL AS mirror_caught_up;
SELECT sqlreg.flush_table('sqlreg.jn'::regclass, true) IS NOT NULL AS jn_reflushed;
SELECT count(*) AS reflushed_differs FROM sqlreg.jn a JOIN sqlreg.jn_ctl b USING (id)
WHERE a.v IS DISTINCT FROM b.v OR (a.c).j IS DISTINCT FROM (b.c).j OR a.js::text IS DISTINCT FROM b.js::text OR a.n IS DISTINCT FROM b.n;
SELECT count(*) FILTER (WHERE v = 'null'::jsonb) AS json_nulls, count(*) FILTER (WHERE v IS NULL) AS sql_nulls FROM sqlreg.jn;
SELECT koldstore.unmanage_table('sqlreg.jn'::regclass, true, true) IS NOT NULL AS jn_unmanaged;
SELECT count(*) AS unmanaged_differs FROM sqlreg.jn a JOIN sqlreg.jn_ctl b USING (id)
WHERE a.v IS DISTINCT FROM b.v OR (a.c).j IS DISTINCT FROM (b.c).j OR a.js::text IS DISTINCT FROM b.js::text OR a.n IS DISTINCT FROM b.n;
