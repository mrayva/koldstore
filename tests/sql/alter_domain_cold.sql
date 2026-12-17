-- ALTER DOMAIN ... ADD CONSTRAINT / VALIDATE CONSTRAINT / SET NOT NULL validates heap rows only.
-- Since 2026-12-17 every managed column of the domain (or of a domain over it) is checked
-- through the merged hot+cold view as well, and the ALTER DOMAIN is rolled back on a violation.

\set ON_ERROR_STOP off
\set VERBOSITY terse
CREATE DOMAIN sqlreg.posint AS int;
CREATE DOMAIN sqlreg.code AS text;
CREATE DOMAIN sqlreg.code2 AS sqlreg.code;
CREATE TABLE sqlreg.d (id bigint PRIMARY KEY, n sqlreg.posint, c sqlreg.code2);
INSERT INTO sqlreg.d SELECT g, CASE WHEN g = 3 THEN -3 ELSE g END, CASE WHEN g = 5 THEN NULL ELSE 'c' || g END FROM generate_series(1, 40) g;
SELECT koldstore.manage_table(table_name => 'sqlreg.d'::regclass, storage => 'sqlreg_fs', hot_row_limit => 2,
  min_flush_rows => 1, max_rows_per_file => 10, migration_order_by => 'id', auto_flush => false) IS NOT NULL AS managed;
SELECT koldstore.wait_for_async_mirror() IS NOT NULL AS caught_up;
SELECT sqlreg.flush_table('sqlreg.d'::regclass) IS NOT NULL AS flushed;
SELECT koldstore.wait_for_async_mirror() IS NOT NULL AS fenced;
SELECT (s->>'hot_rows')::int AS hot, (s->>'cold_row_count')::int AS cold FROM koldstore.table_status('sqlreg.d') s;
-- 1. CHECK violated by cold row 3 (n = -3): refuse
ALTER DOMAIN sqlreg.posint ADD CONSTRAINT posint_pos CHECK (VALUE > 0);
-- 2. NOT NULL on a nested domain, violated by cold row 5: refuse
ALTER DOMAIN sqlreg.code SET NOT NULL;
-- 3. CHECK on a nested domain that every row satisfies: ok
ALTER DOMAIN sqlreg.code ADD CONSTRAINT code_c CHECK (VALUE LIKE 'c%');
-- 4. NOT VALID is not checked: ok
ALTER DOMAIN sqlreg.posint ADD CONSTRAINT posint_pos2 CHECK (VALUE > 0) NOT VALID;
-- 5. VALIDATE of it, violated by cold rows: refuse
ALTER DOMAIN sqlreg.posint VALIDATE CONSTRAINT posint_pos2;
SELECT conname, convalidated FROM pg_constraint WHERE contypid IN ('sqlreg.posint'::regtype, 'sqlreg.code'::regtype) ORDER BY 1;
-- 6. ADD NOT NULL spelling, violated by cold row 5: refuse
ALTER DOMAIN sqlreg.code ADD NOT NULL;
-- 7. once the violating cold row is gone, VALIDATE succeeds (purge_where, because delete_row
--    hydrates the row first, and the unvalidated constraint already rejects it as a new value)
SELECT koldstore.purge_where('sqlreg.d', 'id = 3') IS NOT NULL AS purged;
SELECT koldstore.wait_for_async_mirror() IS NOT NULL AS fenced_2;
SELECT count(*) AS d_rows_id_3 FROM sqlreg.d WHERE id = 3;
ALTER DOMAIN sqlreg.posint VALIDATE CONSTRAINT posint_pos2;
-- 8. a managed table with no cold data: PostgreSQL's own check still applies
CREATE DOMAIN sqlreg.small AS int;
CREATE TABLE sqlreg.h (id bigint PRIMARY KEY, v sqlreg.small);
INSERT INTO sqlreg.h VALUES (1, 50);
SELECT koldstore.manage_table(table_name => 'sqlreg.h'::regclass, storage => 'sqlreg_fs', hot_row_limit => 100,
  migration_order_by => 'id', auto_flush => false) IS NOT NULL AS h_managed;
ALTER DOMAIN sqlreg.small ADD CONSTRAINT small_lt CHECK (VALUE < 10);
ALTER DOMAIN sqlreg.small ADD CONSTRAINT small_lt CHECK (VALUE < 100);
SELECT conname, convalidated FROM pg_constraint
WHERE contypid IN ('sqlreg.posint'::regtype, 'sqlreg.code'::regtype, 'sqlreg.small'::regtype) ORDER BY 1;
