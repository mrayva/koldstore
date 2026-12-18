-- INSERT ... ON CONFLICT with koldstore.hydrate_on_write: the shapes added on 2026-12-18 --
-- data-modifying CTEs, partitioned parents with managed partitions, and arbiters other than the
-- primary key (plain, expression, none). The guards hydrate every cold row holding a conflicting
-- key or unique value and native conflict handling decides, so each result must match a plain
-- control table: the same returned rows, the same SQLSTATE, the same final contents.

\set ON_ERROR_STOP off
\set VERBOSITY terse
\pset footer off
SET koldstore.min_max_rows_per_file = 1;
SET koldstore.flush_execution = 'inline';
SET koldstore.hydrate_on_write = on;


CREATE TABLE sqlreg.u21 (id int PRIMARY KEY, email text NOT NULL UNIQUE, n int NOT NULL, note text);
CREATE UNIQUE INDEX u21_lower ON sqlreg.u21 (lower(note));
INSERT INTO sqlreg.u21 SELECT g, 'e' || g || '@x', g, 'Note' || g FROM generate_series(1, 40) g;
CREATE TABLE sqlreg.u21_ctl (LIKE sqlreg.u21 INCLUDING ALL);
INSERT INTO sqlreg.u21_ctl SELECT * FROM sqlreg.u21;
SELECT koldstore.manage_table(table_name => 'sqlreg.u21'::regclass, storage => 'sqlreg_fs', hot_row_limit => 2,
  min_flush_rows => 1, max_rows_per_file => 10, migration_order_by => 'id', auto_flush => false) IS NOT NULL AS managed;
SELECT sqlreg.flush_table('sqlreg.u21'::regclass) IS NOT NULL AS flushed;
SELECT koldstore.wait_for_async_mirror() IS NOT NULL AS settled;

CREATE TABLE sqlreg.u21p (id int, k int, v text, PRIMARY KEY (id)) PARTITION BY RANGE (id);
CREATE TABLE sqlreg.u21p1 PARTITION OF sqlreg.u21p FOR VALUES FROM (1) TO (100);
CREATE TABLE sqlreg.u21p2 PARTITION OF sqlreg.u21p FOR VALUES FROM (100) TO (200);
INSERT INTO sqlreg.u21p SELECT g, g, 'v' || g FROM generate_series(1, 30) g;
INSERT INTO sqlreg.u21p SELECT g, g, 'v' || g FROM generate_series(100, 105) g;
CREATE TABLE sqlreg.u21p_ctl (id int PRIMARY KEY, k int, v text);
INSERT INTO sqlreg.u21p_ctl SELECT * FROM sqlreg.u21p;
SELECT koldstore.manage_table(table_name => 'sqlreg.u21p1'::regclass, storage => 'sqlreg_fs', hot_row_limit => 2,
  min_flush_rows => 1, max_rows_per_file => 10, migration_order_by => 'id', auto_flush => false) IS NOT NULL AS part_managed;
SELECT sqlreg.flush_table('sqlreg.u21p1'::regclass) IS NOT NULL AS part_flushed;
SELECT koldstore.wait_for_async_mirror() IS NOT NULL AS settled;

-- runs `stmt` with %T replaced by the managed and then the control table; reports both outcomes
CREATE OR REPLACE FUNCTION pg_temp.both(label text, managed text, ctl text, stmt text) RETURNS TABLE (case_label text, same boolean, managed_result text, control_result text)
LANGUAGE plpgsql AS $$
DECLARE r_m text; r_c text;
BEGIN
  BEGIN
    EXECUTE 'SELECT coalesce(string_agg(x::text, '';'' ORDER BY x::text), ''<none>'') FROM (' || replace(stmt, '%T', managed) || ') x' INTO r_m;
  EXCEPTION WHEN OTHERS THEN r_m := 'ERROR ' || SQLSTATE;
  END;
  BEGIN
    EXECUTE 'SELECT coalesce(string_agg(x::text, '';'' ORDER BY x::text), ''<none>'') FROM (' || replace(stmt, '%T', ctl) || ') x' INTO r_c;
  EXCEPTION WHEN OTHERS THEN r_c := 'ERROR ' || SQLSTATE;
  END;
  RETURN QUERY SELECT label, r_m = r_c, r_m, r_c;
END $$;
-- data-modifying statements cannot sit in a FROM subquery; wrap them in a CTE
CREATE OR REPLACE FUNCTION pg_temp.both_dml(label text, managed text, ctl text, dml text) RETURNS TABLE (case_label text, same boolean, managed_result text, control_result text)
LANGUAGE plpgsql AS $$
DECLARE r_m text; r_c text;
BEGIN
  BEGIN
    EXECUTE 'WITH w AS (' || replace(dml, '%T', managed) || ') SELECT coalesce(string_agg(w::text, '';'' ORDER BY w::text), ''<none>'') FROM w' INTO r_m;
  EXCEPTION WHEN OTHERS THEN r_m := 'ERROR ' || SQLSTATE ;
  END;
  BEGIN
    EXECUTE 'WITH w AS (' || replace(dml, '%T', ctl) || ') SELECT coalesce(string_agg(w::text, '';'' ORDER BY w::text), ''<none>'') FROM w' INTO r_c;
  EXCEPTION WHEN OTHERS THEN r_c := 'ERROR ' || SQLSTATE ;
  END;
  RETURN QUERY SELECT label, r_m = r_c, r_m, r_c;
END $$;

-- Each case runs inside a data-modifying CTE (the wrapper), on the managed table and on a plain control.
SELECT * FROM pg_temp.both_dml('A pk arbiter, cold key', 'sqlreg.u21', 'sqlreg.u21_ctl',
  $$INSERT INTO %T VALUES (3, 'e3@x', 300, 'Note3') ON CONFLICT (id) DO UPDATE SET n = EXCLUDED.n RETURNING id, n$$);
SELECT * FROM pg_temp.both_dml('D email arbiter, cold holder, new id', 'sqlreg.u21', 'sqlreg.u21_ctl',
  $$INSERT INTO %T VALUES (900, 'e5@x', 500, 'n900') ON CONFLICT (email) DO UPDATE SET n = EXCLUDED.n RETURNING id, email, n$$);
SELECT * FROM pg_temp.both_dml('E email arbiter, DO NOTHING', 'sqlreg.u21', 'sqlreg.u21_ctl',
  $$INSERT INTO %T VALUES (901, 'e6@x', 600, 'n901') ON CONFLICT (email) DO NOTHING RETURNING id$$);
SELECT * FROM pg_temp.both_dml('F pk arbiter, email held by another cold row', 'sqlreg.u21', 'sqlreg.u21_ctl',
  $$INSERT INTO %T VALUES (902, 'e7@x', 700, 'n902') ON CONFLICT (id) DO NOTHING RETURNING id$$);
SELECT * FROM pg_temp.both_dml('G no arbiter DO NOTHING, cold email', 'sqlreg.u21', 'sqlreg.u21_ctl',
  $$INSERT INTO %T VALUES (903, 'e8@x', 800, 'n903') ON CONFLICT DO NOTHING RETURNING id$$);
SELECT * FROM pg_temp.both_dml('H email arbiter, same cold row', 'sqlreg.u21', 'sqlreg.u21_ctl',
  $$INSERT INTO %T VALUES (9, 'e9@x', 900, 'Note9') ON CONFLICT (email) DO UPDATE SET n = EXCLUDED.n RETURNING id, n$$);
SELECT * FROM pg_temp.both_dml('I expression arbiter lower(note)', 'sqlreg.u21', 'sqlreg.u21_ctl',
  $$INSERT INTO %T VALUES (904, 'e904@x', 904, 'NOTE11') ON CONFLICT (lower(note)) DO UPDATE SET n = EXCLUDED.n RETURNING id, n$$);
SELECT * FROM pg_temp.both_dml('J email arbiter, pk held by another cold row', 'sqlreg.u21', 'sqlreg.u21_ctl',
  $$INSERT INTO %T VALUES (12, 'e13@x', 1200, 'n12x') ON CONFLICT (email) DO UPDATE SET n = EXCLUDED.n RETURNING id, n$$);
SELECT * FROM pg_temp.both_dml('K multi-row, mixed hot/cold/new', 'sqlreg.u21', 'sqlreg.u21_ctl',
  $$INSERT INTO %T VALUES (14, 'e14@x', 1400, 'Note14'), (950, 'e15@x', 1500, 'n950'), (951, 'e951@x', 951, 'n951') ON CONFLICT (email) DO UPDATE SET n = EXCLUDED.n RETURNING id, n$$);

\echo == partitioned parent
SELECT * FROM pg_temp.both_dml('C partitioned, cold key', 'sqlreg.u21p', 'sqlreg.u21p_ctl',
  $$INSERT INTO %T VALUES (4, 40, 'upd') ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v, k = EXCLUDED.k RETURNING id, k, v$$);
SELECT * FROM pg_temp.both_dml('C2 partitioned, DO NOTHING, cold + unmanaged partition', 'sqlreg.u21p', 'sqlreg.u21p_ctl',
  $$INSERT INTO %T VALUES (5, 0, 'x'), (101, 0, 'x'), (150, 1, 'new') ON CONFLICT (id) DO NOTHING RETURNING id$$);

\echo == final contents
SELECT pg_temp.both('final sqlreg.u21', 'sqlreg.u21', 'sqlreg.u21_ctl', 'SELECT * FROM %T') AS r;
SELECT pg_temp.both('final sqlreg.u21p', 'sqlreg.u21p', 'sqlreg.u21p_ctl', 'SELECT * FROM %T') AS r;

-- Top level (not in a CTE), and the refusal kept with the setting off.
INSERT INTO sqlreg.u21 VALUES (960, 'e20@x', 2000, 'n960') ON CONFLICT (email) DO UPDATE SET n = EXCLUDED.n RETURNING id, n;
INSERT INTO sqlreg.u21p VALUES (6, 60, 'top') ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v RETURNING id, v;
SELECT count(*) AS rows, count(DISTINCT id) AS distinct_ids FROM sqlreg.u21;
SET koldstore.hydrate_on_write = off;
INSERT INTO sqlreg.u21 VALUES (970, 'e22@x', 1, 'n970') ON CONFLICT (email) DO NOTHING;
INSERT INTO sqlreg.u21p VALUES (8, 0, 'x') ON CONFLICT (id) DO NOTHING;
RESET koldstore.hydrate_on_write;
