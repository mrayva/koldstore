-- UPDATE/DELETE shapes the cold-DML guard and hydrate-on-write used to refuse as unverifiable
-- (upstream #122): a WHERE clause the planner proved false, a one-time filter on no column
-- (now(), current_setting()), an ANDed condition calling a volatile function, and a plain CTE
-- as the row source. Each statement runs on the managed table and on an unmanaged copy, which
-- must end up identical. Still refused: a WHERE clause made only of volatile conditions, and a
-- data-modifying CTE as the source (neither can be re-run to find the cold rows they reach).

\set ON_ERROR_STOP off
\set VERBOSITY terse

CREATE TABLE sqlreg.gs (id int PRIMARY KEY, n int, v text);
INSERT INTO sqlreg.gs SELECT g, g, 'v' || g FROM generate_series(1, 30) g;
CREATE TABLE sqlreg.gs_ctl AS SELECT * FROM sqlreg.gs;
ALTER TABLE sqlreg.gs_ctl ADD PRIMARY KEY (id);
CREATE TABLE sqlreg.gs_src (id int PRIMARY KEY, n int);
INSERT INTO sqlreg.gs_src SELECT g, g FROM generate_series(1, 30) g;
SELECT koldstore.manage_table(
  table_name => 'sqlreg.gs'::regclass, storage => 'sqlreg_fs', hot_row_limit => 2,
  min_flush_rows => 1, max_rows_per_file => 10, migration_order_by => 'id', auto_flush => false
) IS NOT NULL AS gs_managed;
SELECT sqlreg.flush_table('sqlreg.gs'::regclass) IS NOT NULL AS gs_flushed;
SELECT koldstore.wait_for_async_mirror() IS NOT NULL AS gs_fenced;

CREATE FUNCTION sqlreg.gs_cmp() RETURNS text LANGUAGE sql AS $$
  SELECT CASE WHEN NOT EXISTS (SELECT * FROM sqlreg.gs EXCEPT SELECT * FROM sqlreg.gs_ctl)
               AND NOT EXISTS (SELECT * FROM sqlreg.gs_ctl EXCEPT SELECT * FROM sqlreg.gs)
              THEN 'same, ' || (SELECT count(*) FROM sqlreg.gs) || ' rows' ELSE 'DIFFERENT' END
$$;

-- hydrate-on-write: each statement reaches its cold rows
SET koldstore.hydrate_on_write = on;
BEGIN;
UPDATE sqlreg.gs SET v = 'never' WHERE false;
UPDATE sqlreg.gs SET v = 'never' WHERE 1 = 2;
UPDATE sqlreg.gs SET v = 'one-time' WHERE id < 4 AND now() > '2000-01-01';
UPDATE sqlreg.gs_ctl SET v = 'one-time' WHERE id < 4;
UPDATE sqlreg.gs SET v = 'setting' WHERE id = 5 AND current_setting('search_path') <> '';
UPDATE sqlreg.gs_ctl SET v = 'setting' WHERE id = 5;
DELETE FROM sqlreg.gs WHERE id BETWEEN 6 AND 8 AND random() >= 0;
DELETE FROM sqlreg.gs_ctl WHERE id BETWEEN 6 AND 8;
UPDATE sqlreg.gs SET n = -n WHERE id IN (SELECT id FROM sqlreg.gs_src WHERE n BETWEEN 9 AND 10) AND random() >= 0;
UPDATE sqlreg.gs_ctl SET n = -n WHERE id IN (SELECT id FROM sqlreg.gs_src WHERE n BETWEEN 9 AND 10);
WITH s AS (SELECT id FROM sqlreg.gs_src WHERE n BETWEEN 11 AND 12)
UPDATE sqlreg.gs SET v = 'cte' FROM s WHERE sqlreg.gs.id = s.id;
WITH s AS (SELECT id FROM sqlreg.gs_src WHERE n BETWEEN 11 AND 12)
UPDATE sqlreg.gs_ctl SET v = 'cte' FROM s WHERE sqlreg.gs_ctl.id = s.id;
WITH s AS MATERIALIZED (SELECT id FROM sqlreg.gs WHERE n BETWEEN 13 AND 14)
DELETE FROM sqlreg.gs WHERE id IN (SELECT id FROM s);
WITH s AS MATERIALIZED (SELECT id FROM sqlreg.gs_ctl WHERE n BETWEEN 13 AND 14)
DELETE FROM sqlreg.gs_ctl WHERE id IN (SELECT id FROM s);
WITH s AS (SELECT 15 AS id, 150 AS n)
MERGE INTO sqlreg.gs t USING s ON t.id = s.id WHEN MATCHED THEN UPDATE SET n = s.n;
UPDATE sqlreg.gs_ctl SET n = 150 WHERE id = 15;
SELECT sqlreg.gs_cmp() AS with_hydration;
COMMIT;

-- still refused: nothing but a volatile condition, and a data-modifying CTE source
BEGIN;
UPDATE sqlreg.gs SET v = 'x' WHERE id = (random() * 0)::int + 16;
ROLLBACK;
BEGIN;
WITH d AS (DELETE FROM sqlreg.gs_src WHERE id = 17 RETURNING id)
DELETE FROM sqlreg.gs USING d WHERE sqlreg.gs.id = d.id;
ROLLBACK;
RESET koldstore.hydrate_on_write;

-- without hydration the same shapes are checked precisely: refused only when they match a cold row
SELECT koldstore.wait_for_async_mirror() IS NOT NULL AS gs_fenced_2;
BEGIN;
UPDATE sqlreg.gs SET v = 'never' WHERE false;
UPDATE sqlreg.gs SET v = 'hot' WHERE id = 3 AND random() >= 0;
UPDATE sqlreg.gs_ctl SET v = 'hot' WHERE id = 3;
WITH s AS (SELECT id FROM sqlreg.gs_src WHERE n = 11)
UPDATE sqlreg.gs SET v = 'hot cte' FROM s WHERE sqlreg.gs.id = s.id;
UPDATE sqlreg.gs_ctl SET v = 'hot cte' WHERE id = 11;
UPDATE sqlreg.gs SET v = 'none' WHERE id > 1000 AND random() >= 0;
SELECT sqlreg.gs_cmp() AS hot_only_without_hydration;
COMMIT;
BEGIN;
UPDATE sqlreg.gs SET v = 'cold' WHERE id = 20 AND random() >= 0;
ROLLBACK;
BEGIN;
WITH s AS (SELECT id FROM sqlreg.gs_src WHERE n = 21)
UPDATE sqlreg.gs SET v = 'cold cte' FROM s WHERE sqlreg.gs.id = s.id;
ROLLBACK;
SELECT sqlreg.gs_cmp() AS at_end;
