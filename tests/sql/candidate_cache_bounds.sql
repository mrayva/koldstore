-- The segment-index candidate cache is keyed by the lookup column's bounds alone. What it holds must
-- not depend on the query's other predicates: their row-group bounds narrow each query's candidates
-- after the cache. A cached, already narrowed list once made `id > 25` reuse the row groups that
-- `id > 25 AND status = 'rare'` had kept in the same session, and return 999 rows instead of 4975
-- (likewise for a composite key, through its second column). Results are compared with an unmanaged
-- copy, each query in the order that used to go wrong.

\set VERBOSITY terse
\set ON_ERROR_STOP off
SET koldstore.flush_execution = 'inline';

CREATE FUNCTION sqlreg.cc_same(rel text, preds text[]) RETURNS text
LANGUAGE plpgsql AS $$
DECLARE p text; a bigint; b bigint; bad text[] := '{}';
BEGIN
  FOREACH p IN ARRAY preds LOOP
    EXECUTE format('SELECT count(*) FROM sqlreg.%s WHERE %s', rel, p) INTO a;
    EXECUTE format('SELECT count(*) FROM sqlreg.%s_ctl WHERE %s', rel, p) INTO b;
    IF a IS DISTINCT FROM b THEN
      bad := bad || format('%s: %s (control %s)', p, a, b);
    END IF;
  END LOOP;
  RETURN coalesce(nullif(array_to_string(bad, '; '), ''), 'none');
END
$$;

CREATE FUNCTION sqlreg.cc_opened(pred text) RETURNS int
LANGUAGE plpgsql AS $$
DECLARE line text; found int;
BEGIN
  FOR line IN EXECUTE 'EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF) SELECT count(*) FROM sqlreg.cc WHERE ' || pred LOOP
    IF line ~ 'Parquet Segments Opened: [0-9]+' THEN
      found := substring(line from 'Parquet Segments Opened: ([0-9]+)')::int;
    END IF;
  END LOOP;
  RETURN found;
END
$$;

-- Single-column key; `status` is indexed, so it has segment and row-group statistics.
CREATE TABLE sqlreg.cc (id int PRIMARY KEY, status text NOT NULL);
CREATE INDEX ON sqlreg.cc (status);
INSERT INTO sqlreg.cc SELECT g, CASE WHEN g <= 50 THEN 'rare' ELSE 's' || (g % 7) END FROM generate_series(1, 5000) g;
CREATE TABLE sqlreg.cc_ctl AS SELECT * FROM sqlreg.cc;
SELECT koldstore.manage_table(
  table_name => 'sqlreg.cc'::regclass, storage => 'sqlreg_fs', hot_row_limit => 1,
  min_flush_rows => 1, max_rows_per_file => 1000, migration_order_by => 'id', auto_flush => false
) IS NOT NULL AS managed;
SELECT sqlreg.flush_table('sqlreg.cc'::regclass) IS NOT NULL AS flushed;
SELECT count(*) AS segments FROM koldstore.cold_segments WHERE table_oid = 'sqlreg.cc'::regclass AND status = 'active';
SELECT sqlreg.cc_same('cc', ARRAY[
  $$id > 25 AND status = 'rare'$$, $$id > 25$$,
  $$id BETWEEN 10 AND 4000 AND status = 's3'$$, $$id BETWEEN 10 AND 4000$$,
  $$id < 3000 AND status IN ('rare', 's1')$$, $$id < 3000$$,
  $$id > 25$$, $$id > 25 AND status = 'rare'$$]) AS mismatches;
-- The other predicates still prune, before and after the plain lookup was cached.
SELECT sqlreg.cc_opened($$id > 25 AND status = 'rare'$$) AS opened_rare,
       sqlreg.cc_opened($$id > 25$$) AS opened_all,
       sqlreg.cc_opened($$id > 25 AND status = 'rare'$$) AS opened_rare_again;

-- Composite key: a lookup on the first column is narrowed by the second column's row-group bounds.
-- Segments follow `o`, which clusters `b` and spreads `a` over all of them.
CREATE TABLE sqlreg.cck (a int, b int, o int NOT NULL, PRIMARY KEY (a, b));
INSERT INTO sqlreg.cck SELECT g % 100, g / 100, g FROM generate_series(0, 4999) g;
CREATE TABLE sqlreg.cck_ctl AS SELECT * FROM sqlreg.cck;
SELECT koldstore.manage_table(
  table_name => 'sqlreg.cck'::regclass, storage => 'sqlreg_fs', hot_row_limit => 1,
  min_flush_rows => 1, max_rows_per_file => 1000, migration_order_by => 'o', auto_flush => false
) IS NOT NULL AS managed;
SELECT sqlreg.flush_table('sqlreg.cck'::regclass) IS NOT NULL AS flushed;
SELECT count(*) AS segments FROM koldstore.cold_segments WHERE table_oid = 'sqlreg.cck'::regclass AND status = 'active';
SELECT sqlreg.cc_same('cck', ARRAY[
  $$a >= 3 AND b = 7$$, $$a >= 3$$,
  $$a BETWEEN 1 AND 40 AND b < 5$$, $$a BETWEEN 1 AND 40$$]) AS mismatches;

SELECT koldstore.unmanage_table('sqlreg.cc'::regclass) IS NOT NULL AS unmanaged;
SELECT koldstore.unmanage_table('sqlreg.cck'::regclass) IS NOT NULL AS unmanaged;
DROP TABLE sqlreg.cc, sqlreg.cc_ctl, sqlreg.cck, sqlreg.cck_ctl;
DROP FUNCTION sqlreg.cc_same(text, text[]), sqlreg.cc_opened(text);
