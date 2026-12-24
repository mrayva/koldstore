-- Non-key columns with segment statistics (a regular index or `pruning_columns`) also get a value
-- summary per segment: the hashes of their distinct values. An equality (`=`, `IN`) on such a column
-- then drops segments that cannot hold the value even when it lies inside every segment's min/max
-- range ('hot' between 'even' and 'odd'), as long as the active segments hold disjoint key ranges.
-- Also covers the equality bounds for bpchar (trailing spaces ignored, as bpchar equality does),
-- timetz, the discrete range types and tsrange.
--
-- Pruning is read from EXPLAIN ANALYZE ("Parquet Segments Opened"); results are always compared with
-- an unmanaged copy.

\set VERBOSITY terse
\set ON_ERROR_STOP off
SET koldstore.flush_execution = 'inline';
SET lc_monetary = 'C';

CREATE FUNCTION sqlreg.vs_same(preds text[]) RETURNS int
LANGUAGE plpgsql AS $$
DECLARE p text; a text; b text; bad int := 0;
BEGIN
  FOREACH p IN ARRAY preds LOOP
    EXECUTE format('SELECT coalesce(string_agg(t::text, ''|'' ORDER BY id), '''') FROM sqlreg.vs t WHERE %s', p) INTO a;
    EXECUTE format('SELECT coalesce(string_agg(t::text, ''|'' ORDER BY id), '''') FROM sqlreg.vs_ctl t WHERE %s', p) INTO b;
    IF a IS DISTINCT FROM b THEN
      bad := bad + 1;
      RAISE NOTICE 'mismatch: %', p;
    END IF;
  END LOOP;
  RETURN bad;
END
$$;

CREATE FUNCTION sqlreg.vs_opened(pred text) RETURNS int
LANGUAGE plpgsql AS $$
DECLARE line text; found int;
BEGIN
  FOR line IN EXECUTE 'EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF) SELECT * FROM sqlreg.vs WHERE ' || pred LOOP
    IF line ~ 'Parquet Segments Opened: [0-9]+' THEN
      found := substring(line from 'Parquet Segments Opened: ([0-9]+)')::int;
    END IF;
  END LOOP;
  RETURN found;
END
$$;

-- Every column alternates between two values in every segment; row 205 alone holds the value in
-- between ('hot', 'b', 2, ...).
CREATE TABLE sqlreg.vs (
  id bigint PRIMARY KEY, category text, code char(6), cv varchar(10), tz timetz, r int4range,
  r8 int8range, dr daterange, tr tsrange, amt money, n int, u uuid, plain text);
INSERT INTO sqlreg.vs SELECT g,
  CASE WHEN g = 205 THEN 'hot' WHEN g % 2 = 0 THEN 'even' ELSE 'odd' END,
  CASE WHEN g = 205 THEN 'b' WHEN g % 2 = 0 THEN 'a' ELSE 'c' END,
  CASE WHEN g = 205 THEN 'y' WHEN g % 2 = 0 THEN 'x' ELSE 'z' END,
  CASE WHEN g = 205 THEN '11:00+00' WHEN g % 2 = 0 THEN '10:00+00' ELSE '12:00+00' END::timetz,
  CASE WHEN g = 205 THEN '[3,5)' WHEN g % 2 = 0 THEN '[1,3)' ELSE '[5,7)' END::int4range,
  CASE WHEN g = 205 THEN '[3,5)' WHEN g % 2 = 0 THEN '[1,3)' ELSE '[5,7)' END::int8range,
  CASE WHEN g = 205 THEN '[2026-01-03,2026-01-05)' WHEN g % 2 = 0 THEN '[2026-01-01,2026-01-03)'
       ELSE '[2026-01-05,2026-01-07)' END::daterange,
  CASE WHEN g = 205 THEN '[2026-01-03 10:00,2026-01-05 10:30:00.5)' WHEN g % 2 = 0 THEN '[2026-01-01 10:00,2026-01-03)'
       ELSE '[2026-01-05,2026-01-07]' END::tsrange,
  CASE WHEN g = 205 THEN 2 WHEN g % 2 = 0 THEN 1 ELSE 3 END::numeric::money,
  CASE WHEN g = 205 THEN 2 WHEN g % 2 = 0 THEN 1 ELSE 3 END,
  CASE WHEN g = 205 THEN '00000000-0000-0000-0000-000000000002'::uuid
       WHEN g % 2 = 0 THEN '00000000-0000-0000-0000-000000000001'::uuid
       ELSE '00000000-0000-0000-0000-000000000003'::uuid END,
  CASE WHEN g = 205 THEN 'hot' WHEN g % 2 = 0 THEN 'even' ELSE 'odd' END
FROM generate_series(1, 400) g;
CREATE TABLE sqlreg.vs_ctl AS SELECT * FROM sqlreg.vs;
SELECT koldstore.manage_table(
  table_name => 'sqlreg.vs'::regclass, storage => 'sqlreg_fs', hot_row_limit => 5,
  min_flush_rows => 1, max_rows_per_file => 20, migration_order_by => 'id', auto_flush => false,
  pruning_columns => ARRAY['category', 'code', 'cv', 'tz', 'r', 'r8', 'dr', 'tr', 'amt', 'n', 'u']
) IS NOT NULL AS managed;
SELECT sqlreg.flush_table('sqlreg.vs'::regclass) IS NOT NULL AS flushed;
SELECT count(*) AS segments FROM koldstore.cold_segments WHERE table_oid = 'sqlreg.vs'::regclass AND status = 'active';
-- Summaries are stored for the listed non-key columns, not for the key or the unlisted column.
SELECT a.attname, count(*) FILTER (WHERE i.value_summary IS NOT NULL) = count(*) AS all_summarised
  FROM koldstore.cold_segment_index i
  JOIN pg_attribute a ON a.attrelid = i.table_oid AND a.attnum = i.column_id
 WHERE i.table_oid = 'sqlreg.vs'::regclass AND a.attname <> 'id'
 GROUP BY a.attname ORDER BY a.attname;

-- The middle value is found in its one segment only; a value no segment holds opens none.
SELECT sqlreg.vs_opened($$category = 'hot'$$) AS category_hot,
       sqlreg.vs_opened($$category = 'nope'$$) AS category_absent,
       sqlreg.vs_opened($$category IN ('hot', 'nope')$$) AS category_in,
       sqlreg.vs_opened($$code = 'b'$$) AS code_b,
       sqlreg.vs_opened($$code = 'b   '$$) AS code_b_spaces,
       sqlreg.vs_opened($$cv = 'y'$$) AS cv_y,
       sqlreg.vs_opened($$tz = '11:00+00'$$) AS tz_mid,
       sqlreg.vs_opened($$r = '[3,4]'$$) AS r_mid,
       sqlreg.vs_opened($$r8 = '[3,5)'$$) AS r8_mid,
       sqlreg.vs_opened($$dr = '[2026-01-03,2026-01-04]'$$) AS dr_mid,
       sqlreg.vs_opened($$tr = '["2026-01-03 10:00:00","2026-01-05 10:30:00.50")'$$) AS tr_mid,
       sqlreg.vs_opened($$tr = '[2026-01-03 10:00,2026-01-05 10:30)'$$) AS tr_absent,
       sqlreg.vs_opened($$amt = '2.00'$$) AS amt_mid,
       sqlreg.vs_opened($$n = 2$$) AS n_mid,
       sqlreg.vs_opened($$u = '00000000-0000-0000-0000-000000000002'$$) AS u_mid;
-- Not summarised: a column outside pruning_columns, and a value every segment holds.
SELECT sqlreg.vs_opened($$plain = 'hot'$$) = sqlreg.vs_opened('true') AS plain_reads_all,
       sqlreg.vs_opened($$category = 'even'$$) = sqlreg.vs_opened('true') AS common_reads_all;

CREATE TEMP TABLE vs_preds AS SELECT ARRAY[
  $$category = 'hot'$$, $$category = 'nope'$$, $$category IN ('hot', 'even')$$, $$category = 'even'$$,
  $$code = 'b'$$, $$code = 'b   '$$, $$code = 'a'$$, $$code IN ('b', 'zz')$$,
  $$cv = 'y'$$, $$tz = '11:00+00'$$, $$tz = '13:00+02'$$, $$r = '[3,4]'$$, $$r = '[3,5)'$$, $$r8 = '[3,5)'$$,
  $$dr = '[2026-01-03,2026-01-04]'$$, $$tr = '[2026-01-03 10:00,2026-01-05 10:30:00.5)'$$,
  $$tr = '[2026-01-05,2026-01-07]'$$, $$tr = '[2026-01-05,2026-01-07)'$$, $$amt = '2.00'$$, $$amt > '1.50'$$, $$n = 2$$, $$n IN (2, 9)$$,
  $$u = '00000000-0000-0000-0000-000000000002'$$, $$plain = 'hot'$$, $$id = 205$$] AS preds;
SELECT sqlreg.vs_same(preds) AS mismatches FROM vs_preds;
-- A tsrange literal written under another DateStyle names the same value and prunes alike.
SET DateStyle = 'SQL, DMY';
SELECT sqlreg.vs_opened($$tr = '[03/01/2026 10:00, 05/01/2026 10:30:00.5)'$$) AS tr_mid_dmy,
       sqlreg.vs_same(ARRAY[$$tr = '[03/01/2026 10:00, 05/01/2026 10:30:00.5)'$$,
                            $$tr = '[05/01/2026, 07/01/2026]'$$]) AS tr_mismatches_dmy;
RESET DateStyle;

-- The scan write guard uses the same pruning: a statement matching only hot rows is allowed, one
-- that also matches a cold-only row is refused.
UPDATE sqlreg.vs SET n = n WHERE category = 'nope';
UPDATE sqlreg.vs SET n = n WHERE category = 'hot';
UPDATE sqlreg.vs SET n = n WHERE code = 'b';

-- After DML and a flush whose segments overlap the key ranges, no summary prunes but results stay right.
SELECT koldstore.update_row('sqlreg.vs'::regclass, '{"id": 205}'::jsonb, '{"category": "warm", "code": "q"}'::jsonb) IS NOT NULL AS updated;
UPDATE sqlreg.vs_ctl SET category = 'warm', code = 'q' WHERE id = 205;
SELECT koldstore.delete_row('sqlreg.vs'::regclass, '{"id": 10}'::jsonb) IS NOT NULL AS deleted;
DELETE FROM sqlreg.vs_ctl WHERE id = 10;
SELECT sqlreg.vs_same(preds || ARRAY[$$category = 'warm'$$, $$code = 'q'$$]) AS mismatches_after_dml FROM vs_preds;
SELECT sqlreg.flush_table('sqlreg.vs'::regclass) IS NOT NULL AS reflushed;
SELECT sqlreg.vs_same(preds || ARRAY[$$category = 'warm'$$, $$code = 'q'$$]) AS mismatches_after_reflush FROM vs_preds;

SELECT koldstore.unmanage_table('sqlreg.vs'::regclass) IS NOT NULL AS unmanaged;
DROP TABLE sqlreg.vs, sqlreg.vs_ctl;
DROP FUNCTION sqlreg.vs_same(text[]), sqlreg.vs_opened(text);
RESET lc_monetary;
