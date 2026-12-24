-- koldstore.rebuild_segment_summaries() also gives segments written before non-key column summaries
-- existed the distinct-value summary flush now writes for each non-key statistics column, so an
-- equality on such a column skips them again.
--
-- Legacy segments are simulated on a table flushed by this build: its column summaries are nulled,
-- and one column's index rows are deleted outright (a segment written before the column had
-- statistics has none). A column is also renamed, so its Parquet name is no longer its current name.
-- The rebuilt bytes must equal what flush stored, pruning must come back, results must stay right.

\set VERBOSITY terse
\set ON_ERROR_STOP off
SET koldstore.flush_execution = 'inline';

CREATE FUNCTION sqlreg.rcs_opened(pred text) RETURNS int
LANGUAGE plpgsql AS $$
DECLARE line text; found int;
BEGIN
  FOR line IN EXECUTE 'EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF) SELECT * FROM sqlreg.rcs WHERE ' || pred LOOP
    IF line ~ 'Parquet Segments Opened: [0-9]+' THEN
      found := substring(line from 'Parquet Segments Opened: ([0-9]+)')::int;
    END IF;
  END LOOP;
  RETURN found;
END
$$;

CREATE FUNCTION sqlreg.rcs_same(preds text[]) RETURNS int
LANGUAGE plpgsql AS $$
DECLARE p text; a text; b text; bad int := 0;
BEGIN
  FOREACH p IN ARRAY preds LOOP
    EXECUTE format('SELECT coalesce(string_agg(t::text, ''|'' ORDER BY id), '''') FROM sqlreg.rcs t WHERE %s', p) INTO a;
    EXECUTE format('SELECT coalesce(string_agg(t::text, ''|'' ORDER BY id), '''') FROM sqlreg.rcs_ctl t WHERE %s', p) INTO b;
    IF a IS DISTINCT FROM b THEN
      bad := bad + 1;
      RAISE NOTICE 'mismatch: %', p;
    END IF;
  END LOOP;
  RETURN bad;
END
$$;

-- Every column alternates between two values in every segment; row 205 alone holds the middle one.
-- `z` is NULL everywhere: no segment can carry a real summary of it.
CREATE TABLE sqlreg.rcs (id bigint PRIMARY KEY, category text, code char(6), n int, tr tsrange, z text);
INSERT INTO sqlreg.rcs SELECT g,
  CASE WHEN g = 205 THEN 'hot' WHEN g % 2 = 0 THEN 'even' ELSE 'odd' END,
  CASE WHEN g = 205 THEN 'b' WHEN g % 2 = 0 THEN 'a' ELSE 'c' END,
  CASE WHEN g = 205 THEN 2 WHEN g % 2 = 0 THEN 1 ELSE 3 END,
  CASE WHEN g = 205 THEN '[2026-01-03,2026-01-05)' WHEN g % 2 = 0 THEN '[2026-01-01,2026-01-03)'
       ELSE '[2026-01-05,2026-01-07)' END::tsrange,
  NULL
FROM generate_series(1, 400) g;
CREATE TABLE sqlreg.rcs_ctl AS SELECT * FROM sqlreg.rcs;
-- The columns get their segment statistics from ordinary indexes (`pruning_columns` names columns,
-- which a rename does not follow).
CREATE INDEX rcs_category ON sqlreg.rcs (category);
CREATE INDEX rcs_code ON sqlreg.rcs (code);
CREATE INDEX rcs_n ON sqlreg.rcs (n);
CREATE INDEX rcs_tr ON sqlreg.rcs (tr);
CREATE INDEX rcs_z ON sqlreg.rcs (z);
SELECT koldstore.manage_table(
  table_name => 'sqlreg.rcs'::regclass, storage => 'sqlreg_fs', hot_row_limit => 5,
  min_flush_rows => 1, max_rows_per_file => 20, migration_order_by => 'id', auto_flush => false
) IS NOT NULL AS managed;
SELECT sqlreg.flush_table('sqlreg.rcs'::regclass) IS NOT NULL AS flushed;
SELECT count(*) AS segments FROM koldstore.cold_segments WHERE table_oid = 'sqlreg.rcs'::regclass AND status = 'active';

-- What flush stored, to compare against later.
CREATE TABLE sqlreg.rcs_before AS
SELECT i.segment_id, a.attname::text AS col, i.value_summary
  FROM koldstore.cold_segment_index i
  JOIN pg_attribute a ON a.attrelid = i.table_oid AND a.attnum = i.column_id
 WHERE i.table_oid = 'sqlreg.rcs'::regclass AND a.attname <> 'id';
SELECT col, count(*) FILTER (WHERE value_summary IS NOT NULL) AS with_summary
  FROM sqlreg.rcs_before GROUP BY col ORDER BY col;
SELECT sqlreg.rcs_opened($$category = 'hot'$$) AS category_hot_flushed;

-- Simulate legacy segments, and rename a column after its segments were written.
UPDATE koldstore.cold_segment_index SET value_summary = NULL
 WHERE table_oid = 'sqlreg.rcs'::regclass AND column_id <> 1;
DELETE FROM koldstore.cold_segment_index
 WHERE table_oid = 'sqlreg.rcs'::regclass
   AND column_id = (SELECT attnum FROM pg_attribute WHERE attrelid = 'sqlreg.rcs'::regclass AND attname = 'code');
ALTER TABLE sqlreg.rcs RENAME COLUMN category TO cat;
ALTER TABLE sqlreg.rcs_ctl RENAME COLUMN category TO cat;
SELECT sqlreg.rcs_opened($$cat = 'hot'$$) AS cat_hot_legacy,
       sqlreg.rcs_opened($$code = 'b'$$) AS code_b_legacy;

-- A dry run only counts.
SELECT c ->> 'column' AS col, (c ->> 'segments_without_summary')::int AS without_summary
  FROM jsonb_array_elements(
         koldstore.rebuild_segment_summaries('sqlreg.rcs'::regclass, dry_run => true)
           -> 'tables' -> 0 -> 'column_summaries' -> 'columns') c
 ORDER BY 1;

-- A small batch makes partial progress; repeated calls finish.
SELECT c ->> 'column' AS col, (c ->> 'rebuilt')::int AS rebuilt, (c ->> 'cannot_prune')::int AS cannot_prune,
       jsonb_array_length(c -> 'failed') AS failed, (c ->> 'remaining')::int AS remaining
  FROM jsonb_array_elements(
         koldstore.rebuild_segment_summaries('sqlreg.rcs'::regclass, max_segments => 7)
           -> 'tables' -> 0 -> 'column_summaries' -> 'columns') c
 ORDER BY 1;
SELECT (koldstore.rebuild_segment_summaries('sqlreg.rcs'::regclass) -> 'tables' -> 0 -> 'column_summaries' -> 'columns')
       @? '$[*] ? (@.remaining != 0)' AS still_missing_after_second_call;
SELECT (koldstore.rebuild_segment_summaries('sqlreg.rcs'::regclass) -> 'tables' -> 0 ->> 'rebuilt')::int AS rebuilt_by_third_call;

-- The rebuilt summaries are what flush wrote; `z` now has one that never prunes.
SELECT b.col, count(*) AS segments,
       count(*) FILTER (WHERE i.value_summary = b.value_summary) AS same_as_flush,
       count(*) FILTER (WHERE b.value_summary IS NULL AND i.value_summary = decode(repeat('ff', 128), 'hex')) AS never_prunes
  FROM sqlreg.rcs_before b
  JOIN koldstore.cold_segment_index i ON i.segment_id = b.segment_id
  JOIN pg_attribute a ON a.attrelid = i.table_oid AND a.attnum = i.column_id
 WHERE a.attname = CASE b.col WHEN 'category' THEN 'cat' ELSE b.col END
 GROUP BY b.col ORDER BY b.col;

-- Pruning is back, from the next statement on.
SELECT sqlreg.rcs_opened($$cat = 'hot'$$) AS cat_hot,
       sqlreg.rcs_opened($$cat = 'nope'$$) AS cat_absent,
       sqlreg.rcs_opened($$code = 'b'$$) AS code_b,
       sqlreg.rcs_opened($$n = 2$$) AS n_mid,
       sqlreg.rcs_opened($$tr = '[2026-01-03,2026-01-05)'$$) AS tr_mid,
       sqlreg.rcs_opened($$z = 'x'$$) AS z_x;
SELECT sqlreg.rcs_same(ARRAY[$$cat = 'hot'$$, $$cat = 'even'$$, $$code = 'b'$$, $$code = 'a'$$, $$n = 2$$,
                             $$n IN (2, 9)$$, $$tr = '[2026-01-03,2026-01-05)'$$, $$z = 'x'$$, $$z IS NULL$$]) AS mismatches;

SELECT koldstore.unmanage_table('sqlreg.rcs'::regclass) IS NOT NULL AS unmanaged;
DROP TABLE sqlreg.rcs, sqlreg.rcs_ctl, sqlreg.rcs_before;
DROP FUNCTION sqlreg.rcs_opened(text), sqlreg.rcs_same(text[]);
