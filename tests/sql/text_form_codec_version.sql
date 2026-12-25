-- Index rows of non-key columns stored as printed text (inet, cidr, macaddr, macaddr8, time, timetz
-- and the ranges) carry the PostgreSQL major that printed them in their codec_version (1000 + major).
-- A later major may print the same value differently, so a reader only prunes with rows of its own
-- major; anything else is read without pruning and still returns the right rows. Key columns and
-- other types keep codec 1.
--
-- Other majors are simulated by rewriting codec_version: 1017 (text printed by PostgreSQL 17), 1
-- (rows written before the tag existed) and 1000 (a compaction of mixed origin).
-- rebuild_segment_summaries() tags legacy rows with the running major; compaction keeps the tag only
-- when every member had it.

\set VERBOSITY terse
\set ON_ERROR_STOP off
SET koldstore.flush_execution = 'inline';

CREATE FUNCTION sqlreg.tcv_opened(pred text) RETURNS int
LANGUAGE plpgsql AS $$
DECLARE line text; found int;
BEGIN
  FOR line IN EXECUTE 'EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF) SELECT * FROM sqlreg.tcv WHERE ' || pred LOOP
    IF line ~ 'Parquet Segments Opened: [0-9]+' THEN
      found := substring(line from 'Parquet Segments Opened: ([0-9]+)')::int;
    END IF;
  END LOOP;
  RETURN found;
END
$$;

CREATE FUNCTION sqlreg.tcv_same(preds text[]) RETURNS int
LANGUAGE plpgsql AS $$
DECLARE p text; a text; b text; bad int := 0;
BEGIN
  FOREACH p IN ARRAY preds LOOP
    EXECUTE format('SELECT coalesce(string_agg(t::text, ''|'' ORDER BY id), '''') FROM sqlreg.tcv t WHERE %s', p) INTO a;
    EXECUTE format('SELECT coalesce(string_agg(t::text, ''|'' ORDER BY id), '''') FROM sqlreg.tcv_ctl t WHERE %s', p) INTO b;
    IF a IS DISTINCT FROM b THEN
      bad := bad + 1;
      RAISE NOTICE 'mismatch: %', p;
    END IF;
  END LOOP;
  RETURN bad;
END
$$;

CREATE TABLE sqlreg.tcv (id bigint PRIMARY KEY, ip inet, t time, r int4range, tag text);
INSERT INTO sqlreg.tcv SELECT g, ('10.0.' || (g / 256) || '.' || (g % 256))::inet,
  time '00:00' + g * interval '1 second', int4range(g, g + 10), 'r' || g
FROM generate_series(1, 200) g;
CREATE TABLE sqlreg.tcv_ctl AS SELECT * FROM sqlreg.tcv;
SELECT koldstore.manage_table(
  table_name => 'sqlreg.tcv'::regclass, storage => 'sqlreg_fs', hot_row_limit => 5,
  min_flush_rows => 1, max_rows_per_file => 20, migration_order_by => 'id', auto_flush => false,
  pruning_columns => ARRAY['ip', 't', 'r', 'tag']
) IS NOT NULL AS tcv_managed;
SELECT sqlreg.flush_table('sqlreg.tcv'::regclass) IS NOT NULL AS tcv_flushed;

-- codec_version of the table's index rows per column, with this major's tag shown as 'this major'
CREATE FUNCTION sqlreg.tcv_codecs() RETURNS TABLE (col name, codec text, segments bigint)
LANGUAGE sql AS $$
  SELECT a.attname,
         CASE i.codec_version WHEN 1000 + current_setting('server_version_num')::int / 10000 THEN 'this major'
                              ELSE i.codec_version::text END,
         count(*)
  FROM koldstore.cold_segment_index i
  JOIN koldstore.cold_segments s ON s.segment_id = i.segment_id AND s.status = 'active'
  JOIN pg_attribute a ON a.attrelid = i.table_oid AND a.attnum = i.column_id
  WHERE i.table_oid = 'sqlreg.tcv'::regclass
  GROUP BY 1, 2 ORDER BY 1, 2
$$;

-- Flush tags the printed-text columns with this major; the key and text keep codec 1.
SELECT * FROM sqlreg.tcv_codecs();
SELECT sqlreg.tcv_opened($$ip = '10.0.0.50'$$) AS ip_flushed,
       sqlreg.tcv_opened($$t = '00:01:40'$$) AS t_flushed,
       sqlreg.tcv_opened($$r = '[120,130)'$$) AS r_flushed,
       sqlreg.tcv_opened($$tag = 'r150'$$) AS tag_flushed;

-- Text printed by another major is not compared with this major's literals.
UPDATE koldstore.cold_segment_index SET codec_version = 1017
 WHERE table_oid = 'sqlreg.tcv'::regclass
   AND column_id = (SELECT attnum FROM pg_attribute WHERE attrelid = 'sqlreg.tcv'::regclass AND attname = 'ip');
-- Rows rewritten by hand are only seen by sessions that have not cached them.
\set QUIET on
\c
\set QUIET off
SET koldstore.flush_execution = 'inline';
SET koldstore.min_max_rows_per_file = 1;
SELECT sqlreg.tcv_opened($$ip = '10.0.0.50'$$) AS ip_other_major,
       sqlreg.tcv_opened($$t = '00:01:40'$$) AS t_still_prunes;
SELECT sqlreg.tcv_same(ARRAY[$$ip = '10.0.0.50'$$, $$ip = '10.0.0.199'$$, $$ip IN ('10.0.0.1', '10.0.0.7')$$,
                             $$ip = '10.9.9.9'$$]) AS other_major_mismatches;
-- The rebuild leaves rows of another major alone: it cannot know they print the same here.
SELECT c -> 'retagged_printed_text_rows' AS retagged_other_major
  FROM jsonb_array_elements(
         koldstore.rebuild_segment_summaries('sqlreg.tcv'::regclass) -> 'tables' -> 0 -> 'column_summaries' -> 'columns') c
 WHERE c ->> 'column' = 'ip';
SELECT sqlreg.tcv_opened($$ip = '10.0.0.50'$$) AS ip_other_major_after_rebuild;

-- Rows from before the tag (codec 1) are not used either, until the rebuild tags them; sessions
-- prune again from their next statement.
UPDATE koldstore.cold_segment_index SET codec_version = 1
 WHERE table_oid = 'sqlreg.tcv'::regclass AND codec_version <> 1;
\set QUIET on
\c
\set QUIET off
SET koldstore.flush_execution = 'inline';
SET koldstore.min_max_rows_per_file = 1;
SELECT sqlreg.tcv_opened($$ip = '10.0.0.50'$$) AS ip_legacy,
       sqlreg.tcv_opened($$r = '[120,130)'$$) AS r_legacy,
       sqlreg.tcv_opened($$tag = 'r150'$$) AS tag_legacy;
SELECT sqlreg.tcv_same(ARRAY[$$ip = '10.0.0.50'$$, $$t = '00:01:40'$$, $$r = '[120,130)'$$,
                             $$r = '[1,2)'$$]) AS legacy_mismatches;
SELECT c ->> 'column' AS col, c -> 'untagged_printed_text_rows' AS untagged
  FROM jsonb_array_elements(
         koldstore.rebuild_segment_summaries('sqlreg.tcv'::regclass, dry_run => true)
           -> 'tables' -> 0 -> 'column_summaries' -> 'columns') c
 ORDER BY 1;
SELECT * FROM sqlreg.tcv_codecs();
SELECT c ->> 'column' AS col, c -> 'retagged_printed_text_rows' AS retagged, (c ->> 'remaining')::int AS remaining
  FROM jsonb_array_elements(
         koldstore.rebuild_segment_summaries('sqlreg.tcv'::regclass) -> 'tables' -> 0 -> 'column_summaries' -> 'columns') c
 ORDER BY 1;
SELECT * FROM sqlreg.tcv_codecs();
SELECT sqlreg.tcv_opened($$ip = '10.0.0.50'$$) AS ip_retagged,
       sqlreg.tcv_opened($$t = '00:01:40'$$) AS t_retagged,
       sqlreg.tcv_opened($$r = '[120,130)'$$) AS r_retagged;

-- Compaction copies its members' text: an output column keeps this major's tag only when every
-- member had it for that column.
UPDATE koldstore.cold_segment_index SET codec_version = 1017
 WHERE table_oid = 'sqlreg.tcv'::regclass
   AND column_id = (SELECT attnum FROM pg_attribute WHERE attrelid = 'sqlreg.tcv'::regclass AND attname = 'ip');
\set QUIET on
\c
\set QUIET off
SET koldstore.flush_execution = 'inline';
SET koldstore.min_max_rows_per_file = 1;
SET koldstore.hydrate_on_write = on;
UPDATE sqlreg.tcv SET tag = 'edited' WHERE id IN (3, 45, 87, 129, 171);
UPDATE sqlreg.tcv_ctl SET tag = 'edited' WHERE id IN (3, 45, 87, 129, 171);
RESET koldstore.hydrate_on_write;
SELECT koldstore.wait_for_async_mirror() IS NOT NULL AS tcv_fenced;
SELECT sqlreg.flush_table('sqlreg.tcv'::regclass) IS NOT NULL AS tcv_reflushed;
SELECT koldstore.wait_for_async_mirror() IS NOT NULL AS tcv_fenced_2;
CREATE TEMP TABLE tcv_old AS
SELECT segment_id FROM koldstore.cold_segments WHERE table_oid = 'sqlreg.tcv'::regclass AND status = 'active';
SELECT (koldstore.compact_table('sqlreg.tcv'::regclass, grace_seconds => 3600) ->> 'compacted')::boolean AS tcv_compacted;
-- Output segments: ip (members printed by 17) gets the unknown-origin codec 1000, t keeps this major.
SELECT a.attname AS col,
       CASE i.codec_version WHEN 1000 + current_setting('server_version_num')::int / 10000 THEN 'this major'
                            ELSE i.codec_version::text END AS codec,
       count(*) > 0 AS present
  FROM koldstore.cold_segment_index i
  JOIN koldstore.cold_segments s ON s.segment_id = i.segment_id AND s.status = 'active'
  JOIN pg_attribute a ON a.attrelid = i.table_oid AND a.attnum = i.column_id
 WHERE i.table_oid = 'sqlreg.tcv'::regclass AND i.segment_id NOT IN (SELECT segment_id FROM tcv_old)
   AND a.attname IN ('ip', 't')
 GROUP BY 1, 2 ORDER BY 1, 2;
SELECT sqlreg.tcv_same(ARRAY[$$ip = '10.0.0.45'$$, $$t = '00:00:45'$$, $$tag = 'edited'$$, $$r = '[87,97)'$$,
                             $$true$$]) AS compacted_mismatches;

SELECT koldstore.unmanage_table('sqlreg.tcv'::regclass) IS NOT NULL AS unmanaged;
DROP TABLE sqlreg.tcv, sqlreg.tcv_ctl;
DROP FUNCTION sqlreg.tcv_opened(text), sqlreg.tcv_same(text[]), sqlreg.tcv_codecs();
