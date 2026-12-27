-- Columns without segment statistics skip row groups by their Parquet footer's min/max. While each
-- key had one cold version that was all; once keys overlap (cold rows updated and flushed again)
-- footer pruning was switched off and every row group was read. Now the footers are checked before
-- reading and a skipped row group is read again if a row group that is read, in a segment that may
-- be older, may hold one of its keys (the rule overlap_row_group_prune covers for columns with
-- segment statistics). The write guard counts cold matches with the same read.
--
-- Results are compared with an unmanaged copy that gets the same changes.

\set VERBOSITY terse
\set ON_ERROR_STOP off
SET koldstore.flush_execution = 'inline';

CREATE FUNCTION sqlreg.ofp_same(preds text[]) RETURNS text
LANGUAGE plpgsql AS $$
DECLARE p text; a text; b text; bad text[] := '{}';
BEGIN
  FOREACH p IN ARRAY preds LOOP
    EXECUTE format('SELECT coalesce(string_agg(t::text, ''|'' ORDER BY id), '''') FROM sqlreg.ofp t WHERE %s', p) INTO a;
    EXECUTE format('SELECT coalesce(string_agg(t::text, ''|'' ORDER BY id), '''') FROM sqlreg.ofp_ctl t WHERE %s', p) INTO b;
    IF a IS DISTINCT FROM b THEN
      bad := bad || p;
    END IF;
  END LOOP;
  RETURN coalesce(nullif(array_to_string(bad, '; '), ''), 'none');
END
$$;

-- "segments opened / row groups read" for a count over the managed table.
CREATE FUNCTION sqlreg.ofp_read(pred text) RETURNS text
LANGUAGE plpgsql AS $$
DECLARE line text; opened text := '0'; groups text := '0';
BEGIN
  FOR line IN EXECUTE 'EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF) SELECT count(*) FROM sqlreg.ofp WHERE ' || pred LOOP
    IF line ~ 'Parquet Segments Opened: [0-9]+' THEN
      opened := substring(line from 'Parquet Segments Opened: ([0-9]+)');
    ELSIF line ~ 'Row Groups Read: [0-9]+' THEN
      groups := substring(line from 'Row Groups Read: ([0-9]+)');
    END IF;
  END LOOP;
  RETURN opened || ' / ' || groups;
END
$$;

-- No index: `plain`, `tag` and `gen` get footer statistics only. `plain` follows the key; `gen`
-- counts the row's updates.
CREATE TABLE sqlreg.ofp (id int PRIMARY KEY, plain int NOT NULL, tag text NOT NULL, gen int NOT NULL, note text NOT NULL);
INSERT INTO sqlreg.ofp SELECT g, g, 't' || lpad((g / 100)::text, 3, '0'), 0, 'n' FROM generate_series(1, 4000) g;
CREATE TABLE sqlreg.ofp_ctl AS SELECT * FROM sqlreg.ofp;
SELECT koldstore.manage_table(
  table_name => 'sqlreg.ofp'::regclass, storage => 'sqlreg_fs', hot_row_limit => 1,
  min_flush_rows => 1, max_rows_per_file => 1000, parquet_row_group_size => 100,
  migration_order_by => 'id', auto_flush => false
) IS NOT NULL AS managed;
SELECT sqlreg.flush_table('sqlreg.ofp'::regclass) IS NOT NULL AS flushed;

-- Scattered updates flushed again: a segment spanning ids 3..3999. Id 1501 moves out of the range
-- 1500..1599 (its older version, inside it, stays in the second segment) and id 3504 moves in.
SET koldstore.hydrate_on_write = on;
SET koldstore.guard_scan_writes = off;
UPDATE sqlreg.ofp SET note = 'u1', gen = 1, plain = CASE id WHEN 1501 THEN 9999 WHEN 3504 THEN 1550 ELSE plain END,
       tag = CASE id WHEN 1501 THEN 'zzz' ELSE tag END
 WHERE id % 7 = 3 OR id = 3504;
UPDATE sqlreg.ofp_ctl SET note = 'u1', gen = 1, plain = CASE id WHEN 1501 THEN 9999 WHEN 3504 THEN 1550 ELSE plain END,
       tag = CASE id WHEN 1501 THEN 'zzz' ELSE tag END
 WHERE id % 7 = 3 OR id = 3504;
RESET koldstore.guard_scan_writes;
RESET koldstore.hydrate_on_write;
SELECT koldstore.wait_for_async_mirror() IS NOT NULL AS mirrored;
SELECT sqlreg.flush_table('sqlreg.ofp'::regclass) IS NOT NULL AS reflushed;
SELECT count(*) AS segments, sum(row_group_count) AS row_groups
  FROM koldstore.cold_segments WHERE table_oid = 'sqlreg.ofp'::regclass AND status = 'active';
SELECT koldstore.table_status('sqlreg.ofp'::regclass)->>'hot_rows' AS hot_rows;

SELECT sqlreg.ofp_same(ARRAY[
  $$plain BETWEEN 1500 AND 1599$$, $$plain = 1501$$, $$plain = 1550$$, $$plain > 5000$$,
  $$tag = 't015'$$, $$tag = 'zzz'$$, $$tag = 'nope'$$, $$note = 'u1' AND plain < 200$$,
  $$plain BETWEEN 1500 AND 1599 AND id > 1000$$, $$gen = 0$$, $$gen = 0 AND id BETWEEN 1500 AND 1599$$,
  $$gen = 1$$, $$true$$]) AS mismatches;

-- The second segment's row group of 1500..1599, and the re-flushed segment's row groups that meet
-- it or hold a matching value; a value no row has reads nothing.
SELECT sqlreg.ofp_read($$plain BETWEEN 1500 AND 1599$$) AS range_opened_groups,
       sqlreg.ofp_read($$tag = 't015'$$) AS tag_opened_groups,
       sqlreg.ofp_read($$tag = 'nope'$$) AS nothing_opened_groups;
-- Every row group of the re-flushed segment has gen = 1 only, so its footer rules it out for gen = 0,
-- but it holds the newer version of updated keys whose older version (gen = 0) is read: the row
-- group next to ids 1500..1599 is read again, the others stay skipped.
SELECT sqlreg.ofp_read($$gen = 0 AND id BETWEEN 1500 AND 1599$$) AS stale_guard_opened_groups;

-- The write guard: cold rows in the range are refused, a value no cold row has is not.
UPDATE sqlreg.ofp SET note = 'x' WHERE plain BETWEEN 1500 AND 1599;
UPDATE sqlreg.ofp SET note = 'x' WHERE tag = 'nope';
UPDATE sqlreg.ofp SET note = 'x' WHERE gen = 0 AND id BETWEEN 1500 AND 1599;

SELECT koldstore.unmanage_table('sqlreg.ofp'::regclass) IS NOT NULL AS unmanaged;
DROP TABLE sqlreg.ofp, sqlreg.ofp_ctl;
DROP FUNCTION sqlreg.ofp_same(text[]), sqlreg.ofp_read(text);
