-- Overlapping keys (cold rows updated and flushed again): a filter on a column with segment
-- statistics skips a segment's row groups unless a row group that is read, in a segment that may be
-- older, may hold one of their keys. A re-flushed segment spans the whole key range, so it used to
-- be read whole as soon as any older segment was read; now only its row groups whose key bounds meet
-- the read ones come back. The write guard counts cold matches with the same read.
--
-- Results are compared with an unmanaged copy that gets the same changes.

\set VERBOSITY terse
\set ON_ERROR_STOP off
SET koldstore.flush_execution = 'inline';

CREATE FUNCTION sqlreg.orp_same(preds text[]) RETURNS text
LANGUAGE plpgsql AS $$
DECLARE p text; a text; b text; bad text[] := '{}';
BEGIN
  FOREACH p IN ARRAY preds LOOP
    EXECUTE format('SELECT coalesce(string_agg(t::text, ''|'' ORDER BY id), '''') FROM sqlreg.orp t WHERE %s', p) INTO a;
    EXECUTE format('SELECT coalesce(string_agg(t::text, ''|'' ORDER BY id), '''') FROM sqlreg.orp_ctl t WHERE %s', p) INTO b;
    IF a IS DISTINCT FROM b THEN
      bad := bad || p;
    END IF;
  END LOOP;
  RETURN coalesce(nullif(array_to_string(bad, '; '), ''), 'none');
END
$$;

-- "segments opened / row groups read" for a count over the managed table.
CREATE FUNCTION sqlreg.orp_read(pred text) RETURNS text
LANGUAGE plpgsql AS $$
DECLARE line text; opened text := '0'; groups text := '0';
BEGIN
  FOR line IN EXECUTE 'EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF) SELECT count(*) FROM sqlreg.orp WHERE ' || pred LOOP
    IF line ~ 'Parquet Segments Opened: [0-9]+' THEN
      opened := substring(line from 'Parquet Segments Opened: ([0-9]+)');
    ELSIF line ~ 'Row Groups Read: [0-9]+' THEN
      groups := substring(line from 'Row Groups Read: ([0-9]+)');
    END IF;
  END LOOP;
  RETURN opened || ' / ' || groups;
END
$$;

-- 'rare' only in ids 1..20, the first row group of the first segment.
CREATE TABLE sqlreg.orp (id int PRIMARY KEY, status text NOT NULL, note text NOT NULL);
CREATE INDEX ON sqlreg.orp (status);
INSERT INTO sqlreg.orp SELECT g, CASE WHEN g <= 20 THEN 'rare' ELSE 's' || (g % 5) END, 'n' FROM generate_series(1, 4000) g;
CREATE TABLE sqlreg.orp_ctl AS SELECT * FROM sqlreg.orp;
SELECT koldstore.manage_table(
  table_name => 'sqlreg.orp'::regclass, storage => 'sqlreg_fs', hot_row_limit => 1,
  min_flush_rows => 1, max_rows_per_file => 1000, parquet_row_group_size => 100,
  migration_order_by => 'id', auto_flush => false
) IS NOT NULL AS managed;
SELECT sqlreg.flush_table('sqlreg.orp'::regclass) IS NOT NULL AS flushed;

-- Two waves of scattered updates, each flushed again: two segments spanning ids 3..3999. In the
-- first, id 3 stops being 'rare' (its older version, still 'rare', stays in the first segment) and
-- id 3500 becomes 'rare'.
SET koldstore.hydrate_on_write = on;
SET koldstore.guard_scan_writes = off;
UPDATE sqlreg.orp SET note = 'u1', status = CASE id WHEN 3 THEN 's1' WHEN 3500 THEN 'rare' ELSE status END
 WHERE id % 7 = 3 OR id = 3500;
UPDATE sqlreg.orp_ctl SET note = 'u1', status = CASE id WHEN 3 THEN 's1' WHEN 3500 THEN 'rare' ELSE status END
 WHERE id % 7 = 3 OR id = 3500;
RESET koldstore.guard_scan_writes;
RESET koldstore.hydrate_on_write;
SELECT koldstore.wait_for_async_mirror() IS NOT NULL AS mirrored_1;
SELECT sqlreg.flush_table('sqlreg.orp'::regclass) IS NOT NULL AS reflushed_1;
SET koldstore.hydrate_on_write = on;
SET koldstore.guard_scan_writes = off;
UPDATE sqlreg.orp SET note = 'u2' WHERE id % 11 = 5;
UPDATE sqlreg.orp_ctl SET note = 'u2' WHERE id % 11 = 5;
RESET koldstore.guard_scan_writes;
RESET koldstore.hydrate_on_write;
SELECT koldstore.wait_for_async_mirror() IS NOT NULL AS mirrored_2;
SELECT sqlreg.flush_table('sqlreg.orp'::regclass) IS NOT NULL AS reflushed_2;
SELECT count(*) AS segments, sum(row_group_count) AS row_groups
  FROM koldstore.cold_segments WHERE table_oid = 'sqlreg.orp'::regclass AND status = 'active';
SELECT koldstore.table_status('sqlreg.orp'::regclass)->>'hot_rows' AS hot_rows;

SELECT sqlreg.orp_same(ARRAY[
  $$status = 'rare'$$, $$status = 's1'$$, $$status IN ('rare', 's1')$$, $$status = 'none'$$,
  $$status = 'rare' AND id > 2$$, $$status = 'rare' AND id BETWEEN 3 AND 3600$$,
  $$status = 's3' AND note = 'u2'$$, $$note = 'u1'$$, $$true$$]) AS mismatches;

-- The first segment's first row group, and the re-flushed segments' row groups that meet it (plus,
-- for the first, the one holding id 3500).
SELECT sqlreg.orp_read($$status = 'rare'$$) AS rare_opened_groups,
       sqlreg.orp_read($$status = 'none'$$) AS none_opened_groups,
       sqlreg.orp_read($$status = 'rare' AND id > 2$$) AS rare_above_2_opened_groups;

-- The write guard: the cold 'rare' rows are refused (ids 1, 2, 4..20 and 3500), a filter no cold
-- row matches is not.
UPDATE sqlreg.orp SET note = 'x' WHERE status = 'rare';
UPDATE sqlreg.orp SET note = 'x' WHERE status = 'none';
DELETE FROM sqlreg.orp WHERE status = 'rare' AND id > 3000;

SELECT koldstore.unmanage_table('sqlreg.orp'::regclass) IS NOT NULL AS unmanaged;
DROP TABLE sqlreg.orp, sqlreg.orp_ctl;
DROP FUNCTION sqlreg.orp_same(text[]), sqlreg.orp_read(text);
