-- A merged read over cold segments whose key ranges overlap keeps every key it has seen, so an
-- older version in another segment can be masked. That set used to live in memory only (with a
-- fail-closed cap, default 1M keys). It now holds 128-bit key fingerprints and spills to temporary
-- files past work_mem x hash_mem_multiplier, bounded by temp_file_limit; EXPLAIN ANALYZE reports
-- "Seen Keys Spilled". The default cap is now 0 (none).
--
-- The flush order column n is a scrambled permutation of the key, so every segment spans almost the
-- whole key range. Oracle: an unmanaged copy of the table.

\set VERBOSITY terse
\set ON_ERROR_STOP off
SET koldstore.flush_execution = 'inline';

CREATE FUNCTION sqlreg.sp_digest(rel regclass) RETURNS text
LANGUAGE plpgsql AS $$
DECLARE d text;
BEGIN
  EXECUTE format('SELECT md5(coalesce(string_agg(t::text, ''|'' ORDER BY id), '''')) FROM %s t', rel) INTO d;
  RETURN d;
END
$$;

CREATE FUNCTION sqlreg.sp_explain(query text, label text) RETURNS bigint
LANGUAGE plpgsql AS $$
DECLARE line text; found bigint := 0;
BEGIN
  FOR line IN EXECUTE 'EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF) ' || query LOOP
    IF line ~ (label || ': [0-9]+') THEN
      found := found + substring(line from label || ': ([0-9]+)')::bigint;
    END IF;
  END LOOP;
  RETURN found;
END
$$;

CREATE TABLE sqlreg.sp (id bigint PRIMARY KEY, n bigint NOT NULL, v text);
INSERT INTO sqlreg.sp SELECT g, (g * 7919) % 20011, 'v' || g FROM generate_series(1, 20000) g;
CREATE TABLE sqlreg.sp_ctl AS SELECT * FROM sqlreg.sp;
SELECT koldstore.manage_table(
  table_name => 'sqlreg.sp'::regclass, storage => 'sqlreg_fs', hot_row_limit => 5,
  min_flush_rows => 1, max_rows_per_file => 1000, migration_order_by => 'n', auto_flush => false
) IS NOT NULL AS managed;
SELECT koldstore.wait_for_async_mirror() IS NOT NULL AS caught_up;
SELECT sqlreg.flush_table('sqlreg.sp'::regclass) IS NOT NULL AS flushed;
-- Re-flushed updates put some keys into two segments (newest must win).
SET koldstore.hydrate_on_write = on;
UPDATE sqlreg.sp SET v = 'edited' WHERE id % 97 = 0;
UPDATE sqlreg.sp_ctl SET v = 'edited' WHERE id % 97 = 0;
DELETE FROM sqlreg.sp WHERE id % 101 = 0;
DELETE FROM sqlreg.sp_ctl WHERE id % 101 = 0;
RESET koldstore.hydrate_on_write;
SELECT koldstore.wait_for_async_mirror() IS NOT NULL AS caught_up_2;
SELECT sqlreg.flush_table('sqlreg.sp'::regclass) IS NOT NULL AS reflushed;
SELECT count(*) >= 20 AS many_segments FROM koldstore.cold_segments
 WHERE table_oid = 'sqlreg.sp'::regclass AND status = 'active';

SHOW koldstore.max_merge_seen_keys;

-- Ample memory: nothing spills.
SET work_mem = '64MB';
SELECT sqlreg.sp_explain('SELECT * FROM sqlreg.sp', 'Seen Keys') >= 19000 AS keys_retained,
       sqlreg.sp_explain('SELECT * FROM sqlreg.sp', 'Seen Keys Spilled') AS spilled_with_64mb;

-- Minimum memory: the set spills, and every answer still matches the copy.
SET work_mem = '64kB';
SET hash_mem_multiplier = 1;
SELECT sqlreg.sp_explain('SELECT * FROM sqlreg.sp', 'Seen Keys Spilled') > 0 AS spilled_with_64kb;
SELECT sqlreg.sp_digest('sqlreg.sp') = sqlreg.sp_digest('sqlreg.sp_ctl') AS same_rows;
SELECT count(*) AS rows, count(DISTINCT id) AS distinct_ids FROM sqlreg.sp;
SELECT count(*) FILTER (WHERE v = 'edited') AS edited, count(*) FILTER (WHERE id % 101 = 0) AS deleted_left
  FROM sqlreg.sp;
SELECT (SELECT count(*) FROM sqlreg.sp WHERE v LIKE 'v1%') = (SELECT count(*) FROM sqlreg.sp_ctl WHERE v LIKE 'v1%') AS filtered_same;

-- A rescan (a correlated subquery runs the scan once per outer row) restores the checkpoint,
-- spilled runs included.
SELECT v.i, (SELECT count(*) FROM sqlreg.sp t WHERE t.v <> v.i::text) AS per_pass
  FROM (VALUES (1), (2), (3)) v(i) ORDER BY v.i;
SELECT sqlreg.sp_explain($$SELECT v.i, (SELECT count(*) FROM sqlreg.sp t WHERE t.v <> v.i::text) FROM (VALUES (1), (2), (3)) v(i)$$,
                         'Seen Keys Spilled') > 0 AS rescans_spilled;

-- The spill files are unlinked when created: nothing is left in pgsql_tmp.
SELECT count(*) AS leftover_files FROM pg_ls_dir('base/pgsql_tmp', true, false) f WHERE f LIKE '%koldstore_seen%';

-- temp_file_limit bounds the spill files.
SET temp_file_limit = '100kB';
SELECT count(*) FROM sqlreg.sp;
RESET temp_file_limit;

-- The cap still applies when set.
SET koldstore.max_merge_seen_keys = 5000;
SELECT count(*) FROM sqlreg.sp;
RESET koldstore.max_merge_seen_keys;
RESET work_mem;
RESET hash_mem_multiplier;

SELECT koldstore.unmanage_table('sqlreg.sp'::regclass) IS NOT NULL AS unmanaged;
DROP TABLE sqlreg.sp, sqlreg.sp_ctl;
DROP FUNCTION sqlreg.sp_digest(regclass), sqlreg.sp_explain(text, text);
