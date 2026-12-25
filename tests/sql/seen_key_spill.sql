-- A merged read over cold segments whose key ranges overlap keeps every key it has seen, so an
-- older version in another segment can be masked. That set used to live in memory only (with a
-- fail-closed cap, default 1M keys). It now holds 128-bit key fingerprints and spills to temporary
-- files past work_mem x hash_mem_multiplier, bounded by koldstore.max_merge_seen_key_spill (default
-- 10GB) and temp_file_limit; EXPLAIN ANALYZE reports "Seen Keys Spilled". The default key cap is now
-- 0 (none). The files go to temp_tablespaces like PostgreSQL's own, and are counted in the
-- database's temporary-file statistics (and logged per log_temp_files).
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
SHOW koldstore.max_merge_seen_key_spill;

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

-- Spill files count in the database's temporary-file statistics.
CREATE TEMP TABLE sp_stats AS
  SELECT temp_files, temp_bytes FROM pg_stat_database WHERE datname = current_database();
SELECT count(*) > 0 AS scanned FROM sqlreg.sp;
SELECT pg_stat_force_next_flush();
SELECT pg_stat_clear_snapshot();
SELECT d.temp_files > s.temp_files AS temp_files_counted, d.temp_bytes - s.temp_bytes >= 16 * 1024 AS temp_bytes_counted
  FROM pg_stat_database d, sp_stats s WHERE d.datname = current_database();

-- The tighter of koldstore.max_merge_seen_key_spill and temp_file_limit bounds the spill files,
-- and the error names it.
SET koldstore.max_merge_seen_key_spill = '100kB';
SELECT count(*) FROM sqlreg.sp;
SET temp_file_limit = '80kB';
SELECT count(*) FROM sqlreg.sp;
RESET temp_file_limit;
SET koldstore.max_merge_seen_key_spill = -1;
SET temp_file_limit = '100kB';
SELECT count(*) FROM sqlreg.sp;
RESET temp_file_limit;
SELECT count(*) AS rows_without_spill_cap FROM sqlreg.sp;
RESET koldstore.max_merge_seen_key_spill;

-- With temp_tablespaces set, the files go to that tablespace's pgsql_tmp (created on first use).
SET allow_in_place_tablespaces = on;
CREATE TABLESPACE sp_temp_space LOCATION '';
RESET allow_in_place_tablespaces;
SELECT (pg_stat_file(format('pg_tblspc/%s', (SELECT oid FROM pg_tablespace WHERE spcname = 'sp_temp_space')))).isdir AS tablespace_dir;
SET temp_tablespaces = sp_temp_space;
SELECT count(*) AS rows_via_temp_tablespace FROM sqlreg.sp;
SELECT count(*) AS temp_dirs FROM pg_ls_dir(format('pg_tblspc/%s', (SELECT oid FROM pg_tablespace WHERE spcname = 'sp_temp_space'))) v,
  LATERAL pg_ls_dir(format('pg_tblspc/%s/%s', (SELECT oid FROM pg_tablespace WHERE spcname = 'sp_temp_space'), v)) d
 WHERE d = 'pgsql_tmp';
SELECT count(*) AS leftover_files FROM pg_ls_tmpdir((SELECT oid FROM pg_tablespace WHERE spcname = 'sp_temp_space'));
RESET temp_tablespaces;

-- The cap still applies when set.
SET koldstore.max_merge_seen_keys = 5000;
SELECT count(*) FROM sqlreg.sp;
RESET koldstore.max_merge_seen_keys;
RESET work_mem;
RESET hash_mem_multiplier;

SELECT koldstore.unmanage_table('sqlreg.sp'::regclass) IS NOT NULL AS unmanaged;
DROP TABLE sqlreg.sp, sqlreg.sp_ctl, sp_stats;
DROP TABLESPACE sp_temp_space;
DROP FUNCTION sqlreg.sp_digest(regclass), sqlreg.sp_explain(text, text);
