-- Pruning cold row groups by a column whose values can change: first an indexed timestamp (a
-- segment-statistics column), then columns with no segment statistics. Before 2026-12-26 such a column pruned only while at least two segments held
-- disjoint keys: a table with a single segment read every row group, and once a key was stored
-- in two segments (a cold row updated and flushed again) none of these columns pruned at all.
-- Now one segment prunes, and with re-flushed keys a segment is skipped unless a segment that
-- is read may hold an older version of one of its keys. Moved rows must not come back with
-- their old values.

\set VERBOSITY terse
\set ON_ERROR_STOP off

-- Row groups the cold side of a query read, from EXPLAIN ANALYZE.
CREATE FUNCTION sqlreg.cps_row_groups(query text) RETURNS int LANGUAGE plpgsql AS $$
DECLARE line text; total int := 0;
BEGIN
  FOR line IN EXECUTE 'EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF) ' || query LOOP
    IF line ~ 'Row Groups Read:' THEN
      total := total + substring(line FROM 'Row Groups Read: ([0-9]+)')::int;
    END IF;
  END LOOP;
  RETURN total;
END $$;

CREATE TABLE sqlreg.cps (id int PRIMARY KEY, ts timestamptz NOT NULL, payload text NOT NULL);
CREATE INDEX ON sqlreg.cps (ts);
INSERT INTO sqlreg.cps SELECT g, '2026-01-01'::timestamptz + g * interval '1 second', md5(g::text) FROM generate_series(1, 4000) g;
SELECT koldstore.manage_table(
  table_name => 'sqlreg.cps'::regclass, storage => 'sqlreg_fs', hot_row_limit => 1, min_flush_rows => 1,
  max_rows_per_file => 4000, parquet_row_group_size => 500, migration_order_by => 'id', auto_flush => false
) IS NOT NULL AS cps_managed;
SELECT koldstore.wait_for_async_mirror() IS NOT NULL AS cps_caught_up;
SELECT sqlreg.flush_table('sqlreg.cps'::regclass) IS NOT NULL AS cps_flushed;
SELECT count(*) AS segments, sum(row_group_count) AS row_groups
FROM koldstore.cold_segments WHERE table_oid = 'sqlreg.cps'::regclass AND status = 'active';

-- One segment: a range and an equality on the timestamp read one row group of eight.
SELECT count(*) AS range_rows FROM sqlreg.cps WHERE ts BETWEEN '2026-01-01 00:25:01' AND '2026-01-01 00:29:59';
SELECT sqlreg.cps_row_groups($q$SELECT count(*) FROM sqlreg.cps WHERE ts BETWEEN '2026-01-01 00:25:01' AND '2026-01-01 00:29:59'$q$) AS range_row_groups;
SELECT count(*) AS point_rows FROM sqlreg.cps WHERE ts = '2026-01-01 00:50:00';
SELECT sqlreg.cps_row_groups($q$SELECT count(*) FROM sqlreg.cps WHERE ts = '2026-01-01 00:50:00'$q$) AS point_row_groups;

-- Move rows 1600..1649 (in the row group of ids 1501..2000) far ahead, and flush them again:
-- their keys now have an old version in the first segment and a new one in the second.
SET koldstore.hydrate_on_write = on;
UPDATE sqlreg.cps SET ts = '2030-01-01'::timestamptz + id * interval '1 second' WHERE id BETWEEN 1600 AND 1649;
RESET koldstore.hydrate_on_write;
SELECT koldstore.wait_for_async_mirror() IS NOT NULL AS cps_caught_up_again;
SELECT sqlreg.flush_table('sqlreg.cps'::regclass) IS NOT NULL AS cps_flushed_again;
SELECT count(*) AS segments FROM koldstore.cold_segments WHERE table_oid = 'sqlreg.cps'::regclass AND status = 'active';

-- The moved rows' old timestamps: 450 rows, not 500 (their old versions must stay hidden), from
-- one row group of the first segment plus the second segment.
SELECT count(*) AS old_range_rows FROM sqlreg.cps WHERE ts BETWEEN '2026-01-01 00:25:01' AND '2026-01-01 00:33:20';
SELECT count(*) AS moved_rows_at_old_ts FROM sqlreg.cps
WHERE ts BETWEEN '2026-01-01 00:25:01' AND '2026-01-01 00:33:20' AND id BETWEEN 1600 AND 1649;
SELECT sqlreg.cps_row_groups($q$SELECT count(*) FROM sqlreg.cps WHERE ts BETWEEN '2026-01-01 00:25:01' AND '2026-01-01 00:33:20'$q$) AS old_range_row_groups;
-- Their new timestamps: the first segment is older than the second, so it is skipped.
SELECT count(*) AS new_range_rows FROM sqlreg.cps WHERE ts >= '2030-01-01';
SELECT sqlreg.cps_row_groups($q$SELECT count(*) FROM sqlreg.cps WHERE ts >= '2030-01-01'$q$) AS new_range_row_groups;
-- A range no row moved out of: one row group, the second segment (ids 1600..1649) cannot shadow it.
SELECT count(*) AS other_range_rows FROM sqlreg.cps WHERE ts BETWEEN '2026-01-01 00:58:21' AND '2026-01-01 01:06:40';
SELECT sqlreg.cps_row_groups($q$SELECT count(*) FROM sqlreg.cps WHERE ts BETWEEN '2026-01-01 00:58:21' AND '2026-01-01 01:06:40'$q$) AS other_range_row_groups;
SELECT count(*) AS total_rows FROM sqlreg.cps;

SELECT koldstore.wait_for_async_mirror() IS NOT NULL AS cps_caught_up_before_drop;
DROP TABLE sqlreg.cps;

-- Columns without segment statistics (no index, not in pruning_columns). Since 2026-12-26 every
-- column of a new segment has row-group min/max in the Parquet footer, and while each key has one
-- cold version a range on an integer column, or an equality on a text column, skips row groups by
-- them. Before, such a filter read every row group.
CREATE TABLE sqlreg.cpn (id int PRIMARY KEY, grp int NOT NULL, code text NOT NULL, payload text NOT NULL);
INSERT INTO sqlreg.cpn SELECT g, g / 100, 'c' || lpad((g / 500)::text, 3, '0'), md5(g::text) FROM generate_series(1, 4000) g;
SELECT koldstore.manage_table(
  table_name => 'sqlreg.cpn'::regclass, storage => 'sqlreg_fs', hot_row_limit => 1, min_flush_rows => 1,
  max_rows_per_file => 4000, parquet_row_group_size => 500, migration_order_by => 'id', auto_flush => false
) IS NOT NULL AS cpn_managed;
SELECT koldstore.wait_for_async_mirror() IS NOT NULL AS cpn_caught_up;
SELECT sqlreg.flush_table('sqlreg.cpn'::regclass) IS NOT NULL AS cpn_flushed;

SELECT count(*) AS grp_rows FROM sqlreg.cpn WHERE grp BETWEEN 26 AND 28;
SELECT sqlreg.cps_row_groups($q$SELECT count(*) FROM sqlreg.cpn WHERE grp BETWEEN 26 AND 28$q$) AS grp_row_groups;
SELECT count(*) AS code_rows FROM sqlreg.cpn WHERE code = 'c005';
SELECT sqlreg.cps_row_groups($q$SELECT count(*) FROM sqlreg.cpn WHERE code = 'c005'$q$) AS code_row_groups;
-- A text range is not pruned by bytes (collation order differs): every row group.
SELECT sqlreg.cps_row_groups($q$SELECT count(*) FROM sqlreg.cpn WHERE code BETWEEN 'c005' AND 'c005~'$q$) AS code_range_row_groups;

-- Move rows 1600..1649 (grp 16) to grp 9000 and flush them again: keys in two segments, so
-- footer statistics no longer prune, and the moved rows' old grp must not come back.
SET koldstore.hydrate_on_write = on;
UPDATE sqlreg.cpn SET grp = 9000 WHERE id BETWEEN 1600 AND 1649;
RESET koldstore.hydrate_on_write;
SELECT koldstore.wait_for_async_mirror() IS NOT NULL AS cpn_caught_up_again;
SELECT sqlreg.flush_table('sqlreg.cpn'::regclass) IS NOT NULL AS cpn_flushed_again;
SELECT count(*) AS grp16_rows FROM sqlreg.cpn WHERE grp = 16;
SELECT count(*) AS grp9000_rows FROM sqlreg.cpn WHERE grp = 9000;
SELECT count(*) AS grp_rows_after FROM sqlreg.cpn WHERE grp BETWEEN 26 AND 28;

SELECT koldstore.wait_for_async_mirror() IS NOT NULL AS cpn_caught_up_before_drop;
DROP TABLE sqlreg.cpn;
DROP FUNCTION sqlreg.cps_row_groups(text);
