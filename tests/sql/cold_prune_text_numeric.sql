-- Skipping cold row groups by text ranges and by numeric values, on columns without segment
-- statistics. Before 2026-12-26 a text column skipped row groups only for an equality, since
-- Parquet's string statistics are in byte order; numeric is stored as text, so its statistics
-- were in string order ('10.5' < '9') and never used. Now a text range prunes when its collation
-- orders bytes (C, POSIX, ucs_basic, pg_c_utf8), and flush writes each row group's numeric bounds
-- into the file footer. Under any other collation a text range still reads every row group.

\set VERBOSITY terse
\set ON_ERROR_STOP off

-- Row groups the cold side of a query read, from EXPLAIN ANALYZE.
CREATE FUNCTION sqlreg.ctn_row_groups(query text) RETURNS int LANGUAGE plpgsql AS $$
DECLARE line text; total int := 0;
BEGIN
  FOR line IN EXECUTE 'EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF) ' || query LOOP
    IF line ~ 'Row Groups Read:' THEN
      total := total + substring(line FROM 'Row Groups Read: ([0-9]+)')::int;
    END IF;
  END LOOP;
  RETURN total;
END $$;

-- Eight row groups of 500 rows; row group k holds code 'c00k', name 'nk' and amounts
-- 750k+1.5 .. 750k+750.
CREATE TABLE sqlreg.ctn (
  id int PRIMARY KEY,
  code text NOT NULL,
  name varchar(10) COLLATE "C" NOT NULL,
  amount numeric NOT NULL,
  payload text NOT NULL
);
INSERT INTO sqlreg.ctn
SELECT g, 'c' || lpad(((g - 1) / 500)::text, 3, '0'), 'n' || ((g - 1) / 500), g * 1.5, md5(g::text)
FROM generate_series(1, 4000) g;
SELECT koldstore.manage_table(
  table_name => 'sqlreg.ctn'::regclass, storage => 'sqlreg_fs', hot_row_limit => 1, min_flush_rows => 1,
  max_rows_per_file => 4000, parquet_row_group_size => 500, migration_order_by => 'id', auto_flush => false
) IS NOT NULL AS ctn_managed;
SELECT koldstore.wait_for_async_mirror() IS NOT NULL AS ctn_caught_up;
SELECT sqlreg.flush_table('sqlreg.ctn'::regclass) IS NOT NULL AS ctn_flushed;
SELECT count(*) AS segments, sum(row_group_count) AS row_groups
FROM koldstore.cold_segments WHERE table_oid = 'sqlreg.ctn'::regclass AND status = 'active';

-- Text ranges under a byte-ordered collation. Bounds are compared inclusively, so code > 'c005'
-- also keeps the row group whose largest value is 'c005'.
SELECT count(*) AS c_range_rows FROM sqlreg.ctn WHERE code COLLATE "C" BETWEEN 'c003' AND 'c004';
SELECT sqlreg.ctn_row_groups($q$SELECT count(*) FROM sqlreg.ctn WHERE code COLLATE "C" BETWEEN 'c003' AND 'c004'$q$) AS c_range_row_groups;
SELECT count(*) AS c_above_rows FROM sqlreg.ctn WHERE code > 'c005' COLLATE "POSIX";
SELECT sqlreg.ctn_row_groups($q$SELECT count(*) FROM sqlreg.ctn WHERE code > 'c005' COLLATE "POSIX"$q$) AS c_above_row_groups;
SELECT sqlreg.ctn_row_groups($q$SELECT count(*) FROM sqlreg.ctn WHERE code COLLATE ucs_basic < 'c002'$q$) AS ucs_below_row_groups;
-- A varchar column declared COLLATE "C" needs nothing in the query.
SELECT count(*) AS name_rows FROM sqlreg.ctn WHERE name >= 'n6';
SELECT sqlreg.ctn_row_groups($q$SELECT count(*) FROM sqlreg.ctn WHERE name >= 'n6'$q$) AS name_row_groups;
-- Under a linguistic collation the same range reads every row group, with the same answer.
SELECT count(*) AS unicode_rows FROM sqlreg.ctn WHERE code COLLATE "unicode" > 'c005';
SELECT sqlreg.ctn_row_groups($q$SELECT count(*) FROM sqlreg.ctn WHERE code COLLATE "unicode" > 'c005'$q$) AS unicode_row_groups;

-- Numeric, in numeric order (as text, '1000' < '750').
SELECT count(*) AS amount_range_rows FROM sqlreg.ctn WHERE amount BETWEEN 1000 AND 1100;
SELECT sqlreg.ctn_row_groups($q$SELECT count(*) FROM sqlreg.ctn WHERE amount BETWEEN 1000 AND 1100$q$) AS amount_range_row_groups;
SELECT count(*) AS amount_point_rows FROM sqlreg.ctn WHERE amount = 2250.00;
SELECT sqlreg.ctn_row_groups($q$SELECT count(*) FROM sqlreg.ctn WHERE amount = 2250.00$q$) AS amount_point_row_groups;
SELECT count(*) AS amount_above_rows FROM sqlreg.ctn WHERE amount > 5900;
SELECT sqlreg.ctn_row_groups($q$SELECT count(*) FROM sqlreg.ctn WHERE amount > 5900$q$) AS amount_above_row_groups;
SELECT sqlreg.ctn_row_groups($q$SELECT count(*) FROM sqlreg.ctn WHERE amount < 0$q$) AS amount_negative_row_groups;
SELECT count(*) AS total_rows FROM sqlreg.ctn;

SELECT koldstore.wait_for_async_mirror() IS NOT NULL AS ctn_caught_up_before_drop;
DROP TABLE sqlreg.ctn;
DROP FUNCTION sqlreg.ctn_row_groups(text);
