-- Merged reads stay whole across errors caught by subtransactions (PL/pgSQL EXCEPTION blocks).
-- Before 2026-12-24, all silently:
--   * any subtransaction abort dropped every merge scan's state, so a WHERE function that caught
--     an error ended the read it was called from after the rows already returned: here 1 row
--     (the hot one) instead of 11;
--   * an error raised inside a scan's hot child (its quals) and caught by an enclosing block left
--     the planner hook off for the rest of the session: every later read of a managed table was
--     a plain heap scan and saw only hot rows;
--   * a merge read inside a function in another merge read's WHERE clause was planned with the
--     hook off and saw only hot rows (here 1 instead of 6).

\set VERBOSITY terse
\set ON_ERROR_STOP off

CREATE TABLE sqlreg.sxs (id bigint PRIMARY KEY, v text);
INSERT INTO sqlreg.sxs SELECT g, 'cold ' || g FROM generate_series(1, 10) g;
SELECT koldstore.manage_table(
  table_name => 'sqlreg.sxs'::regclass, storage => 'sqlreg_fs', hot_row_limit => 5, min_flush_rows => 1,
  max_rows_per_file => 1000, migration_order_by => 'id', auto_flush => false
) IS NOT NULL AS sxs_managed;
SELECT koldstore.wait_for_async_mirror() IS NOT NULL AS sxs_caught_up;
SELECT sqlreg.flush_table('sqlreg.sxs'::regclass) IS NOT NULL AS sxs_flushed;
INSERT INTO sqlreg.sxs VALUES (11, 'hot');
SELECT koldstore.wait_for_async_mirror() IS NOT NULL AS sxs_caught_up_2;
SELECT (koldstore.table_status('sqlreg.sxs'::regclass) ->> 'cold_row_count')::int AS sxs_cold_rows;

CREATE FUNCTION sqlreg.sxs_catches(bigint) RETURNS boolean LANGUAGE plpgsql AS $$
BEGIN
  PERFORM 1 / 0;
  RETURN true;
EXCEPTION WHEN division_by_zero THEN
  RETURN true;
END $$;

-- The function catches an error for every row; every row is still returned.
SELECT count(*) AS rows_with_caught_error, count(*) FILTER (WHERE v LIKE 'cold%') AS cold_rows_with_caught_error
FROM sqlreg.sxs WHERE sqlreg.sxs_catches(id);
SELECT string_agg(id::text, ',' ORDER BY id) AS ids_with_caught_error
FROM sqlreg.sxs WHERE sqlreg.sxs_catches(id) AND (id > 8 OR id < 3);

-- A scan inside the block that rolls back.
CREATE FUNCTION sqlreg.sxs_scan_then_fail() RETURNS bigint LANGUAGE plpgsql AS $$
DECLARE n bigint;
BEGIN
  BEGIN
    SELECT count(*) INTO n FROM sqlreg.sxs WHERE id > 0 OR id < 0;
    PERFORM 1 / 0;
  EXCEPTION WHEN division_by_zero THEN NULL;
  END;
  RETURN n;
END $$;
SELECT sqlreg.sxs_scan_then_fail() AS scan_in_rolled_back_block;

-- A merge read inside a function in another merge read's WHERE clause sees cold rows too.
CREATE FUNCTION sqlreg.sxs_inner_count(bigint) RETURNS boolean LANGUAGE plpgsql AS $$
DECLARE n bigint;
BEGIN
  SELECT count(*) INTO n FROM sqlreg.sxs WHERE id > 5 OR id < 0;
  PERFORM set_config('sqlreg.sxs_seen', current_setting('sqlreg.sxs_seen', true) || ' ' || n, false);
  RETURN true;
END $$;
SELECT set_config('sqlreg.sxs_seen', '', false) IS NOT NULL AS reset_seen;
SELECT count(*) AS outer_rows FROM sqlreg.sxs WHERE sqlreg.sxs_inner_count(id) AND (id > 0 OR id < 0);
SELECT DISTINCT unnest(string_to_array(trim(current_setting('sqlreg.sxs_seen')), ' ')) AS inner_counts;
SELECT a.id, (SELECT count(*) FROM sqlreg.sxs b WHERE b.id > a.id OR b.id < 0) AS later_rows
FROM sqlreg.sxs a WHERE a.id > 8 OR a.id < 0 ORDER BY 1;

-- That, with the inner read inside a block that then fails.
CREATE FUNCTION sqlreg.sxs_nested(bigint) RETURNS boolean LANGUAGE plpgsql AS $$
DECLARE n bigint;
BEGIN
  BEGIN
    SELECT count(*) INTO n FROM sqlreg.sxs WHERE id > 5 OR id < 0;
    PERFORM 1 / 0;
  EXCEPTION WHEN division_by_zero THEN RETURN n = 6;
  END;
END $$;
SELECT count(*) AS rows_with_nested_failing_scan FROM sqlreg.sxs WHERE sqlreg.sxs_nested(id);

-- A cursor opened outside a failed block.
CREATE FUNCTION sqlreg.sxs_cursor() RETURNS text LANGUAGE plpgsql AS $$
DECLARE c refcursor; r record; got text := '';
BEGIN
  OPEN c FOR SELECT id FROM sqlreg.sxs WHERE id > 0 OR id < 0 ORDER BY id;
  BEGIN
    FETCH c INTO r; got := got || r.id;
    PERFORM 1 / 0;
  EXCEPTION WHEN division_by_zero THEN got := got || ' caught';
  END;
  FETCH c INTO r; got := got || ' then ' || r.id;
  CLOSE c;
  RETURN got;
END $$;
SELECT sqlreg.sxs_cursor() AS cursor_across_failed_block;

-- An error raised inside the scan (by its quals) and caught by an enclosing block.
CREATE FUNCTION sqlreg.sxs_escape() RETURNS text LANGUAGE plpgsql AS $$
DECLARE n bigint;
BEGIN
  BEGIN
    SELECT count(*) INTO n FROM sqlreg.sxs WHERE 10 / (id - 11) > -100;
  EXCEPTION WHEN division_by_zero THEN RETURN 'caught';
  END;
  RETURN 'no error: ' || n;
END $$;
SELECT sqlreg.sxs_escape() AS error_in_scan;
SELECT count(*) AS rows_after_error_in_scan, count(*) FILTER (WHERE v LIKE 'cold%') AS cold_after_error_in_scan FROM sqlreg.sxs;

-- A cursor whose fetch fails inside a block: PostgreSQL marks it failed; later reads are whole.
CREATE FUNCTION sqlreg.sxs_cursor_fails() RETURNS text LANGUAGE plpgsql AS $$
DECLARE c refcursor; r record; got text := '';
BEGIN
  OPEN c FOR SELECT id FROM sqlreg.sxs WHERE 10 / (id - 11) > -100 OR id < 0;
  BEGIN
    FETCH c INTO r;
  EXCEPTION WHEN division_by_zero THEN got := 'fetch failed';
  END;
  BEGIN
    FETCH c INTO r;
  EXCEPTION WHEN others THEN got := got || ', then: ' || regexp_replace(SQLERRM, '<unnamed portal [0-9]+>', '<portal>');
  END;
  RETURN got;
END $$;
SELECT sqlreg.sxs_cursor_fails() AS cursor_fetch_fails;
SELECT count(*) AS rows_after_cursor_failure FROM sqlreg.sxs;

-- Savepoints rolled back between statements leave later reads whole.
BEGIN;
SAVEPOINT a;
SELECT count(*) AS in_savepoint FROM sqlreg.sxs;
ROLLBACK TO SAVEPOINT a;
SELECT count(*) AS after_rollback_to_savepoint FROM sqlreg.sxs;
COMMIT;

SELECT koldstore.unmanage_table('sqlreg.sxs'::regclass) IS NOT NULL AS sxs_unmanaged;
DROP TABLE sqlreg.sxs;
DROP FUNCTION sqlreg.sxs_catches(bigint), sqlreg.sxs_scan_then_fail(), sqlreg.sxs_nested(bigint), sqlreg.sxs_cursor(),
  sqlreg.sxs_inner_count(bigint), sqlreg.sxs_escape(), sqlreg.sxs_cursor_fails();
