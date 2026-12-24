-- `pruning_columns`, `bloom_filter_columns` and `migration_order_by` name columns. Renaming (or
-- dropping) such a column used to leave the stored name dangling: every schema refresh failed
-- ("unknown pruning_columns column"), so the table stayed on its pre-ALTER schema. The refresh now
-- follows the change by stable column id, also when two columns swap names.
--
-- Oracle: an unmanaged copy of the table holding the same rows.

\set VERBOSITY terse
\set ON_ERROR_STOP off
SET koldstore.flush_execution = 'inline';

CREATE FUNCTION sqlreg.rp_opened(pred text) RETURNS int
LANGUAGE plpgsql AS $$
DECLARE line text; found int;
BEGIN
  FOR line IN EXECUTE 'EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF) SELECT * FROM sqlreg.rp WHERE ' || pred LOOP
    IF line ~ 'Parquet Segments Opened: [0-9]+' THEN
      found := substring(line from 'Parquet Segments Opened: ([0-9]+)')::int;
    END IF;
  END LOOP;
  RETURN found;
END
$$;

CREATE FUNCTION sqlreg.rp_same(preds text[]) RETURNS int
LANGUAGE plpgsql AS $$
DECLARE p text; a text; b text; bad int := 0;
BEGIN
  FOREACH p IN ARRAY preds LOOP
    EXECUTE format('SELECT coalesce(string_agg(t::text, ''|'' ORDER BY id), '''') FROM sqlreg.rp t WHERE %s', p) INTO a;
    EXECUTE format('SELECT coalesce(string_agg(t::text, ''|'' ORDER BY id), '''') FROM sqlreg.rp_ctl t WHERE %s', p) INTO b;
    IF a IS DISTINCT FROM b THEN
      bad := bad + 1;
      RAISE NOTICE 'mismatch: %', p;
    END IF;
  END LOOP;
  RETURN bad;
END
$$;

-- Row 205 alone holds the middle value of each column.
CREATE TABLE sqlreg.rp (id bigint PRIMARY KEY, pos bigint NOT NULL, category text, code text, extra text);
INSERT INTO sqlreg.rp SELECT g, g,
  CASE WHEN g = 205 THEN 'hot' WHEN g % 2 = 0 THEN 'even' ELSE 'odd' END,
  CASE WHEN g = 205 THEN 'b' WHEN g % 2 = 0 THEN 'a' ELSE 'c' END,
  CASE WHEN g = 205 THEN 'y' WHEN g % 2 = 0 THEN 'x' ELSE 'z' END
FROM generate_series(1, 400) g;
CREATE TABLE sqlreg.rp_ctl AS SELECT * FROM sqlreg.rp;
CREATE FUNCTION sqlreg.rp_options() RETURNS TABLE (pruning jsonb, bloom jsonb, order_by text)
LANGUAGE sql AS $$
  SELECT options -> 'pruning_columns', options -> 'bloom_filter_columns', options ->> 'migration_order_by'
    FROM koldstore.schemas WHERE table_oid = 'sqlreg.rp'::regclass AND active
$$;
SELECT koldstore.manage_table(
  table_name => 'sqlreg.rp'::regclass, storage => 'sqlreg_fs', hot_row_limit => 5,
  min_flush_rows => 1, max_rows_per_file => 20, migration_order_by => 'pos', auto_flush => false,
  pruning_columns => ARRAY['category', 'code', 'extra'], bloom_filter_columns => ARRAY['code']
) IS NOT NULL AS managed;
SELECT sqlreg.flush_table('sqlreg.rp'::regclass) IS NOT NULL AS flushed;
SELECT * FROM sqlreg.rp_options();
SELECT sqlreg.rp_opened($$category = 'hot'$$) AS category_hot, sqlreg.rp_opened($$code = 'b'$$) AS code_b;

-- A rename: no warning, the options follow, old segments still prune under the new name.
ALTER TABLE sqlreg.rp RENAME COLUMN category TO kind;
ALTER TABLE sqlreg.rp_ctl RENAME COLUMN category TO kind;
SELECT * FROM sqlreg.rp_options();
SELECT sqlreg.rp_opened($$kind = 'hot'$$) AS kind_hot;

-- Two listed columns swap names, and the order column is renamed.
ALTER TABLE sqlreg.rp RENAME COLUMN code TO tmp_name;
ALTER TABLE sqlreg.rp RENAME COLUMN extra TO code;
ALTER TABLE sqlreg.rp RENAME COLUMN tmp_name TO extra;
ALTER TABLE sqlreg.rp RENAME COLUMN pos TO position;
ALTER TABLE sqlreg.rp_ctl RENAME COLUMN code TO tmp_name;
ALTER TABLE sqlreg.rp_ctl RENAME COLUMN extra TO code;
ALTER TABLE sqlreg.rp_ctl RENAME COLUMN tmp_name TO extra;
ALTER TABLE sqlreg.rp_ctl RENAME COLUMN pos TO position;
SELECT * FROM sqlreg.rp_options();
SELECT sqlreg.rp_opened($$extra = 'b'$$) AS extra_b, sqlreg.rp_opened($$code = 'y'$$) AS code_y;

-- New rows flush under the new names, and every predicate still matches the copy.
INSERT INTO sqlreg.rp SELECT g, g, 'new', 'n', 'm' FROM generate_series(401, 440) g;
INSERT INTO sqlreg.rp_ctl SELECT g, g, 'new', 'n', 'm' FROM generate_series(401, 440) g;
SELECT koldstore.wait_for_async_mirror() IS NOT NULL AS caught_up;
SELECT sqlreg.flush_table('sqlreg.rp'::regclass) IS NOT NULL AS flushed_after_renames;
SELECT sum(row_count) >= 435 AS new_rows_cold FROM koldstore.cold_segments WHERE table_oid = 'sqlreg.rp'::regclass AND retired_generation IS NULL;
SELECT sqlreg.rp_opened($$kind = 'new'$$) <= 3 AS new_rows_prune;
SELECT sqlreg.rp_same(ARRAY[$$kind = 'hot'$$, $$kind = 'new'$$, $$extra = 'b'$$, $$code = 'y'$$, $$code = 'm'$$,
                            $$extra = 'n'$$, $$position > 430$$]) AS mismatches;

-- Dropping a listed column takes it out of the lists.
ALTER TABLE sqlreg.rp DROP COLUMN extra;
ALTER TABLE sqlreg.rp_ctl DROP COLUMN extra;
SELECT * FROM sqlreg.rp_options();
INSERT INTO sqlreg.rp SELECT g, g, 'late', 'l' FROM generate_series(441, 460) g;
INSERT INTO sqlreg.rp_ctl SELECT g, g, 'late', 'l' FROM generate_series(441, 460) g;
SELECT koldstore.wait_for_async_mirror() IS NOT NULL AS caught_up;
SELECT sqlreg.flush_table('sqlreg.rp'::regclass) IS NOT NULL AS flushed_after_drop;
SELECT sum(row_count) >= 455 AS late_rows_cold FROM koldstore.cold_segments WHERE table_oid = 'sqlreg.rp'::regclass AND retired_generation IS NULL;
SELECT sqlreg.rp_same(ARRAY[$$kind = 'hot'$$, $$code = 'y'$$, $$code = 'm'$$, $$code = 'l'$$, $$kind = 'late'$$]) AS mismatches_after_drop;

SELECT koldstore.unmanage_table('sqlreg.rp'::regclass) IS NOT NULL AS unmanaged;
DROP TABLE sqlreg.rp, sqlreg.rp_ctl;
DROP FUNCTION sqlreg.rp_opened(text), sqlreg.rp_same(text[]), sqlreg.rp_options();
