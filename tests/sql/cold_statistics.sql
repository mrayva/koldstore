-- koldstore.analyze_table gives the planner statistics that cover cold rows.
-- Before 2026-12-25 ANALYZE saw only the hot heap, so on a mostly-cold table GROUP BY, DISTINCT,
-- join and equality estimates came from a handful of hot rows (or from defaults), and a GROUP BY
-- estimate could never exceed the hot row count.
-- The table is smaller than ANALYZE's sample, so the statistics, and these checks, are exact.

\set VERBOSITY terse
\set ON_ERROR_STOP off

CREATE FUNCTION sqlreg.estimate(query text) RETURNS numeric LANGUAGE plpgsql AS $$
DECLARE plan jsonb;
BEGIN
  EXECUTE 'EXPLAIN (FORMAT JSON) ' || query INTO plan;
  RETURN (plan -> 0 -> 'Plan' ->> 'Plan Rows')::numeric;
END $$;

CREATE TABLE sqlreg.cst (
  id int PRIMARY KEY,
  grp int NOT NULL,        -- 2000 values, 10 rows each
  cat text NOT NULL,       -- 'common' on 90% of rows
  note text                -- null on half the rows
);
INSERT INTO sqlreg.cst
SELECT g, g % 2000, CASE WHEN g % 10 = 0 THEN 'rare' || (g % 7) ELSE 'common' END,
       CASE WHEN g % 2 = 0 THEN 'n' || g END
FROM generate_series(1, 20000) g;
CREATE TABLE sqlreg.cst_dim (grp int PRIMARY KEY, label text);
INSERT INTO sqlreg.cst_dim SELECT g, 'g' || g FROM generate_series(0, 1999) g;
ANALYZE sqlreg.cst_dim;

SELECT koldstore.manage_table(
  table_name => 'sqlreg.cst'::regclass, storage => 'sqlreg_fs', hot_row_limit => 1, min_flush_rows => 1,
  max_rows_per_file => 5000, migration_order_by => 'id', auto_flush => false
) IS NOT NULL AS cst_managed;
SELECT koldstore.wait_for_async_mirror() IS NOT NULL AS cst_caught_up;
SELECT sqlreg.flush_table('sqlreg.cst'::regclass) IS NOT NULL AS cst_flushed;
-- A few hot rows remain, all in group 7 and category 'common'.
INSERT INTO sqlreg.cst SELECT g, 7, 'common', NULL FROM generate_series(20001, 20020) g;
ANALYZE sqlreg.cst;
SELECT (koldstore.table_status('sqlreg.cst'::regclass) ->> 'cold_row_count')::int AS cst_cold_rows;

-- Hot-only statistics: the groups are capped at the hot rows, and 'rare1' is estimated from defaults.
SELECT sqlreg.estimate('SELECT grp, count(*) FROM sqlreg.cst GROUP BY grp') <= 20 AS groups_capped_by_hot_rows;
SELECT sqlreg.estimate('SELECT DISTINCT cat FROM sqlreg.cst') AS hot_only_distinct_cat;

-- Statistics over the whole table.
SELECT r ->> 'sampled_rows' AS sampled_rows, r ->> 'sample_fraction' AS sample_fraction,
       r ->> 'statistics_table' LIKE 'koldstore_stats.s%' AS statistics_table_named
FROM koldstore.analyze_table('sqlreg.cst'::regclass) r;
SELECT sqlreg.estimate('SELECT grp, count(*) FROM sqlreg.cst GROUP BY grp') AS groups;
SELECT sqlreg.estimate('SELECT DISTINCT cat FROM sqlreg.cst') AS distinct_cat;
SELECT sqlreg.estimate('SELECT * FROM sqlreg.cst WHERE cat = ''common''') BETWEEN 17000 AND 19000 AS common_about_90_percent;
SELECT sqlreg.estimate('SELECT * FROM sqlreg.cst WHERE cat = ''rare1''') BETWEEN 200 AND 400 AS rare1_about_286;
SELECT sqlreg.estimate('SELECT * FROM sqlreg.cst WHERE note IS NULL') BETWEEN 9000 AND 11000 AS note_null_about_half;
SELECT sqlreg.estimate('SELECT * FROM sqlreg.cst c JOIN sqlreg.cst_dim d USING (grp) WHERE d.label = ''g5''')
       BETWEEN 5 AND 20 AS join_about_10;
-- Reads are unchanged.
SELECT count(*) AS total_rows, count(DISTINCT grp) AS groups_seen FROM sqlreg.cst;

-- The statistics table is empty, unreadable and invisible in pg_stats to other roles.
CREATE ROLE sqlreg_cst_reader;
GRANT USAGE ON SCHEMA sqlreg TO sqlreg_cst_reader;
GRANT SELECT ON sqlreg.cst TO sqlreg_cst_reader;
SELECT count(*) AS statistics_rows_stored FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
WHERE n.nspname = 'koldstore_stats' AND c.reltuples > 0;
SET ROLE sqlreg_cst_reader;
SELECT count(*) AS visible_statistics FROM pg_stats WHERE schemaname = 'koldstore_stats';
SELECT koldstore.analyze_table('sqlreg.cst'::regclass);
SELECT sqlreg.estimate('SELECT grp, count(*) FROM sqlreg.cst GROUP BY grp') AS groups_as_reader;
RESET ROLE;

-- A database-wide ANALYZE leaves them in place.
ANALYZE;
SELECT sqlreg.estimate('SELECT grp, count(*) FROM sqlreg.cst GROUP BY grp') AS groups_after_database_analyze;

-- The setting switches them off.
SET koldstore.use_cold_statistics = off;
SELECT sqlreg.estimate('SELECT grp, count(*) FROM sqlreg.cst GROUP BY grp') <= 20 AS groups_capped_with_setting_off;
RESET koldstore.use_cold_statistics;

-- A column added later has no statistics yet (defaults, not the hot rows' statistics).
ALTER TABLE sqlreg.cst ADD COLUMN extra int;
SELECT sqlreg.estimate('SELECT extra, count(*) FROM sqlreg.cst GROUP BY extra') AS groups_of_new_column;
SELECT sqlreg.estimate('SELECT grp, count(*) FROM sqlreg.cst GROUP BY grp') AS groups_after_add_column;

-- A sample smaller than the table: distinct counts are scaled up to the whole table.
SELECT (r ->> 'sampled_rows')::int BETWEEN 3000 AND 5000 AS small_sample_drawn,
       -- Stored as a count, or as a negative fraction of the rows (PostgreSQL's form above 10%).
       (SELECT CASE WHEN (e ->> 'stored')::float8 < 0
                    THEN -(e ->> 'stored')::float8 * (r ->> 'estimated_rows')::float8
                    ELSE (e ->> 'stored')::float8 END
        FROM jsonb_array_elements(r -> 'rescaled_distinct') e
        WHERE e ->> 'column' = 'grp') BETWEEN 1500 AND 2600 AS grp_scaled_up
FROM koldstore.analyze_table('sqlreg.cst'::regclass, sample_rows => 4000) r;
SELECT sqlreg.estimate('SELECT id, count(*) FROM sqlreg.cst GROUP BY id') > 15000 AS unique_column_scaled;
SELECT sqlreg.estimate('SELECT grp, count(*) FROM sqlreg.cst GROUP BY grp') BETWEEN 1500 AND 2600 AS groups_from_small_sample;

-- clear_table_statistics goes back to the hot-only statistics.
SELECT koldstore.clear_table_statistics('sqlreg.cst'::regclass) AS cleared;
SELECT koldstore.clear_table_statistics('sqlreg.cst'::regclass) AS cleared_again;
SELECT sqlreg.estimate('SELECT grp, count(*) FROM sqlreg.cst GROUP BY grp') <= 20 AS groups_capped_after_clear;

-- Unmanaging or dropping the table drops its statistics table.
SELECT koldstore.analyze_table('sqlreg.cst'::regclass) IS NOT NULL AS analyzed_again;
SELECT count(*) AS statistics_tables FROM pg_tables WHERE schemaname = 'koldstore_stats'
  AND tablename = 's' || 'sqlreg.cst'::regclass::oid;
BEGIN;
DROP TABLE sqlreg.cst;
SELECT count(*) AS statistics_tables_in_drop FROM pg_tables WHERE schemaname = 'koldstore_stats';
ROLLBACK;
SELECT count(*) AS statistics_tables_after_rollback FROM pg_tables WHERE schemaname = 'koldstore_stats'
  AND tablename = 's' || 'sqlreg.cst'::regclass::oid;
DROP TABLE sqlreg.cst;
SELECT count(*) AS statistics_tables_after_drop FROM pg_tables WHERE schemaname = 'koldstore_stats';

-- Only shared tables, and only managed ones.
SELECT koldstore.analyze_table('sqlreg.cst_dim'::regclass);

DROP TABLE sqlreg.cst_dim;
REVOKE USAGE ON SCHEMA sqlreg FROM sqlreg_cst_reader;
DROP ROLE sqlreg_cst_reader;
DROP FUNCTION sqlreg.estimate(text);
