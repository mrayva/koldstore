-- A sub-select reading a managed table with a condition that uses only the outer query's row
-- (`WHERE outer.id > 0`). PostgreSQL gates the scan with a Result node over it and over its hot
-- child plan; widening that child to the full row widened only the Result, so planning failed
-- with "variable not found in subplan target list" (fixed 2026-12-27).

\set VERBOSITY terse
\set ON_ERROR_STOP off

-- 200 rows flushed cold, then 20 updated (hot versions hide the cold ones) and 5 inserted hot.
CREATE TABLE sqlreg.cs (id int PRIMARY KEY, v text NOT NULL);
INSERT INTO sqlreg.cs SELECT g, 'cold' FROM generate_series(1, 200) g;
SELECT koldstore.manage_table(
  table_name => 'sqlreg.cs'::regclass, storage => 'sqlreg_fs', hot_row_limit => 1, min_flush_rows => 1,
  migration_order_by => 'id', auto_flush => false
) IS NOT NULL AS managed;
SELECT koldstore.wait_for_async_mirror() IS NOT NULL AS caught_up;
SELECT sqlreg.flush_table('sqlreg.cs'::regclass) IS NOT NULL AS flushed;
SET koldstore.hydrate_on_write = on;
UPDATE sqlreg.cs SET v = 'hot' WHERE id % 10 = 0;
RESET koldstore.hydrate_on_write;
INSERT INTO sqlreg.cs SELECT g, 'new' FROM generate_series(201, 205) g;
SELECT koldstore.wait_for_async_mirror() IS NOT NULL AS caught_up_again;
SELECT count(*) AS live, count(*) FILTER (WHERE v = 'hot') AS updated, count(*) FILTER (WHERE v = 'new') AS inserted
FROM sqlreg.cs;

-- The outer row decides whether the sub-select sees any row.
SELECT o.id, (SELECT count(*) FROM sqlreg.cs c WHERE o.id > 0) AS rows_seen
FROM (VALUES (1), (-1)) o(id) ORDER BY o.id;
SELECT o.id, (SELECT max(c.v) FROM sqlreg.cs c WHERE o.id > 0) AS max_v
FROM (VALUES (1), (-1)) o(id) ORDER BY o.id;
SELECT o.id, (SELECT count(*) FROM sqlreg.cs c WHERE o.id > 0 AND c.v IS NOT NULL) AS with_column_condition
FROM (VALUES (1), (-1)) o(id) ORDER BY o.id;
SELECT o.id, (SELECT count(*) FROM sqlreg.cs c WHERE o.id > 0 AND c.id <= 10) AS key_range
FROM (VALUES (1), (-1)) o(id) ORDER BY o.id;
SELECT o.id, (SELECT array_agg(id ORDER BY id) FROM (SELECT id FROM sqlreg.cs WHERE o.id > 0 ORDER BY id DESC LIMIT 3) l) AS last_keys
FROM (VALUES (1), (-1)) o(id) ORDER BY o.id;
-- The outer table managed too, and the condition in EXISTS / LATERAL.
SELECT o.id, (SELECT count(*) FROM sqlreg.cs c WHERE o.id > 100) AS rows_seen
FROM sqlreg.cs o WHERE o.id IN (5, 150, 203) ORDER BY o.id;
SELECT count(*) AS exists_matches FROM sqlreg.cs o
WHERE EXISTS (SELECT 1 FROM sqlreg.cs c WHERE o.id > 195);
SELECT o.id, l.n FROM (VALUES (1), (-1)) o(id),
  LATERAL (SELECT count(*) AS n FROM sqlreg.cs c WHERE o.id > 0) l ORDER BY o.id;
-- A statement that writes another table, reading the managed one the same way.
CREATE TABLE sqlreg.cs_counts (id int, n bigint);
INSERT INTO sqlreg.cs_counts SELECT o.id, (SELECT count(*) FROM sqlreg.cs c WHERE o.id > 0) FROM (VALUES (1), (-1)) o(id);
SELECT * FROM sqlreg.cs_counts ORDER BY id;
