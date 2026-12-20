-- A unique jsonb column treats the JSON null literal as a value, not as SQL NULL: a second JSON
-- null is refused against a cold row holding one, through a plain unique constraint and a partial
-- unique index, while SQL NULLs never conflict and the JSON string "null" is a different value.

\set VERBOSITY terse
\set ON_ERROR_STOP off

CREATE TABLE sqlreg.uj (id bigint PRIMARY KEY, u jsonb UNIQUE, p jsonb, n int);
CREATE UNIQUE INDEX uj_p_partial ON sqlreg.uj (p) WHERE n >= 0;
INSERT INTO sqlreg.uj SELECT g,
  CASE WHEN g = 1 THEN 'null'::jsonb ELSE to_jsonb(g) END,
  CASE WHEN g = 1 THEN 'null'::jsonb ELSE to_jsonb(-g) END, 0
FROM generate_series(1, 60) g;
SELECT koldstore.manage_table(
  table_name => 'sqlreg.uj'::regclass, storage => 'sqlreg_fs', hot_row_limit => 5,
  min_flush_rows => 1, max_rows_per_file => 20, migration_order_by => 'id', auto_flush => false
) IS NOT NULL AS uj_managed;
SELECT sqlreg.flush_table('sqlreg.uj'::regclass) IS NOT NULL AS uj_flushed;

INSERT INTO sqlreg.uj VALUES (100, '5', '0', 0);
INSERT INTO sqlreg.uj VALUES (101, 'null', '1', 0);
INSERT INTO sqlreg.uj VALUES (102, NULL, NULL, 0);
INSERT INTO sqlreg.uj VALUES (103, NULL, NULL, 0);
UPDATE sqlreg.uj SET u = 'null' WHERE id = 102;
INSERT INTO sqlreg.uj VALUES (104, '7777', 'null', 0);
INSERT INTO sqlreg.uj VALUES (105, '7778', 'null', -1);
INSERT INTO sqlreg.uj VALUES (106, '"null"', '"null"', 0);
SELECT id, u::text, p::text, n FROM sqlreg.uj WHERE id = 1 OR id >= 100 ORDER BY id;
