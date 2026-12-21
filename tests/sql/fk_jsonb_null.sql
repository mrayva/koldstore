-- Foreign keys on a jsonb key treat the JSON null literal as a value, not SQL NULL: a parent whose
-- JSON null key a cold child still references cannot be deleted or re-keyed, ON DELETE CASCADE
-- reaches such cold children, and a child may reference a cold parent whose key is JSON null.

\set VERBOSITY terse
\set ON_ERROR_STOP off

-- managed child -> plain parent
CREATE TABLE sqlreg.fjp (k jsonb PRIMARY KEY);
INSERT INTO sqlreg.fjp VALUES ('null'), ('1'), ('2'), ('3');
CREATE TABLE sqlreg.fjc (id bigint PRIMARY KEY, pk jsonb REFERENCES sqlreg.fjp (k), n int);
INSERT INTO sqlreg.fjc SELECT g, CASE WHEN g = 1 THEN 'null'::jsonb WHEN g = 2 THEN '1'::jsonb END, 0
FROM generate_series(1, 60) g;
SELECT koldstore.manage_table(
  table_name => 'sqlreg.fjc'::regclass, storage => 'sqlreg_fs', hot_row_limit => 5,
  min_flush_rows => 1, max_rows_per_file => 20, migration_order_by => 'id', auto_flush => false
) IS NOT NULL AS fjc_managed;
SELECT sqlreg.flush_table('sqlreg.fjc'::regclass) IS NOT NULL AS fjc_flushed;
DELETE FROM sqlreg.fjp WHERE k = '1';
DELETE FROM sqlreg.fjp WHERE k = 'null';
UPDATE sqlreg.fjp SET k = '9' WHERE k = 'null';
DELETE FROM sqlreg.fjp WHERE k = '2';
UPDATE sqlreg.fjp SET k = '4' WHERE k = '3';
SELECT string_agg(k::text, ',' ORDER BY k::text) AS parents_left FROM sqlreg.fjp;

-- ON DELETE CASCADE
CREATE TABLE sqlreg.fcp (k jsonb PRIMARY KEY);
INSERT INTO sqlreg.fcp VALUES ('null'), ('1');
CREATE TABLE sqlreg.fcc (id bigint PRIMARY KEY, pk jsonb REFERENCES sqlreg.fcp (k) ON DELETE CASCADE, n int);
INSERT INTO sqlreg.fcc SELECT g, CASE WHEN g <= 3 THEN 'null'::jsonb WHEN g = 4 THEN '1'::jsonb END, 0
FROM generate_series(1, 60) g;
SELECT koldstore.manage_table(
  table_name => 'sqlreg.fcc'::regclass, storage => 'sqlreg_fs', hot_row_limit => 5,
  min_flush_rows => 1, max_rows_per_file => 20, migration_order_by => 'id', auto_flush => false
) IS NOT NULL AS fcc_managed;
SELECT sqlreg.flush_table('sqlreg.fcc'::regclass) IS NOT NULL AS fcc_flushed;
DELETE FROM sqlreg.fcp WHERE k = 'null';
SELECT count(*) FILTER (WHERE pk = 'null'::jsonb) AS null_children_left,
       count(*) FILTER (WHERE pk = '1'::jsonb) AS other_children_left FROM sqlreg.fcc;

-- plain child -> managed parent (non-key unique column)
CREATE TABLE sqlreg.fip (id bigint PRIMARY KEY, k jsonb UNIQUE, n int);
INSERT INTO sqlreg.fip SELECT g, CASE WHEN g = 1 THEN 'null'::jsonb ELSE to_jsonb(g) END, 0
FROM generate_series(1, 60) g;
SELECT koldstore.manage_table(
  table_name => 'sqlreg.fip'::regclass, storage => 'sqlreg_fs', hot_row_limit => 5,
  min_flush_rows => 1, max_rows_per_file => 20, migration_order_by => 'id', auto_flush => false
) IS NOT NULL AS fip_managed;
SELECT sqlreg.flush_table('sqlreg.fip'::regclass) IS NOT NULL AS fip_flushed;
CREATE TABLE sqlreg.fic (id bigint PRIMARY KEY, pk jsonb REFERENCES sqlreg.fip (k));
INSERT INTO sqlreg.fic VALUES (1, '5');
INSERT INTO sqlreg.fic VALUES (2, 'null');
INSERT INTO sqlreg.fic VALUES (3, NULL);
INSERT INTO sqlreg.fic VALUES (4, '999999');
SELECT string_agg(coalesce(pk::text, 'SQL NULL'), ',' ORDER BY id) AS children FROM sqlreg.fic;
