-- DROP TABLE right after a large write to a managed table, while the change-log apply is still
-- writing that table's mirror. Before 2026-12-26 the DROP deleted the table's manifest row, the
-- apply then waited for it to update its row counters, and the DROP waited for the apply's lock on
-- the mirror: "deadlock detected". unmanage_table did the same. Each round must drop or unmanage
-- cleanly, and the apply must go on.

\set VERBOSITY terse
\set ON_ERROR_STOP off

CREATE TABLE sqlreg.dda_1 (id int PRIMARY KEY, payload text NOT NULL);
SELECT koldstore.manage_table(table_name => 'sqlreg.dda_1'::regclass, storage => 'sqlreg_fs', hot_row_limit => 1000000, auto_flush => false) IS NOT NULL AS managed_1;
INSERT INTO sqlreg.dda_1 SELECT g, repeat('x', 40) FROM generate_series(1, 60000) g;
UPDATE sqlreg.dda_1 SET payload = 'y' WHERE id % 3 = 0;
DROP TABLE sqlreg.dda_1;

CREATE TABLE sqlreg.dda_2 (id int PRIMARY KEY, payload text NOT NULL);
SELECT koldstore.manage_table(table_name => 'sqlreg.dda_2'::regclass, storage => 'sqlreg_fs', hot_row_limit => 1000000, auto_flush => false) IS NOT NULL AS managed_2;
INSERT INTO sqlreg.dda_2 SELECT g, repeat('x', 40) FROM generate_series(1, 60000) g;
UPDATE sqlreg.dda_2 SET payload = 'y' WHERE id % 3 = 0;
DROP TABLE sqlreg.dda_2;

CREATE TABLE sqlreg.dda_3 (id int PRIMARY KEY, payload text NOT NULL);
SELECT koldstore.manage_table(table_name => 'sqlreg.dda_3'::regclass, storage => 'sqlreg_fs', hot_row_limit => 1000000, auto_flush => false) IS NOT NULL AS managed_3;
INSERT INTO sqlreg.dda_3 SELECT g, repeat('x', 40) FROM generate_series(1, 60000) g;
UPDATE sqlreg.dda_3 SET payload = 'y' WHERE id % 3 = 0;
DROP TABLE sqlreg.dda_3;

CREATE TABLE sqlreg.dda_4 (id int PRIMARY KEY, payload text NOT NULL);
SELECT koldstore.manage_table(table_name => 'sqlreg.dda_4'::regclass, storage => 'sqlreg_fs', hot_row_limit => 1000000, auto_flush => false) IS NOT NULL AS managed_4;
INSERT INTO sqlreg.dda_4 SELECT g, repeat('x', 40) FROM generate_series(1, 60000) g;
UPDATE sqlreg.dda_4 SET payload = 'y' WHERE id % 3 = 0;
DROP TABLE sqlreg.dda_4;

CREATE TABLE sqlreg.dda_5 (id int PRIMARY KEY, payload text NOT NULL);
SELECT koldstore.manage_table(table_name => 'sqlreg.dda_5'::regclass, storage => 'sqlreg_fs', hot_row_limit => 1000000, auto_flush => false) IS NOT NULL AS managed_5;
INSERT INTO sqlreg.dda_5 SELECT g, repeat('x', 40) FROM generate_series(1, 60000) g;
UPDATE sqlreg.dda_5 SET payload = 'y' WHERE id % 3 = 0;
DROP TABLE sqlreg.dda_5;

CREATE TABLE sqlreg.dda_6 (id int PRIMARY KEY, payload text NOT NULL);
SELECT koldstore.manage_table(table_name => 'sqlreg.dda_6'::regclass, storage => 'sqlreg_fs', hot_row_limit => 1000000, auto_flush => false) IS NOT NULL AS managed_6;
INSERT INTO sqlreg.dda_6 SELECT g, repeat('x', 40) FROM generate_series(1, 60000) g;
UPDATE sqlreg.dda_6 SET payload = 'y' WHERE id % 3 = 0;
DROP TABLE sqlreg.dda_6;

CREATE TABLE sqlreg.dda_7 (id int PRIMARY KEY, payload text NOT NULL);
SELECT koldstore.manage_table(table_name => 'sqlreg.dda_7'::regclass, storage => 'sqlreg_fs', hot_row_limit => 1000000, auto_flush => false) IS NOT NULL AS managed_7;
INSERT INTO sqlreg.dda_7 SELECT g, repeat('x', 40) FROM generate_series(1, 60000) g;
UPDATE sqlreg.dda_7 SET payload = 'y' WHERE id % 3 = 0;
DROP TABLE sqlreg.dda_7;

CREATE TABLE sqlreg.dda_8 (id int PRIMARY KEY, payload text NOT NULL);
SELECT koldstore.manage_table(table_name => 'sqlreg.dda_8'::regclass, storage => 'sqlreg_fs', hot_row_limit => 1000000, auto_flush => false) IS NOT NULL AS managed_8;
INSERT INTO sqlreg.dda_8 SELECT g, repeat('x', 40) FROM generate_series(1, 60000) g;
UPDATE sqlreg.dda_8 SET payload = 'y' WHERE id % 3 = 0;
DROP TABLE sqlreg.dda_8;

-- Two managed tables written in one transaction and dropped together.
CREATE TABLE sqlreg.dda_a (id int PRIMARY KEY, payload text NOT NULL);
CREATE TABLE sqlreg.dda_b (id int PRIMARY KEY, payload text NOT NULL);
SELECT koldstore.manage_table(table_name => 'sqlreg.dda_a'::regclass, storage => 'sqlreg_fs', hot_row_limit => 1000000, auto_flush => false) IS NOT NULL AS managed_a;
SELECT koldstore.manage_table(table_name => 'sqlreg.dda_b'::regclass, storage => 'sqlreg_fs', hot_row_limit => 1000000, auto_flush => false) IS NOT NULL AS managed_b;
BEGIN;
INSERT INTO sqlreg.dda_a SELECT g, repeat('x', 40) FROM generate_series(1, 60000) g;
INSERT INTO sqlreg.dda_b SELECT g, repeat('x', 40) FROM generate_series(1, 60000) g;
COMMIT;
DROP TABLE sqlreg.dda_b, sqlreg.dda_a;

-- unmanage_table right after a large write: it deletes the manifest row and drops the mirror too.

CREATE TABLE sqlreg.ddu_1 (id int PRIMARY KEY, payload text NOT NULL);
SELECT koldstore.manage_table(table_name => 'sqlreg.ddu_1'::regclass, storage => 'sqlreg_fs', hot_row_limit => 1000000, auto_flush => false) IS NOT NULL AS managed_u1;
INSERT INTO sqlreg.ddu_1 SELECT g, repeat('x', 40) FROM generate_series(1, 60000) g;
UPDATE sqlreg.ddu_1 SET payload = 'y' WHERE id % 3 = 0;
SELECT koldstore.unmanage_table('sqlreg.ddu_1'::regclass) IS NOT NULL AS unmanaged_u1;
SELECT count(*) AS rows_u1, count(*) FILTER (WHERE payload = 'y') AS updated_u1 FROM sqlreg.ddu_1;
DROP TABLE sqlreg.ddu_1;

CREATE TABLE sqlreg.ddu_2 (id int PRIMARY KEY, payload text NOT NULL);
SELECT koldstore.manage_table(table_name => 'sqlreg.ddu_2'::regclass, storage => 'sqlreg_fs', hot_row_limit => 1000000, auto_flush => false) IS NOT NULL AS managed_u2;
INSERT INTO sqlreg.ddu_2 SELECT g, repeat('x', 40) FROM generate_series(1, 60000) g;
UPDATE sqlreg.ddu_2 SET payload = 'y' WHERE id % 3 = 0;
SELECT koldstore.unmanage_table('sqlreg.ddu_2'::regclass) IS NOT NULL AS unmanaged_u2;
SELECT count(*) AS rows_u2, count(*) FILTER (WHERE payload = 'y') AS updated_u2 FROM sqlreg.ddu_2;
DROP TABLE sqlreg.ddu_2;

CREATE TABLE sqlreg.ddu_3 (id int PRIMARY KEY, payload text NOT NULL);
SELECT koldstore.manage_table(table_name => 'sqlreg.ddu_3'::regclass, storage => 'sqlreg_fs', hot_row_limit => 1000000, auto_flush => false) IS NOT NULL AS managed_u3;
INSERT INTO sqlreg.ddu_3 SELECT g, repeat('x', 40) FROM generate_series(1, 60000) g;
UPDATE sqlreg.ddu_3 SET payload = 'y' WHERE id % 3 = 0;
SELECT koldstore.unmanage_table('sqlreg.ddu_3'::regclass) IS NOT NULL AS unmanaged_u3;
SELECT count(*) AS rows_u3, count(*) FILTER (WHERE payload = 'y') AS updated_u3 FROM sqlreg.ddu_3;
DROP TABLE sqlreg.ddu_3;

CREATE TABLE sqlreg.ddu_4 (id int PRIMARY KEY, payload text NOT NULL);
SELECT koldstore.manage_table(table_name => 'sqlreg.ddu_4'::regclass, storage => 'sqlreg_fs', hot_row_limit => 1000000, auto_flush => false) IS NOT NULL AS managed_u4;
INSERT INTO sqlreg.ddu_4 SELECT g, repeat('x', 40) FROM generate_series(1, 60000) g;
UPDATE sqlreg.ddu_4 SET payload = 'y' WHERE id % 3 = 0;
SELECT koldstore.unmanage_table('sqlreg.ddu_4'::regclass) IS NOT NULL AS unmanaged_u4;
SELECT count(*) AS rows_u4, count(*) FILTER (WHERE payload = 'y') AS updated_u4 FROM sqlreg.ddu_4;
DROP TABLE sqlreg.ddu_4;

-- Nothing of the dropped tables is left, and the apply still works.
SELECT count(*) AS mirrors_left FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
WHERE n.nspname = 'koldstore' AND (c.relname LIKE 'sqlreg_dda%' OR c.relname LIKE 'sqlreg_ddu%');
SELECT count(*) AS manifest_rows_left FROM koldstore.manifest m
WHERE NOT EXISTS (SELECT 1 FROM pg_class c WHERE c.oid = m.table_oid);
CREATE TABLE sqlreg.dda_after (id int PRIMARY KEY);
SELECT koldstore.manage_table(table_name => 'sqlreg.dda_after'::regclass, storage => 'sqlreg_fs', hot_row_limit => 1000000, auto_flush => false) IS NOT NULL AS managed_after;
INSERT INTO sqlreg.dda_after SELECT generate_series(1, 100);
SELECT koldstore.wait_for_async_mirror() IS NOT NULL AS apply_caught_up;
SELECT count(*) AS after_rows FROM sqlreg.dda_after;
DROP TABLE sqlreg.dda_after;
