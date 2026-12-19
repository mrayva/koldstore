-- The change-log applier resolves key, order and scope columns by their current names, while
-- pgoutput describes a change with the column names it had when the change was written. A change
-- written before a RENAME COLUMN but applied after it (here: in the same transaction) used to fail
-- on every apply run, stopping mirror capture for every managed table in the database.

\set VERBOSITY terse
\set ON_ERROR_STOP off

CREATE TABLE sqlreg.arc (id bigint PRIMARY KEY, ts timestamptz NOT NULL DEFAULT now(), v int);
SELECT koldstore.manage_table(
  table_name => 'sqlreg.arc'::regclass, storage => 'sqlreg_fs', hot_row_limit => 5,
  min_flush_rows => 1, max_rows_per_file => 1000, migration_order_by => 'ts', auto_flush => false
) IS NOT NULL AS managed;

-- Key column renamed after an insert in the same transaction.
BEGIN;
INSERT INTO sqlreg.arc (id, v) VALUES (1, 1);
ALTER TABLE sqlreg.arc RENAME COLUMN id TO rid;
COMMIT;
SELECT koldstore.wait_for_async_mirror() IS NOT NULL AS key_rename_applied;

-- Order and key columns renamed, with inserts on both sides of the renames.
BEGIN;
INSERT INTO sqlreg.arc (rid, v) VALUES (2, 2);
ALTER TABLE sqlreg.arc RENAME COLUMN ts TO made;
ALTER TABLE sqlreg.arc RENAME COLUMN rid TO id;
INSERT INTO sqlreg.arc (id, v) VALUES (3, 3);
COMMIT;
SELECT koldstore.wait_for_async_mirror() IS NOT NULL AS order_and_key_rename_applied;

-- Renamed away and back within one transaction.
BEGIN;
INSERT INTO sqlreg.arc (id, v) VALUES (4, 4);
ALTER TABLE sqlreg.arc RENAME COLUMN id TO tmp;
INSERT INTO sqlreg.arc (tmp, v) VALUES (5, 5);
ALTER TABLE sqlreg.arc RENAME COLUMN tmp TO id;
COMMIT;
UPDATE sqlreg.arc SET v = 30 WHERE id = 3;
DELETE FROM sqlreg.arc WHERE id = 4;
SELECT koldstore.wait_for_async_mirror() IS NOT NULL AS rename_back_applied;
SELECT id, op, length(order_key) > 0 AS has_order_key FROM koldstore.sqlreg_arc__cl ORDER BY id;

-- Composite key: one key column renamed and a column added in the same transaction.
CREATE TABLE sqlreg.arc2 (a int, b text, v int, PRIMARY KEY (b, a));
SELECT koldstore.manage_table(
  table_name => 'sqlreg.arc2'::regclass, storage => 'sqlreg_fs', hot_row_limit => 5,
  min_flush_rows => 1, max_rows_per_file => 1000, migration_order_by => 'a', auto_flush => false
) IS NOT NULL AS managed;
BEGIN;
INSERT INTO sqlreg.arc2 VALUES (1, 'x', 1);
ALTER TABLE sqlreg.arc2 RENAME COLUMN b TO bb;
ALTER TABLE sqlreg.arc2 ADD COLUMN w int;
INSERT INTO sqlreg.arc2 VALUES (2, 'y', 2, 2);
COMMIT;
SELECT koldstore.wait_for_async_mirror() IS NOT NULL AS composite_rename_applied;
SELECT a, bb, op FROM koldstore.sqlreg_arc2__cl ORDER BY a;
SELECT count(*) AS rows FROM sqlreg.arc;

-- Two key columns swap names after an insert in the same transaction: every old name still exists,
-- on the other column, so names must be compared by position.
CREATE TABLE sqlreg.arc3 (a int, b int, v int, PRIMARY KEY (a, b));
SELECT koldstore.manage_table(
  table_name => 'sqlreg.arc3'::regclass, storage => 'sqlreg_fs', hot_row_limit => 5,
  min_flush_rows => 1, max_rows_per_file => 1000, migration_order_by => 'a', auto_flush => false
) IS NOT NULL AS managed;
BEGIN;
INSERT INTO sqlreg.arc3 VALUES (1, 10, 1);
ALTER TABLE sqlreg.arc3 RENAME COLUMN a TO tmp;
ALTER TABLE sqlreg.arc3 RENAME COLUMN b TO a;
ALTER TABLE sqlreg.arc3 RENAME COLUMN tmp TO b;
INSERT INTO sqlreg.arc3 (b, a, v) VALUES (2, 20, 2);
COMMIT;
SELECT koldstore.wait_for_async_mirror() IS NOT NULL AS swap_applied;
SELECT b, a, op FROM koldstore.sqlreg_arc3__cl ORDER BY b;
