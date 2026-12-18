-- An UPDATE/DELETE that matches cold rows after an earlier write to the table in the same transaction.
-- It used to skip them silently (a DELETE of 601 rows deleted only the already-hot ones), and was then
-- refused, because the merged view was stale for keys changed here. Since 2026-12-18 the hydration masks
-- (koldstore.pending_cold_masks) keep that view exact, and with hydrate_on_write the statement hydrates
-- and changes the cold rows like any other. With hydrate_on_write off, cold rows still cannot be changed
-- by a plain statement, so it is refused whenever it matches any.

\set ON_ERROR_STOP off
\set VERBOSITY terse

CREATE TABLE sqlreg.sd (id bigint PRIMARY KEY, n int NOT NULL, v text);
INSERT INTO sqlreg.sd SELECT g, g, 'v' || g FROM generate_series(1, 40) g;
SELECT koldstore.manage_table(
  table_name => 'sqlreg.sd'::regclass, storage => 'sqlreg_fs', hot_row_limit => 2,
  min_flush_rows => 1, max_rows_per_file => 10, migration_order_by => 'id', auto_flush => false
) IS NOT NULL AS sd_managed;
SELECT koldstore.wait_for_async_mirror() IS NOT NULL AS sd_caught_up;
SELECT sqlreg.flush_table('sqlreg.sd'::regclass) IS NOT NULL AS sd_flushed;
SELECT koldstore.wait_for_async_mirror() IS NOT NULL AS sd_fenced;
SET koldstore.hydrate_on_write = on;

-- first statement hydrates 5, 10 ...; a second one over other cold rows hydrates them too
BEGIN;
UPDATE sqlreg.sd SET v = 'a' WHERE id IN (5, 10);
DELETE FROM sqlreg.sd WHERE id BETWEEN 20 AND 25;
ROLLBACK;

-- re-editing rows this transaction already hydrated is fine
BEGIN;
UPDATE sqlreg.sd SET v = 'a' WHERE id IN (5, 10);
UPDATE sqlreg.sd SET v = 'b' WHERE id IN (5, 10);
DELETE FROM sqlreg.sd WHERE id = 5;
COMMIT;
SELECT koldstore.wait_for_async_mirror() IS NOT NULL AS sd_fenced_2;
SELECT id, v FROM sqlreg.sd WHERE id IN (5, 10) ORDER BY id;

-- a later statement matching nothing cold is fine too
BEGIN;
INSERT INTO sqlreg.sd VALUES (100, 1, 'new');
UPDATE sqlreg.sd SET v = 'x' WHERE id = 100;
COMMIT;

-- the same statements in their own transactions apply to every cold row
DELETE FROM sqlreg.sd WHERE id BETWEEN 20 AND 25;
SELECT koldstore.wait_for_async_mirror() IS NOT NULL AS sd_fenced_3;
SELECT count(*) AS sd_between_20_25 FROM sqlreg.sd WHERE id BETWEEN 20 AND 25;

-- allow_same_txn_cold_reads no longer changes anything here: the cold rows are deleted
BEGIN;
SET LOCAL koldstore.allow_same_txn_cold_reads = on;
UPDATE sqlreg.sd SET v = 'a' WHERE id = 11;
DELETE FROM sqlreg.sd WHERE id BETWEEN 30 AND 32;
COMMIT;
RESET koldstore.hydrate_on_write;

-- The same rule with hydrate_on_write off (the default): the cold-match guard used to be skipped
-- after an earlier write, so these committed while changing nothing cold. Now they are refused.
BEGIN;
INSERT INTO sqlreg.sd VALUES (101, 1, 'new');
DELETE FROM sqlreg.sd WHERE id BETWEEN 26 AND 28;
ROLLBACK;
BEGIN;
UPDATE sqlreg.sd SET v = 'x' WHERE id = 100;
UPDATE sqlreg.sd SET v = 'changed' WHERE n BETWEEN 33 AND 35;
ROLLBACK;
BEGIN;
UPDATE sqlreg.sd SET v = 'x' WHERE id = 100;
DELETE FROM sqlreg.sd WHERE id < 30 AND random() >= 0;
ROLLBACK;
-- rows the heap holds are still fine after an earlier write
BEGIN;
UPDATE sqlreg.sd SET v = 'y' WHERE id = 100;
UPDATE sqlreg.sd SET v = 'z' WHERE id >= 100;
COMMIT;
SELECT koldstore.wait_for_async_mirror() IS NOT NULL AS sd_fenced_4;
SELECT count(*) FILTER (WHERE v = 'changed') AS sd_changed_33_35, count(*) AS sd_rows_26_28
FROM sqlreg.sd WHERE n BETWEEN 33 AND 35 OR id BETWEEN 26 AND 28;
SELECT id, v FROM sqlreg.sd WHERE id >= 100 ORDER BY id;
