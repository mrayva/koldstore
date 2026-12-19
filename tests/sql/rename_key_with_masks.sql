-- Pending cold masks and re-inserted-key records store a key as a jsonb object by column name.
-- A RENAME COLUMN of a key column rewrites them in the same transaction; before, every read of the
-- table failed ("primary-key JSON missing column") until a flush cleared the masks.

\set VERBOSITY terse
\set ON_ERROR_STOP off

CREATE TABLE sqlreg.rkm (id bigint PRIMARY KEY, v int);
INSERT INTO sqlreg.rkm SELECT g, g FROM generate_series(1, 50) g;
SELECT koldstore.manage_table(
  table_name => 'sqlreg.rkm'::regclass, storage => 'sqlreg_fs', hot_row_limit => 5,
  min_flush_rows => 1, max_rows_per_file => 1000, migration_order_by => 'id', auto_flush => false
) IS NOT NULL AS managed;
SELECT sqlreg.flush_table('sqlreg.rkm'::regclass) IS NOT NULL AS flushed;
SELECT koldstore.wait_for_async_mirror() IS NOT NULL AS fenced;
-- A leader records re-inserted keys too.
UPDATE koldstore.schemas SET options = options || '{"leader": true}'
 WHERE table_oid = 'sqlreg.rkm'::regclass AND active;
SELECT koldstore.delete_row('sqlreg.rkm'::regclass, '{"id": 7}'::jsonb)->>'deleted' AS deleted_7;
SELECT koldstore.update_row('sqlreg.rkm'::regclass, '{"id": 8}'::jsonb, '{"v": 800}'::jsonb) IS NOT NULL AS updated_8;
SELECT koldstore.wait_for_async_mirror() IS NOT NULL AS fenced;
INSERT INTO sqlreg.rkm VALUES (7, 700);
SELECT key FROM koldstore.pending_cold_masks WHERE table_oid = 'sqlreg.rkm'::regclass ORDER BY key;
SELECT key FROM koldstore.reinserted_keys WHERE table_oid = 'sqlreg.rkm'::regclass;

-- A rolled-back rename leaves the stored keys alone.
BEGIN;
ALTER TABLE sqlreg.rkm RENAME COLUMN id TO ident;
ROLLBACK;
SELECT key FROM koldstore.pending_cold_masks WHERE table_oid = 'sqlreg.rkm'::regclass ORDER BY key;

ALTER TABLE sqlreg.rkm RENAME COLUMN id TO ident;
SELECT key FROM koldstore.pending_cold_masks WHERE table_oid = 'sqlreg.rkm'::regclass ORDER BY key;
SELECT key FROM koldstore.reinserted_keys WHERE table_oid = 'sqlreg.rkm'::regclass;
SELECT count(*) AS rows, sum(v) AS total FROM sqlreg.rkm;
SELECT ident, v FROM sqlreg.rkm WHERE ident BETWEEN 6 AND 9 ORDER BY ident;
UPDATE koldstore.schemas SET options = options - 'leader'
 WHERE table_oid = 'sqlreg.rkm'::regclass AND active;

-- Composite key: both key columns renamed.
CREATE TABLE sqlreg.rkm2 (a int, b int, v int, PRIMARY KEY (a, b));
INSERT INTO sqlreg.rkm2 SELECT g, g * 10, g FROM generate_series(1, 30) g;
SELECT koldstore.manage_table(
  table_name => 'sqlreg.rkm2'::regclass, storage => 'sqlreg_fs', hot_row_limit => 5,
  min_flush_rows => 1, max_rows_per_file => 1000, migration_order_by => 'a', auto_flush => false
) IS NOT NULL AS managed;
SELECT sqlreg.flush_table('sqlreg.rkm2'::regclass) IS NOT NULL AS flushed;
SELECT koldstore.delete_row('sqlreg.rkm2'::regclass, '{"a": 3, "b": 30}'::jsonb)->>'deleted' AS deleted_3;
BEGIN;
ALTER TABLE sqlreg.rkm2 RENAME COLUMN a TO x;
ALTER TABLE sqlreg.rkm2 RENAME COLUMN b TO y;
COMMIT;
SELECT key FROM koldstore.pending_cold_masks WHERE table_oid = 'sqlreg.rkm2'::regclass;
SELECT count(*) AS rows, count(*) FILTER (WHERE x = 3) AS row_3 FROM sqlreg.rkm2;
