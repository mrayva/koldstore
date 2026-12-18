-- Reads and writes of a managed table inside a transaction that has already written it (upstream #121),
-- compared after every step with an unmanaged control table that gets the same statements. Each
-- hydration masks the key's cold copy in its own transaction (koldstore.pending_cold_masks), so the
-- transaction sees exactly its own changes: deleted cold rows stay gone, updated ones no longer match
-- their old values, and later statements can still reach other cold rows.

\set ON_ERROR_STOP off
\set VERBOSITY terse

CREATE TABLE sqlreg.str (id int PRIMARY KEY, n int, v text);
INSERT INTO sqlreg.str SELECT g, g, 'v' || g FROM generate_series(1, 40) g;
CREATE TABLE sqlreg.str_ctl AS SELECT * FROM sqlreg.str;
ALTER TABLE sqlreg.str_ctl ADD PRIMARY KEY (id);
SELECT koldstore.manage_table(
  table_name => 'sqlreg.str'::regclass, storage => 'sqlreg_fs', hot_row_limit => 5,
  min_flush_rows => 1, max_rows_per_file => 10, migration_order_by => 'id', auto_flush => false
) IS NOT NULL AS str_managed;
SELECT sqlreg.flush_table('sqlreg.str'::regclass) IS NOT NULL AS str_flushed;
SELECT koldstore.wait_for_async_mirror() IS NOT NULL AS str_fenced;
SET koldstore.hydrate_on_write = on;

CREATE FUNCTION sqlreg.str_cmp(label text) RETURNS text LANGUAGE sql AS $$
  SELECT label || ': ' ||
         CASE WHEN NOT EXISTS (SELECT * FROM sqlreg.str EXCEPT SELECT * FROM sqlreg.str_ctl)
               AND NOT EXISTS (SELECT * FROM sqlreg.str_ctl EXCEPT SELECT * FROM sqlreg.str)
               AND (SELECT count(*) FROM sqlreg.str) = (SELECT count(*) FROM sqlreg.str_ctl)
              THEN 'same, ' || (SELECT count(*) FROM sqlreg.str) || ' rows'
              ELSE 'DIFFERENT' END
$$;

-- several cold-reaching statements in one transaction, a read after each
BEGIN;
DELETE FROM sqlreg.str WHERE id = 3;
DELETE FROM sqlreg.str_ctl WHERE id = 3;
SELECT sqlreg.str_cmp('after a delete');
SELECT count(*) AS deleted_key_visible FROM sqlreg.str WHERE id = 3;
UPDATE sqlreg.str SET n = n + 1000 WHERE id IN (4, 5);
UPDATE sqlreg.str_ctl SET n = n + 1000 WHERE id IN (4, 5);
SELECT count(*) AS old_value_matches FROM sqlreg.str WHERE n = 4;
UPDATE sqlreg.str SET v = 'range' WHERE id BETWEEN 6 AND 12;
UPDATE sqlreg.str_ctl SET v = 'range' WHERE id BETWEEN 6 AND 12;
INSERT INTO sqlreg.str VALUES (100, 100, 'new');
INSERT INTO sqlreg.str_ctl VALUES (100, 100, 'new');
DELETE FROM sqlreg.str WHERE id = 13;
INSERT INTO sqlreg.str VALUES (13, 13, 'back');
DELETE FROM sqlreg.str_ctl WHERE id = 13;
INSERT INTO sqlreg.str_ctl VALUES (13, 13, 'back');
SELECT sqlreg.str_cmp('before commit');
SELECT string_agg(id::text, ',') AS first_six FROM (SELECT id FROM sqlreg.str ORDER BY id LIMIT 6) s;
COMMIT;
SELECT sqlreg.str_cmp('after commit');

-- a savepoint rolled back, then more work
BEGIN;
UPDATE sqlreg.str SET v = 'sp' WHERE id = 14;
UPDATE sqlreg.str_ctl SET v = 'sp' WHERE id = 14;
SAVEPOINT a;
DELETE FROM sqlreg.str WHERE id IN (15, 16);
DELETE FROM sqlreg.str_ctl WHERE id IN (15, 16);
SELECT sqlreg.str_cmp('inside the savepoint');
ROLLBACK TO a;
SELECT sqlreg.str_cmp('after rollback to savepoint');
DELETE FROM sqlreg.str WHERE id = 17;
DELETE FROM sqlreg.str_ctl WHERE id = 17;
COMMIT;
SELECT sqlreg.str_cmp('after commit 2');

-- a hot row hydrated in an earlier transaction, deleted and read in a later one
SELECT koldstore.wait_for_async_mirror() IS NOT NULL AS str_fenced_2;
BEGIN;
DELETE FROM sqlreg.str WHERE id = 4;
DELETE FROM sqlreg.str_ctl WHERE id = 4;
SELECT count(*) AS earlier_hydrated_key_visible FROM sqlreg.str WHERE id = 4;
COMMIT;

-- purge_where, then reads and another write
BEGIN;
SELECT (koldstore.purge_where('sqlreg.str', 't.id BETWEEN 20 AND 22')) ->> 'purged_cold' AS purged_cold;
DELETE FROM sqlreg.str_ctl WHERE id BETWEEN 20 AND 22;
SELECT sqlreg.str_cmp('after purge_where');
UPDATE sqlreg.str SET v = 'after purge' WHERE id = 23;
UPDATE sqlreg.str_ctl SET v = 'after purge' WHERE id = 23;
COMMIT;
SELECT sqlreg.str_cmp('after commit 3');

-- REPEATABLE READ
BEGIN ISOLATION LEVEL REPEATABLE READ;
DELETE FROM sqlreg.str WHERE id = 24;
DELETE FROM sqlreg.str_ctl WHERE id = 24;
UPDATE sqlreg.str SET n = -1 WHERE id = 25;
UPDATE sqlreg.str_ctl SET n = -1 WHERE id = 25;
SELECT sqlreg.str_cmp('repeatable read');
COMMIT;

-- a rollback leaves everything as it was
BEGIN;
DELETE FROM sqlreg.str WHERE id BETWEEN 26 AND 30;
SELECT count(*) AS rows_inside FROM sqlreg.str;
ROLLBACK;
SELECT sqlreg.str_cmp('after rollback');
SELECT koldstore.wait_for_async_mirror() IS NOT NULL AS str_fenced_3;
SELECT sqlreg.flush_table('sqlreg.str'::regclass) IS NOT NULL AS str_reflushed;
SELECT sqlreg.str_cmp('after flush');

-- a foreign-key cascade into cold child rows after the child table was written in the transaction
CREATE TABLE sqlreg.str_par (id int PRIMARY KEY);
INSERT INTO sqlreg.str_par SELECT g FROM generate_series(1, 5) g;
CREATE TABLE sqlreg.str_kid (id int PRIMARY KEY, par int REFERENCES sqlreg.str_par ON DELETE CASCADE, v text);
INSERT INTO sqlreg.str_kid SELECT g, 1 + g % 5, 'k' || g FROM generate_series(1, 40) g;
SELECT koldstore.manage_table(
  table_name => 'sqlreg.str_kid'::regclass, storage => 'sqlreg_fs', hot_row_limit => 5,
  min_flush_rows => 1, max_rows_per_file => 10, migration_order_by => 'id', auto_flush => false
) IS NOT NULL AS kid_managed;
SELECT sqlreg.flush_table('sqlreg.str_kid'::regclass) IS NOT NULL AS kid_flushed;
SELECT koldstore.wait_for_async_mirror() IS NOT NULL AS kid_fenced;
BEGIN;
UPDATE sqlreg.str_kid SET v = 'touched' WHERE id = 1;
DELETE FROM sqlreg.str_par WHERE id = 3;
SELECT count(*) AS children_of_3, (SELECT count(*) FROM sqlreg.str_kid) AS children FROM sqlreg.str_kid WHERE par = 3;
COMMIT;
SELECT count(*) AS children_of_3_after_commit, (SELECT count(*) FROM sqlreg.str_kid) AS children,
       (SELECT v FROM sqlreg.str_kid WHERE id = 1) AS touched
FROM sqlreg.str_kid WHERE par = 3;
RESET koldstore.hydrate_on_write;
