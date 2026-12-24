-- unmanage_table rebuilds the heap through a temporary copy of the rows that lives only until the
-- end of its transaction: managing and unmanaging the same table again in the same session works,
-- and no copy is left behind.

\set VERBOSITY terse
\set ON_ERROR_STOP off
SET koldstore.flush_execution = 'inline';

CREATE TABLE sqlreg.ut (id bigint PRIMARY KEY, v text);
INSERT INTO sqlreg.ut SELECT g, 'v' || g FROM generate_series(1, 5) g;
SELECT koldstore.manage_table(table_name => 'sqlreg.ut'::regclass, storage => 'sqlreg_fs', hot_row_limit => 1,
  min_flush_rows => 1, migration_order_by => 'id', auto_flush => false) IS NOT NULL AS managed_1;
SELECT sqlreg.flush_table('sqlreg.ut'::regclass) IS NOT NULL AS flushed_1;
SELECT koldstore.unmanage_table('sqlreg.ut'::regclass) IS NOT NULL AS unmanaged_1;
SELECT count(*) AS temp_copies FROM pg_class WHERE relname LIKE 'pg_koldstore_demigrate%' AND relpersistence = 't';
SELECT koldstore.manage_table(table_name => 'sqlreg.ut'::regclass, storage => 'sqlreg_fs', hot_row_limit => 1,
  min_flush_rows => 1, migration_order_by => 'id', auto_flush => false) IS NOT NULL AS managed_2;
SELECT sqlreg.flush_table('sqlreg.ut'::regclass) IS NOT NULL AS flushed_2;
SELECT koldstore.unmanage_table('sqlreg.ut'::regclass) IS NOT NULL AS unmanaged_2;
SELECT count(*) AS n, string_agg(v, ',' ORDER BY id) AS vs FROM sqlreg.ut;
DROP TABLE sqlreg.ut;
