-- Every cold Parquet file carries koldstore's own per-row fields (seq, op, deleted,
-- schema_version; the reader also knows their underscore forms), and the change-log mirror keeps
-- seq and op beside the key. A table column with one of these names used to be accepted, and after
-- the first flush the table could not be read (with `op`, not even count(*)). Such names are now
-- refused by manage_table, and an ALTER TABLE that adds or renames a column to one on a managed
-- table is rolled back. Names match exactly: "Seq" or "OP" are ordinary names.

\set VERBOSITY terse
\set ON_ERROR_STOP off
SET koldstore.flush_execution = 'inline';

-- manage_table refuses each reserved name, also as a key column, and leaves the table unmanaged.
CREATE TABLE sqlreg.rc_seq (id bigint PRIMARY KEY, seq bigint);
CREATE TABLE sqlreg.rc_op (id bigint PRIMARY KEY, op text);
CREATE TABLE sqlreg.rc_key (seq bigint PRIMARY KEY, v text);
CREATE TABLE sqlreg.rc_old (id bigint PRIMARY KEY, _schema_version int);
SELECT koldstore.manage_table(table_name => 'sqlreg.rc_seq'::regclass, storage => 'sqlreg_fs', hot_row_limit => 5,
  min_flush_rows => 1, max_rows_per_file => 10, migration_order_by => 'id', auto_flush => false) IS NOT NULL;
SELECT koldstore.manage_table(table_name => 'sqlreg.rc_op'::regclass, storage => 'sqlreg_fs', hot_row_limit => 5,
  min_flush_rows => 1, max_rows_per_file => 10, migration_order_by => 'id', auto_flush => false) IS NOT NULL;
SELECT koldstore.manage_table(table_name => 'sqlreg.rc_key'::regclass, storage => 'sqlreg_fs', hot_row_limit => 5,
  min_flush_rows => 1, max_rows_per_file => 10, migration_order_by => 'seq', auto_flush => false) IS NOT NULL;
SELECT koldstore.manage_table(table_name => 'sqlreg.rc_old'::regclass, storage => 'sqlreg_fs', hot_row_limit => 5,
  min_flush_rows => 1, max_rows_per_file => 10, migration_order_by => 'id', auto_flush => false) IS NOT NULL;
SELECT count(*) AS managed_count FROM koldstore.schemas
 WHERE active AND table_oid IN ('sqlreg.rc_seq'::regclass, 'sqlreg.rc_op'::regclass, 'sqlreg.rc_key'::regclass, 'sqlreg.rc_old'::regclass);
DROP TABLE sqlreg.rc_seq, sqlreg.rc_op, sqlreg.rc_key, sqlreg.rc_old;

-- Other spellings are ordinary names: they flush and read back.
CREATE TABLE sqlreg.rc (id bigint PRIMARY KEY, "Seq" bigint, "OP" text, deleted_at int, note text);
INSERT INTO sqlreg.rc SELECT g, 1000 + g, 'op' || g, g % 3, 'n' || g FROM generate_series(1, 40) g;
CREATE TABLE sqlreg.rc_ctl AS SELECT * FROM sqlreg.rc;
SELECT koldstore.manage_table(table_name => 'sqlreg.rc'::regclass, storage => 'sqlreg_fs', hot_row_limit => 5,
  min_flush_rows => 1, max_rows_per_file => 10, migration_order_by => 'id', auto_flush => false) IS NOT NULL AS managed;
SELECT sqlreg.flush_table('sqlreg.rc'::regclass) IS NOT NULL AS flushed;
SELECT count(*) > 0 AS has_cold FROM koldstore.cold_segments WHERE table_oid = 'sqlreg.rc'::regclass;
SELECT (SELECT string_agg(t::text, '|' ORDER BY id) FROM sqlreg.rc t)
       = (SELECT string_agg(t::text, '|' ORDER BY id) FROM sqlreg.rc_ctl t) AS same_rows;

-- ALTER TABLE on the managed table: adding or renaming to a reserved name is rolled back.
ALTER TABLE sqlreg.rc ADD COLUMN op text;
ALTER TABLE sqlreg.rc ADD COLUMN deleted boolean DEFAULT false;
ALTER TABLE sqlreg.rc RENAME COLUMN note TO seq;
ALTER TABLE sqlreg.rc RENAME COLUMN note TO _op;
ALTER TABLE sqlreg.rc RENAME COLUMN "Seq" TO schema_version;
SELECT string_agg(attname, ', ' ORDER BY attnum) AS columns_after_refusals
  FROM pg_attribute WHERE attrelid = 'sqlreg.rc'::regclass AND attnum > 0 AND NOT attisdropped;
-- An ordinary rename still works, and the table still reads.
ALTER TABLE sqlreg.rc RENAME COLUMN note TO "Op";
ALTER TABLE sqlreg.rc_ctl RENAME COLUMN note TO "Op";
SELECT (SELECT string_agg(t::text, '|' ORDER BY id) FROM sqlreg.rc t)
       = (SELECT string_agg(t::text, '|' ORDER BY id) FROM sqlreg.rc_ctl t) AS same_rows_after_rename;

-- A partitioned table: the ALTER on the parent reaches the managed partition and is rolled back.
CREATE TABLE sqlreg.rcp (id bigint, k int, v text, PRIMARY KEY (id, k)) PARTITION BY LIST (k);
CREATE TABLE sqlreg.rcp_1 PARTITION OF sqlreg.rcp FOR VALUES IN (1);
INSERT INTO sqlreg.rcp SELECT g, 1, 'v' || g FROM generate_series(1, 20) g;
SELECT koldstore.manage_table(table_name => 'sqlreg.rcp_1'::regclass, storage => 'sqlreg_fs', hot_row_limit => 5,
  min_flush_rows => 1, max_rows_per_file => 10, migration_order_by => 'id', auto_flush => false) IS NOT NULL AS managed_partition;
ALTER TABLE sqlreg.rcp ADD COLUMN seq bigint;
SELECT count(*) AS parent_has_seq FROM pg_attribute WHERE attrelid = 'sqlreg.rcp'::regclass AND attname = 'seq';

SELECT koldstore.unmanage_table('sqlreg.rcp_1'::regclass) IS NOT NULL AS unmanaged_partition;
SELECT koldstore.unmanage_table('sqlreg.rc'::regclass) IS NOT NULL AS unmanaged;
DROP TABLE sqlreg.rc, sqlreg.rc_ctl, sqlreg.rcp;
