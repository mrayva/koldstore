-- ALTER TABLE that would give a managed table a column koldstore cannot store (one whose text cannot be
-- stored and read back) is refused and rolled back, with or without cold data, also when it reaches a
-- managed partition through its parent. Unmanaged tables are not affected, and the table keeps
-- working afterwards.

\set VERBOSITY terse
\set ON_ERROR_STOP off
SET koldstore.flush_execution = 'inline';

CREATE TABLE sqlreg.ucd (id bigint PRIMARY KEY, v text);
INSERT INTO sqlreg.ucd SELECT g, 'v' || g FROM generate_series(1, 6) g;
SELECT koldstore.manage_table(table_name => 'sqlreg.ucd'::regclass, storage => 'sqlreg_fs', hot_row_limit => 1,
  min_flush_rows => 1, max_rows_per_file => 100, migration_order_by => 'id', auto_flush => false) IS NOT NULL AS managed;

-- No cold data yet: still refused.
ALTER TABLE sqlreg.ucd ADD COLUMN l aclitem;
ALTER TABLE sqlreg.ucd ADD COLUMN r aclitem[];
ALTER TABLE sqlreg.ucd ADD COLUMN ok int, ADD COLUMN q pg_node_tree;
SELECT count(*) AS extra_columns FROM pg_attribute
 WHERE attrelid = 'sqlreg.ucd'::regclass AND attnum > 0 AND NOT attisdropped AND attname NOT IN ('id', 'v');

-- With cold data.
SELECT sqlreg.flush_table('sqlreg.ucd'::regclass) IS NOT NULL AS flushed;
SELECT sum(row_count) AS cold_rows FROM koldstore.cold_segments WHERE table_oid = 'sqlreg.ucd'::regclass AND status = 'active';
ALTER TABLE sqlreg.ucd ADD COLUMN l aclitem;
ALTER TABLE sqlreg.ucd ALTER COLUMN v TYPE aclitem USING NULL;
-- Inside a transaction: the error aborts it, nothing is kept.
BEGIN;
ALTER TABLE sqlreg.ucd ADD COLUMN r gtsvector[];
COMMIT;

-- A supported column still works, and the table reads, writes and flushes normally.
ALTER TABLE sqlreg.ucd ADD COLUMN p point[];
INSERT INTO sqlreg.ucd VALUES (7, 'v7', '{"(1,2)"}');
DELETE FROM sqlreg.ucd WHERE id = 7;
INSERT INTO sqlreg.ucd VALUES (8, 'v8', '{"(3,4)"}');
SELECT sqlreg.flush_table('sqlreg.ucd'::regclass) IS NOT NULL AS flushed_again;
SELECT count(*) AS n, count(p) AS with_p, min(v) AS min_v FROM sqlreg.ucd;

-- A managed partition, reached through an ALTER of its parent.
CREATE TABLE sqlreg.ucp (id bigint, k int, PRIMARY KEY (id, k)) PARTITION BY LIST (k);
CREATE TABLE sqlreg.ucp_1 PARTITION OF sqlreg.ucp FOR VALUES IN (1);
INSERT INTO sqlreg.ucp SELECT g, 1 FROM generate_series(1, 3) g;
SELECT koldstore.manage_table(table_name => 'sqlreg.ucp_1'::regclass, storage => 'sqlreg_fs', hot_row_limit => 1,
  min_flush_rows => 1, max_rows_per_file => 100, migration_order_by => 'id', auto_flush => false) IS NOT NULL AS managed;
ALTER TABLE sqlreg.ucp ADD COLUMN l aclitem;
SELECT count(*) AS partition_l_columns FROM pg_attribute
 WHERE attrelid = 'sqlreg.ucp_1'::regclass AND attname = 'l' AND NOT attisdropped;
SELECT count(*) AS n FROM sqlreg.ucp;

-- Unmanaged tables are not affected.
CREATE TABLE sqlreg.ucd_plain (id bigint PRIMARY KEY);
ALTER TABLE sqlreg.ucd_plain ADD COLUMN l aclitem, ADD COLUMN r aclitem[];
SELECT count(*) AS plain_columns FROM pg_attribute
 WHERE attrelid = 'sqlreg.ucd_plain'::regclass AND attnum > 0 AND NOT attisdropped;

DROP TABLE sqlreg.ucd_plain;
SELECT koldstore.unmanage_table('sqlreg.ucp_1'::regclass) IS NOT NULL AS unmanaged;
DROP TABLE sqlreg.ucp;
SELECT koldstore.unmanage_table('sqlreg.ucd'::regclass) IS NOT NULL AS unmanaged;
DROP TABLE sqlreg.ucd;
