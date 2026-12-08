-- A table that moves rows to cold storage must not be logically published unless
-- koldstore.allow_published_tables says so: flush would delete rows on subscribers.
\set VERBOSITY terse
\set ON_ERROR_STOP off
SET client_min_messages = warning;
CREATE TABLE sqlreg.pt (id bigint PRIMARY KEY, v int);
INSERT INTO sqlreg.pt SELECT i, i FROM generate_series(1, 20) i;
SELECT koldstore.manage_table(table_name => 'sqlreg.pt'::regclass, storage => 'sqlreg_fs',
  hot_row_limit => 5, min_flush_rows => 1, migration_order_by => 'id', auto_flush => false) IS NOT NULL AS managed;

-- Every way of publishing it is refused and rolled back.
CREATE PUBLICATION sqlreg_p1 FOR TABLE sqlreg.pt;
CREATE PUBLICATION sqlreg_p2 FOR TABLES IN SCHEMA sqlreg;
CREATE PUBLICATION sqlreg_p3 FOR ALL TABLES;
CREATE PUBLICATION sqlreg_p4;
ALTER PUBLICATION sqlreg_p4 ADD TABLE sqlreg.pt;
SELECT count(*) AS publications_of_pt FROM pg_publication_tables
 WHERE schemaname = 'sqlreg' AND tablename = 'pt' AND pubname LIKE 'sqlreg%';

-- An unmanaged table, or a managed one that never moves rows, may be published.
CREATE TABLE sqlreg.plain (id int PRIMARY KEY);
ALTER PUBLICATION sqlreg_p4 ADD TABLE sqlreg.plain;
CREATE TABLE sqlreg.hotonly (id bigint PRIMARY KEY);
SELECT koldstore.manage_table(table_name => 'sqlreg.hotonly'::regclass, storage => 'sqlreg_fs',
  hot_row_limit => NULL, migration_order_by => 'id') IS NOT NULL AS hot_only_managed;
ALTER PUBLICATION sqlreg_p4 ADD TABLE sqlreg.hotonly;

-- Managing an already published table with a hot row limit is refused.
CREATE TABLE sqlreg.pre (id bigint PRIMARY KEY);
ALTER PUBLICATION sqlreg_p4 ADD TABLE sqlreg.pre;
SELECT koldstore.manage_table(table_name => 'sqlreg.pre'::regclass, storage => 'sqlreg_fs',
  hot_row_limit => 5, migration_order_by => 'id');

-- A publication that already exists stops the flush, and the rows stay hot.
SET koldstore.allow_published_tables = on;
ALTER PUBLICATION sqlreg_p4 ADD TABLE sqlreg.pt;
RESET koldstore.allow_published_tables;
SELECT koldstore.flush_table('sqlreg.pt'::regclass, true);
SELECT count(*) AS cold_segments FROM koldstore.cold_segments WHERE table_oid = 'sqlreg.pt'::regclass;

-- Dropping it from the publication is allowed, and flush works again.
ALTER PUBLICATION sqlreg_p4 DROP TABLE sqlreg.pt;
SELECT sqlreg.flush_table('sqlreg.pt'::regclass) IS NOT NULL AS flushed;
SELECT count(*) AS rows FROM sqlreg.pt;
DROP PUBLICATION sqlreg_p4;
