-- New columns and constraints must hold for rows that are only in cold storage.
\set VERBOSITY terse
\set ON_ERROR_STOP off
SET client_min_messages = error;
CREATE TABLE sqlreg.cc_parent (id int PRIMARY KEY);
INSERT INTO sqlreg.cc_parent VALUES (1), (2);
CREATE TABLE sqlreg.cc (id bigint PRIMARY KEY, v int, dup int, n int, p int);
INSERT INTO sqlreg.cc SELECT i, i, i % 3, CASE WHEN i > 3 THEN i END, CASE WHEN i = 1 THEN 99 ELSE 1 END
  FROM generate_series(1, 20) i;
SELECT koldstore.manage_table(table_name => 'sqlreg.cc'::regclass, storage => 'sqlreg_fs',
  hot_row_limit => 5, min_flush_rows => 1, migration_order_by => 'id', auto_flush => false) IS NOT NULL AS managed;
SELECT sqlreg.flush_table('sqlreg.cc'::regclass) IS NOT NULL AS flushed;

-- Violated only by cold rows: refused.
ALTER TABLE sqlreg.cc ADD CONSTRAINT cc_v CHECK (v > 3);
ALTER TABLE sqlreg.cc ADD CONSTRAINT cc_dup UNIQUE (dup);
CREATE UNIQUE INDEX cc_dup_idx ON sqlreg.cc (dup);
CREATE UNIQUE INDEX cc_expr_idx ON sqlreg.cc ((v % 4)) WHERE v < 10;
ALTER TABLE sqlreg.cc ALTER COLUMN n SET NOT NULL;
ALTER TABLE sqlreg.cc ADD CONSTRAINT cc_fk FOREIGN KEY (p) REFERENCES sqlreg.cc_parent;
-- A new column whose existing rows each need their own value: refused.
ALTER TABLE sqlreg.cc ADD COLUMN d serial;
ALTER TABLE sqlreg.cc ADD COLUMN d int GENERATED ALWAYS AS (v * 2) STORED;
ALTER TABLE sqlreg.cc ADD COLUMN d float8 DEFAULT random();
SELECT count(*) AS leftover_columns FROM pg_attribute WHERE attrelid = 'sqlreg.cc'::regclass AND attname = 'd';
CREATE UNIQUE INDEX CONCURRENTLY cc_v_conc ON sqlreg.cc (v);

-- NOT VALID defers the check; VALIDATE then runs it.
ALTER TABLE sqlreg.cc ADD CONSTRAINT cc_nv CHECK (v > 3) NOT VALID;
ALTER TABLE sqlreg.cc VALIDATE CONSTRAINT cc_nv;

-- Satisfied by every row, hot and cold: accepted.
ALTER TABLE sqlreg.cc ADD CONSTRAINT cc_ok CHECK (v > 0);
ALTER TABLE sqlreg.cc ADD CONSTRAINT cc_v_key UNIQUE (v);
CREATE UNIQUE INDEX cc_n_idx ON sqlreg.cc (n);
ALTER TABLE sqlreg.cc ALTER COLUMN v SET NOT NULL;
ALTER TABLE sqlreg.cc ADD COLUMN e text;
ALTER TABLE sqlreg.cc ALTER COLUMN e SET DEFAULT 'new';
ALTER TABLE sqlreg.cc ADD COLUMN f int CHECK (f > 0);
SELECT count(*) AS rows, count(e) AS with_e FROM sqlreg.cc;
-- A constant default: cold rows read it, as heap rows of their age do (PostgreSQL's attmissingval).
ALTER TABLE sqlreg.cc ADD COLUMN d int DEFAULT 7;
ALTER TABLE sqlreg.cc ADD COLUMN d2 text NOT NULL DEFAULT 'x';
SELECT count(*) AS rows, count(*) FILTER (WHERE d = 7 AND d2 = 'x') AS with_default FROM sqlreg.cc;
CREATE TABLE sqlreg.cc_all (id bigint PRIMARY KEY);
INSERT INTO sqlreg.cc_all SELECT generate_series(1, 20);
ALTER TABLE sqlreg.cc ADD CONSTRAINT cc_v_fk FOREIGN KEY (v) REFERENCES sqlreg.cc_all;

-- A constraint added to a partitioned parent covers the cold rows of its partitions.
CREATE TABLE sqlreg.ccp (id bigint PRIMARY KEY, v int) PARTITION BY RANGE (id);
CREATE TABLE sqlreg.ccp1 PARTITION OF sqlreg.ccp FOR VALUES FROM (1) TO (100);
INSERT INTO sqlreg.ccp SELECT i, i FROM generate_series(1, 20) i;
SELECT koldstore.manage_table(table_name => 'sqlreg.ccp1'::regclass, storage => 'sqlreg_fs',
  hot_row_limit => 5, min_flush_rows => 1, migration_order_by => 'id', auto_flush => false) IS NOT NULL AS managed;
SELECT sqlreg.flush_table('sqlreg.ccp1'::regclass) IS NOT NULL AS flushed;
ALTER TABLE sqlreg.ccp ADD CONSTRAINT ccp_v CHECK (v > 3);
ALTER TABLE sqlreg.ccp ADD COLUMN d int DEFAULT 7;
SELECT count(*) AS rows, count(*) FILTER (WHERE d = 7) AS with_default FROM sqlreg.ccp;
ALTER TABLE sqlreg.ccp ADD CONSTRAINT ccp_ok CHECK (v > 0);
