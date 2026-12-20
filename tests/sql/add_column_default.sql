-- ADD COLUMN with a constant default on a table with cold data. PostgreSQL stores the default once
-- (pg_attribute.attmissingval) and gives it to every row written before the column existed; cold rows
-- of that age must read the same, through every read path, flush, hydration, compaction and rename.
--
-- Oracle: an unmanaged copy of each table, altered the same way.

\set VERBOSITY terse
\set ON_ERROR_STOP off
SET koldstore.flush_execution = 'inline';

CREATE FUNCTION sqlreg.acd_diff(q text) RETURNS bigint LANGUAGE plpgsql AS $f$
DECLARE dm bigint; dp bigint;
BEGIN
  EXECUTE format('SELECT count(*) FROM ((%s) EXCEPT ALL (%s)) x',
                 replace(q, '{T}', 'sqlreg.acd'), replace(q, '{T}', 'sqlreg.acd_plain')) INTO dm;
  EXECUTE format('SELECT count(*) FROM ((%s) EXCEPT ALL (%s)) x',
                 replace(q, '{T}', 'sqlreg.acd_plain'), replace(q, '{T}', 'sqlreg.acd')) INTO dp;
  RETURN dm + dp;
END $f$;

CREATE PROCEDURE sqlreg.acd_add(t regclass) LANGUAGE plpgsql AS $f$
BEGIN
  EXECUTE format($a$ALTER TABLE %s
    ADD COLUMN a int DEFAULT 7,
    ADD COLUMN b text NOT NULL DEFAULT 'x y',
    ADD COLUMN c timestamptz DEFAULT '2026-01-02 03:04:05+00',
    ADD COLUMN d jsonb DEFAULT '{"k": [1, 2]}',
    ADD COLUMN e int[] DEFAULT '{1,2}',
    ADD COLUMN g bytea DEFAULT '\x01ff',
    ADD COLUMN h numeric DEFAULT 1.50,
    ADD COLUMN j date DEFAULT '2020-02-29',
    ADD COLUMN k boolean DEFAULT true,
    ADD COLUMN n int$a$, t);
END $f$;

CREATE TABLE sqlreg.acd (id bigint PRIMARY KEY, v text);
CREATE TABLE sqlreg.acd_plain (id bigint PRIMARY KEY, v text);
SELECT koldstore.manage_table(table_name => 'sqlreg.acd'::regclass, storage => 'sqlreg_fs', hot_row_limit => 1,
  min_flush_rows => 1, max_rows_per_file => 100, migration_order_by => 'id', auto_flush => false) IS NOT NULL AS managed;
-- Two small segments written before the change.
INSERT INTO sqlreg.acd SELECT i, 'v' || i FROM generate_series(1, 10) i;
INSERT INTO sqlreg.acd_plain SELECT i, 'v' || i FROM generate_series(1, 10) i;
SELECT koldstore.wait_for_async_mirror() IS NOT NULL AS caught_up_1;
SELECT sqlreg.flush_table('sqlreg.acd'::regclass) IS NOT NULL AS flushed_1;
INSERT INTO sqlreg.acd SELECT i, 'v' || i FROM generate_series(11, 20) i;
INSERT INTO sqlreg.acd_plain SELECT i, 'v' || i FROM generate_series(11, 20) i;
SELECT koldstore.wait_for_async_mirror() IS NOT NULL AS caught_up_2;
SELECT sqlreg.flush_table('sqlreg.acd'::regclass) IS NOT NULL AS flushed_2;
-- Changes still in the mirror when the column is added.
INSERT INTO sqlreg.acd SELECT i, 'v' || i FROM generate_series(21, 25) i;
INSERT INTO sqlreg.acd_plain SELECT i, 'v' || i FROM generate_series(21, 25) i;

CALL sqlreg.acd_add('sqlreg.acd');
CALL sqlreg.acd_add('sqlreg.acd_plain');

SELECT sqlreg.acd_diff('SELECT * FROM {T}') AS diff_all;
SELECT sqlreg.acd_diff('SELECT id FROM {T} WHERE a = 7 AND b = ''x y'' AND k') AS diff_filter;
SELECT sqlreg.acd_diff('SELECT id FROM {T} WHERE c = ''2026-01-02 03:04:05+00'' AND d @> ''{"k": [1]}''') AS diff_filter_2;
SELECT sqlreg.acd_diff('SELECT id FROM {T} WHERE n IS NULL AND a IS NOT NULL') AS diff_nulls;
SELECT sqlreg.acd_diff('SELECT sum(a), sum(h), max(j), bool_and(k), string_agg(g::text, '','') FROM {T}') AS diff_agg;
SELECT sqlreg.acd_diff('SELECT e, a FROM {T} WHERE id = ANY (''{3,15,22}'')') AS diff_key_list;
SELECT id, a, b, e, g, h, j, k, n FROM sqlreg.acd WHERE id IN (1, 15, 22) ORDER BY id;

-- Rows written after the change, flushed with the older ones still pending.
INSERT INTO sqlreg.acd (id, v, a, e) VALUES (26, 'new', 70, '{9}');
INSERT INTO sqlreg.acd_plain (id, v, a, e) VALUES (26, 'new', 70, '{9}');
SELECT sqlreg.flush_table('sqlreg.acd'::regclass) IS NOT NULL AS flushed_3;
SELECT sqlreg.acd_diff('SELECT * FROM {T}') AS diff_after_flush;

-- A later default applies to new rows only, as in PostgreSQL.
ALTER TABLE sqlreg.acd ALTER COLUMN a SET DEFAULT 99;
ALTER TABLE sqlreg.acd_plain ALTER COLUMN a SET DEFAULT 99;
SELECT sqlreg.acd_diff('SELECT * FROM {T}') AS diff_after_set_default;

-- Hydrate-on-write of an old cold row carries the value into the heap.
SET koldstore.hydrate_on_write = on;
UPDATE sqlreg.acd SET v = 'upd' WHERE id IN (2, 12);
UPDATE sqlreg.acd_plain SET v = 'upd' WHERE id IN (2, 12);
RESET koldstore.hydrate_on_write;
SELECT sqlreg.acd_diff('SELECT * FROM {T}') AS diff_after_hydrate;

-- Compaction rewrites the old segments with the value stored.
SELECT (koldstore.compact_table('sqlreg.acd'::regclass, grace_seconds => 0) ->> 'compacted')::boolean AS compacted;
SELECT sqlreg.acd_diff('SELECT * FROM {T}') AS diff_after_compaction;

ALTER TABLE sqlreg.acd RENAME COLUMN a TO a2;
ALTER TABLE sqlreg.acd_plain RENAME COLUMN a TO a2;
SELECT sqlreg.acd_diff('SELECT * FROM {T}') AS diff_after_rename;

-- Values each existing row would need computed: refused.
ALTER TABLE sqlreg.acd ADD COLUMN r float8 DEFAULT random();
ALTER TABLE sqlreg.acd ADD COLUMN s int GENERATED ALWAYS AS IDENTITY;
CREATE DOMAIN sqlreg.acd_pos AS int NOT NULL DEFAULT 5 CHECK (VALUE > 0);
ALTER TABLE sqlreg.acd ADD COLUMN p sqlreg.acd_pos;
SELECT count(*) AS refused_columns_left FROM pg_attribute
  WHERE attrelid = 'sqlreg.acd'::regclass AND attname IN ('r', 's', 'p') AND NOT attisdropped;

-- Through a partitioned parent: the managed partition's cold rows read the default at once.
CREATE TABLE sqlreg.acdp (id bigint PRIMARY KEY, v int) PARTITION BY RANGE (id);
CREATE TABLE sqlreg.acdp1 PARTITION OF sqlreg.acdp FOR VALUES FROM (1) TO (100);
INSERT INTO sqlreg.acdp SELECT i, i FROM generate_series(1, 10) i;
SELECT koldstore.manage_table(table_name => 'sqlreg.acdp1'::regclass, storage => 'sqlreg_fs', hot_row_limit => 1,
  min_flush_rows => 1, migration_order_by => 'id', auto_flush => false) IS NOT NULL AS partition_managed;
SELECT sqlreg.flush_table('sqlreg.acdp1'::regclass) IS NOT NULL AS partition_flushed;
ALTER TABLE sqlreg.acdp ADD COLUMN d int DEFAULT 7, ADD COLUMN e int[] DEFAULT '{3}';
SELECT count(*) AS rows, count(*) FILTER (WHERE d = 7 AND e = '{3}') AS with_default FROM sqlreg.acdp;
ALTER TABLE sqlreg.acdp RENAME COLUMN v TO v2;
SELECT count(v2) AS renamed_through_parent FROM sqlreg.acdp;

-- Array columns of hot rows read through the SPI path keep their array literal form.
SELECT e FROM sqlreg.acdp WHERE id = ANY ('{1,10}') ORDER BY e;
