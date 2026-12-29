-- Base types with no dedicated codec (pg_lsn, tsquery, xid8, jsonpath, "char", pg_snapshot...) and
-- arrays of them are stored as their text and read back through the type's input. reg* types and
-- arrays of them are stored as the numeric OID, so a cold value keeps naming the same object after a
-- rename or under another search_path, as the heap does.
--
-- Oracle: an unmanaged copy of the table holding the same rows.

\set VERBOSITY terse
\set ON_ERROR_STOP off
SET koldstore.flush_execution = 'inline';

CREATE SCHEMA sqlreg_cl;
CREATE TABLE sqlreg_cl.target (x int);
CREATE FUNCTION sqlreg_cl.fn(int) RETURNS int LANGUAGE sql AS 'SELECT $1';
CREATE DOMAIN sqlreg.relref AS regclass;

CREATE FUNCTION sqlreg.cl_rows(t text) RETURNS void LANGUAGE plpgsql AS $f$
BEGIN
  EXECUTE format($q$INSERT INTO %s VALUES
    (1, '16/B374D848', 'fat & (rat | !cat) <-> mouse', '123456789012', '$.a[*] ? (@ > 2)', 'q',
     '10:20:10,14,15', '7', '(0,3)', '1 2 3',
     'sqlreg_cl.target', 'integer', 'sqlreg_cl.fn', 'sqlreg_cl.fn(integer)', 'postgres', 'sqlreg_cl',
     'english', 'pg_catalog.simple', '"C"', '+(integer,integer)',
     '{sqlreg_cl.target,pg_class,NULL}', '[0:1]={integer,text}', '{{sqlreg_cl.target},{pg_type}}',
     'sqlreg_cl.target', '{sqlreg_cl.target}',
     '{0/80000001,FF/FFFFFFFF,NULL}', ARRAY['a & b'::tsquery, 'c'::tsquery]),
    (2, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL,
     NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL),
    (3, '0/0', 'x', '0', '$', ' ', '1:1:', '0', '(1,1)', '', 'pg_class', 'text', 'pg_catalog.now',
     'pg_catalog.abs(integer)', 'postgres', 'public', 'simple', 'simple', 'default', '-(integer,integer)',
     '{}', '{}', '{}', 'pg_class', '{}', '{}', '{}')$q$, t);
END $f$;

CREATE TABLE sqlreg.cl (
  id bigint PRIMARY KEY, lsn pg_lsn, q tsquery, x8 xid8, jp jsonpath, ch "char",
  snap pg_snapshot, x xid, t tid, iv int2vector,
  rc regclass, rt regtype, rp regproc, rpd regprocedure, rr regrole, rn regnamespace,
  rcfg regconfig, rd regdictionary, rco regcollation, rop regoperator,
  rca regclass[], rta regtype[], rc2 regclass[], drc sqlreg.relref, drca sqlreg.relref[],
  lsna pg_lsn[], qa tsquery[]);
CREATE TABLE sqlreg.cl_plain (LIKE sqlreg.cl);
SELECT sqlreg.cl_rows('sqlreg.cl');
SELECT sqlreg.cl_rows('sqlreg.cl_plain');

SELECT koldstore.manage_table(table_name => 'sqlreg.cl'::regclass, storage => 'sqlreg_fs', hot_row_limit => 1,
  min_flush_rows => 1, max_rows_per_file => 100, migration_order_by => 'id', auto_flush => false) IS NOT NULL AS managed;
SELECT sqlreg.flush_table('sqlreg.cl'::regclass) IS NOT NULL AS flushed;
SELECT sum(row_count) AS cold_rows FROM koldstore.cold_segments WHERE table_oid = 'sqlreg.cl'::regclass AND status = 'active';

-- Every column reads back as in the unmanaged copy, compared as text and through the OIDs.
CREATE FUNCTION sqlreg.cl_diff() RETURNS bigint LANGUAGE sql AS $f$
  SELECT count(*) FROM (
    (SELECT c::text FROM sqlreg.cl c EXCEPT ALL SELECT p::text FROM sqlreg.cl_plain p)
    UNION ALL
    (SELECT p::text FROM sqlreg.cl_plain p EXCEPT ALL SELECT c::text FROM sqlreg.cl c)
    UNION ALL
    (SELECT concat_ws(',', id, rc::oid, rt::oid, rp::oid, rpd::oid, rr::oid, rn::oid, rcfg::oid, rd::oid,
                      rco::oid, rop::oid, rca::oid[], rta::oid[], drc::oid) FROM sqlreg.cl
     EXCEPT ALL
     SELECT concat_ws(',', id, rc::oid, rt::oid, rp::oid, rpd::oid, rr::oid, rn::oid, rcfg::oid, rd::oid,
                      rco::oid, rop::oid, rca::oid[], rta::oid[], drc::oid) FROM sqlreg.cl_plain)) d
$f$;
SELECT sqlreg.cl_diff() AS mismatches;
SELECT lsn, q, jp, rc, rpd, rca, rta, drca, lsna, qa FROM sqlreg.cl WHERE id = 1;
SELECT array_lower(rta, 1) AS rta_lower, array_ndims(rc2) AS rc2_dims, rca[3] IS NULL AS null_element
  FROM sqlreg.cl WHERE id = 1;

-- Filters on these columns are evaluated on the cold rows.
SELECT count(*) AS lsn_ge FROM sqlreg.cl WHERE lsn >= '1/0';
SELECT count(*) AS rc_eq FROM sqlreg.cl WHERE rc = 'pg_class'::regclass;
SELECT count(*) AS q_eq FROM sqlreg.cl WHERE q = 'x'::tsquery;

-- A rename, and a same-named table earlier in search_path, do not change which object a cold
-- reg* value refers to.
ALTER TABLE sqlreg_cl.target RENAME TO target_renamed;
CREATE TABLE public.target (y int);
SET search_path = public, sqlreg_cl, sqlreg;
SELECT rc, drc, rca FROM sqlreg.cl WHERE id = 1;
SELECT sqlreg.cl_diff() AS mismatches_after_rename;
RESET search_path;
DROP TABLE public.target;

-- Hydration (UPDATE of a cold row) and a second flush keep every value.
SELECT koldstore.update_row('sqlreg.cl'::regclass, '{"id": 1}'::jsonb, '{"ch": "z"}'::jsonb) IS NOT NULL AS updated;
UPDATE sqlreg.cl_plain SET ch = 'z' WHERE id = 1;
SELECT sqlreg.cl_diff() AS mismatches_after_update;
SELECT sqlreg.flush_table('sqlreg.cl'::regclass) IS NOT NULL AS flushed_again;
SELECT sqlreg.cl_diff() AS mismatches_after_reflush;

-- Adding such a column to a managed table works too.
ALTER TABLE sqlreg.cl ADD COLUMN extra pg_lsn DEFAULT '1/2';
ALTER TABLE sqlreg.cl_plain ADD COLUMN extra pg_lsn DEFAULT '1/2';
SELECT sqlreg.cl_diff() AS mismatches_after_add_column;

-- Still refused: a type whose text holds role names, and one with no working input function.
CREATE TABLE sqlreg.cl_bad (id bigint PRIMARY KEY, a aclitem);
SELECT koldstore.manage_table(table_name => 'sqlreg.cl_bad'::regclass, storage => 'sqlreg_fs', hot_row_limit => 1,
  min_flush_rows => 1, migration_order_by => 'id', auto_flush => false) IS NOT NULL AS acl_managed;
CREATE TABLE sqlreg.cl_bad2 (id bigint PRIMARY KEY, a pg_node_tree);
SELECT koldstore.manage_table(table_name => 'sqlreg.cl_bad2'::regclass, storage => 'sqlreg_fs', hot_row_limit => 1,
  min_flush_rows => 1, migration_order_by => 'id', auto_flush => false) IS NOT NULL AS node_tree_managed;
-- A codec-less type can neither be a key column nor order segments.
CREATE TABLE sqlreg.cl_pk (id pg_lsn PRIMARY KEY, n int NOT NULL);
SELECT koldstore.manage_table(table_name => 'sqlreg.cl_pk'::regclass, storage => 'sqlreg_fs', hot_row_limit => 1,
  min_flush_rows => 1, migration_order_by => 'n', auto_flush => false) IS NOT NULL AS lsn_pk_managed;
SELECT koldstore.manage_table(table_name => 'sqlreg.cl_pk'::regclass, storage => 'sqlreg_fs', hot_row_limit => 1,
  min_flush_rows => 1, migration_order_by => 'id', auto_flush => false) IS NOT NULL AS lsn_order_managed;

DROP TABLE sqlreg.cl_bad, sqlreg.cl_bad2, sqlreg.cl_pk;
SELECT koldstore.unmanage_table('sqlreg.cl'::regclass) IS NOT NULL AS unmanaged;
DROP TABLE sqlreg.cl, sqlreg.cl_plain;
DROP FUNCTION sqlreg.cl_diff(), sqlreg.cl_rows(text);
DROP DOMAIN sqlreg.relref;
DROP SCHEMA sqlreg_cl CASCADE;
