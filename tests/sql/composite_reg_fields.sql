-- A reg* value inside a composite (a field, a nested composite's field, an element of a reg*[] field,
-- or a field of a composite array element) is stored as its numeric OID, like a top-level reg*
-- column, so a cold value keeps naming the same object after a rename or under another search_path.
-- Stored as the name, a renamed object made the cold row unreadable.
--
-- Oracle: an unmanaged copy of the table holding the same rows.

\set VERBOSITY terse
\set ON_ERROR_STOP off
SET koldstore.flush_execution = 'inline';

CREATE SCHEMA sqlreg_cr;
CREATE TABLE sqlreg_cr.target (x int);
CREATE TABLE sqlreg_cr.other (y int);
CREATE TYPE sqlreg.cr_ref AS (rel regclass, typ regtype, label text);
CREATE TYPE sqlreg.cr_outer AS (inner_ref sqlreg.cr_ref, rels regclass[], note text);
CREATE TYPE sqlreg.cr_plain AS (a int, b text);
CREATE DOMAIN sqlreg.cr_dref AS sqlreg.cr_ref;

CREATE FUNCTION sqlreg.cr_rows(t text) RETURNS void LANGUAGE plpgsql AS $f$
BEGIN
  EXECUTE format($q$INSERT INTO %s VALUES
    (1, ROW('sqlreg_cr.target', 'integer', 'plain')::sqlreg.cr_ref,
        ROW(ROW('sqlreg_cr.other', 'text', 'a "q", (x) \ y')::sqlreg.cr_ref,
            '{sqlreg_cr.target,NULL,pg_class}', '')::sqlreg.cr_outer,
        ARRAY[ROW('sqlreg_cr.target', 'int8', NULL)::sqlreg.cr_ref, NULL,
              ROW(NULL, NULL, 'NULL')::sqlreg.cr_ref],
        '[0:1][1:1]={{"(sqlreg_cr.other,bool,x)"},{"(pg_class,,\"{a}\")"}}'::sqlreg.cr_ref[],
        ROW('sqlreg_cr.target', 'regclass', ' lead space')::sqlreg.cr_dref,
        ROW(7, 'no reg (here)')::sqlreg.cr_plain),
    (2, NULL, NULL, NULL, NULL, NULL, NULL),
    (3, ROW(NULL, NULL, NULL)::sqlreg.cr_ref, ROW(NULL, '{}', NULL)::sqlreg.cr_outer, '{}', '{}',
        ROW('pg_class', 'text', '')::sqlreg.cr_dref, ROW(NULL, '')::sqlreg.cr_plain)$q$, t);
END $f$;

CREATE TABLE sqlreg.cr (id bigint PRIMARY KEY, r sqlreg.cr_ref, o sqlreg.cr_outer, ra sqlreg.cr_ref[],
  rm sqlreg.cr_ref[], dr sqlreg.cr_dref, pl sqlreg.cr_plain);
CREATE TABLE sqlreg.cr_plain_copy (LIKE sqlreg.cr);
SELECT sqlreg.cr_rows('sqlreg.cr');
SELECT sqlreg.cr_rows('sqlreg.cr_plain_copy');

SELECT koldstore.manage_table(table_name => 'sqlreg.cr'::regclass, storage => 'sqlreg_fs', hot_row_limit => 1,
  min_flush_rows => 1, max_rows_per_file => 100, migration_order_by => 'id', auto_flush => false) IS NOT NULL AS managed;
SELECT sqlreg.flush_table('sqlreg.cr'::regclass) IS NOT NULL AS flushed;
SELECT sum(row_count) AS cold_rows FROM koldstore.cold_segments WHERE table_oid = 'sqlreg.cr'::regclass AND status = 'active';

-- Every column reads back as in the unmanaged copy, compared as text and through the OIDs.
CREATE FUNCTION sqlreg.cr_diff() RETURNS bigint LANGUAGE sql AS $f$
  SELECT count(*) FROM (
    (SELECT c::text FROM sqlreg.cr c EXCEPT ALL SELECT p::text FROM sqlreg.cr_plain_copy p)
    UNION ALL
    (SELECT p::text FROM sqlreg.cr_plain_copy p EXCEPT ALL SELECT c::text FROM sqlreg.cr c)
    UNION ALL
    (SELECT concat_ws(',', id, (r).rel::oid, (r).typ::oid, ((o).inner_ref).rel::oid, (o).rels::oid[],
                      ra[1].rel::oid, rm[0][1].rel::oid, (dr).rel::oid, (dr).typ::oid) FROM sqlreg.cr
     EXCEPT ALL
     SELECT concat_ws(',', id, (r).rel::oid, (r).typ::oid, ((o).inner_ref).rel::oid, (o).rels::oid[],
                      ra[1].rel::oid, rm[0][1].rel::oid, (dr).rel::oid, (dr).typ::oid) FROM sqlreg.cr_plain_copy)) d
$f$;
SELECT sqlreg.cr_diff() AS mismatches;
SELECT r, o, ra, rm, dr, pl FROM sqlreg.cr WHERE id = 1;
SELECT array_lower(rm, 1) AS rm_lower, array_ndims(rm) AS rm_dims, ra[2] IS NULL AS null_element,
       (ra[3]).label AS null_word_label, (o).note = '' AS empty_note
  FROM sqlreg.cr WHERE id = 1;

-- A rename, and same-named tables earlier in search_path, do not change which object a cold reg*
-- field refers to.
ALTER TABLE sqlreg_cr.target RENAME TO target_renamed;
ALTER TABLE sqlreg_cr.other RENAME TO other_renamed;
CREATE TABLE public.target (y int);
SET search_path = public, sqlreg_cr, sqlreg;
SELECT r, (o).inner_ref AS inner_ref, (o).rels AS rels, ra[1] AS ra1, rm[0][1] AS rm0, dr FROM sqlreg.cr WHERE id = 1;
SELECT sqlreg.cr_diff() AS mismatches_after_rename;
RESET search_path;
DROP TABLE public.target;

-- Hydration (UPDATE of a cold row) and a second flush keep every value.
SELECT koldstore.update_row('sqlreg.cr'::regclass, '{"id": 1}'::jsonb,
  '{"pl": "(8,changed)"}'::jsonb) IS NOT NULL AS updated;
UPDATE sqlreg.cr_plain_copy SET pl = ROW(8, 'changed') WHERE id = 1;
SELECT sqlreg.cr_diff() AS mismatches_after_update;
SELECT sqlreg.flush_table('sqlreg.cr'::regclass) IS NOT NULL AS flushed_again;
SELECT sqlreg.cr_diff() AS mismatches_after_reflush;

SELECT koldstore.unmanage_table('sqlreg.cr'::regclass) IS NOT NULL AS unmanaged;
DROP TABLE sqlreg.cr, sqlreg.cr_plain_copy;
DROP FUNCTION sqlreg.cr_diff(), sqlreg.cr_rows(text);
DROP DOMAIN sqlreg.cr_dref;
DROP TYPE sqlreg.cr_outer, sqlreg.cr_ref, sqlreg.cr_plain;
DROP SCHEMA sqlreg_cr CASCADE;
