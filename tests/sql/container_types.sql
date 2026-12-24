-- Container types without a dedicated codec (multiranges, user-defined ranges, arrays of composites,
-- enums, geometric types, money, ranges and other element types) are stored as their output text and
-- read back through the column type's own input function, like composites. A value that can hold
-- money is written and read under lc_monetary = C, so the session's locale does not matter.

\set VERBOSITY terse
\set ON_ERROR_STOP off

CREATE FUNCTION sqlreg.fingerprint(rel regclass, ord text) RETURNS text
LANGUAGE plpgsql AS $$
DECLARE result text;
BEGIN
  EXECUTE format('SELECT md5(coalesce(string_agg(t::text, ''|'' ORDER BY %s), '''')) FROM %s t', ord, rel) INTO result;
  RETURN result;
END
$$;

-- Switches lc_monetary to the first locale available here that prints money differently from C;
-- stays on C when there is none (the checks below still pass, they just prove less).
CREATE FUNCTION sqlreg.other_monetary() RETURNS void LANGUAGE plpgsql AS $$
DECLARE loc text;
BEGIN
  FOREACH loc IN ARRAY ARRAY['en_DK.utf8', 'en_DK.UTF-8', 'de_DE.utf8', 'de_DE.UTF-8', 'fr_FR.utf8', 'en_IN.utf8'] LOOP
    BEGIN
      PERFORM set_config('lc_monetary', loc, false);
      RETURN;
    EXCEPTION WHEN others THEN NULL;
    END;
  END LOOP;
END
$$;

SET TimeZone = 'UTC';
SET lc_monetary = 'C';
CREATE TYPE sqlreg.mood AS ENUM ('sad', 'ok', 'happy');
CREATE TYPE sqlreg.priced AS (label text, price money, at timestamptz);
CREATE TYPE sqlreg.floatrange AS RANGE (subtype = float8);
CREATE TYPE sqlreg.cashrange AS RANGE (subtype = money);
CREATE DOMAIN sqlreg.moods AS sqlreg.mood[];
CREATE TABLE sqlreg.ct (
  id bigint PRIMARY KEY,
  mr int4multirange, tmr tstzmultirange, fr sqlreg.floatrange, frm sqlreg.floatmultirange,
  cr sqlreg.cashrange, ea sqlreg.mood[], ed sqlreg.moods, ca sqlreg.priced[], pr sqlreg.priced,
  pa point[], ba box[], ma money[], va varchar(10)[], ja jsonb[], ia inet[], ra int4range[], xa xml[],
  tag text);
INSERT INTO sqlreg.ct VALUES
  (1, '{[1,3),[5,8)}', '{[2024-01-01 10:00+00,2024-01-02 00:00+00),[2024-03-01 00:00+00,)}',
      '[0.1,0.30000000000000004)', '{[1.5,2.5],(3,infinity)}', '[1.25,1000000.99)',
      '{sad,happy}', '{ok}', ARRAY[ROW('a', 1234.56, '2024-01-01 00:00+00')::sqlreg.priced, NULL],
      ROW('solo', -0.01, 'infinity')::sqlreg.priced,
      '{"(0.1,0.2)","(1e-300,-0)"}', '{(1,1),(0,0)}', '{1234.56,-0.01,NULL}', '{"a b","",NULL}',
      ARRAY['{"k": null}'::jsonb, 'null'::jsonb, NULL], '{10.0.0.1/8,::1}', '{"[1,2)",empty}',
      ARRAY['<a>x</a>'::xml, 'fragment <b/>'::xml], 'a'),
  (2, '{}', '{}', 'empty', '{}', 'empty', '{}', '{}', '{}', NULL, '{}', '{}', '{}', '{}', '{}', '{}', '{}', '{}', 'empty'),
  (3, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, ROW(NULL, NULL, NULL)::sqlreg.priced,
      NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, 'null'),
  (4, '{[-2147483648,0)}', '{(,)}', '(,)', '{(,)}', '(,)', '{{sad,ok},{happy,sad}}', '[0:1]={ok,sad}',
      ARRAY[ROW('quote " comma , paren ( )', 92233720368547758.07, '-infinity')::sqlreg.priced],
      NULL, '{"(NaN,Infinity)"}', NULL, '{-92233720368547758.08}', '{"x,y","{z}"}', NULL, NULL, '{"[3,4]"}', NULL, 'edge');
INSERT INTO sqlreg.ct (id, mr, ea, ca, ma, fr, tag) SELECT g,
  int4multirange(int4range(g, g + 2), int4range(g + 5, g + 9)), ARRAY[(enum_range(NULL::sqlreg.mood))[g % 3 + 1]],
  ARRAY[ROW('row ' || g, (g * 1.25)::numeric::money, timestamptz '2024-01-01 00:00+00' + g * interval '1 hour')::sqlreg.priced],
  ARRAY[(g * 37 % 1000 + 0.25)::numeric::money], sqlreg.floatrange(g / 3.0, g), 'bulk'
FROM generate_series(5, 60) g;
CREATE TABLE sqlreg.ct_ctl AS SELECT * FROM sqlreg.ct;
SELECT sqlreg.fingerprint('sqlreg.ct', 'id') AS before_flush \gset

SELECT koldstore.manage_table(
  table_name => 'sqlreg.ct'::regclass, storage => 'sqlreg_fs', hot_row_limit => 5,
  min_flush_rows => 1, max_rows_per_file => 20, migration_order_by => 'id', auto_flush => false
) IS NOT NULL AS ct_managed;
SELECT name AS column_name, type_name FROM jsonb_to_recordset((SELECT columns FROM koldstore.schemas
  WHERE table_oid = 'sqlreg.ct'::regclass AND active)) AS c(name text, type_name text)
WHERE name IN ('mr', 'cr', 'ea', 'ed', 'ma', 'va') ORDER BY 1;
-- flush under unusual output settings and another money locale: the stored text must not depend on them
SET extra_float_digits = -3;
SET DateStyle = 'German, DMY';
SET IntervalStyle = 'postgres_verbose';
SET TimeZone = 'Asia/Tokyo';
SELECT sqlreg.other_monetary();
SELECT sqlreg.flush_table('sqlreg.ct'::regclass) IS NOT NULL AS ct_flushed;
RESET extra_float_digits;
RESET DateStyle;
RESET IntervalStyle;
SET TimeZone = 'UTC';
SET lc_monetary = 'C';
SELECT sum(row_count) AS cold_rows FROM koldstore.cold_segments WHERE table_oid = 'sqlreg.ct'::regclass AND status = 'active';
SELECT sqlreg.fingerprint('sqlreg.ct', 'id') = :'before_flush' AS same_after_flush;
SELECT a.id FROM sqlreg.ct a JOIN sqlreg.ct_ctl b USING (id) WHERE a::text IS DISTINCT FROM b::text ORDER BY a.id;
SELECT id, mr, tmr, fr, frm, cr, ea, ed, ca, pr FROM sqlreg.ct WHERE id <= 4 ORDER BY id;
SELECT id, pa, ba, ma, va, ja, ia, ra, xa FROM sqlreg.ct WHERE id <= 4 ORDER BY id;

-- reading under another money locale gives the same values
SELECT sqlreg.other_monetary();
SELECT sum((ma[1])::numeric) AS ma_sum, sum(((ca[1]).price)::numeric) AS ca_sum FROM sqlreg.ct \gset
SET lc_monetary = 'C';
SELECT sum((ma[1])::numeric) = :ma_sum AND sum(((ca[1]).price)::numeric) = :ca_sum AS money_sums_match FROM sqlreg.ct_ctl;

-- operators and element access run on the cold rows
SELECT count(*) AS mr_hits FROM sqlreg.ct WHERE mr @> 30;
SELECT count(*) AS mr_hits_ctl FROM sqlreg.ct_ctl WHERE mr @> 30;
SELECT count(*) AS happy FROM sqlreg.ct WHERE 'happy' = ANY (ea);
SELECT count(*) AS happy_ctl FROM sqlreg.ct_ctl WHERE 'happy' = ANY (ea);
SELECT count(*) AS fr_hits FROM sqlreg.ct WHERE fr @> 10.5::float8;
SELECT count(*) AS fr_hits_ctl FROM sqlreg.ct_ctl WHERE fr @> 10.5::float8;
SELECT count(*) AS pricey FROM sqlreg.ct WHERE (ca[1]).price > '50.00'::money;
SELECT count(*) AS pricey_ctl FROM sqlreg.ct_ctl WHERE (ca[1]).price > '50.00'::money;

SET koldstore.hydrate_on_write = on;
UPDATE sqlreg.ct SET tag = 'changed' WHERE id IN (1, 2, 3, 4, 7);
UPDATE sqlreg.ct_ctl SET tag = 'changed' WHERE id IN (1, 2, 3, 4, 7);
UPDATE sqlreg.ct SET ea = ea || 'ok'::sqlreg.mood, ma = ma || '1.00'::money WHERE id = 8;
UPDATE sqlreg.ct_ctl SET ea = ea || 'ok'::sqlreg.mood, ma = ma || '1.00'::money WHERE id = 8;
DELETE FROM sqlreg.ct WHERE id = 9;
DELETE FROM sqlreg.ct_ctl WHERE id = 9;
RESET koldstore.hydrate_on_write;
SELECT koldstore.wait_for_async_mirror() IS NOT NULL AS mirror_caught_up;
SELECT sqlreg.fingerprint('sqlreg.ct', 'id') = sqlreg.fingerprint('sqlreg.ct_ctl', 'id') AS rows_match_after_dml;
SELECT sqlreg.other_monetary();
SELECT sqlreg.flush_table('sqlreg.ct'::regclass, true) IS NOT NULL AS ct_reflushed;
SET lc_monetary = 'C';
SELECT sqlreg.fingerprint('sqlreg.ct', 'id') = sqlreg.fingerprint('sqlreg.ct_ctl', 'id') AS rows_match_after_reflush;
-- an export written under one money locale imports under another
SELECT sqlreg.other_monetary();
SELECT (koldstore.export_table('sqlreg.ct'::regclass, 'sqlreg_fs', 'exports/ct'))->>'rows' AS exported;
CREATE TABLE sqlreg.ct_imp (LIKE sqlreg.ct_ctl);
SET lc_monetary = 'C';
SELECT (koldstore.import_table('sqlreg.ct_imp'::regclass, 'sqlreg_fs', 'exports/ct'))->>'rows' AS imported;
SELECT sqlreg.fingerprint('sqlreg.ct_imp', 'id') = sqlreg.fingerprint('sqlreg.ct_ctl', 'id') AS import_matches;
SELECT koldstore.unmanage_table('sqlreg.ct'::regclass, true, true) IS NOT NULL AS ct_unmanaged;
SELECT sqlreg.fingerprint('sqlreg.ct', 'id') = sqlreg.fingerprint('sqlreg.ct_ctl', 'id') AS rows_match_after_unmanage;

-- such a column cannot be the primary key, and arrays of reg* types stay refused
CREATE TABLE sqlreg.ct_pk (k int4multirange PRIMARY KEY, v int NOT NULL);
SELECT koldstore.manage_table(table_name => 'sqlreg.ct_pk'::regclass, storage => 'sqlreg_fs', hot_row_limit => 5,
  min_flush_rows => 1, migration_order_by => 'v', auto_flush => false) IS NOT NULL AS pk_managed;
CREATE TABLE sqlreg.ct_reg (id bigint PRIMARY KEY, r regclass[]);
SELECT koldstore.manage_table(table_name => 'sqlreg.ct_reg'::regclass, storage => 'sqlreg_fs', hot_row_limit => 5,
  min_flush_rows => 1, migration_order_by => 'id', auto_flush => false) IS NOT NULL AS reg_managed;
RESET lc_monetary;
RESET TimeZone;
