-- Text-form types whose text is canonical (equal values always print the same: inet, cidr, macaddr,
-- macaddr8, bit, varbit, name, oid, time) get segment min/max over their stored text, so an equality
-- (`=`, `IN`) prunes cold segments; ranges on them do not. money, stored as its raw int64, gets int64
-- bounds and prunes ranges too. A literal of another type (`name = text`) is not used for pruning.
--
-- Pruning is read from EXPLAIN ANALYZE ("Parquet Segments Opened"); results are always compared with
-- an unmanaged copy.

\set VERBOSITY terse
\set ON_ERROR_STOP off

CREATE FUNCTION sqlreg.same_rows(managed regclass, control regclass, key text, preds text[]) RETURNS int
LANGUAGE plpgsql AS $$
DECLARE p text; a text; b text; bad int := 0;
BEGIN
  FOREACH p IN ARRAY preds LOOP
    EXECUTE format('SELECT coalesce(string_agg(t::text, ''|'' ORDER BY %s), '''') FROM %s t WHERE %s', key, managed, p) INTO a;
    EXECUTE format('SELECT coalesce(string_agg(t::text, ''|'' ORDER BY %s), '''') FROM %s t WHERE %s', key, control, p) INTO b;
    IF a IS DISTINCT FROM b THEN
      bad := bad + 1;
      RAISE NOTICE 'mismatch: %', p;
    END IF;
  END LOOP;
  RETURN bad;
END
$$;

CREATE FUNCTION sqlreg.candidate_segments(q text) RETURNS int
LANGUAGE plpgsql AS $$
DECLARE line text; found int;
BEGIN
  FOR line IN EXECUTE 'EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF) ' || q LOOP
    IF line ~ 'Parquet Segments Opened: [0-9]+' THEN
      found := substring(line from 'Parquet Segments Opened: ([0-9]+)')::int;
    END IF;
  END LOOP;
  RETURN found;
END
$$;

SET lc_monetary = 'C';
CREATE TABLE sqlreg.tp (
  id bigint PRIMARY KEY, ip inet, net cidr, mac macaddr, mac8 macaddr8, b bit(16), vb varbit, nm name,
  o oid, t time, m money, tag text);
INSERT INTO sqlreg.tp SELECT g,
  ('10.0.' || (g / 256) || '.' || (g % 256))::inet,
  ('10.' || (g / 256) || '.' || (g % 256) || '.0/24')::cidr,
  ('08:00:2b:00:' || lpad(to_hex(g / 256), 2, '0') || ':' || lpad(to_hex(g % 256), 2, '0'))::macaddr,
  ('08:00:2b:00:00:00:' || lpad(to_hex(g / 256), 2, '0') || ':' || lpad(to_hex(g % 256), 2, '0'))::macaddr8,
  g::bit(16), g::bit(16)::varbit, ('name' || g)::name, g::oid, time '00:00' + g * interval '1 second',
  (g * 0.25)::numeric::money, 'r' || g
FROM generate_series(1, 400) g;
INSERT INTO sqlreg.tp (id, ip, t, tag) VALUES (401, '2001:db8::1', '23:59:59.5', 'v6');
CREATE TABLE sqlreg.tp_ctl AS SELECT * FROM sqlreg.tp;
SELECT koldstore.manage_table(
  table_name => 'sqlreg.tp'::regclass, storage => 'sqlreg_fs', hot_row_limit => 5,
  min_flush_rows => 1, max_rows_per_file => 20, migration_order_by => 'id', auto_flush => false,
  pruning_columns => ARRAY['ip', 'net', 'mac', 'mac8', 'b', 'vb', 'nm', 'o', 't', 'm']
) IS NOT NULL AS tp_managed;
SELECT sqlreg.flush_table('sqlreg.tp'::regclass) IS NOT NULL AS tp_flushed;
SELECT (SELECT count(*) FROM koldstore.cold_segments WHERE table_oid = 'sqlreg.tp'::regclass::oid AND status = 'active') >= 15 AS tp_many_segments;
-- every listed column got statistics on every segment
SELECT count(DISTINCT column_id) AS columns_with_stats FROM koldstore.cold_segment_index WHERE table_oid = 'sqlreg.tp'::regclass::oid;

-- equality prunes (fixed-width text narrows to one segment; variable-width text, whose byte order is not the value order, to a few of the ~20)
SELECT sqlreg.candidate_segments('SELECT * FROM sqlreg.tp WHERE ip = ''10.0.1.44''') <= 5 AS ip_pruned;
SELECT sqlreg.candidate_segments('SELECT * FROM sqlreg.tp WHERE ip = ''10.0.1.44/32''') <= 5 AS ip_mask_form_pruned;
SELECT sqlreg.candidate_segments('SELECT * FROM sqlreg.tp WHERE ip = ''10.0.1.44''::cidr') <= 5 AS ip_cidr_literal_pruned;
SELECT sqlreg.candidate_segments('SELECT * FROM sqlreg.tp WHERE net = ''10.1.44.0/24''') <= 5 AS cidr_pruned;
SELECT sqlreg.candidate_segments('SELECT * FROM sqlreg.tp WHERE mac = ''08:00:2B:00:01:2C''') = 1 AS mac_pruned;
SELECT sqlreg.candidate_segments('SELECT * FROM sqlreg.tp WHERE mac8 = ''08:00:2b:00:00:00:01:2c''') = 1 AS mac8_pruned;
SELECT sqlreg.candidate_segments('SELECT * FROM sqlreg.tp WHERE b = 300::bit(16)') = 1 AS bit_pruned;
SELECT sqlreg.candidate_segments('SELECT * FROM sqlreg.tp WHERE vb = 300::bit(16)::varbit') = 1 AS varbit_pruned;
SELECT sqlreg.candidate_segments('SELECT * FROM sqlreg.tp WHERE nm = ''name300''') <= 5 AS name_pruned;
SELECT sqlreg.candidate_segments('SELECT * FROM sqlreg.tp WHERE o = 300') <= 5 AS oid_pruned;
SELECT sqlreg.candidate_segments('SELECT * FROM sqlreg.tp WHERE t = ''00:05:00.000''') = 1 AS time_pruned;
SELECT sqlreg.candidate_segments('SELECT * FROM sqlreg.tp WHERE ip IN (''10.0.1.44'', ''10.0.0.7'')') <= 10 AS ip_in_pruned;
SELECT sqlreg.candidate_segments('SELECT * FROM sqlreg.tp WHERE m = ''75.00''::money') = 1 AS money_eq_pruned;
SELECT sqlreg.candidate_segments('SELECT * FROM sqlreg.tp WHERE m > ''95.00''::money') <= 2 AS money_range_pruned;
-- not pruned: ranges on text-form types, and a literal of another type
SELECT sqlreg.candidate_segments('SELECT * FROM sqlreg.tp WHERE t > ''00:06:00''') >= 15 AS time_range_not_pruned;
SELECT sqlreg.candidate_segments('SELECT * FROM sqlreg.tp WHERE nm = ''name300''::text') >= 15 AS cross_type_not_pruned;

SELECT sqlreg.same_rows('sqlreg.tp', 'sqlreg.tp_ctl', 'id', ARRAY[
  'ip = ''10.0.1.44''', 'ip = ''10.0.1.44/32''', 'ip = ''10.0.1.44''::cidr', 'ip = ''2001:0db8:0:0::1''',
  'net = ''10.1.44.0/24''', 'mac = ''08:00:2B:00:01:2C''', 'mac = ''0800.2b00.012c''',
  'mac8 = ''08:00:2b:00:00:00:01:2c''', 'b = 300::bit(16)', 'vb = 300::bit(16)::varbit', 'nm = ''name300''',
  'nm = ''name300''::text', 'o = 300', 't = ''00:05:00.000''', 't = ''23:59:59.50''', 't > ''00:06:00''',
  'ip IN (''10.0.1.44'', ''10.0.0.7'')', 'm = ''75.00''::money', 'm > ''95.00''::money', 'm < ''0.50''::money',
  'm BETWEEN ''10''::money AND ''11''::money', 'ip = ''10.9.9.9''', 'o IN (1, 400, 9999)']) AS mismatches;

-- the same rows after an update moves values between segments and a re-flush overlaps the key ranges
SET koldstore.hydrate_on_write = on;
UPDATE sqlreg.tp SET ip = '10.0.0.7', m = '75.00', t = '00:05:00' WHERE id = 390;
UPDATE sqlreg.tp_ctl SET ip = '10.0.0.7', m = '75.00', t = '00:05:00' WHERE id = 390;
DELETE FROM sqlreg.tp WHERE id = 300;
DELETE FROM sqlreg.tp_ctl WHERE id = 300;
RESET koldstore.hydrate_on_write;
SELECT koldstore.wait_for_async_mirror() IS NOT NULL AS mirror_caught_up;
SELECT sqlreg.same_rows('sqlreg.tp', 'sqlreg.tp_ctl', 'id', ARRAY[
  'ip = ''10.0.0.7''', 'm = ''75.00''::money', 't = ''00:05:00''', 'mac = ''08:00:2B:00:01:2C''', 'o = 300']) AS mismatches_after_dml;
SELECT sqlreg.flush_table('sqlreg.tp'::regclass, true) IS NOT NULL AS tp_reflushed;
SELECT sqlreg.same_rows('sqlreg.tp', 'sqlreg.tp_ctl', 'id', ARRAY[
  'ip = ''10.0.0.7''', 'm = ''75.00''::money', 't = ''00:05:00''', 'mac = ''08:00:2B:00:01:2C''', 'o = 300',
  'm > ''95.00''::money']) AS mismatches_after_reflush;
RESET lc_monetary;
