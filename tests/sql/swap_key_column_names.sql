-- Cold segments keep the column names they were written with; reads map them to the current names by
-- column id. Two key columns swapping names (a -> tmp, b -> a, tmp -> b) broke a table with cold data:
-- * reads failed ("primary-key JSON missing column"): names were remapped one column at a time, and
--   the first rename overwrote the other column;
-- * changes_since failed after any key rename: it loaded segments without their historical names;
-- * a delete the WAL applier picked up while the swap was still open went into the change log with
--   the two values exchanged (its statements, planned by name, ran after the swap committed), so the
--   next flush wrote a delete marker for the wrong key and the deleted row came back.

\set VERBOSITY terse
\set ON_ERROR_STOP off

CREATE TABLE sqlreg.skn (a int, b int, v int, PRIMARY KEY (a, b));
INSERT INTO sqlreg.skn SELECT g, g * 10, g FROM generate_series(1, 30) g;
SELECT koldstore.manage_table(
  table_name => 'sqlreg.skn'::regclass, storage => 'sqlreg_fs', hot_row_limit => 5,
  min_flush_rows => 1, max_rows_per_file => 1000, migration_order_by => 'a', auto_flush => false
) IS NOT NULL AS managed;
SELECT sqlreg.flush_table('sqlreg.skn'::regclass) IS NOT NULL AS flushed;
SELECT koldstore.delete_row('sqlreg.skn'::regclass, '{"a": 3, "b": 30}'::jsonb)->>'deleted' AS deleted_3;

BEGIN;
ALTER TABLE sqlreg.skn RENAME COLUMN a TO tmp;
ALTER TABLE sqlreg.skn RENAME COLUMN b TO a;
ALTER TABLE sqlreg.skn RENAME COLUMN tmp TO b;
COMMIT;

SELECT count(*) AS rows, sum(v) AS total FROM sqlreg.skn;
SELECT b, a, v FROM sqlreg.skn WHERE b = 4;
SELECT b, a, v FROM sqlreg.skn WHERE a = 50;
SELECT b, a, v FROM sqlreg.skn WHERE b = 7 AND a = 70;
SELECT count(*) AS deleted_row_hidden FROM sqlreg.skn WHERE b = 3;
SELECT string_agg(b::text, ',' ORDER BY b) AS first_keys FROM (SELECT b FROM sqlreg.skn ORDER BY b LIMIT 5) t;
INSERT INTO sqlreg.skn (b, a, v) VALUES (100, 1000, 100);
INSERT INTO sqlreg.skn (b, a, v) VALUES (5, 50, 0);
-- The inline flush does not drain the async mirror itself: wait so it sees the writes above.
SELECT koldstore.wait_for_async_mirror() IS NOT NULL AS caught_up_before_flush;
SELECT sqlreg.flush_table('sqlreg.skn'::regclass) IS NOT NULL AS flushed_again;
SELECT 'DEBUG chg', pk, deleted, op FROM koldstore.changes_since('sqlreg.skn'::regclass, 0, 1000) WHERE deleted OR (pk->>'b')::int IN (3, 100);
SELECT 'DEBUG seg', segment_ordinal, row_count, schema_version FROM koldstore.cold_segments WHERE table_oid = 'sqlreg.skn'::regclass::oid AND status = 'active' ORDER BY min_seq;
SELECT 'DEBUG idx', s.segment_ordinal, i.column_id, encode(i.min_value, 'hex'), encode(i.max_value, 'hex') FROM koldstore.cold_segment_index i JOIN koldstore.cold_segments s USING (segment_id) WHERE s.table_oid = 'sqlreg.skn'::regclass::oid AND s.status = 'active' ORDER BY 2, 3;
SELECT count(*) AS rows, sum(v) AS total FROM sqlreg.skn;
SELECT count(*) AS deleted_row_still_hidden FROM sqlreg.skn WHERE b = 3 AND a = 30;
SELECT b, a, v FROM sqlreg.skn WHERE b = 100;
SELECT count(*) AS changes, count(*) FILTER (WHERE pk ? 'a' AND pk ? 'b') AS with_current_names
FROM koldstore.changes_since('sqlreg.skn'::regclass, 0, 1000);
SELECT pk, row_image->>'v' AS v FROM koldstore.changes_since('sqlreg.skn'::regclass, 0, 1000) WHERE pk->>'b' = '4';

-- changes_since after a plain key rename.
CREATE TABLE sqlreg.skn1 (id bigint PRIMARY KEY, v int);
INSERT INTO sqlreg.skn1 SELECT g, g FROM generate_series(1, 20) g;
SELECT koldstore.manage_table(
  table_name => 'sqlreg.skn1'::regclass, storage => 'sqlreg_fs', hot_row_limit => 5,
  min_flush_rows => 1, max_rows_per_file => 1000, migration_order_by => 'id', auto_flush => false
) IS NOT NULL AS managed;
SELECT sqlreg.flush_table('sqlreg.skn1'::regclass) IS NOT NULL AS flushed;
ALTER TABLE sqlreg.skn1 RENAME COLUMN id TO ident;
SELECT count(*) AS changes, min((pk->>'ident')::int) AS first_key, max((pk->>'ident')::int) AS last_key
FROM koldstore.changes_since('sqlreg.skn1'::regclass, 0, 1000);
