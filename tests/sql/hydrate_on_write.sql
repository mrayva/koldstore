-- EXPERIMENTAL hydrate-on-write (ADR-007 option B): with koldstore.hydrate_on_write
-- on, a plain single-table UPDATE/DELETE changes cold-only rows instead of being
-- rejected, by inserting the cold-only rows its WHERE clause matches into the heap
-- first. Default off: the write guards reject as before.

\set VERBOSITY terse
\set ON_ERROR_STOP off

-- try(stmt): "ok: <rows>" | "REJECTED insert" | "REJECTED write pk=<key>" | "ERROR: ..."
-- try(stmt, true): same, but a koldstore rejection keeps its complete message.
CREATE FUNCTION sqlreg.try(stmt text, keep_message boolean DEFAULT false) RETURNS text
LANGUAGE plpgsql AS $$
DECLARE
  n bigint;
  msg text;
BEGIN
  EXECUTE stmt;
  IF stmt ~* '^\s*explain' THEN
    RETURN 'ok (explain)';
  END IF;
  GET DIAGNOSTICS n = ROW_COUNT;
  RETURN 'ok: ' || n;
EXCEPTION WHEN OTHERS THEN
  msg := split_part(SQLERRM, E'\n', 1);
  IF keep_message THEN
    RETURN 'ERROR: ' || msg;
  ELSIF msg LIKE 'koldstore: refusing INSERT%' THEN
    RETURN 'REJECTED insert';
  ELSIF msg LIKE 'koldstore: refusing this UPDATE/DELETE on managed table%' THEN
    RETURN 'REJECTED scan matches=' || substring(msg from 'also matches ([0-9]+) cold');
  ELSIF msg LIKE 'koldstore: refusing this MERGE on managed table%' THEN
    RETURN 'REJECTED merge';
  ELSIF msg LIKE 'koldstore: refusing this UPDATE/DELETE/MERGE%' THEN
    RETURN 'REJECTED write pk=' || substring(msg from 'primary key (\{[^}]*\})');
  END IF;
  RETURN 'ERROR: ' || msg;
END
$$;

-- Committed mirror work applied, so reads below see completed masking.
CREATE FUNCTION sqlreg.settle() RETURNS void
LANGUAGE plpgsql AS $$
BEGIN
  PERFORM koldstore.wait_for_async_mirror();
END
$$;

-- val(query): first column of the first row as text
CREATE FUNCTION sqlreg.val(stmt text) RETURNS text
LANGUAGE plpgsql AS $$
DECLARE result text;
BEGIN
  EXECUTE stmt INTO result;
  RETURN coalesce(result, '(null)');
EXCEPTION WHEN OTHERS THEN
  RETURN 'ERROR: ' || split_part(SQLERRM, E'\n', 1);
END
$$;

CREATE TABLE sqlreg.h1 (id bigint PRIMARY KEY, val text NOT NULL, grp int NOT NULL);
INSERT INTO sqlreg.h1 SELECT g, 'v' || g, g % 3 FROM generate_series(1, 20) g;
SELECT koldstore.manage_table(
  table_name => 'sqlreg.h1'::regclass, storage => 'sqlreg_fs', hot_row_limit => 10,
  min_flush_rows => 1, max_rows_per_file => 10, migration_order_by => 'id', auto_flush => false
) IS NOT NULL AS managed;
SELECT sqlreg.flush_table('sqlreg.h1'::regclass) IS NOT NULL AS flushed;
SELECT sqlreg.settle();
INSERT INTO sqlreg.h1 VALUES (21, 'v21', 0), (22, 'v22', 1);
SELECT sqlreg.settle();
-- ids 1..20 are cold-only; 21 and 22 are hot
SELECT count(*) AS total_rows FROM sqlreg.h1;

-- default off: rejected as before
SELECT sqlreg.try($$DELETE FROM sqlreg.h1 WHERE id < 3$$) AS delete_default_off;

SET koldstore.hydrate_on_write = on;

-- DELETE of cold rows by range, then the effect once the mirror has applied it
SELECT sqlreg.try($$DELETE FROM sqlreg.h1 WHERE id BETWEEN 1 AND 3$$) AS delete_cold_range;
SELECT sqlreg.settle();
SELECT sqlreg.val($$SELECT string_agg(id::text, ',' ORDER BY id) FROM sqlreg.h1 WHERE id <= 6$$) AS remaining_low_ids;
SELECT sqlreg.val($$SELECT count(*) FROM sqlreg.h1$$) AS total_after_delete;

-- UPDATE of cold rows by a non-key predicate (mixed cold and hot matches)
SELECT sqlreg.try($$UPDATE sqlreg.h1 SET val = 'upd' WHERE grp = 1$$) AS update_cold_and_hot_by_group;
SELECT sqlreg.settle();
SELECT sqlreg.val($$SELECT string_agg(id::text, ',' ORDER BY id) FROM sqlreg.h1 WHERE val = 'upd'$$) AS updated_ids;
SELECT sqlreg.val($$SELECT count(*) FROM sqlreg.h1$$) AS total_after_update;

-- a statement matching nothing hydrates nothing
SELECT sqlreg.try($$UPDATE sqlreg.h1 SET val = 'none' WHERE id > 1000$$) AS update_matching_nothing;

-- RETURNING sees the hydrated rows
DELETE FROM sqlreg.h1 WHERE id IN (5, 6) RETURNING id, val;
SELECT sqlreg.settle();
SELECT sqlreg.val($$SELECT count(*) FROM sqlreg.h1 WHERE id IN (5, 6)$$) AS rows_5_6_after;

-- a data-modifying CTE's own DELETE is hydrated too (the top-level statement here is a
-- SELECT, so its CmdType is irrelevant -- the CTE's own ModifyTable lives in the plan's
-- sub-plans, found and hydrated the same way as the top-level case)
CREATE TABLE sqlreg.h_cte_note (x int);
SELECT sqlreg.val($$WITH d AS (DELETE FROM sqlreg.h1 WHERE id = 14 RETURNING id) SELECT count(*) FROM d$$) AS cte_delete_matched;
SELECT sqlreg.settle();
SELECT sqlreg.val($$SELECT count(*) FROM sqlreg.h1 WHERE id = 14$$) AS row_14_after_cte_delete;

-- a CTE UPDATE is hydrated the same way
CREATE TABLE sqlreg.h_cte2 (id bigint PRIMARY KEY, v text);
INSERT INTO sqlreg.h_cte2 SELECT g, 'c' || g FROM generate_series(1, 4) g;
SELECT koldstore.manage_table(
  table_name => 'sqlreg.h_cte2'::regclass, storage => 'sqlreg_fs', hot_row_limit => 4,
  min_flush_rows => 1, max_rows_per_file => 4, migration_order_by => 'id', auto_flush => false
) IS NOT NULL AS cte2_managed;
SELECT sqlreg.flush_table('sqlreg.h_cte2'::regclass) IS NOT NULL AS cte2_flushed;
SELECT sqlreg.settle();
SELECT sqlreg.val($$WITH d AS (UPDATE sqlreg.h_cte2 SET v = 'cte-upd' WHERE id = 1 RETURNING id) SELECT count(*) FROM d$$) AS cte_update_cold;
SELECT sqlreg.settle();
SELECT sqlreg.val($$SELECT v FROM sqlreg.h_cte2 WHERE id = 1$$) AS row_1_after_cte_update;

-- a CTE whose own WHERE joins or sub-queries never gets the planner hook's probe either (same
-- limit as the top-level case): it falls through unhydrated, and the write guard still catches it
CREATE TABLE sqlreg.h_cte2_src (id bigint PRIMARY KEY);
INSERT INTO sqlreg.h_cte2_src VALUES (2);
SELECT sqlreg.val($$WITH d AS (DELETE FROM sqlreg.h_cte2 USING sqlreg.h_cte2_src s WHERE sqlreg.h_cte2.id = s.id RETURNING sqlreg.h_cte2.id) SELECT count(*) FROM d$$) AS cte_join_delete_cold;
SELECT sqlreg.val($$SELECT count(*) FROM sqlreg.h_cte2 WHERE id = 2$$) AS row_2_after_cte_join_attempt;

-- rollback leaves the cold rows exactly as they were (id 8 is cold-only)
SELECT sqlreg.val($$SELECT count(*) FROM sqlreg.h1$$) AS total_before_rollback;
BEGIN;
DELETE FROM sqlreg.h1 WHERE id = 8;
ROLLBACK;
SELECT sqlreg.settle();
SELECT sqlreg.val($$SELECT count(*) FROM sqlreg.h1 WHERE id = 8$$) AS row_8_after_rollback;
SELECT sqlreg.val($$SELECT count(*) FROM sqlreg.h1$$) AS total_after_rollback;

-- a read after a write in the same transaction sees that write (upstream #121; refused before 2026-12-18)
BEGIN;
DELETE FROM sqlreg.h1 WHERE id = 9;
SELECT sqlreg.val($$SELECT count(*) FROM sqlreg.h1$$) AS read_after_hydrating_write;
ROLLBACK;

-- cap
SET koldstore.max_hydrate_rows = 2;
SELECT sqlreg.try($$DELETE FROM sqlreg.h1 WHERE id BETWEEN 15 AND 20$$, true) AS delete_over_cap;
RESET koldstore.max_hydrate_rows;
SELECT sqlreg.val($$SELECT count(*) FROM sqlreg.h1 WHERE id BETWEEN 15 AND 20$$) AS rows_untouched_after_cap;

-- prepared statements, custom and generic plans (verify the effect: ROW_COUNT is
-- always 0 for EXECUTE run through PL/pgSQL, with or without this feature)
PREPARE del_one(bigint) AS DELETE FROM sqlreg.h1 WHERE id = $1;
SELECT sqlreg.try($$EXECUTE del_one(11)$$) AS prepared_custom_plan;
SET plan_cache_mode = force_generic_plan;
SELECT sqlreg.try($$EXECUTE del_one(12)$$) AS prepared_generic_plan;
SELECT sqlreg.try($$EXECUTE del_one(15)$$) AS prepared_generic_plan_again;
RESET plan_cache_mode;
SELECT sqlreg.settle();
SELECT sqlreg.val($$SELECT count(*) FROM sqlreg.h1 WHERE id IN (11, 12, 15)$$) AS rows_11_12_15_after;

-- Isolation levels: a dedicated fixture so these cases cannot collide with h1's ids,
-- which every other case in this file also reaches into.
CREATE TABLE sqlreg.h_iso (id bigint PRIMARY KEY, v text);
INSERT INTO sqlreg.h_iso SELECT g, 'r' || g FROM generate_series(1, 6) g;
SELECT koldstore.manage_table(
  table_name => 'sqlreg.h_iso'::regclass, storage => 'sqlreg_fs', hot_row_limit => 10,
  min_flush_rows => 1, max_rows_per_file => 10, migration_order_by => 'id', auto_flush => false
) IS NOT NULL AS iso_managed;
SELECT sqlreg.flush_table('sqlreg.h_iso'::regclass) IS NOT NULL AS iso_flushed;
SELECT sqlreg.settle();

-- REPEATABLE READ hydrates and runs normally (own-transaction visibility is
-- isolation-level independent; only other transactions' snapshot is frozen)
BEGIN ISOLATION LEVEL REPEATABLE READ;
SELECT sqlreg.try($$DELETE FROM sqlreg.h_iso WHERE id = 1$$) AS repeatable_read_delete;
COMMIT;
SELECT sqlreg.settle();
SELECT sqlreg.val($$SELECT count(*) FROM sqlreg.h_iso WHERE id = 1$$) AS row_1_after_repeatable_read;

-- SERIALIZABLE falls back to the guards by default: the probe that finds candidate
-- rows reads cold data without SSI predicate locks, the same reason
-- koldstore.reject_serializable_cold_reads refuses an ordinary cold read
BEGIN ISOLATION LEVEL SERIALIZABLE;
SELECT sqlreg.try($$DELETE FROM sqlreg.h_iso WHERE id = 2$$) AS serializable_delete_guard_on;
ROLLBACK;
SELECT sqlreg.val($$SELECT count(*) FROM sqlreg.h_iso WHERE id = 2$$) AS row_2_after_serializable_guard_on;

-- turning the guard off accepts the same weaker guarantee for hydration too
SET koldstore.reject_serializable_cold_reads = off;
BEGIN ISOLATION LEVEL SERIALIZABLE;
SELECT sqlreg.try($$DELETE FROM sqlreg.h_iso WHERE id = 2$$) AS serializable_delete_guard_off;
COMMIT;
RESET koldstore.reject_serializable_cold_reads;
SELECT sqlreg.settle();
SELECT sqlreg.val($$SELECT count(*) FROM sqlreg.h_iso WHERE id = 2$$) AS row_2_after_serializable_guard_off;

-- joins and sub-queries hydrate through the planner hook's probe: the cold rows the join
-- matches (and only those) are pulled into the heap first
CREATE TABLE sqlreg.h_src (id bigint PRIMARY KEY, tag text);
INSERT INTO sqlreg.h_src VALUES (22, 'a'), (19, 'b'), (21, 'c'), (9999, 'no-such-row');
SELECT sqlreg.val($$SELECT count(*) FROM sqlreg.h1 WHERE id IN (22, 19, 21, 17)$$) AS join_targets_before;
SELECT sqlreg.try($$DELETE FROM sqlreg.h1 USING sqlreg.h_src s WHERE h1.id = s.id AND s.tag = 'a'$$) AS join_delete;
SELECT sqlreg.try($$UPDATE sqlreg.h1 SET val = 'joined' FROM sqlreg.h_src s WHERE h1.id = s.id AND s.tag = 'b'$$) AS join_update;
SELECT sqlreg.try($$UPDATE sqlreg.h1 SET val = 'sub' WHERE id IN (SELECT id FROM sqlreg.h_src WHERE tag = 'c')$$) AS subquery_update;
SELECT sqlreg.try($$DELETE FROM sqlreg.h1 WHERE EXISTS (SELECT 1 FROM sqlreg.h_src s WHERE s.id = h1.id AND s.tag = 'nope')$$) AS exists_matching_nothing;
SELECT sqlreg.settle();
SELECT sqlreg.val($$SELECT string_agg(id || '=' || val, ',' ORDER BY id) FROM sqlreg.h1 WHERE id IN (17, 19, 21, 22)$$) AS join_results;
-- with a bound parameter (generic and custom plans)
PREPARE h_join(text) AS UPDATE sqlreg.h1 SET val = 'prep' FROM sqlreg.h_src s WHERE h1.id = s.id AND s.tag = $1;
INSERT INTO sqlreg.h_src VALUES (17, 'd');
SELECT sqlreg.try($$EXECUTE h_join('d')$$) AS prepared_join_update;
SELECT sqlreg.settle();
SELECT sqlreg.val($$SELECT val FROM sqlreg.h1 WHERE id = 17$$) AS prepared_join_result;
DEALLOCATE h_join;

-- User triggers: the hydration INSERT must not fire ordinary triggers (the row already
-- exists logically); the user's own DELETE does. A trigger marked ENABLE ALWAYS still
-- fires for hydration and can tell it apart through koldstore.hydrating.
CREATE TABLE sqlreg.h_log (op text, id bigint, hydrating text);
CREATE FUNCTION sqlreg.h_trg() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  INSERT INTO sqlreg.h_log VALUES (TG_OP, coalesce(NEW.id, OLD.id), current_setting('koldstore.hydrating', true));
  RETURN coalesce(NEW, OLD);
END $$;
CREATE TRIGGER h_after AFTER INSERT OR DELETE ON sqlreg.h1 FOR EACH ROW EXECUTE FUNCTION sqlreg.h_trg();
SELECT sqlreg.try($$DELETE FROM sqlreg.h1 WHERE id = 20$$) AS delete_with_triggers;
SELECT op, id, hydrating FROM sqlreg.h_log ORDER BY op, id;
-- an ALWAYS trigger sees the hydration, flagged
CREATE TRIGGER h_always AFTER INSERT ON sqlreg.h1 FOR EACH ROW EXECUTE FUNCTION sqlreg.h_trg();
ALTER TABLE sqlreg.h1 ENABLE ALWAYS TRIGGER h_always;
TRUNCATE sqlreg.h_log;
SELECT sqlreg.try($$DELETE FROM sqlreg.h1 WHERE id = 18$$) AS delete_with_always_trigger;
SELECT op, id, hydrating FROM sqlreg.h_log ORDER BY op, id;
SELECT current_setting('koldstore.hydrating') AS hydrating_after_statement;
SELECT current_setting('session_replication_role') AS role_after_statement;
DROP TRIGGER h_after ON sqlreg.h1;
DROP TRIGGER h_always ON sqlreg.h1;

-- explicit cold-row functions share the same hydration: update_row fires the UPDATE only
CREATE TRIGGER h_after AFTER INSERT OR UPDATE OR DELETE ON sqlreg.h1 FOR EACH ROW EXECUTE FUNCTION sqlreg.h_trg();
TRUNCATE sqlreg.h_log;
SELECT koldstore.update_row('sqlreg.h1'::regclass, '{"id": 17}', '{"val": "explicit"}') ->> 'updated' AS update_row_updated;
SELECT op, id FROM sqlreg.h_log ORDER BY op, id;
DROP TRIGGER h_after ON sqlreg.h1;

-- foreign keys. An outbound FK is now enforced globally across hot and cold rows (the
-- `cold_dml::fk_guard`), so manage_table() accepts it by default; the allow_fk_hot_only opt-in that
-- used to be required is then redundant (the second call reports the table as already managed).
CREATE TABLE sqlreg.h_fk_p (id bigint PRIMARY KEY);
CREATE TABLE sqlreg.h_fk_c (id bigint PRIMARY KEY, pid bigint REFERENCES sqlreg.h_fk_p (id));
SELECT sqlreg.try($$SELECT koldstore.manage_table(table_name => 'sqlreg.h_fk_c'::regclass, storage => 'sqlreg_fs', hot_row_limit => 10, min_flush_rows => 1, max_rows_per_file => 10, migration_order_by => 'id')::text$$, true) AS fk_refused_by_default;
SELECT koldstore.manage_table(
  table_name => 'sqlreg.h_fk_c'::regclass, storage => 'sqlreg_fs', hot_row_limit => 10,
  min_flush_rows => 1, max_rows_per_file => 10, migration_order_by => 'id', allow_fk_hot_only => true
) IS NOT NULL AS fk_allowed_opt_in;

-- A cold child whose parent is gone: the hydration insert must not trip the FK
-- (referential-integrity triggers are off under hydration), while the FK itself still refuses an
-- ordinary insert. This fixture instead adds the FK after management (the child heap is empty
-- then), the other way to reach the same cold-child-with-FK state without the opt-in.
CREATE TABLE sqlreg.h_parent (id bigint PRIMARY KEY);
INSERT INTO sqlreg.h_parent VALUES (1), (2);
CREATE TABLE sqlreg.h_child (id bigint PRIMARY KEY, pid bigint NOT NULL, v text);
INSERT INTO sqlreg.h_child SELECT g, 1, 'c' || g FROM generate_series(1, 30) g;
SELECT koldstore.manage_table(
  table_name => 'sqlreg.h_child'::regclass, storage => 'sqlreg_fs', hot_row_limit => 10,
  min_flush_rows => 1, max_rows_per_file => 10, migration_order_by => 'id', auto_flush => false
) IS NOT NULL AS child_managed;
SELECT sqlreg.flush_table('sqlreg.h_child'::regclass) IS NOT NULL AS child_flushed;
SELECT sqlreg.settle();
ALTER TABLE sqlreg.h_child ADD CONSTRAINT h_child_pid_fk FOREIGN KEY (pid) REFERENCES sqlreg.h_parent (id);
-- deleting the parent runs an RI scan of the child with FOR KEY SHARE, which cannot see cold rows
SELECT sqlreg.try($$DELETE FROM sqlreg.h_parent WHERE id = 1$$, true) AS delete_parent_with_cold_children;
-- remove it the way a replicated delete would (RI triggers off), leaving cold children dangling
BEGIN;
SET LOCAL session_replication_role = replica;
DELETE FROM sqlreg.h_parent WHERE id = 1;
COMMIT;
SELECT sqlreg.try($$INSERT INTO sqlreg.h_child VALUES (100, 1, 'new')$$, true) AS ordinary_insert_refused_by_fk;
SELECT koldstore.delete_row('sqlreg.h_child'::regclass, '{"id": 3}') ->> 'deleted' AS delete_row_dangling_child;
DELETE FROM sqlreg.h_child WHERE id IN (4, 5) RETURNING id;
SELECT sqlreg.try($$UPDATE sqlreg.h_child SET v = 'dangling' WHERE id = 6$$, true) AS update_dangling_child_fk_recheck;
SELECT sqlreg.settle();
SELECT sqlreg.val($$SELECT count(*) FROM sqlreg.h_child WHERE id IN (3, 4, 5)$$) AS deleted_children_remaining;
SELECT sqlreg.val($$SELECT v FROM sqlreg.h_child WHERE id = 6$$) AS child_6_unchanged;
-- unmanaging with the cold rows pulled back is hydration too: no FK failure, no trigger per row
CREATE TRIGGER h_child_trg AFTER INSERT ON sqlreg.h_child FOR EACH ROW EXECUTE FUNCTION sqlreg.h_trg();
TRUNCATE sqlreg.h_log;
SELECT koldstore.unmanage_table('sqlreg.h_child'::regclass, true) IS NOT NULL AS child_unmanaged;
SELECT count(*) AS child_rows_after_unmanage FROM sqlreg.h_child;
SELECT count(*) AS insert_triggers_fired_by_unmanage FROM sqlreg.h_log;

-- unmanage_table(..., drop_cold => true): once rehydrate has pulled every row back into the heap,
-- the cold Parquet copy is redundant and can be deleted from storage; drop_cold without rehydrate
-- would destroy the only copy of rows never brought back, so that combination is refused.
CREATE TABLE sqlreg.h_drop (id bigint PRIMARY KEY, val text);
INSERT INTO sqlreg.h_drop SELECT g, 'v' || g FROM generate_series(1, 20) g;
SELECT koldstore.manage_table(
  table_name => 'sqlreg.h_drop'::regclass, storage => 'sqlreg_fs', hot_row_limit => 10,
  min_flush_rows => 1, max_rows_per_file => 10, migration_order_by => 'id', auto_flush => false
) IS NOT NULL AS drop_managed;
SELECT sqlreg.flush_table('sqlreg.h_drop'::regclass) IS NOT NULL AS drop_flushed;
SELECT sqlreg.settle();
SELECT sqlreg.try($$SELECT koldstore.unmanage_table('sqlreg.h_drop'::regclass, false, true)$$, true) AS drop_cold_without_rehydrate_refused;
SELECT koldstore.unmanage_table('sqlreg.h_drop'::regclass, true, true) IS NOT NULL AS drop_cold_unmanaged;
SELECT count(*) AS drop_rows_after_unmanage FROM sqlreg.h_drop;

-- A statement that fails after its mirror fence must not lose an earlier committed delete: the
-- fence's applied progress is never recorded or acknowledged, so the rolled-back work is
-- decoded again instead of being skipped by an advanced slot.
CREATE TABLE sqlreg.h_ab (id bigint PRIMARY KEY, v text);
INSERT INTO sqlreg.h_ab SELECT g, 'r' || g FROM generate_series(1, 6) g;
SELECT koldstore.manage_table(
  table_name => 'sqlreg.h_ab'::regclass, storage => 'sqlreg_fs', hot_row_limit => 10,
  min_flush_rows => 1, max_rows_per_file => 10, migration_order_by => 'id', auto_flush => false
) IS NOT NULL AS ab_managed;
SELECT sqlreg.flush_table('sqlreg.h_ab'::regclass) IS NOT NULL AS ab_flushed;
SELECT sqlreg.settle();
SET koldstore.hydrate_on_write = on;
DELETE FROM sqlreg.h_ab WHERE id = 1;
BEGIN;
SAVEPOINT s;
SET LOCAL koldstore.max_hydrate_rows = 1;
DELETE FROM sqlreg.h_ab WHERE id BETWEEN 2 AND 5;
ROLLBACK TO s;
DELETE FROM sqlreg.h_ab WHERE id = 6;
COMMIT;
RESET koldstore.hydrate_on_write;
SELECT sqlreg.settle();
SELECT sqlreg.settle();
SELECT id FROM sqlreg.h_ab ORDER BY id;

-- MERGE is hydrated too (single-table target only, via the planner hook's MERGE-specific probe
-- -- MERGE is inherently a join of target and source, so there is no single-table shape for it
-- to fall back to the way a plain UPDATE/DELETE's own WHERE clause can)
CREATE TABLE sqlreg.h_merge (id bigint PRIMARY KEY, v text);
INSERT INTO sqlreg.h_merge SELECT g, 'm' || g FROM generate_series(1, 6) g;
SELECT koldstore.manage_table(
  table_name => 'sqlreg.h_merge'::regclass, storage => 'sqlreg_fs', hot_row_limit => 6,
  min_flush_rows => 1, max_rows_per_file => 6, migration_order_by => 'id', auto_flush => false
) IS NOT NULL AS merge_managed;
SELECT sqlreg.flush_table('sqlreg.h_merge'::regclass) IS NOT NULL AS merge_flushed;
SELECT sqlreg.settle();
SET koldstore.hydrate_on_write = on;

-- a row-changing MERGE (WHEN MATCHED UPDATE) against a cold-only row is hydrated first
SELECT sqlreg.try($$MERGE INTO sqlreg.h_merge t USING (VALUES (1, 'merged')) AS s(id, v) ON t.id = s.id
                    WHEN MATCHED THEN UPDATE SET v = s.v$$) AS merge_update_cold;
SELECT sqlreg.settle();
SELECT sqlreg.val($$SELECT v FROM sqlreg.h_merge WHERE id = 1$$) AS row_1_after_merge_update;

-- WHEN MATCHED DELETE with a genuine multi-row source (not collapsible to a single parameterized
-- scan) is hydrated the same way
SELECT sqlreg.try($$MERGE INTO sqlreg.h_merge t USING (VALUES (2, 'x'), (3, 'x')) AS s(id, v) ON t.id = s.id
                    WHEN MATCHED THEN DELETE$$) AS merge_delete_multirow_cold;
SELECT sqlreg.settle();
SELECT sqlreg.val($$SELECT count(*) FROM sqlreg.h_merge WHERE id IN (2, 3)$$) AS rows_2_3_after_merge_delete;

-- an insert-only MERGE never touches an existing row, so it needs no hydration at all; id=100
-- doesn't exist, hot or cold, so WHEN NOT MATCHED fires and the INSERT just runs natively
SELECT sqlreg.try($$MERGE INTO sqlreg.h_merge t USING (VALUES (100, 'new')) AS s(id, v) ON t.id = s.id
                    WHEN NOT MATCHED THEN INSERT VALUES (s.id, s.v)$$) AS merge_insert_only;
SELECT sqlreg.settle();
SELECT sqlreg.val($$SELECT v FROM sqlreg.h_merge WHERE id = 100$$) AS row_100_after_merge_insert;
RESET koldstore.hydrate_on_write;

-- the job lock is released after the statements: a flush still runs
SELECT sqlreg.flush_table('sqlreg.h1'::regclass) IS NOT NULL AS flush_after_hydration;

-- A range DELETE over rows an earlier hydrate-on-write UPDATE left hot (their superseded cold copy
-- is still in the segment): the statement's own delete must not make the post-statement recount
-- mistake that stale copy for an unhydrated cold-only match.
CREATE TABLE sqlreg.h_stale (id bigint PRIMARY KEY, v text);
CREATE TABLE sqlreg.h_stale_ctl (id bigint PRIMARY KEY, v text);
INSERT INTO sqlreg.h_stale SELECT g, 'r' || g FROM generate_series(1, 30) g;
INSERT INTO sqlreg.h_stale_ctl SELECT g, 'r' || g FROM generate_series(1, 30) g;
SELECT koldstore.manage_table(
  table_name => 'sqlreg.h_stale'::regclass, storage => 'sqlreg_fs', hot_row_limit => 5,
  min_flush_rows => 1, max_rows_per_file => 40, migration_order_by => 'id', auto_flush => false
) IS NOT NULL AS stale_managed;
SELECT sqlreg.flush_table('sqlreg.h_stale'::regclass) IS NOT NULL AS stale_flushed;
SELECT sqlreg.settle();
SET koldstore.hydrate_on_write = on;
UPDATE sqlreg.h_stale SET v = 'upd' WHERE id BETWEEN 2 AND 4;
UPDATE sqlreg.h_stale_ctl SET v = 'upd' WHERE id BETWEEN 2 AND 4;
DELETE FROM sqlreg.h_stale WHERE id BETWEEN 2 AND 4;
DELETE FROM sqlreg.h_stale_ctl WHERE id BETWEEN 2 AND 4;
DELETE FROM sqlreg.h_stale WHERE id BETWEEN 10 AND 12;
DELETE FROM sqlreg.h_stale_ctl WHERE id BETWEEN 10 AND 12;
RESET koldstore.hydrate_on_write;
SELECT sqlreg.settle();
SELECT (SELECT md5(string_agg(t::text, '|' ORDER BY id)) FROM sqlreg.h_stale t)
     = (SELECT md5(string_agg(t::text, '|' ORDER BY id)) FROM sqlreg.h_stale_ctl t) AS stale_matches_control;
SELECT koldstore.unmanage_table('sqlreg.h_stale'::regclass, true, true) IS NOT NULL AS stale_unmanaged;
