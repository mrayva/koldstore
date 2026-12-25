-- koldstore.user_id is a filter, not a security boundary. A user-scoped table gets a generated
-- permissive policy comparing the scope column with koldstore.user_id, which any role may set: a
-- role that can read the table sees another scope's rows, cold ones included, just by setting it.
-- (The policy is enabled, not forced, so the table owner and superusers are not filtered at all.)
-- Real isolation needs a policy on something the session cannot choose, such as the login role; a
-- RESTRICTIVE one is ANDed with the generated policy and holds for cold rows as well as hot ones,
-- for reads and writes.

\set VERBOSITY terse
\set ON_ERROR_STOP off

CREATE ROLE sqlreg_scope_alice NOLOGIN;
CREATE ROLE sqlreg_scope_bob NOLOGIN;
CREATE TABLE sqlreg.usi (id bigint PRIMARY KEY, owner_role text NOT NULL, body text);
INSERT INTO sqlreg.usi SELECT g, CASE WHEN g % 2 = 0 THEN 'sqlreg_scope_alice' ELSE 'sqlreg_scope_bob' END, 'cold ' || g
FROM generate_series(1, 20) g;
SELECT koldstore.manage_table(
  table_name => 'sqlreg.usi'::regclass, storage => 'sqlreg_fs', hot_row_limit => 5, min_flush_rows => 1,
  max_rows_per_file => 1000, table_type => 'user', scope_column => 'owner_role', migration_order_by => 'id',
  auto_flush => false
) IS NOT NULL AS usi_managed;
SELECT koldstore.wait_for_async_mirror() IS NOT NULL AS usi_caught_up;
SELECT sqlreg.flush_table('sqlreg.usi'::regclass) IS NOT NULL AS usi_flushed;
SELECT (koldstore.table_status('sqlreg.usi'::regclass) ->> 'cold_row_count')::int AS usi_cold_rows;
SET koldstore.user_id = 'sqlreg_scope_alice';
INSERT INTO sqlreg.usi VALUES (101, 'sqlreg_scope_alice', 'hot a');
SET koldstore.user_id = 'sqlreg_scope_bob';
INSERT INTO sqlreg.usi VALUES (102, 'sqlreg_scope_bob', 'hot b');
RESET koldstore.user_id;
SELECT koldstore.wait_for_async_mirror() IS NOT NULL AS usi_caught_up_2;
GRANT USAGE ON SCHEMA sqlreg TO sqlreg_scope_alice, sqlreg_scope_bob;
GRANT SELECT, INSERT ON sqlreg.usi TO sqlreg_scope_alice, sqlreg_scope_bob;

-- The owner (here a superuser) is not filtered.
SELECT count(*) AS owner_sees FROM sqlreg.usi;

-- Generated policy only: no scope, no rows; any scope the session names, that scope's rows.
SET ROLE sqlreg_scope_alice;
SELECT count(*) AS alice_without_scope FROM sqlreg.usi;
SET koldstore.user_id = 'sqlreg_scope_alice';
SELECT count(*) AS alice_own, count(*) FILTER (WHERE body LIKE 'cold%') AS alice_own_cold FROM sqlreg.usi;
SET koldstore.user_id = 'sqlreg_scope_bob';
SELECT count(*) AS alice_claiming_bob, count(*) FILTER (WHERE body LIKE 'cold%') AS alice_claiming_bob_cold FROM sqlreg.usi;
SELECT body AS alice_claiming_bob_cold_row FROM sqlreg.usi WHERE id = 3;
RESET koldstore.user_id;
RESET ROLE;

-- A restrictive policy on the login role closes it, for cold rows too.
CREATE POLICY usi_login_role ON sqlreg.usi AS RESTRICTIVE FOR ALL TO PUBLIC
  USING (owner_role = current_user) WITH CHECK (owner_role = current_user);
SET ROLE sqlreg_scope_alice;
SET koldstore.user_id = 'sqlreg_scope_bob';
SELECT count(*) AS restricted_alice_claiming_bob FROM sqlreg.usi;
SELECT count(*) AS restricted_bob_cold_row FROM sqlreg.usi WHERE id = 3;
INSERT INTO sqlreg.usi VALUES (103, 'sqlreg_scope_bob', 'forged');
SET koldstore.user_id = 'sqlreg_scope_alice';
SELECT count(*) AS restricted_alice_own, count(*) FILTER (WHERE body LIKE 'cold%') AS restricted_alice_own_cold FROM sqlreg.usi;
RESET koldstore.user_id;
RESET ROLE;
SELECT count(*) AS forged_rows FROM sqlreg.usi WHERE id = 103;

-- The merge scan reads hot rows as the session's role: a WHERE clause (or policy) sees the caller as
-- current_user, and runs with the caller's privileges, never the table owner's (before 2026-12-24 the
-- hot read ran as the owner, so a policy on current_user hid the caller's own hot rows, and a function
-- in the WHERE clause could read whatever the owner could).
-- (The function records each role it ran as in a session setting; the restrictive policy is dropped
-- first, so the function also runs on the hot rows.)
DROP POLICY usi_login_role ON sqlreg.usi;
CREATE FUNCTION sqlreg.usi_whoami(bigint) RETURNS boolean LANGUAGE plpgsql AS $$
BEGIN
  PERFORM set_config('sqlreg.usi_seen', coalesce(current_setting('sqlreg.usi_seen', true), '') || current_user || ' ', false);
  RETURN true;
END $$;
SET ROLE sqlreg_scope_alice;
SET koldstore.user_id = 'sqlreg_scope_alice';
SELECT id FROM sqlreg.usi WHERE sqlreg.usi_whoami(id) AND (id > 100 OR id < 3) ORDER BY id;
SELECT string_agg(DISTINCT role, ',') AS where_clause_ran_as
FROM regexp_split_to_table(trim(current_setting('sqlreg.usi_seen')), ' ') AS role;
RESET koldstore.user_id;
RESET ROLE;

-- A hot row the query's conditions hide still masks its older cold version.
SET koldstore.hydrate_on_write = on;
SET koldstore.user_id = 'sqlreg_scope_alice';
UPDATE sqlreg.usi SET body = 'edited 2' WHERE id = 2;
RESET koldstore.hydrate_on_write;
SELECT koldstore.wait_for_async_mirror() IS NOT NULL AS usi_caught_up_3;
SET ROLE sqlreg_scope_alice;
SELECT count(*) AS old_version_of_edited_row FROM sqlreg.usi WHERE body = 'cold 2' AND (id > 100 OR id < 3);
SELECT body AS edited_row FROM sqlreg.usi WHERE id = 2;
RESET koldstore.user_id;
RESET ROLE;
DROP FUNCTION sqlreg.usi_whoami(bigint);

SELECT koldstore.unmanage_table('sqlreg.usi'::regclass) IS NOT NULL AS usi_unmanaged;
DROP TABLE sqlreg.usi;
REVOKE USAGE ON SCHEMA sqlreg FROM sqlreg_scope_alice, sqlreg_scope_bob;
DROP ROLE sqlreg_scope_alice;
DROP ROLE sqlreg_scope_bob;
