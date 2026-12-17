-- Partial and expression unique indexes, and unique indexes with INCLUDE columns, are enforced
-- across hot and cold rows. Before 2026-12-17 the first two were hot-only (a warning at attach
-- time), and an INCLUDE column was wrongly treated as part of the key, so a duplicate whose
-- included value differed was accepted without any warning.

\set ON_ERROR_STOP off
\set VERBOSITY terse
CREATE TABLE sqlreg.u (id bigint PRIMARY KEY, email text, status text, tenant int, note text, misc int);
CREATE UNIQUE INDEX u_lower ON sqlreg.u (lower(email));
CREATE UNIQUE INDEX u_active ON sqlreg.u (tenant) WHERE status = 'active';
CREATE UNIQUE INDEX u_inc ON sqlreg.u (note) INCLUDE (status);
INSERT INTO sqlreg.u SELECT g, 'User' || g || '@x', CASE WHEN g % 2 = 0 THEN 'active' ELSE 'closed' END, g, 'n' || g, 0
FROM generate_series(1, 40) g;
SELECT koldstore.manage_table(table_name => 'sqlreg.u'::regclass, storage => 'sqlreg_fs', hot_row_limit => 2,
  min_flush_rows => 1, max_rows_per_file => 10, migration_order_by => 'id', auto_flush => false) IS NOT NULL AS managed;
SELECT koldstore.wait_for_async_mirror() IS NOT NULL AS caught_up;
SELECT sqlreg.flush_table('sqlreg.u'::regclass) IS NOT NULL AS flushed;
SELECT koldstore.wait_for_async_mirror() IS NOT NULL AS fenced;
SELECT (s->>'hot_rows')::int AS hot, (s->>'cold_row_count')::int AS cold FROM koldstore.table_status('sqlreg.u') s;
-- 1. expression dup of cold row 5 (refuse)
INSERT INTO sqlreg.u VALUES (100, 'USER5@X', 'closed', 100, 'n100', 0);
-- 2. new expression value (ok)
INSERT INTO sqlreg.u VALUES (101, 'user500@x', 'closed', 101, 'n101', 0);
-- 3. partial dup: active tenant 4 (refuse)
INSERT INTO sqlreg.u VALUES (102, 'a102', 'active', 4, 'n102', 0);
-- 4. partial: tenant 3 is closed cold, new active (ok)
INSERT INTO sqlreg.u VALUES (103, 'a103', 'active', 3, 'n103', 0);
-- 5. partial: new row outside predicate, tenant 6 (ok)
INSERT INTO sqlreg.u VALUES (104, 'a104', 'closed', 6, 'n104', 0);
-- 6. INCLUDE: note n7 with different status (refuse)
INSERT INTO sqlreg.u VALUES (105, 'a105', 'zzz', 105, 'n7', 0);
-- 7. NULL email twice (ok)
INSERT INTO sqlreg.u VALUES (106, NULL, 'closed', 106, 'n106', 0), (107, NULL, 'closed', 107, 'n107', 0);
-- 8. update hot row to a cold expression value (refuse)
UPDATE sqlreg.u SET email = 'USER9@X' WHERE id = 101;
-- 9. update unrelated column of hot row (ok)
UPDATE sqlreg.u SET misc = 1 WHERE id = 101;
-- 10. update predicate column into conflict: tenant 8 is active cold (refuse)
INSERT INTO sqlreg.u VALUES (108, 'a108', 'closed', 8, 'n108', 0);
UPDATE sqlreg.u SET status = 'active' WHERE id = 108;
-- 11. hot vs hot still native
INSERT INTO sqlreg.u VALUES (109, 'USER500@X', 'closed', 109, 'n109', 0);
SELECT id, email, status, tenant, note FROM sqlreg.u WHERE id >= 100 ORDER BY id;
