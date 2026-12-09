-- An ordinary role (no superuser, no koldstore privileges) can create and alter its own tables,
-- including managed ones with cold rows, and purge them; it sees only its own jobs and metrics.
\set VERBOSITY terse
\set ON_ERROR_STOP off
SET client_min_messages = warning;
DROP ROLE IF EXISTS sqlreg_owner;
DROP ROLE IF EXISTS sqlreg_other;
CREATE ROLE sqlreg_owner;
CREATE ROLE sqlreg_other;
GRANT USAGE, CREATE ON SCHEMA sqlreg TO sqlreg_owner;
GRANT USAGE ON SCHEMA sqlreg, koldstore TO sqlreg_other;
GRANT USAGE ON SCHEMA koldstore TO sqlreg_owner;

-- DDL by an ordinary role: the hook's catalog lookups must not need koldstore privileges.
SET ROLE sqlreg_owner;
CREATE TABLE sqlreg.or_parent (id int PRIMARY KEY);
CREATE TABLE sqlreg.or_t (id bigint PRIMARY KEY, v int, p int REFERENCES sqlreg.or_parent);
CREATE INDEX ON sqlreg.or_t (v);
ALTER TABLE sqlreg.or_t ADD COLUMN w int;
ALTER TABLE sqlreg.or_t RENAME COLUMN w TO w2;
INSERT INTO sqlreg.or_parent VALUES (1);
INSERT INTO sqlreg.or_t SELECT i, i, 1 FROM generate_series(1, 20) i;
RESET ROLE;

SELECT koldstore.manage_table(table_name => 'sqlreg.or_t'::regclass, storage => 'sqlreg_fs',
  hot_row_limit => 5, min_flush_rows => 1, migration_order_by => 'id', auto_flush => false) IS NOT NULL AS managed;
SELECT sqlreg.flush_table('sqlreg.or_t'::regclass) IS NOT NULL AS flushed;
SELECT count(*) > 0 AS cold_rows FROM koldstore.cold_segments WHERE table_oid = 'sqlreg.or_t'::regclass;
ALTER TABLE sqlreg.or_t OWNER TO sqlreg_owner;

-- ALTER on a managed table with cold rows, by its non-superuser owner.
SET ROLE sqlreg_owner;
ALTER TABLE sqlreg.or_t ADD COLUMN z int;
ALTER TABLE sqlreg.or_t ADD CONSTRAINT or_ok CHECK (v > 0);
ALTER TABLE sqlreg.or_t ADD CONSTRAINT or_bad CHECK (v > 5);
RESET ROLE;

-- purge_where by the owner reaches the cold rows.
SET ROLE sqlreg_owner;
SELECT koldstore.purge_where('sqlreg.or_t'::regclass, 't.id <= 8') ->> 'purged_cold' AS purged_cold;
RESET ROLE;

-- Jobs: visible to those who can read the table, and only the owner may cancel.
SELECT count(*) > 0 AS superuser_sees_jobs FROM jsonb_array_elements(koldstore.list_jobs()) j
 WHERE (j->>'table_oid')::oid = 'sqlreg.or_t'::regclass::oid;
SET ROLE sqlreg_other;
SELECT count(*) AS stranger_sees_jobs FROM jsonb_array_elements(koldstore.list_jobs()) j
 WHERE (j->>'table_oid')::oid = 'sqlreg.or_t'::regclass::oid;
RESET ROLE;
SELECT id AS jid FROM koldstore.jobs WHERE table_oid = 'sqlreg.or_t'::regclass LIMIT 1 \gset
SET ROLE sqlreg_other;
SELECT koldstore.cancel_job(:'jid');
SELECT koldstore.cancel_job('00000000-0000-0000-0000-000000000000') AS unknown_job;
RESET ROLE;

-- Metrics list a table only for roles that can read it.
SET ROLE sqlreg_other;
SELECT count(*) AS stranger_metric_lines FROM regexp_split_to_table(koldstore.metrics(), E'\n') l WHERE l LIKE '%or_t%';
RESET ROLE;
GRANT SELECT ON sqlreg.or_t TO sqlreg_other;
SET ROLE sqlreg_other;
SELECT count(*) > 0 AS reader_metric_lines FROM regexp_split_to_table(koldstore.metrics(), E'\n') l WHERE l LIKE '%or_t%';
RESET ROLE;
