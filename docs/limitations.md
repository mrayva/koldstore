# Limitations

pg-koldstore keeps PostgreSQL authoritative for hot rows and stores flushed rows
as Parquet plus manifest metadata. That boundary is important: cold row values
can be preserved in cold files, but PostgreSQL-owned indexes remain attached to
rows that still live inside PostgreSQL.

## Shared preload is mandatory

`shared_preload_libraries` must include `koldstore`. Planner hooks that inject
`KoldMergeScan` are registered only when the library loads at postmaster start.
Without preload, fresh sessions can silently run ordinary heap `Seq Scan` on
managed tables and return **hot-only** rows after flush.

- Install order: package files → set preload → **restart** → `CREATE EXTENSION`
- `session_preload_libraries` is not sufficient
- Removing preload after `manage_table` is **unsupported** (no extension code
  runs to intercept heap reads; restore preload and restart)

Check with `SELECT koldstore.preload_status();`.

## PostgreSQL semantic compatibility

The original relation remains a PostgreSQL heap, but a cold row returned from
Parquet is not a heap tuple. The preview therefore does not claim that every
PostgreSQL operation keeps its normal semantics across both tiers.

- Mirror capture is asynchronous and sees committed WAL only, so on its own it
  cannot provide read-your-own-uncommitted-writes for a key with an older cold
  version ([#121](https://github.com/kalamdb/koldstore/issues/121)). Since
  2026-12-18 a transaction that has written a managed table reads it exactly
  anyway: every hydration masks the key's cold copy in the hydrating transaction
  (`koldstore.pending_cold_masks`, below), a newly inserted key has no cold copy,
  and `purge_where` writes its delete markers into the mirror within the
  transaction. Reads after writes, and later `UPDATE`/`DELETE` statements that
  reach other cold rows, work as on a plain table, savepoints included. Until
  then such a read **failed** (`COMMIT` first); it still does in a database
  without that table, until `koldstore.sync_sql_objects(dry_run => false)`
  creates it. `koldstore.allow_same_txn_cold_reads` only matters there.
- A committed `DELETE` or `UPDATE` of a row that had already moved to cold storage is final for
  every reader from its `COMMIT` (since 2026-12-18). Until then, the deleted row could be returned
  for a few hundred milliseconds, until the async mirror applied its tombstone, and so could the old
  version of an updated row when a query filtered on the old value. Each hydration (hydrate-on-write,
  `update_row`, `delete_row`, `hydrate_pk`, foreign-key actions, upserts) now records the key in
  `koldstore.pending_cold_masks` in the same transaction; reads hide the cold copy while the row is
  there, including when the hot row is deleted in a later transaction, and a flush removes it once
  the key's newer state is in cold storage. A mask hides only cold versions that existed when the
  key was hydrated, so one left behind cannot hide a newer version.
  The same masks make a `DELETE` and re-`INSERT` of one cold key in a single transaction work. A
  database whose extension predates the table gets it from `koldstore.sync_sql_objects(dry_run =>
  false)`; without it, reads behave as before.
- `wait_for_async_mirror()` fences commits up to a captured WAL boundary. Call
  it before acquiring a fixed `REPEATABLE READ` or `SERIALIZABLE` snapshot; it
  cannot advance an existing snapshot or decode the caller's uncommitted work.
- A managed table a data-modifying statement only *reads* -- the source of
  `INSERT ... SELECT`, the `FROM` of an `UPDATE`, the `USING` of a `DELETE` or
  `MERGE`, an `IN (SELECT ...)` / `EXISTS` sub-select, a CTE inlined into the
  statement -- is read hot + cold. Until 2026-12-25 it was read hot-only, without an
  error: `INSERT INTO archive SELECT * FROM managed` copied no cold rows, and an
  `UPDATE ... FROM managed` skipped the rows whose match was cold
  (`tests/sql/write_statement_sources.sql`). Such a source is planned as a sub-query
  of its own: conditions on it still prune cold segments when they are leakproof
  (comparisons of integers, text, dates and the like), but it cannot be the inner
  side of a parameterized nested loop, so a large source joined on a few keys is read
  in full (or as far as its own conditions prune it) and hashed. A re-check after a
  concurrent update of the target row (`READ COMMITTED`) uses the source row the
  statement read, as PostgreSQL does for a sub-query. A whole-row reference to such a
  source (`RETURNING src`, `row_to_json(src)`) is the table's row (before 2026-12-27 one in
  the `RETURNING` of an `UPDATE`, `DELETE` or `MERGE` failed with `attribute N of type record
  has wrong type`). `FOR UPDATE` / `FOR SHARE` of such a source, and of a `SYSTEM_ROWS`
  sample, is refused like any row lock of cold data (before 2026-12-27 no lock was taken,
  without an error).
- A plain `UPDATE`, `DELETE` or `MERGE` only sees the hot heap, so it can never
  change a row that exists only in cold storage
  ([#122](https://github.com/kalamdb/koldstore/issues/122)). Instead of silently
  skipping such rows, KoldStore rejects the statement:
  - `INSERT` (including `INSERT ... SELECT`, `COPY` and the insert branch of a
    `MERGE`) of a primary key that already exists hot or cold is rejected by a
    per-table `BEFORE INSERT` trigger, with SQLSTATE `23505` (`unique_violation`), the
    code PostgreSQL uses for a duplicate hot key (it was `XX000` until 2026-12-17). Native `ON CONFLICT` inspects only the hot
    index, so hydrate the key first with `koldstore.hydrate_pk()`. With the
    experimental `koldstore.hydrate_on_write = on`, an
    `INSERT ... ON CONFLICT ... DO NOTHING / DO UPDATE` onto a managed table
    hydrates every cold row holding a conflicting primary key or unique value
    and then lets native conflict handling run, so the outcome is PostgreSQL's
    own: the arbiter's action, or a unique violation for a conflict on another
    key. Since 2026-12-18 this covers data-modifying CTEs, partitioned parents
    with managed partitions, and any arbiter (a unique constraint or index,
    partial or expression, or none); before, only a top-level statement with
    the primary key as arbiter.
  - `UPDATE`/`DELETE`/`MERGE` on a primary key (equality, `IN`, an `OR` chain on
    one column, combined with further conditions) that exists but was not reached
    is rejected, naming the key.
  - For every other `WHERE` shape (`id > 5`, `NOT IN`, `OR` across columns, a
    non-key column, a function, no `WHERE` at all) the statement is rejected if
    the clause also matches any cold-only row; the check counts cold matches
    with a second read of cold storage, so it costs a cold scan for such
    statements on a table that has cold data (`koldstore.guard_scan_writes`,
    default on, turns it off). That read skips the segments the clause rules
    out: by primary key, the segment order column, and -- while the active
    segments hold disjoint key ranges, as after a key-ordered flush or a
    compaction -- any column with segment statistics (a regular index or
    `pruning_columns`). Since 2026-12-24 such a non-key column also gets a value
    summary per segment (the hashes of its distinct values, for the integer,
    uuid, date, timestamp, `money` and equality-only text types), so an equality
    or `IN` drops segments that cannot hold the value even when it lies inside
    their min/max range (`category = 'hot'` with every segment spanning
    `'even'`..`'odd'`); segments written before then (flush or compaction)
    carry none until `koldstore.rebuild_segment_summaries()` gives them one, and a
    segment with more than 32768 distinct values in the column gets none. Since
    2026-12-26 these columns also prune when there is a single active segment, and
    when keys overlap (a cold row updated and flushed again): a segment is then
    skipped unless a segment that is read may hold an older version of one of its
    keys, so usually only the small segments of re-flushed keys are read whole.
    Within a segment, the catalog's per-row-group min/max skips row groups for a
    range inside the segment's min/max. A column without segment statistics skips
    row groups by the Parquet footer's per-row-group min/max (integer, date,
    timestamp, boolean, uuid and `numeric` columns, `text`/`varchar` equality, and
    `text`/`varchar` ranges whose collation orders bytes: `C`, `POSIX`, `ucs_basic`,
    `pg_c_utf8`; segments written since 2026-12-26), but only while each key has one
    cold version. `numeric` is stored as text, so flush writes its row groups'
    numeric-order bounds into the footer itself (only segments flushed by a build
    with this change carry them; `koldstore.rewrite_cold_segments` rewrites older ones); under a linguistic collation a text
    range still reads every row group. A
    clause none of these narrows still reads every segment it cannot rule out.
    Since 2026-12-23
    the read also loads the change-log mirror's keys once (up to 100000)
    instead of probing it per cold batch. The check also runs when the transaction
    already wrote the table. Uncommitted work is invisible to the async mirror,
    so it can then over-count -- a key deleted earlier in the transaction may
    still look live in cold storage -- and refuse a statement that would not
    have reached a cold row; it can never miss one. (Until 2026-12-17 the check
    was skipped in that case, so such a statement committed while silently
    changing none of the cold rows it matched.)
    `koldstore.allow_same_txn_cold_reads = on` restores the skip.
    Joins, `USING` and sub-queries are handled too: the statement is turned into
    an equivalent `SELECT <primary key>` at plan time and counted the
    same way, with the target table read hot-only and every other managed table
    read hot + cold. A plain (non-recursive, non-data-modifying) CTE used as the
    row source is reproduced too, and so is a clause the planner proved false
    (`WHERE false`) or split into a one-time filter (`now() > ...`). An `AND`ed
    condition calling a volatile function (`random()`, `clock_timestamp()`,
    `txid_current()`) is left out of the count, which then covers a superset of
    the rows, so such a statement is refused only if the rest of its clause
    matches a cold row (2026-12-18). A clause that cannot be reproduced at all --
    one made only of volatile conditions, `WHERE CURRENT OF`, a volatile function
    inside a sub-query or join condition, a data-modifying CTE used as the source,
    or any other shape the plan-time probe declines -- fails closed instead of
    silently skipping: rejected whenever the table has cold data at all,
    regardless of whether the statement would actually have matched a cold row.
  - A `MERGE` that updates or deletes target rows through a multi-row join is
    rejected when the table has cold data, because the join only matches hot
    rows and the source keys are gone once it ends. `INSERT`-only and
    `DO NOTHING` merges, and single-row merges by primary key, are unaffected.

  Change a cold row with `koldstore.update_row()` / `delete_row()`, which act on
  one primary key at a time, or `koldstore.purge_where()` to delete many rows (hot and cold)
  matching a predicate.
- Cold rows have no heap `ctid`, `xmin`, tuple lock, or SSI predicate lock.
  When cold data can contribute, system-column projections (`ctid`, `xmin`, ...) are
  refused with an error naming the table and the construct, and so is
  `SELECT ... FOR UPDATE/NO KEY UPDATE/SHARE/KEY SHARE` unless
  `koldstore.hydrate_on_write` is on, which hydrates the selected cold rows and
  then locks them (described below); a managed table with no cold data keeps the
  ordinary PostgreSQL behavior.
- `TABLESAMPLE BERNOULLI` and `SYSTEM` sample hot and cold rows alike (since 2026-12-27;
  refused before when cold data could contribute, and read only the hot rows of a sampled
  source of `INSERT ... SELECT`, `UPDATE ... FROM` and the like). The merge scan keeps each
  row with probability `percent / 100`, decided by a hash of its primary key and the seed,
  after hot rows have hidden their older cold versions. So a sample holds current rows only,
  and `REPEATABLE (seed)` returns the same rows on every run, also after rows move from the
  heap to cold storage; without it each execution samples anew. Two differences from a plain
  table: `SYSTEM` samples cold data by Parquet row group rather than by heap page, and the
  same `REPEATABLE` seed selects different rows than on a plain table. Since 2026-12-27
  `SYSTEM` reads only `percent` per cent of each cold segment's row groups, and returns every
  current row in them, when the percentage and seed are constants. When a key may have two cold
  versions (segments whose key ranges overlap), it also reads the newer row groups that may hold
  a newer version of a key in a sampled row group, but only to hide the older version: a key is
  in the sample when the row group with its newest version is (since 2026-12-27; before, such a
  table was sampled row by row). Hot rows, user-scoped tables and a percentage or seed known
  only at run time are sampled row by row like `BERNOULLI` (the same expected size, but every
  row is read). Which row groups a seed picks depends on the segment files, so a `REPEATABLE`
  `SYSTEM` sample changes when a flush or compaction rewrites them (a plain table's changes
  when its pages do). `EXPLAIN ANALYZE` shows the row groups read and skipped.
  `tsm_system_rows`' `SYSTEM_ROWS (n)` (since 2026-12-27; refused before) returns n rows taken
  at random from the current hot and cold rows (all of them when there are fewer): the table is
  read through a sub-query ordered by `random()` with `LIMIT n` (for a partitioned or
  inheritance parent, n rows from each table, as PostgreSQL samples them, with
  `row_number() OVER (PARTITION BY tableoid ...)`). The scan of each table first reads a
  `SYSTEM` sample sized for about 2n rows of the estimated hot and cold row count, and at least
  m + 3 sqrt(m) + 2 cold row groups where m row groups hold n rows on average (since 2026-12-27;
  before, about 2n + 1000 rows, one row group of the default 1024 rows for a small n, which a
  first pass missed about one time in three), and the n
  rows are taken from it (since 2026-12-27; before, every row was read); only when that sample
  returns fewer than n rows does the scan read every row again, leaving out those it returned
  already. A constant n sizes the sample when the query is planned, any other n (a parameter of
  a prepared statement, a stable function; parents too since 2026-12-27) when the scan starts.
  An n taken from an outer query row or a sub-select is not known then, and every row is read
  (before 2026-12-27 an outer row's n failed with `plan should not reference subplan's
  variable`). A table of a parent without cold data, or not managed, is sampled by
  PostgreSQL's `SYSTEM_ROWS` itself. `tsm_system_time` and a primary key type without a hash function are refused
  while cold data can contribute. `tableoid` of a table read through such a sub-query (also the
  source of an `INSERT ... SELECT`, `UPDATE ... FROM` and the like) is the table's OID, or each
  row's partition for a parent (before 2026-12-27 it read 0 in a `SYSTEM_ROWS` sample and
  failed in the `WHERE` clause of an `INSERT ... SELECT`), also together with a whole-row
  reference of a parent (refused before 2026-12-27). `EXPLAIN` shows the sample as a
  `koldstore.tablesample_keep(...)` filter (`koldstore.tablesample_keep_system(...)` for
  `SYSTEM`, `koldstore.tablesample_keep_rows(...)` for `SYSTEM_ROWS`, with a NULL percentage
  when n is not a constant). `TRUNCATE` works (since
  2026-12-17; refused before), including several tables at once, `RESTART IDENTITY`,
  a partitioned parent and `CASCADE`: in the same transaction the mirror is emptied
  and every cold segment is retired like a compacted one (the reaper deletes the
  objects after the retention period and follower acks), so a rollback keeps
  everything. It waits up to 10 s for a running flush or compaction of the table,
  and is refused on a follower. `koldstore.changes_since` reports no delete events for the removed rows; instead
  (since 2026-12-19) it refuses every cursor from before the `TRUNCATE` with the "predates compaction or
  TRUNCATE" error, so a consumer resyncs with `since_seq => 0` rather than keep rows that are gone. `SERIALIZABLE` reading cold
  data is not a PostgreSQL-equivalent guarantee (no predicate locks on cold
  rows), so it is refused by default (2026-09-27, matching #121's
  same-transaction guard); `koldstore.reject_serializable_cold_reads = off`
  accepts the weaker guarantee instead.
  With the experimental `koldstore.hydrate_on_write = on`, a top-level
  `SELECT ... FOR UPDATE/NO KEY UPDATE/SHARE/KEY SHARE` hydrates the cold rows it selects first and
  then takes the native tuple locks: any single-table `WHERE` (primary key or not), and joins /
  sub-queries (the statement's own FROM/WHERE is re-run to find the locked table's cold rows). A
  `LIMIT` / `OFFSET` bounds the hydration: only the rows through the end of the window (`LIMIT + OFFSET`
  of the statement's own ordering) are copied into the heap; under `NOWAIT` / `SKIP LOCKED` every
  matching cold row is hydrated instead, since a skipped row shifts the window. A partitioned or inherited parent works too: each managed leaf
  hydrates the rows its own scan filter selects (pruned leaves are skipped); a join/sub-query across
  partitions whose filter cannot be reproduced per leaf errors. A lock inside a CTE body or sub-select, and a locking statement that joins a (non-recursive,
  non-data-modifying) CTE, are hydrated the same way; a join *inside* a CTE body that locks, or a correlated
  sub-select lock, errors. Not covered: recursive / data-modifying CTEs, set operations, and a
  `WHERE` with volatile functions or `CURRENT OF` (these error). Needs READ COMMITTED or REPEATABLE READ (or
  `reject_serializable_cold_reads = off`); otherwise, and when this transaction already wrote the
  table, it errors rather than skipping the cold row. A second session locking a key the first is
  still hydrating gets a retry error. A prepared plan made while the GUC was on keeps its hot-only
  shape if the GUC is later turned off.
- Foreign keys that reference a managed table with cold data: deleting or re-keying a
  parent row is refused (the referential-integrity scan of the child needs row locks,
  which cold rows do not support, #125), so parent rows cannot be removed while such a
  child has cold rows. Foreign keys are enforced on hot rows only. (Superseded for FKs from
  unmanaged tables onto the primary key: see "Inbound foreign keys".)
- **Partitioned tables.** `manage_table(partitioned_parent, ...)` manages every
  current leaf partition with the given options and records them as a
  *template* (`koldstore.partition_templates`); a partition created
  (`CREATE TABLE ... PARTITION OF`) or attached (`ATTACH PARTITION`) later --
  at any depth of sub-partitioning -- is managed with the same options in the
  same transaction, and a failure to manage it fails that DDL
  (`koldstore.set_partition_auto_manage(parent, false)` pauses this). On the
  parent, `unmanage_table`, `flush_table`, `enqueue_flush_job`,
  `set_table_auto_flush` and `table_status` fan out to the managed leaves
  (`table_status` adds roll-up totals and a per-partition breakdown), and
  `DROP TABLE parent` cleans up every managed leaf it drops. Foreign-table
  partitions are skipped with a notice. The parent itself never gets a catalog
  row -- it has no storage of its own to flush or scan -- and detaching a leaf
  leaves it managed on its own. An inheritance *parent* still cannot be managed
  ([#125](https://github.com/kalamdb/koldstore/issues/125),
  [ADR-008](decisions/008-partitioned-inherited-table-support.md)). A
  partition or inheritance **child/leaf** may also be managed on its own, exactly
  like a plain table, and `ATTACH PARTITION`/`INHERIT`/`DETACH PARTITION` work
  normally in either direction as long as the relation taking the *parent*
  role is not itself managed. A plain `SELECT` through the parent sees a
  managed leaf's hot and cold data correctly (PostgreSQL's own
  `Append`/`MergeAppend` construction calls the same per-relation scan hook
  used for a standalone managed table) and a plain `INSERT` through the
  parent routes to the leaf's hot heap exactly as it would for an unmanaged
  partition -- both verified live. **`UPDATE`/`DELETE` through the
  parent get the same precise cold-match check as a plain table, per managed
  leaf.** PostgreSQL gives `ModifyTable` a single child plan -- an `Append` of
  one filtered scan per leaf -- so the guard recovers each managed leaf's own
  filter from its scan; a leaf the plan never scans (plan-time pruning) cannot
  be touched and is skipped. A statement whose predicate reaches cold rows is
  refused with the usual "matches N cold row(s)" message, and one that only
  touches hot rows, or only an unmanaged sibling leaf, runs normally.
  **`MERGE`, and an `UPDATE`/`DELETE` that joins across partitions or uses a
  sub-query, get the same precision** through the planner hook's probe, built
  against the parent: for each managed leaf the guard counts the cold-only rows
  the probe matches (read once through the merged view and once hot-only), so a
  `MERGE` that only matches hot rows, or only inserts new keys, is not held up
  by the leaf's unrelated cold data, and one that reaches a cold row is refused
  with the usual "matches N cold row(s)" message. Only a shape with no probe
  either (a volatile function) is refused whenever the managed leaf has cold
  data *anywhere*. With `koldstore.hydrate_on_write` on, all of these hydrate
  the cold rows they match in each managed leaf before running, exactly as on
  a plain table (one statement can hydrate several managed leaves, and a
  `MERGE` can update, delete and insert across them). A partition-key-changing
  `UPDATE` is not a gap: a partitioned table's primary key must include the
  partition key, so moving a row across leaves is a primary-key update, which
  koldstore refuses on a managed table in any case. `manage_table` still
  refuses foreign, temporary and unlogged tables, views, materialized views and
  sequences as before.
- Schema, table and column names may be any valid PostgreSQL identifier:
  mixed case, reserved words, spaces, embedded quotes and dots, slashes,
  non-ASCII letters, a leading digit, and leading or trailing blanks. Names are
  taken exactly (never trimmed or case-folded) and always double-quoted in
  generated SQL. Helper objects derive plain ASCII names from the source name
  (a hash keeps two different names apart), and schema and table names are
  percent-encoded in object-store prefixes, so a name like `../x` cannot leave
  its own prefix. Names that were plain ASCII keep exactly the names and paths
  they had before. PostgreSQL's own 63-byte identifier limit still applies.
  Eight column names are reserved: `seq`, `op`, `deleted`, `schema_version` and
  `_seq`, `_op`, `_deleted`, `_schema_version`. Every cold file carries koldstore's own
  per-row fields under these names (and the change-log mirror keeps `seq` and `op` beside
  the key), so `manage_table` refuses a table with such a column, and an `ALTER TABLE`
  that adds or renames a column to one on a managed table is rolled back. Names match
  exactly, so `"Seq"` or `"OP"` are fine. Before 2026-12-24 such a column was accepted,
  and after its first flush the table could not be read (with `op`, not even
  `count(*)`), although the values were written to its cold files.

- `ALTER TABLE ... RENAME TO`, `ALTER TABLE ... SET SCHEMA` and
  `ALTER SCHEMA ... RENAME TO` work on managed tables. Object-store paths are
  derived from the table and schema name, so the first such change pins the
  table's current prefix in `koldstore.table_prefix_pins`: published cold
  objects stay where they are, and later flushes and compactions keep writing
  under the pinned prefix ([#123](https://github.com/kalamdb/koldstore/issues/123)).
  A table created under a name whose prefix is still pinned by a renamed table
  cannot be managed until that table is unmanaged or dropped. Exported table
  metadata carries the prefix, and `import_table_metadata` re-pins it when the
  restored table has a different name. Schema evolution on a table with cold data:
  adding, dropping and renaming columns, and `varchar(n)` / numeric-precision
  changes work. Widening a non-key, non-indexed column (`smallint` -> `integer`
  -> `bigint`, `real` -> `double precision`, integer -> `numeric`) works too:
  older segments keep their narrow type and are widened on read. Narrowing,
  cross-type or `USING` changes, any type change of a primary-key or indexed
  column (their cold bounds and blooms are type-encoded), and primary-key
  changes are refused and the `ALTER TABLE` is rolled back; apply one with
  `koldstore.rebuild_table(table, 'ALTER TABLE ...')`, which rehydrates the cold
  rows, runs the DDL as the calling role and manages the table again with its
  stored options, all in one transaction (a failing DDL, e.g. a new key the data
  violates, rolls everything back; rows return to cold storage on the next
  flush; it holds the table locked and rewrites it, so it suits tables that fit
  back in the heap).
  The options that name columns (`pruning_columns`, `bloom_filter_columns` and
  `migration_order_by`) follow a rename of a listed column, also when two columns swap
  names, and a listed column that is dropped leaves the lists (a list left empty is removed,
  so the default applies: the key and indexed columns) (since 2026-12-24; before,
  such a rename left a name no column had, which postponed every schema refresh and made
  every flush of the table fail until the table was managed again).
  Because PostgreSQL fills new columns and validates constraints for heap rows only,
  these are checked against cold rows too, and the statement is rolled back if it cannot
  hold. A new column with a constant default (also `NOT NULL DEFAULT <constant>`) is
  accepted (since 2026-12-17): cold rows written before it read the value PostgreSQL stored
  for the older heap rows (`pg_attribute.attmissingval`), through every read, hydration and
  compaction (which then stores it), and a later `SET DEFAULT` changes new rows only, as in
  PostgreSQL. `changes_since` still returns such a cold row as it was written, without the
  column. A new column that needs a value computed for each existing row is refused:
  identity, generated, a volatile default (`random()`, `serial`, ...) or a domain with
  constraints (PostgreSQL rewrites the heap for those; add it bare and `SET DEFAULT`
  afterwards for new rows, or use `rebuild_table`), as is changing a generated expression or
  adding an exclusion constraint. An `ALTER TABLE` on a partitioned or inheritance parent
  updates the stored schema of each managed partition or child at once (before 2026-12-17 it
  waited for that table's next flush, so its cold rows were read under the old schema
  meanwhile). New or validated `CHECK`, `NOT NULL`, `UNIQUE` and foreign key constraints
  are checked through the merged hot and cold view, which reads cold data and holds the
  DDL lock meanwhile. `CREATE UNIQUE INDEX CONCURRENTLY` is refused. `ALTER DOMAIN ... ADD CONSTRAINT`, `VALIDATE CONSTRAINT` and
  `SET NOT NULL` are checked against cold rows too (since 2026-12-17): every managed column of
  the domain, or of a domain over it, is read through the merged view, and the `ALTER DOMAIN` is
  rolled back on a violation (`NOT VALID` skips the check, as in PostgreSQL). A cold row that
  breaks a `NOT VALID` domain constraint cannot be changed with `update_row` / `delete_row`
  (hydrating it counts as a new value); remove it with `purge_where`.
- `COPY <table> TO ...` (the plain table form, including what `pg_dump` issues for table data)
  never goes through the planner, so on its own it would export the hot heap only
  ([#126](https://github.com/kalamdb/koldstore/issues/126)). When the table has cold data it is
  rewritten to `COPY (SELECT <columns> FROM table) TO ...`, which plans normally and exports hot and
  cold rows. A logical `pg_dump` therefore carries all rows, but not the cold-tier metadata: the
  restored table is an ordinary table until `manage_table` is run on it again; alternatively run
  `koldstore.prepare_dump()` and dump with `koldstore.dump_cold_as_metadata = on`: the dump then carries
  hot rows plus the cold-tier metadata, and `koldstore.restore_from_dump()` re-manages the restored
  tables (by hand per table: `export_table_metadata()` / `import_table_metadata()`). Backup and PITR that keep
  the cold tier are supported through a physical base backup plus WAL archive and a retained cold
  object prefix, checked with `koldstore.backup_manifest` / `koldstore.validate_cold_storage` (see
  [Backup and Operations](backup-and-operations.md)).

### Compatibility matrix

Each row is pinned by a case in `tests/sql/`; "refused" means an error before
any row or object is changed.

| Construct | Behavior | Case |
|-----------|----------|------|
| `SELECT` hot + cold, `ORDER BY` (incl. composite primary key) | supported | `merge_order_composite_pk`, `query_semantics` |
| Read of a table written in the same transaction | supported (refused before 2026-12-18, and still in a database without `koldstore.pending_cold_masks`) | `txn_local_visibility`, `same_txn_reads` |
| User-scoped tables: cold segments per scope | one segment group and folder per scope (`{scopeId}/…`); delete markers follow their row into its scope; a read with a resolvable scope (RLS role or equality / `IN` on the scope column) opens only that scope's segments plus table-wide ones (ADR-010) | `scoped_cold_layout` |
| `UPDATE` changing a scoped table's scope column | refused (SQLSTATE `0A000`); a key has one scope for life | `scope` |
| `UPDATE`/`DELETE` matching cold rows after an earlier write to the table in the same transaction | with `koldstore.hydrate_on_write`, supported like the first statement of a transaction, foreign-key actions on cold children included (since 2026-12-18; refused before, and still in a database without `koldstore.pending_cold_masks`); with it off, refused like any plain statement that matches cold rows | `same_txn_cold_dml`, `same_txn_reads`, `cold_dml_scan_guard`, e2e `dml::hydrate_concurrency`, `dml::fk_guard` |
| `SELECT ... FOR UPDATE / NO KEY UPDATE / SHARE / KEY SHARE` | with `koldstore.hydrate_on_write` on, supported by hydrating the cold rows the statement selects and then taking the native tuple locks (since 2026-10-24): any single-table `WHERE`, joins and sub-queries, partitioned and inherited parents, `LIMIT`/`OFFSET` (hydrates only through the end of the window), `NOWAIT`/`SKIP LOCKED`, locks inside a CTE body and statements joining a CTE; `READ COMMITTED`/`REPEATABLE READ`, `SERIALIZABLE` only when `koldstore.reject_serializable_cold_reads` is off. Still refused, and always with the GUC off: a join inside a locking CTE body, a correlated locking sub-select, recursive or data-modifying CTEs, set operations, a volatile or `CURRENT OF` `WHERE`, a join across partitions whose filter cannot be reproduced per leaf, and a lock after this transaction already wrote the table | `unsupported_constructs`, e2e `dml::row_lock_hydrate` |
| `TABLESAMPLE BERNOULLI` / `SYSTEM` | supported since 2026-12-27 (row by row, keyed by primary key; `SYSTEM` reads only sampled cold row groups, plus newer row groups that may hide a sampled key's older version; refused before); `SYSTEM_ROWS` supported since 2026-12-27 (random `LIMIT n` sub-query over a `SYSTEM` sample of about 2n rows, all rows when that falls short; n per partition; any n but one from an outer row); `SYSTEM_TIME` refused when cold data can contribute | `tablesample_cold`, `unsupported_constructs` |
| `ctid`, `xmin`, `xmax`, `cmin`, `cmax` | refused when cold data can contribute (a cold row has none); also from a `SYSTEM_ROWS` sample and from the source of an `INSERT ... SELECT`, `UPDATE ... FROM` and the like, which crashed the server while planning before 2026-12-27 | `unsupported_constructs`, `tableoid_reads` |
| `tableoid` (in the select list, `WHERE`, `GROUP BY`, or `UPDATE`/`DELETE ... WHERE tableoid = ...` on a partitioned parent) | supported since 2026-12-18 (refused before, like the other system columns) | `tableoid_reads` |
| `SERIALIZABLE` cold reads | refused by default; runs with a weaker guarantee if `koldstore.reject_serializable_cold_reads = off` | `unsupported_constructs` |
| `TRUNCATE`, `TRUNCATE ... CASCADE` | supported | `truncate_managed` |
| `INSERT` of an existing hot or cold key | refused | `cold_dml_guard` |
| `UPDATE`/`DELETE` by primary key reaching a cold-only row | refused | `cold_dml_guard` |
| `UPDATE`/`DELETE` by range, `NOT IN`, `OR`, non-key column, function, no `WHERE` | refused if it also matches cold-only rows | `cold_dml_scan_guard` |
| `UPDATE`/`DELETE` with a join, `USING` or sub-query (`IN`, `EXISTS`, `NOT IN`, self-join, another managed table as source) | refused if it also matches cold-only target rows | `cold_dml_scan_guard` |
| `UPDATE`/`DELETE` inside a data-modifying CTE (`WITH d AS (DELETE ... RETURNING ...)`), with `koldstore.hydrate_on_write` off (the default), or with a join/sub-query source | refused if it also matches cold-only rows | `cold_dml_scan_guard` |
| A statement whose WHERE clause cannot be reproduced at all (only volatile conditions, `WHERE CURRENT OF`, a volatile function in a sub-query or join condition, a data-modifying CTE as the source) | refused whenever the table has cold data. Since 2026-12-18 `WHERE false`, one-time filters (`now() > ...`), `AND`ed volatile conditions next to others, and a plain CTE as the source are checked like any other clause, and hydrate-on-write handles them | `cold_dml_scan_guard`, `guard_shapes` |
| Plain `UPDATE`/`DELETE` on cold-only rows, single table -- the top-level statement or a data-modifying CTE's own target -- or a row-changing `MERGE` (experimental, `koldstore.hydrate_on_write = on`) | supported by hydrating the rows first, up to `koldstore.max_hydrate_rows`; `READ COMMITTED`/`REPEATABLE READ` always, `SERIALIZABLE` only when `koldstore.reject_serializable_cold_reads` is off; user insert triggers fire for the hydrated rows; a `MERGE` inside a CTE is not attempted. Concurrency matches PostgreSQL (2026-12-17): a statement that waits for another transaction working on the same cold key acts on that key's committed new version under `READ COMMITTED` (it gets a snapshot taken after the wait), and fails with `40001` under `REPEATABLE READ` when the key was changed or deleted after its snapshot (it used to skip the key, or bring a deleted key back). A key list naming a missing key (`id IN (1, 2, 999)`) is no longer refused afterwards | `hydrate_on_write`, e2e `dml::hydrate_concurrency` |
| `MERGE` changing target rows through a join the planner hook's probe cannot reproduce (a data-modifying or recursive CTE source, a volatile function in the `ON` clause; a plain CTE source works since 2026-12-18), or with `koldstore.hydrate_on_write` off (the default) | refused if the `ON` clause also matches cold-only target rows (a precise recount, not a blanket "the table has cold data" rejection) | `cold_dml_scan_guard` |
| Inheritance parents, foreign, temporary, unlogged tables, views | refused by `manage_table` (a partitioned table is managed through its leaves) | `manage_relation_kinds`, `partitioned_parent` |
| Adding a managed table to a hierarchy | refused | `manage_relation_kinds` |
| Renaming/moving-schema a managed table (or its schema) with cold data | supported; the object-store prefix is pinned so cold objects stay where they are | `unsupported_constructs` |
| `COPY <table> TO ...` (plain table form) on a managed table with cold data | exports hot+cold rows (rewritten to a merged-view query) | `unsupported_constructs` |
| Any valid identifier (spaces, quotes, dots, slashes, non-ASCII, leading digit, blanks, long names) in schema, table or column | supported | `odd_identifiers` |
| `DROP TABLE` / `DROP SCHEMA` of managed tables | supported; helper objects removed. A drop waits for a running flush of the table to finish (up to `koldstore.flush_job_max_runtime_seconds` plus a minute, or until cancelled when that is 0) and then cancels its queued jobs; since 2026-12-19 (before, a drop during a flush could abort the server) | `drop_cleanup_objects` |

The generated user-scope policy filters rows; it does not keep users apart.
`koldstore.user_id` can be set to any value by any role, the policy is permissive (another
permissive policy widens it), and row-level security is enabled but not forced (the owner and
superusers see everything). For isolation in the database, add a restrictive policy on the login
role (`user_id = current_user`); it holds for cold rows as well as hot ones. See
[Security](sql-api.md#security) and `tests/sql/user_scope_isolation.sql`. Until 2026-12-24 the
merge scan read hot rows as the table owner, so such a policy hid a session's own unflushed rows
on merged reads, and a function in a `WHERE` clause or policy ran with the owner's privileges.
Management API privilege hardening is tracked upstream in
[#120](https://github.com/kalamdb/koldstore/issues/120).

Planner cardinality and cost estimates are also a preview limitation, mostly
addressed. `KoldMergeScan`'s own row estimate adds the cold rows the filter may match
to the hot child's estimate for broad scans (the strategies other than an
exact primary-key equality lookup, which correctly stays a ~1-row point
estimate regardless of how much cold data exists) -- `EXPLAIN`, anything
costed directly on top of the scan (a `LIMIT`, a non-join aggregate, a
`Sort`), **and join-order sizing** (a managed table's `RelOptInfo.rows`,
which `calc_joinrel_size_estimate` reads when it takes part in a join) now
all see a realistic total instead of hot-only. The cold addition is scaled
by the `WHERE` clause's selectivity: an open range (`<`, `<=`, `>`, `>=`,
`BETWEEN` against a constant) on an integer, date, timestamp or numeric column
that has cold min/max bounds (the primary key and indexed columns) is
interpolated between those bounds, assuming evenly spread values; every other
clause gets PostgreSQL's no-statistics default (an equality 0.5%, an open range
a third). The hot heap's statistics are deliberately not used for the cold
side, since hot rows are usually the recent ones. Still estimated roughly, unless
`koldstore.analyze_table()` has stored statistics for the table (below):
equality and `IN` on cold data (no cold distinct counts), skewed cold
distributions, non-indexed columns, and generic plans whose bounds are
parameters
([#124](https://github.com/kalamdb/koldstore/issues/124)). The cold row count counts
stored versions, superseded ones included, unless `koldstore.analyze_table()` has
measured the share still live (since 2026-12-26); between analyses that share is
taken as unchanged.

`ANALYZE` samples only the hot heap: a table whose rows are all cold analyzes as
empty. Wherever PostgreSQL reads column statistics directly rather than through the
scan's row estimate, it therefore sees the hot rows only: `GROUP BY` / `DISTINCT`
result sizes, and join selectivity on a column of a mostly-cold table, can be badly
underestimated (on a 20-row all-cold table, `SELECT DISTINCT` on a text column was
estimated at 1 group for 20). On large mostly-cold tables that can steer the planner
into nested loops or undersized hash tables.

Since 2026-12-25 `koldstore.analyze_table()` ([SQL API](sql-api.md)) stores statistics
over the whole table, cold rows included, and the planner uses them for the table's
columns, for the cold side of `KoldMergeScan`'s estimate, and for the table size. They
are taken from a sample (since 2026-12-26 drawn from a random share of the table's cold
row groups when that is much cheaper than a full read; hot rows are always read), and
the maintenance worker repeats it once enough of the table has changed (one table per
pass). A partitioned table gets statistics of its own over all its partitions (since
2026-12-26). `shared` tables only. Without them, everything above still applies.

## Exporting with `pg_duckdb`

With `pg_duckdb` loaded, `COPY <managed table> TO '...' (FORMAT parquet)` is run by DuckDB, which holds
its connection while Postgres produces the rows. Reading cold rows used to switch the session
`TimeZone` to UTC for every table, and `pg_duckdb` reacts to that by running a DuckDB query, so every
such export of a table with cold data failed ("connection has an open result"). The switch now
happens only for tables with a `timestamptz` column (or a type that may contain one), and not when the
session is already in UTC. For those tables, `SET timezone = 'UTC'` before the export.

## Logical publications

A table with a flush policy cannot be in a logical publication. Replication carries the heap, not the
table's contents: a flush reaches subscribers as `DELETE`s; `hydrate_pk`, `update_row`, `delete_row`
and `unmanage_table` send `INSERT`s of rows a subscriber may still hold, which stalls its apply on a
duplicate key; and `purge_where` on cold rows sends nothing. `origin = none` suppresses only the flush
`DELETE`s.

`CREATE`/`ALTER PUBLICATION`, `manage_table` with a hot row limit, and flush itself are refused. A
flush stopped this way records a failed job and leaves the rows hot.

`koldstore.allow_published_tables = on` (superuser) lifts the refusal, for subscribers that read the
same cold storage (the follower setup). Set it in the server or database configuration, since flush
runs in background workers. Hot-only management (no hot row limit) and Spock replication sets are not
affected.

## Extensions that run Postgres on helper threads

Some extensions (`pg_duckdb`, `pg_ducklake`) run Postgres work, such as SPI or subtransactions
inside `CREATE EXTENSION`, on a DuckDB helper thread while the backend thread waits. Postgres
then invokes KoldStore's hooks and transaction callbacks on that helper thread. pgrx aborts the
whole process on any Postgres call from a second thread, and KoldStore's per-backend state is
thread-local, so every hook and callback is a pass-through off the backend's own thread
(`thread_guard`). Before this, `CREATE EXTENSION pg_ducklake` with KoldStore preloaded crashed
the entire cluster ("postgres FFI may not be called from multiple threads").

The consequence: Postgres work done on such a helper thread is invisible to KoldStore. A write to
a managed table made there is not tracked (no maintenance wake-up, no same-transaction cold-read
tracking), the cold-DML write guard and hydrate-on-write do not run for it, and a plan built there
does not get `KoldMergeScan`, so it would read only the hot heap. Run such statements on the
backend's own thread (plain SQL in the session) when they touch managed tables.

## Unique and Foreign Key Constraints

Non-primary-key `UNIQUE` constraints and **foreign keys** (outbound to an unmanaged or a
managed parent, inbound from an unmanaged or a managed child; onto the primary key or any
other unique key) are enforced **globally across hot and cold rows**. (Flush removes the
flushed rows' index and constraint entries from the hot table, so PostgreSQL alone would see
the hot heap only.)

### Global `UNIQUE` enforcement

`koldstore.manage_table` accepts tables with non-PK `UNIQUE` constraints and unique
indexes. The per-table write-guard trigger (the same one that guards primary keys)
then fires on `INSERT`, and on `UPDATE` of a constrained column, and looks the new
values up in the merged hot+cold view. A conflicting row anywhere is refused with
SQLSTATE `23505`. The cold side of the lookup is pruned by the per-segment column
min/max statistics and reads only the surviving row groups.

- Multi-column constraints are supported. `NULL` values do not conflict (unless
  the constraint is `NULLS NOT DISTINCT`).
- Concurrent writers of the same value are serialised with a transaction-scoped
  advisory lock, so a hot insert and a cold-duplicate insert cannot both succeed.
- A delete committed moments ago is honoured (the same mirror-lag fence the primary
  key guard uses).
- Constraints added or dropped through `ALTER TABLE … ADD/DROP CONSTRAINT`,
  `CREATE UNIQUE INDEX` or `DROP INDEX` after `manage_table` re-plan the guard automatically.
- Partial and expression unique indexes are enforced too (since 2026-12-17; before, they were
  hot-only). The guard evaluates the index's key expressions and predicate on the new row and on
  the merged hot+cold view; a new row the predicate excludes is not checked. Expression keys
  cannot be pushed into the cold read, so each such check reads every cold segment the
  predicate's plain-column conditions do not rule out: costly on a large cold tier.
- In a `json` / `jsonb` key column the JSON `null` literal is a value like any other, not SQL
  NULL: a second one is refused against a cold row holding it (fixed 2026-12-20; before, the
  guard took it for SQL NULL and let the duplicate in). Tables managed before then get the fixed
  guard from `koldstore.internal_attach_insert_guards()` (or any later constraint change)
  (`tests/sql/unique_jsonb_null.sql`).
- Only key columns count. A unique index with `INCLUDE` columns used to be compared on the
  included columns too, so a duplicate whose included value differed was accepted (fixed
  2026-12-17).
- The check costs one merged-view lookup per constrained insert, so bulk loads
  into a table with a cold-heavy history and a non-selective unique column pay for
  it; the lookup is cheapest when the unique column correlates with segment
  ranges (for example time-ordered or sequential identifiers).

### Runtime behavior

| Constraint | Hot rows | Cold rows | Normal DML checks cold? |
|------------|----------|-----------|-------------------------|
| Primary key | Yes | Logical winner via merge | Insert guard (`INSERT` only) |
| `UNIQUE` (non-PK) | Yes | Yes | Yes, via the write guard |
| Outbound FK to an unmanaged parent (any action) | Yes | Yes | Yes, via the parent-side guard |
| Inbound FK from an unmanaged child onto the PK (any `ON DELETE` action) | Yes | Yes | Yes, via the child-side guard and hydration |
| FK between two managed tables onto the parent's PK (any action) | Yes | Yes | Yes, via both guards |
| Other foreign keys | Yes | No | No |

### Outbound foreign keys

For `child -> parent` with a managed child and an unmanaged parent, the native FK trigger
still checks every hot child write exactly. `manage_table` additionally installs a guard
trigger on the **parent** that refuses a `DELETE`, or an `UPDATE` of the referenced key,
while *cold* child rows still reference it (SQLSTATE `23503`). Notes:

- `NO ACTION`/`RESTRICT` refuse while cold children exist. `CASCADE`, `SET NULL` and
  `SET DEFAULT` (on delete, and on update of the referenced key) are applied to cold children
  too: the guard first hydrates them into the heap (at most `koldstore.max_hydrate_rows`; the
  statement is refused beyond that, or when this transaction already wrote the child table),
  and the native action then fires on them. Hydrated children are flushed back to cold storage
  by the next flush.
- The parent's owner must be the user running `manage_table` (a trigger is created on it).
  The guard is re-planned on `ALTER TABLE` of the child and removed by `unmanage_table`.
- PostgreSQL's own parent-side check probes the child with `SELECT … FOR KEY SHARE`, which
  koldstore refuses on a table with cold data; that exact probe is planned hot-only and the
  parent guard covers the cold side.
- A foreign key to a *managed* parent's primary key is enforced globally as well; see
  "Inbound foreign keys" (the parent is hydrated for child writes, and this guard covers its
  cold children). The referenced key may also be a non-primary-key unique constraint: the
  parent is then looked up by those columns, and changing the referenced value is covered
  like a delete (refused, or applied to cold children, per the `ON UPDATE` action).

### Inbound foreign keys

For `child -> managed` with an **unmanaged** child that references the managed table's
**primary key or another unique key** (any `ON DELETE` action; the child may itself be managed):

- A guard trigger on the child hydrates a cold-only parent row (as `koldstore.hydrate_pk`
  does) before a write, so the native check finds and locks a hot parent. Flush prunes hot
  rows with RI triggers off, so the parent returns to cold storage while children keep
  referencing it. A missing parent still fails with `23503`.
- `delete_row`/`update_row` hydrate the row and run an ordinary statement, so native RI
  refuses to orphan children (`NO ACTION`/`RESTRICT`) or applies the action
  (`CASCADE`/`SET NULL`/`SET DEFAULT`). `koldstore.purge_where` does the same for the
  referencing rows of the purged cold rows: it applies `CASCADE`/`SET NULL`/`SET DEFAULT`, and
  with `NO ACTION`/`RESTRICT` it refuses (`23503`) when any matching row is referenced.
  Managed tables do not support primary-key updates, so `ON UPDATE` actions only matter for
  a key onto a non-primary-key unique constraint, whose value can change.
- The guard is created by `manage_table`, re-planned when a foreign key is added by
  `CREATE TABLE`/`ALTER TABLE` on the child, and removed by `unmanage_table`.  Dropping the child table or the constraint removes the guard.
- For a managed child, `purge_where` on the parent hydrates the matching cold children before
  applying `CASCADE`/`SET NULL`/`SET DEFAULT`, and `delete_row` on the parent runs the
  parent-side guard (refusing, or hydrating cold children for the native action).
- Each child write against a cold parent pays one hydration (a heap insert of the row).
- A `json` / `jsonb` key holding the JSON `null` literal is a value, not SQL NULL, in both guards
  (fixed 2026-12-21; before, a parent whose JSON null key cold children referenced could be deleted,
  and a child referencing a cold parent by a JSON null key was refused). Guards created before then
  are regenerated by `koldstore.internal_attach_insert_guards()` (`tests/sql/fk_jsonb_null.sql`).

### `manage_table` validation

Every foreign key shape is now enforced globally, so `koldstore.manage_table` no longer
needs `options.allow_fk_hot_only = true` for any of them; the option is still accepted.

Hot-only management (`hot_row_limit` omitted) keeps native PostgreSQL constraint
semantics because flushed rows are not expected to leave the hot heap.

## Custom and Extension Indexes

PostgreSQL indexes do not move to cold storage. When a flush writes eligible
rows to cold files and removes those rows from the hot table, PostgreSQL removes
their index entries too.

This applies to built-in indexes, custom indexes, and extension-owned indexes.
Kalam does not automatically translate those indexes into object-storage
indexes over Parquet files.

Queries stay correct, though: a predicate that a hot-only index would serve (GIN on `jsonb`
or arrays, BRIN, expression, partial and `text_pattern_ops` indexes, expression full-text
indexes) is answered over the merged hot and cold rows, whichever scan types the planner may
use, and stale cold versions of updated rows never match. The cold side of such a query is a
filtered scan of the segments that min/max statistics and Bloom filters cannot rule out; list
the columns you filter on in `pruning_columns` / `bloom_filter_columns` to narrow it. Segment-level
min/max pruning on such a column (one that is neither a key, scope nor order column, and so may
change) never lets an older version of a row survive in a segment that was read: while the active
segments' key ranges are disjoint (or there is one segment) it applies freely; when they overlap, a
segment is only skipped if no segment that is read may hold an older version of one of its keys
(since 2026-12-26). Footer statistics of columns without segment statistics prune row groups only
in the disjoint case. The
`merge/cold_index_predicates` e2e test pins this against a plain-table reference. One-dimensional `text[]` and
`smallint[]`, `int[]`, `bigint[]`, `real[]`, `double precision[]`, `numeric[]`, `uuid[]`, `bool[]`, `date[]`, `timestamp[]`, `timestamptz[]` and `interval[]` are supported, including
NULL elements, `NaN`/`Infinity`, explicit lower bounds (`[0:2]={x,y,z}`) and multi-dimensional values (scalar
arrays: `tests/sql/scalar_array_types.sql`; the temporal ones are stored as ISO text, so values are exact whatever `DateStyle`, `TimeZone` and `IntervalStyle` the flush ran under: `tests/sql/temporal_array_types.sql`); other array types are rejected at `manage_table`. A multi-dimensional `text[]` is stored as its `array_out` text, so shape and bounds survive (`cold_array_jsonb_fidelity`), but a segment holding one gets no term filter for that column, so `@>`/`&&` predicates read that segment in full. Cold reads keep every `jsonb` value, bare JSON strings included
(`cold_array_jsonb_fidelity`). Hydrate-on-write goes through row JSON, with array and composite columns carried
as their text literal so bounds survive, and `json` / `jsonb` columns as their exact text, so a JSON `null` stays
distinct from SQL `NULL` and `json` keeps its whitespace and key order (since 2026-12-20; before, a JSON `null`
became SQL `NULL`; `tests/sql/jsonb_null_hydration.sql`).

`json`, `inet`, `cidr`, `macaddr`, `char(n)`, `time`, `timetz` and `interval` are managed the same way, as their text
form, so a cold read returns exactly what was stored (`json` keeps its whitespace and key order; `char(n)` keeps its
padding; an `interval` is stored as ISO 8601, so `1 day`, `24 hours` and `30 days` stay distinct whatever `IntervalStyle` the flush ran under (`tests/sql/interval_type.sql`; the others: `tests/sql/text_form_types.sql`). They cannot be a migration-order column. Since 2026-12-23 `inet`, `cidr`, `macaddr` and `time` (and `macaddr8`, `bit`, `varbit`, `name`, `oid` below) get segment and row-group min/max over their stored text when indexed or listed in `pruning_columns`, because equal values always print the same: an equality or `IN` list prunes cold segments, a range does not (text order is not the value order), and a literal of another type (`name = text`) is evaluated without pruning (`tests/sql/text_form_pruning.sql`). Since 2026-12-24 `timetz`, the discrete ranges `int4range`, `int8range` and `daterange` (canonical, so `[3,4]` and `[3,5)` print alike), `tsrange` (its bounds always printed in ISO style, so a literal written under another `DateStyle` names the same value) and `char(n)` get the same equality-only statistics; `char(n)`'s are over the value without trailing spaces, which its equality ignores, so they are computed at flush time rather than taken from Parquet's statistics of the padded text, and its row groups are not narrowed (`tests/sql/value_summary_pruning.sql`). Still without statistics: `interval` (equal values such as `1 day` and `24 hours` print differently), `numrange` and `tstzrange` (equal values can print differently: `1.0` and `1`, or under another `TimeZone`), `json`, `xml` and the geometric types (no equality operator), and composites, arrays and other containers (field-wise equality follows each field's type).
These statistics are over text the flushing server printed, and a later PostgreSQL major version may print the
same value differently (an output-format change), which would make an equality skip a segment that holds the row.
So since 2026-12-24 the index rows of `inet`, `cidr`, `macaddr`, `macaddr8`, `time`, `timetz` and the ranges (the
types whose text is formatted output) record the major that printed them (`cold_segment_index.codec_version` =
1000 + major; other columns keep codec 1), and a server only prunes with rows of its own major: after a major
upgrade, existing segments are read without pruning on those columns, with correct results, until they are compacted
or rewritten (`bit`, `varbit`, `name`, `oid` and `char(n)` print as raw digits or text and are not tagged). A
compaction copies stored text without printing it again, so an output column keeps the tag only when every input
segment had it for that column, and otherwise gets 1000, which never prunes. Rows written before the tag existed
(codec 1) are not used for pruning either until `koldstore.rebuild_segment_summaries()` tags them with the running
major (`retagged_printed_text_rows` in its report; a dry run reports `untagged_printed_text_rows`). Run it before
any major upgrade: it takes the running major as the one that printed them
(`tests/sql/text_form_codec_version.sql`). A primary key of one of these types is not tagged: the merge matches hot
and cold rows by the key's text, so such a key relies on its text printing the same across majors.
A user-defined enum column is stored as its label and read back as the column's own enum type, so comparisons and `ORDER BY` follow the declaration order; labels added later with `ALTER TYPE ... ADD VALUE` work on new and old rows (`tests/sql/enum_types.sql`). Enum predicates are evaluated after the cold read rather than pushed into it, and an enum cannot be the primary key or the migration-order column. Enum arrays are managed like other containers (below).
`money` is stored as its raw 64-bit integer, so a cold row reads the same whatever `lc_monetary` is set to (`tests/sql/money_type.sql`); since 2026-12-23 it gets int64 min/max statistics when indexed or listed in `pruning_columns`, so equalities and ranges on it prune cold segments (`tests/sql/text_form_pruning.sql`); it cannot be a migration-order column.
`xml` is managed as its text form, content fragments and documents alike (`tests/sql/xml_type.sql`). It is stored as written, a leading `<?xml version="1.0"?>` declaration included, through flush, merged reads, hydration and `unmanage_table` (since 2026-12-20; before, the declaration was dropped); reading a content fragment under `xmloption = document` fails, as it does for the heap.
`bit(n)`, `bit varying(n)`, `macaddr8`, `name` and `oid` are managed in text form too (`tests/sql/bit_name_oid_types.sql`).
A domain over a supported type (nested domains included) is stored as its base type, as a column, a key or the
migration-order column; the domain's constraints keep applying to the heap, hydrate-on-write included
(`tests/sql/domain_types.sql`). A domain over an unsupported type is refused like the type itself.
The built-in range types (`int4range`, `int8range`, `numrange`, `tsrange`, `tstzrange`, `daterange`) are managed in
their canonical text form: empty, unbounded and infinite bounds round-trip, and `tstzrange`/date ranges read the same
under any `TimeZone` or `DateStyle` (`tests/sql/range_types.sql`). Range predicates (`&&`, `@>`) are evaluated by the
executor on the merged rows rather than pushed into the cold read. `int4range`, `int8range`, `daterange` and
`tsrange` get equality-only statistics (above); `numrange` and `tstzrange` have none.
The built-in geometric types (`point`, `lseg`, `path`, `box`, `polygon`, `line`, `circle`) are managed in text form,
printed with enough float digits to read back bit-identically whatever `extra_float_digits` the flushing session
uses (`tests/sql/geometric_types.sql`). Their predicates are evaluated by the executor, and they have no min/max
statistics.
User-defined composite types (nested composites, array and `jsonb` fields included, and domains over them) are
stored as their `record_out` text and read back through `record_in` (`tests/sql/composite_types.sql`); the text is
rendered with ISO date and interval styles and `extra_float_digits` forced, so it does not depend on the flushing
session. Field access and predicates are evaluated by the executor. A composite cannot be a primary key. A `jsonb`
field holding the JSON `null` literal keeps it through hydrate-on-write (since 2026-12-20; before, it became SQL
NULL).
Other containers without a dedicated codec take the same path as composites (since 2026-12-23): multiranges,
user-defined range types, and arrays of any other element type (composite, enum, geometric, `money`, range,
`varchar`, `jsonb`, `inet`, `xml`, domain …), including domains over them, are stored as their output text and read
back through the column type's input function, with the same forced date, interval and float styles
(`tests/sql/container_types.sql`). Operators and element access are evaluated by the executor; such a column has
no min/max statistics and cannot be a primary key. A value that can hold `money` anywhere (a `money[]`, a range
over money, a composite with a money field) is written and read under `lc_monetary = C`, so cold rows read the
same under any locale. Until 2026-12-23 a composite with a money field was written under the flushing session's
`lc_monetary` and could not be read under another. Such rows flushed under a locale other than C before then are
now decoded as C and fail to read: bring them back hot under the original locale before upgrading (for example
`unmanage_table`, then manage the table again).
Base types without a dedicated codec take the same text path (since 2026-12-24): `pg_lsn`, `tsquery`, `xid`,
`xid8`, `jsonpath`, `"char"`, `pg_snapshot`, `tid`, extension types other than `vector` (`hstore`, `citext`,
`ltree` …) and arrays of them (`tests/sql/codecless_types.sql`). An extension type's text form is whatever its
output function prints; one whose output depends on a setting reads back under the setting in force at read time.
`reg*` types (`regclass`, `regtype`, `regproc`, `regprocedure`, `regrole`, `regnamespace`, `regconfig` …) and
arrays of them are stored as the numeric OID, as the heap stores them, not as the object name, which depends on
`search_path` and changes on a rename: a cold value keeps referring to the same object. Like a heap value, it
dangles if the object is dropped, and refers to whatever has that OID in another cluster: cold files copied to a
different cluster (`prepare_dump` / `restore_from_dump`, `export_table` / `import_table`) carry the OIDs of the
cluster that wrote them, while `pg_dump` writes the names of heap values. Since 2026-12-24 the same holds for a
`reg*` value inside a composite (a field, a nested composite's field, a `reg*[]` field, a field of a composite array
element, also behind domains): the composite is printed with its `reg*` values as OIDs, quoted exactly as its own
output would be (`tests/sql/composite_reg_fields.sql`). Composite values flushed before then hold names; they read
back as long as the names resolve. A `reg*` bound of a user-defined range type is still printed as a name.
Still unsupported, and refused by `manage_table`: `aclitem` (its text holds role names) and types whose text cannot
be read back (`pg_node_tree`, the planner statistics types, `gtsvector`), and arrays of them. An `ALTER TABLE`
that would give a managed table such a column (`ADD COLUMN`, or `ALTER COLUMN ... TYPE`, also through a
partitioned or inheritance parent) is refused and rolled back,
whether or not the table has cold data; unmanage the table first to add one.

`tsvector` columns are managed as their text form (lexemes, positions and weights round-trip;
`tests/sql/tsvector_type.sql`). `STORED` generated columns (including a generated `tsvector`) are supported: their values are flushed to cold
storage like any column, and hydrate-on-write and `unmanage_table` skip them on insert so PostgreSQL recomputes
them from the restored base columns (`tests/sql/generated_columns.sql`). `VIRTUAL` generated columns have no
storage and are still rejected. Identity columns (`ALWAYS` and `BY DEFAULT`) round-trip: hydration and
`unmanage_table` insert with `OVERRIDING SYSTEM VALUE`, and the sequence keeps counting from where it was
(`tests/sql/identity_columns.sql`).

Listing a `text[]`, `jsonb` or `tsvector` column in `pruning_columns` also gives every new segment a *term
filter* (a one-hash membership bitmap in `cold_segment_index.value_summary`, built from the
array elements, or the keys, scalar values and key/value pairs of the JSON at any depth). A
constant or parameter `@>`, `&&`, `?`, `?|` or `?&` predicate then skips the segments whose
filter rules it out. It prunes only while no key is stored in two active segments (otherwise a
newer version could be hidden and a stale one resurrected), never for a NULL or empty probe,
a bare scalar `jsonb @>` probe or a non-deterministic collation, and never for segments
written before the column was listed (they carry no filter and are always read until
`koldstore.rebuild_segment_summaries()` gives them one; it rebuilds term filters and `vector`
sketches from the objects, byte-identical to what flush writes, `tests/sql/rebuild_term_filters.sql`). The filter
can only over-read, never under-read; `tests/sql/term_filter_pruning.sql` pins both.

For a `tsvector` the filter holds the lexemes, and `tsv @@ q` (either order) with a constant or
parameter `tsquery`, or `to_tsquery` / `plainto_tsquery` / `phraseto_tsquery` /
`websearch_to_tsquery` over constants or parameters, is reduced to the lexemes a match must contain:
`&` and phrase operators require both sides, `|` requires either, weights are ignored. Negation and
prefix (`:*`) operands prove nothing, so a query made only of them reads every segment
(`tests/sql/tsvector_pruning.sql`).

## pgvector

pgvector indexes such as HNSW and IVFFlat speed vector similarity search over
rows in a PostgreSQL table. IVFFlat splits vectors into lists and searches
nearby lists; HNSW builds a graph for approximate nearest-neighbor search. Both
index entries point to rows that are still resident in PostgreSQL.

When Kalam flushes old rows to cold storage:

```text
PostgreSQL hot table: row removed
pgvector index: row removed from index
Cold Parquet: row values retained in cold storage
```

The result is intentionally strict:

- Hot rows remain searchable through pgvector.
- Cold rows are not part of pgvector HNSW or IVFFlat indexes after they are
  flushed.
- `vector(n)` columns are in the type matrix: they flush to Parquet (stored as
  the vector's text form), hydrate back on write and re-flush losslessly
  (`tests/sql/vector_type.sql`). The `vector` type must be installed
  (`CREATE EXTENSION vector`) before a table with such a column is flushed or
  read back from cold storage.
- A distance query that the planner serves by a sequential scan or sort reads
  cold rows too (exact results, no index); one served by an HNSW/IVFFlat index
  scan sees hot rows only.
- When a `vector` column is listed in `pruning_columns`, each cold segment
  stores a small ball sketch (centre and radius, for L2 and for cosine). A
  query of the form `SELECT ... FROM t ORDER BY emb <-> '[...]' LIMIT k`
  (also `<=>`, with optional `OFFSET`) then skips segments that provably hold
  none of the `k` nearest rows. It is exact, not approximate, and applies
  only to a single-table query with no `WHERE`, ascending order, a constant
  query vector and a constant `LIMIT`, over keys that do not overlap between
  segments (`tests/sql/vector_knn_pruning.sql`). Any other shape reads every
  segment, as before. Segments written before the column was indexed have no
  sketch and are never skipped.

In short: a query served by an HNSW or IVFFlat index is hot-only; an exact
distance query (sequential scan or sort) also reads cold rows. There is no cold
vector index yet.

## ParadeDB and BM25

ParadeDB and BM25-style indexes follow the same boundary. They index data that
is resident in PostgreSQL. They do not automatically index Kalam's external
Parquet cold files.

Kalam's current product promise is ordinary PostgreSQL app tables that can
retain history cheaply, not that every PostgreSQL extension index follows rows
into object storage.

## Supported Search Modes

### Hot-only search

This is what a pgvector index scan does:

```sql
SELECT *
FROM documents
ORDER BY embedding <-> $query_embedding
LIMIT 20;
```

When the planner serves that query with an HNSW or IVFFlat index scan, it searches
only rows still hot in PostgreSQL. It is a good fit for recent messages, recent
memories, active user documents, and fresh recommendations, but not a complete
search over archived cold history. When the planner uses a sequential scan or sort
instead, cold rows are included (see below).

### Cold exact scan

Exact vector queries that are not served by a vector index read the candidate
Parquet segments and merge them with the hot rows. With a `vector` column in
`pruning_columns`, a plain nearest-neighbour `LIMIT k` query skips segments that
provably hold none of the nearest rows (see above).

This works well for narrow, user-scoped queries such as:

```sql
WHERE user_id = 'u_123'
  AND created_at > now() - interval '1 year'
```

It is not appropriate for global semantic search over all users or millions of
cold vectors.

### Cold vector side index

The future path is a Kalam-managed cold-vector engine. On flush, Kalam can write
a segment-level sidecar vector index next to each Parquet segment:

```text
s3://bucket/kalam/documents/user_id=u1/segment-001.parquet
s3://bucket/kalam/documents/user_id=u1/segment-001.usearch
s3://bucket/kalam/documents/user_id=u1/segment-001.manifest.json
```

Cold vector search would then:

1. Use the manifest to choose candidate cold segments.
2. Search the segment-level sidecar index.
3. Fetch matching rows from Parquet.
4. Merge cold results with hot pgvector results.

USearch is the current preferred candidate for this file-backed custom vector
index. Other embedded index implementations may be evaluated later, but the
important design rule is that cold vector indexes are Kalam-owned files, not
pgvector indexes moved out of PostgreSQL.

## Design Rule

Cold vector search should start segment-based, not as one giant global cold
index. A practical layout is per table, per user or tenant, and per time
segment:

```text
documents/user_id=123/year=2026/month=01/segment-0001.parquet
documents/user_id=123/year=2026/month=01/segment-0001.usearch
```

That keeps rebuilds, compaction, deletes, and tenant-scoped search manageable.

## Memory on small machines

Flushing millions of rows is streaming: peak extension memory tracks
**`max_rows_per_file`**, not total flush volume. Large demo/bench file sizes
(hundreds of thousands to 1M rows per Parquet segment) intentionally raise RSS;
product defaults (`max_rows_per_file = 1000`) keep the spike small. Idle
container RSS near ~200 MiB after work is usually PostgreSQL `shared_buffers`
(default 128 MB), which does not shrink while the postmaster is up.

See [Memory and small machines](performance.md#memory-and-small-machines) for
knobs (`max_parallel_flush_jobs`, async apply tick budgets, merge seen-key spill and cap)
and a small-host checklist.

## Behavior Summary

| Feature | Hot rows | Cold rows |
|---------|----------|-----------|
| Supported `SELECT` shapes | Yes | Yes, through `KoldMergeScan` |
| Planner column statistics (`ANALYZE`) | Yes | With `koldstore.analyze_table()` (refreshed by the maintenance worker as the table changes); otherwise row counts and cold min/max only |
| Primary key enforcement | Yes | Yes (the insert guard refuses a key that exists hot or cold; reads return the newest version) |
| `UNIQUE` (non-PK) | Yes | Yes (write guard, including partial and expression indexes) |
| Foreign keys | Yes | Yes (outbound, inbound, managed or not; onto the PK or a non-PK unique key) |
| PostgreSQL custom indexes | Yes | No |
| pgvector index search | Yes | No |
| ParadeDB/BM25 index search | Yes | No, unless separately indexed |
| Vector column value | Yes | Yes (`vector(n)` flushes and hydrates losslessly) |
| Exact vector scan | Yes | Yes; slower, narrow scans recommended (segment skipping for plain `ORDER BY ... LIMIT k`) |
| Approximate vector search | Yes, through pgvector | Future Kalam sidecar index |
