# SERIALIZABLE reads of cold data (design note)

Status: proposed, nothing built. Date: 2027-01-01. Checked on a scratch server the
same day (see "Results of the checks"): no anomaly was reproduced; the proposal
below is probably more than is needed. The wider matrix (2027-01-02, see "Wider
matrix") found no anomaly either, but found that concurrent SERIALIZABLE writers
of cold rows fail with `40001` almost every time, through koldstore's own
`pending_cold_masks` index. That, not a missing lock, is what blocks lifting the
refusal now. A scratch test build (2027-01-02, see "Test build") read the masks without
predicate locks: no case changed outcome and the mask-made false conflicts went away;
what is left is the table's own primary-key page on small tables.

## Results of the checks (2027-01-01)

Scratch PostgreSQL 18 with koldstore `edc6ea7cc7` (the failpoints build),
`koldstore.reject_serializable_cold_reads = off`,
`koldstore.hydrate_on_write = on`. Table `acct (id bigint PRIMARY KEY, bal int)`
with two rows, flushed so both are cold only (no live heap tuples), plus a plain
table `side`. Each case ran on the managed table and, as a control, on a plain
table with the same steps. Two psycopg sessions, `SERIALIZABLE` unless noted.

| Case | Plain table | Managed table |
|---|---|---|
| Write skew: each reads `sum(bal)` (cold), each updates a different cold row | T2 `40001` at commit | T2 `40001` at its `UPDATE` |
| Same, each reading the other's row by primary key | T2 `40001` at commit | T2 `40001` at its `UPDATE` |
| T1 only reads a cold row by key and writes `side`; T2 reads `side` and updates that cold row | T2 `40001` at commit | T2 `40001` at commit |
| T1 reads a row by key while it is hot; a flush moves it to cold; T2 updates it, each writing what the other read | T2 `40001` at commit | T2 `40001` at its `UPDATE` (`concurrent delete`, see below) |
| Write first: T2 updates a cold row and commits; T1 (older snapshot) then reads the old value through an index on `bal`, and writes what T2 read | T1 `40001` | T1 `40001` (pivot, during write) |
| Check 2: a `REPEATABLE READ` / `SERIALIZABLE` transaction reads, another session changes a cold row and a flush publishes a newer segment, the first reads again | | both reads return the same rows, at both levels |

Why the conflicts are caught although cold rows take no lock:

- **Every read of a managed table also runs its hot side**, through the heap or
  one of its indexes, and that access takes ordinary SIREAD locks: a relation
  lock for a sequential scan, index page locks for an index scan. A B-tree page
  lock covers the key range searched, including keys that are not in the heap,
  so a lookup of a cold key locks the page where that key would be. T1's locks in
  the write-first case: pages of `acct_bal_idx`, `side_pkey`,
  `pending_cold_masks_table_idx` and koldstore's catalog indexes, and the
  mirror relation.
- **Every change to a cold row re-enters the heap with its old values first.**
  Hydration inserts the cold row into the heap and every index before the
  statement changes it, so the insert lands on the index pages, or in the
  relation, that a reader's hot-side access locked. That is point 1 and point 3
  above: the reader's lock is not on the row's old TID but on the index page or
  relation the copy goes into. PostgreSQL moves page locks when an index page
  splits or is deleted (`PredicateLockPageSplit`, `PredicateLockPageCombine`).
- **Write first** was caught as well. The reader's snapshot reads the old
  version from the cold segment, and its visits to the writer's tuples (the
  hydrated copy in the heap, and the mask row) record the conflict out.

A side effect found on the way: a transaction at `REPEATABLE READ` or
`SERIALIZABLE` whose snapshot is older than a flush, and which then updates a row
that flush moved to cold, fails with `40001 could not serialize access due to
concurrent delete`, because the flush deleted the heap tuple its snapshot sees.
That is safe (it can be retried), but it is a failure a plain table would not
give, and it is not documented.

What this means for the proposal:

- Part A (relation-level locks) is probably unnecessary: the hot side's own
  locks already cover the places a hydrating write lands. It would add false
  conflicts for no gain, unless the wider tests below find a read path that
  skips the hot side.
- Part B holds, and it is not the only route: the hydrated heap copy also records
  the conflict out.
- Check 2 holds: cold reads use the transaction's snapshot, across a flush.

Before lifting the refusal, test the shapes these cases did not cover:

- reads whose hot side is not executed, or runs an access path that the
  hydrated copy does not touch (a partial index; an index on an expression;
  `TABLESAMPLE`; the `SYSTEM_ROWS` sub-query; wrapped sources of `INSERT ...
  SELECT`; reads through views and functions);
- partitioned parents and user-scoped tables;
- cold-row writes that do not hydrate (`purge_where`, which requires
  `READ COMMITTED` today; `TRUNCATE`; `import` and `restore_from_dump`);
- a reader and writer on either side of a compaction or `rewrite_cold_segments`;
- many rows and keys, so index pages split between the read and the write;
- a rate comparison of `40001` failures against a plain table.

If those pass, the change is to turn `koldstore.reject_serializable_cold_reads`
off by default, document the flush `concurrent delete` failure, and add the cases
above to the e2e suite. The probe used here (a two-session psycopg script) is not
in the repository; those e2e tests would replace it.

## Wider matrix (2027-01-02)

Scratch PostgreSQL 18 with koldstore `4579895add` (no failpoints),
`reject_serializable_cold_reads = off`, `hydrate_on_write = on`. Managed tables had every
row cold (`table_status`: 0 hot rows) before each case; each case also ran on a plain table.
Two psycopg sessions (the probe, `matrix.py`, is in the session scratchpad, not in the
repository).

Read first: T1 reads x through the shape; T2 reads y; an optional step runs in between;
T2 changes x; T1 writes y; both try to commit. Write first: T1 takes its snapshot; T2
reads y, changes x and commits; T1 then reads x through the shape (the old value) and
writes y. Either way one of them must fail.

| Shape | Read first (plain / managed) | Write first (plain / managed) |
|---|---|---|
| Partial index (`bal >= 100`, the write moves the row out of it) | T2 `40001` at commit / same | T1 `40001` at its write / same |
| Index on an expression (`bal * 2`) | same as above | same as above |
| `TABLESAMPLE BERNOULLI (100)` | same | same |
| `TABLESAMPLE SYSTEM (100)` | same | same |
| `TABLESAMPLE SYSTEM_ROWS (100)` (the sub-query path) | same | same |
| Source of `INSERT ... SELECT` (wrapped) | same | same |
| View | same | same |
| SQL function; PL/pgSQL function | same | same (PL/pgSQL) |
| Partitioned parent, both leaves managed (sum; key read) | same | same (sum) |
| User-scoped table (`table_type => 'user'`, `koldstore.user_id` set) | same | same |
| `TRUNCATE` as T2's write | T2 waits for T1, then `40001` at the `TRUNCATE` / same | |
| `compact_table` between the read and the write (2 segments into 1; key read and sum) | T2 `40001` at commit / same | |
| `rewrite_cold_segments` between (nothing to rewrite, so a no-op here) | same | |
| 3000 rows; 1500 other rows changed (hydrated) between, the primary key grows to 15 pages; key read and range read | same | |

Controls: the partial-index, `SYSTEM_ROWS` and write-first sum cases at `REPEATABLE READ`
commit both transactions on both tables, so the harness does see an anomaly when one
happens. A `SERIALIZABLE READ ONLY DEFERRABLE` reader of cold data waits for the open
serializable writer, as on the plain table, then returns the right sum and is not cancelled.

Not covered: `purge_where` (it requires `READ COMMITTED`, so it is outside SSI's
guarantee by construction), `import_table` and `restore_from_dump` (administrative,
not run concurrently with serializable readers here), a Spock mesh, parallel query.

### The blocker: false `40001` between hydrating writers

The rate comparison ran 60 rounds of two serializable transactions, each reading one random
cold key and updating another, none depending on the other. Plain table: 59 rounds both
commit, 1 fails. Managed table: every round fails (`Canceled on identification as a pivot,
during write`, at T2's `UPDATE`). Narrowing it down, 20 rounds each:

| Variant | Managed |
|---|---|
| Read a key, update another (cold rows) | 20 of 20 fail (plain: 1) |
| Same with every row hot (no hydration) | 0 fail |
| Read cold keys, write only a plain table (no hydration) | 0 fail |
| No reads at all, each updates a different cold key | 20 of 20 fail |
| Same over 20000 rows, keys on different primary-key pages | 20 of 20 fail (plain: 0) |

So hydration alone makes any two concurrent serializable writers of cold rows conflict. One
hydration takes SIREAD locks on koldstore's own tables (a page of
`pending_cold_masks_table_idx`; `cold_segments` as a whole relation; pages or tuples of
`manifest`, `schemas`, `storage`, `async_mirror_state`, `cold_segment_index` and their
indexes; the mirror's primary key) and then inserts a row into `pending_cold_masks`. Each
hydrator therefore writes the mask index page the other has read, which SSI sees as a
dependency cycle. The table's own primary-key page adds the same pattern when the two keys
share a leaf page (hydration inserts an index entry where a plain `UPDATE` would be a HOT
update), but the 20000-row variant shows the mask index is enough on its own.

Today this does not reach users: with the default `reject_serializable_cold_reads = on`, a
SERIALIZABLE statement does not hydrate at all (it is refused).

### What this means

- No anomaly in any shape: the hot side's SIREAD locks and the hydrated copy cover every read
  path tried, so Part A (relation-level locks) is not needed, as the first checks suggested.
- The refusal cannot be lifted yet: concurrent serializable writes to cold rows would fail
  almost always. The fix is to keep koldstore's internal bookkeeping out of SSI, so the mask
  insert finds no reader to conflict with. (An earlier version of this note suggested reading
  the masks with a non-MVCC snapshot. That is wrong: a mask must follow the reader's MVCC
  snapshot, becoming visible exactly when its hydration does. See "Test build" for what
  works, and for the check that the mask lookup is not how a reader's conflict is found.)
- Then, as planned: turn the refusal off by default, document the flush `concurrent delete`
  `40001`, and move these cases into the e2e suite.

## Test build (2027-01-02)

A scratch build of `e30a34f85d`, never committed, changed only `cold_masks.rs: load`: instead
of the SPI query it opens `koldstore.pending_cold_masks`, scans it with `SnapshotAny` (heapam
takes no predicate locks and does no conflict-out check for a non-MVCC snapshot) and keeps a
tuple only if `HeapTupleSatisfiesVisibility` passes against the active snapshot, under a share
lock on its buffer. What a reader sees is unchanged; what SSI sees of the read is gone. A
smoke test showed no SIREAD lock on the mask table or its index, the transaction's own new mask
visible to it, and a deleted cold row still hidden after its delete committed.

Same scratch setup and probes as above:

| Check | Before | Test build |
|---|---|---|
| The whole wider matrix, read first and write first | one side `40001`, as on a plain table | identical, case for case |
| Two writers, different cold keys, no reads (200 rows) | 20 of 20 fail | 0 of 20 |
| T1 reads cold key 10, T2 changes key 19000 (20000 rows) | T2 `40001` (plain: both commit) | both commit |
| T1 reads cold key 10, T2 changes a key of another managed table | T2 `40001` (plain: both commit) | both commit |
| Read one cold key, update another (200 rows) | 20 of 20 fail | 20 of 20 fail |
| Same over 20000 rows | | 1 of 20 (plain: 0) |
| Rate comparison (200 rows, 60 rounds) | 60 fail (plain: 1) | 60 fail |

### Findings

- The mask lookup's SSI footprint is not needed for correctness. Part B assumed that a reader
  visiting the writer's invisible mask tuple is how "write first" is caught for cold rows. With
  that visit taking no part in SSI, every write-first case still failed: the reader's scan
  meets the writer's hydrated heap copy (or its index entry) and PostgreSQL records the
  conflict out there, as on a plain table. Part B is not needed; the mask table can stay out
  of SSI entirely.
- The mask table was the cause of the cross-key and cross-table false conflicts: the SPI query
  locked whole index pages of `pending_cold_masks_table_idx`, which every table's masks share.
- The false conflicts left come from the table's own primary-key index. A hydration inserts the
  key into every index of the table, where a plain `UPDATE` of a hot row is usually a HOT update
  with no index insert. A reader of cold key A holds a SIREAD lock on A's leaf page; a writer
  hydrating key B on the same page writes into it. With 200 rows every key shares one leaf, so
  any cold read and cold write conflict; at 20000 rows it is about one round in twenty. This is
  PostgreSQL's page granularity, not koldstore bookkeeping: it shrinks with table size, and it
  is the residue lifting the refusal has to accept (or what "Later: finer locks" would address).
- The test change is not shippable: it scans the whole mask table on every cold read. A real
  version has to find the table's masks through `pending_cold_masks_table_idx` without a
  predicate lock: an index scan with `SnapshotAny` and the same per-tuple visibility check, or
  `systable_beginscan` with a non-MVCC snapshot followed by the check.

### Next steps

1. Build the indexed, lock-free mask lookup, with e2e cases for the false conflicts it removes
   (different cold keys; unrelated key; another managed table). Built on branch `perf/lock-free-mask-lookup`:
   `cold_masks.rs: scan_masks` uses `systable_beginscan` on `pending_cold_masks_table_idx` with
   `SnapshotAny` and checks each tuple against the active snapshot;
   `tests/e2e/dml/serializable_masks.rs` has the two false-conflict cases (both fail on the old
   lookup) and a write-skew case in both orders that must still fail. Found while testing: with
   `koldstore.hydrate_fence_mirror` on, a hydration holds the database's apply lock to the end of
   its transaction, so hydrating transactions in one database run one after another, at every
   isolation level.
2. Check the catalog reads a hydration makes (`cold_segments` is SIREAD-locked as a whole
   relation): they only matter when a flush, compaction or catalog change itself runs at
   `SERIALIZABLE`, for example with `default_transaction_isolation = serializable`.
3. Rerun this matrix and the rate comparison on tables of realistic size, then decide on
   turning `reject_serializable_cold_reads` off by default.

## Problem

A `SERIALIZABLE` transaction that reads cold data of a managed table is refused
by default (`koldstore.reject_serializable_cold_reads = on`,
`txn_writes.rs: enforce_serializable_policy`). With the setting off it runs, but
without PostgreSQL's guarantee: cold rows are Parquet, not heap tuples, so
reading them takes no SSI predicate (SIREAD) lock, and no write can be found to
conflict with the read. Two transactions can each read cold rows, each write
something the other read, and both commit (write skew) where a plain table would
fail one of them with `40001`.
(That was the expectation when this note was written; the checks above did not
reproduce it.)

The same gap limits `koldstore.hydrate_on_write` and `SELECT ... FOR UPDATE`
over cold rows, which are allowed under `SERIALIZABLE` only with the setting off.

Goal: make `SERIALIZABLE` over managed tables as safe as over plain tables, so
that the refusal can go. Serialization failures may be more frequent than on a
plain table (coarser locks), never fewer than needed.

## How SSI finds a conflict, and what koldstore was expected to break

PostgreSQL's SSI records a read-write (rw) antidependency between two concurrent
serializable transactions in one of two ways:

- **Read first, write later ("conflict in").** The reader holds SIREAD locks on
  what it read (tuple, page or whole relation). The writer's `heap_insert`,
  `heap_update` and `heap_delete` call `CheckForSerializableConflictIn`, which
  finds the reader's lock. A relation-level SIREAD lock is checked by every write
  to that relation.
- **Write first, read later ("conflict out").** The reader visits a heap tuple
  whose `xmin` or `xmax` belongs to a concurrent serializable transaction (an
  insert it cannot see, or a delete or update of the version it does see);
  `HeapCheckForSerializableConflictOut` records the conflict.

koldstore breaks each in its own way:

1. **Cold reads take no lock**, so a later write never finds the reader.
2. **A logical change to a cold row is not linked to the row it changes.**
   Hydration copies the cold row into the heap as a new tuple and the statement
   then updates or deletes that copy. A reader that read the cold version visited
   no tuple the writer touched, so conflict out cannot fire from the row itself.
3. **Flush moves rows out of the heap.** The flush worker deletes hot tuples
   (`koldstore-flush/src/cleanup.rs`, `DELETE FROM ONLY {table} ... USING
   removed_mirror`) once their mirror rows are in a segment. A reader that read a
   row while it was hot holds a tuple-level SIREAD lock on a TID that the row no
   longer lives at. When a later writer hydrates the now-cold row and changes it,
   the write lands on a new TID, and the reader's tuple lock does not cover it.
   This already affects hot-only reads of any managed table that has been
   flushed, not only reads that reach cold data.

Point 3 rules out "lock the cold part only": a fix has to cover every
`SERIALIZABLE` read of a managed table.

## Proposal (written before the checks)

### A. Relation-level SIREAD lock on every serializable read of a managed table

When a `SERIALIZABLE` transaction reads a managed table, call
`PredicateLockRelation(heap, snapshot)` on the table's heap (each managed leaf for
a partitioned parent). Then every later write to the heap by a concurrent
serializable transaction, including the insert of a hydrated copy, finds the
lock, whatever TID it writes. This closes points 1 and 3 for "read first".

Where:

- In the merge scan's begin (`merge_scan/pg.rs`), for reads where cold data can
  contribute.
- In an `ExecutorStart` hook (koldstore already has executor hooks) for every
  plan that reads a managed relation without a merge scan: exact-key lookups
  served from the heap, tables whose cold side is empty, the hot-only plans of
  `FOR UPDATE` under hydrate-on-write. The range table and the plan's scanned
  relations give the list.
- Only under `SERIALIZABLE`. `PredicateLockRelation` already does nothing for
  other isolation levels and for a read-only transaction whose snapshot is known
  safe (`SerializationNeededForRead`), so `READ ONLY DEFERRABLE` costs nothing.

PostgreSQL itself takes a relation-level SIREAD lock for every sequential scan,
so this is the granularity a plain table gets for a full scan. It is coarser than
a plain table's index lookup: an exact-key read of one row conflicts with any
concurrent serializable write to the table. That is the price of phase 1.

Writes by non-serializable transactions, including the flush, compaction,
rewrite and applier workers, never create SSI conflicts in PostgreSQL either, so
they need nothing. The flush deleting hot tuples is not a logical change, and
point 3 is handled by the relation lock rather than by the flush.

### B. Conflict out for cold rows through `pending_cold_masks`

*Superseded by the test build (2027-01-02): write first is caught through the hydrated heap
copy without the mask tuple, so this part is not needed, and the mask table should stay out
of SSI instead.*

Every hydration records the key in `koldstore.pending_cold_masks` in the
hydrating transaction (`cold_masks.rs: record`). So every logical change to a
cold row, by hydrate-on-write, `update_row`, `delete_row`, `hydrate_pk`,
foreign-key actions or upserts, leaves a heap tuple in that table with the
writer's `xmin`. A cold read already loads the table's masks
(`cold_masks.rs: load`, `SELECT ... FROM koldstore.pending_cold_masks WHERE
table_oid = $1`) through SPI in the reader's transaction and snapshot. If that
query visits the writer's mask tuple, which it cannot see, PostgreSQL's heap
visibility check records the conflict out: "write first" is caught for cold rows
without new code.

This has to be made a guarantee rather than a side effect:

- The mask load must run for every cold read under `SERIALIZABLE`, never be
  skipped by a cache or a "no masks" shortcut, and must scan all of the table's
  mask rows (a `table_oid` index scan is fine: it visits every tuple with that
  `table_oid`, visible or not).
- A mask removed by a flush (`forget_flushed`) is a deleted tuple that vacuum
  cannot remove while the reader's snapshot is older, so it is still visited.
- `purge_where` writes its delete markers straight into the mirror, not through
  a mask, but it requires `READ COMMITTED`, so it is never a serializable writer.
  It must keep refusing `SERIALIZABLE` (or record masks too if that is lifted).

Writes that never touch a cold row (inserting a new key, changing a hot row) are
heap writes that a reader's hot child scan visits as on a plain table.

### C. Lift the refusal

With A and B in place, `enforce_serializable_policy` and the `SERIALIZABLE`
branches of hydrate-on-write (`hooks/hydrate_on_write.rs`) stop refusing.
`koldstore.reject_serializable_cold_reads` stays as an emergency switch, default
off, and the limitations page and the compatibility matrix change with it.

## Things to verify before building

- **Cold reads are snapshot-consistent.** A serializable reader must read the
  cold version its snapshot sees, also when a flush publishes a newer segment
  during the transaction. `REPEATABLE READ` cold reads are already supported,
  which suggests the manifest is read through the snapshot; confirm, including
  for a segment set cached across statements.
- **Every cold-changing write goes through the heap or a mask.** Check `TRUNCATE`
  (PostgreSQL's own `TRUNCATE` of the heap runs `CheckTableForSerializableConflictIn`),
  `import`/`restore_from_dump`, `swap_key_column_names` and the rename helpers,
  and the reconciler used in a Spock mesh, and require `READ COMMITTED` for any
  that does not.
- **The mask load really visits invisible tuples.** Prove it with the test below
  rather than assume it; if the SPI path is not covered, the fallback is for the
  cold read to call `CheckForSerializableConflictOut(masks_rel, xmin, snapshot)`
  itself for each mask tuple it skips as invisible.
- **Parallel workers.** `PredicateLockRelation` from the leader covers the
  workers; check koldstore's helper threads never read on their own snapshot.
- **Partitioned parents.** Lock each managed leaf the plan reads, not the
  parent.

## Tests

SQL-level cases cannot interleave two sessions, so these go in e2e, two clients
each, all on tables with cold data:

- Write skew over cold rows: T1 and T2 each read the sum of cold rows, each
  hydrates and updates a different cold row, both try to commit. One gets
  `40001` (read-first ordering, via A).
- The same with the writer committing before the reader reads (write-first
  ordering, via B).
- A row read while hot, flushed, then hydrated and changed by the other
  transaction: still one `40001` (point 3).
- Exact-key read served from the heap without a merge scan: still locked.
- Partitioned parent: conflict through a leaf.
- No false success: every case also run under `REPEATABLE READ`, where both
  commit, to show the test would catch a missing lock.
- `READ ONLY DEFERRABLE` reads of cold data run and are never cancelled.
- Cost: a point-read-heavy serializable workload on a managed table against the
  same on a plain table, to measure the extra serialization failures from
  relation-level locks.

## Later: finer locks

The relation lock makes any serializable write to a managed table conflict with
any serializable read of it. If that proves too coarse, locks could be taken at
a finer grain for reads that are narrow:

- For a read by exact primary key, a tuple- or page-level lock does not work
  (point 3: the row can move). One option is a lock on a synthetic target derived
  from the key, for example a page-level `PredicateLockPage` on a reserved block
  number computed from a hash of the key, with every write of that key (hot or
  hydrated) calling `CheckForSerializableConflictIn` on the same synthetic block.
  This needs care: PostgreSQL promotes page locks to the relation after
  `max_pred_locks_per_page` and may treat block numbers past the end of the heap
  oddly, so it is a research item, not a plan.
- Range reads would need key-range targets, which PostgreSQL's predicate lock
  manager has no notion of for heaps.

Neither is needed for correctness.

## Not proposed

- **Keep refusing.** Simple and safe, but `SERIALIZABLE` applications cannot use
  managed tables at all once data is cold.
- **Validate cold versions at commit.** Re-reading what a transaction read and
  failing if it changed is optimistic concurrency, not SSI: it cannot see
  dangerous structures made of three transactions, and it would need the read
  set kept for the whole transaction.
