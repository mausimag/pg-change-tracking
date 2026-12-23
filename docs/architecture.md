# Architecture

The extension has one capture path: PostgreSQL logical decoding. A checkpoint
answers one question for a destination: which changes has it already applied?
Each destination saves its own version. The consumer assigns one version to
all tracked changes in a source transaction.

## Capture pipeline

```mermaid
flowchart LR
    A[Application writes] --> B[PostgreSQL WAL]
    B --> C[Logical replication slot]
    C --> D[pgoutput]
    D --> E[External consumer]
    E --> F[Typed change records]
    E --> G[Durable checkpoint]
    E --> H[Replication feedback]
    H --> C
    F --> I[Incremental synchronization]
```

Applications write ordinary SQL to permanent tables. PostgreSQL records the
changes in the write-ahead log (WAL), and an explicit publication selects the
tracked tables. A persistent logical replication slot keeps the WAL required
by the consumer and tracks how far it has been confirmed.

`pgct_consumer` runs outside PostgreSQL and uses libpq to open one replication
connection and one SQL connection. The replication connection receives
committed transactions through the native `pgoutput` plugin. The SQL
connection writes typed primary-key change events and updates durable state.
The consumer uses `synchronous_commit = on` for that connection.

Applications never allocate tracking versions or take a global change tracking
lock. A source commit can finish before the consumer applies it.

## Transaction ordering and replay

`pgoutput` delivers committed transactions in commit order. Transactions that
do not modify tracked tables consume no version; each relevant source
transaction gets exactly one version shared by all tracked tables it changed.
Rolled-back transactions are never delivered, and savepoint rollbacks keep
only the changes that survived in the committed transaction. Source XIDs,
transaction start times and arbitrary sequence values are not used as commit
order.

Inside one source transaction, the consumer records inserts, updates and
deletes with a per-transaction order. A primary-key update emits a delete for
the old key and an insert for the new key under the same version. Updates use
an old key only when `pgoutput` supplies one and native PostgreSQL equality
finds that the key changed.

Temporary change events for a transaction are staged in bounded chunks. The
consumer batches completed source transactions and commits their typed events,
version rows, applied version, commit LSN and end LSN in one durable
transaction. Replication feedback is sent only after that commit, up to the
durable end LSN. Keepalive replies use the same durable position.

Replay is idempotent. If the consumer crashes before the destination commit,
the batch rolls back and restart applies it once. If it crashes after the
commit but before feedback, the slot redelivers transactions at or below the
durable commit LSN; the consumer verifies their end position and skips them
without allocating versions or inserting duplicate events.

## Checkpoints and consistency

The public checkpoint is a `bigint` version, not a WAL LSN, transaction ID or
clock timestamp. Reading changes uses the generated
`change_tracking.changes_<id>(checkpoint)` function, which validates the
checkpoint and returns at most one row per affected key.

The function combines events **after** the checkpoint and returns the latest
version for each key:

| Events since checkpoint | Result |
|---|---|
| Insert, then update | I |
| Update, then delete | D |
| Insert, then delete | No row |
| Delete, then insert | U |

The same history can yield different answers for two destinations. For
example, a destination that already copied an insert sees only the later
update, while a destination that missed both sees an insert.

Consistency is eventual. A `LEFT JOIN` to a source row can observe a value
newer than the saved checkpoint, including while the consumer is behind.
After the consumer drains the queue, applying `I`/`U` rows and deleting `D`
keys brings the destination to the source state.

## Failure handling

On startup the consumer verifies the cluster system identifier, database
identity, slot identity and plugin, publication table and column baseline,
registered relation schema and replica identity, state status, version
agreement and LSN ordering. It refuses to continue without an explicit
diagnostic when the slot is missing, invalidated, active, for another
database, or ahead of the durable checkpoint. It never silently recreates a
missing slot, resets a checkpoint or deletes an unrelated slot.

Publication and registration DDL is coordinated with bootstrap at command
start and validated again at command end. A publication command takes a
shared transaction advisory lock on the coordination key and compares its
target with persisted state using a fresh snapshot, so a stale
`REPEATABLE READ` or `SERIALIZABLE` snapshot cannot bypass protection of the
bound publication. Independent publications use compatible shared locks and
can run concurrently. Bootstrap holds the same key exclusively for its whole
critical window; while it or another administrative operation holds the
exclusive lock, publication DDL fails explicitly with SQLSTATE `55000` and a
retry hint instead of changing anything. The command-end event trigger still
validates internal objects, tracked relations and the bound publication
catalogs, rolling back DDL that changes row filters, column lists, published
operations, membership, rename or drop. `enable()` and `disable()` take the
exclusive coordination lock and are rejected once synchronization state
exists, keeping the tracked table set fixed. Normal reads and application DML
do not take this lock, and a stopped consumer with valid state does not block
reads.

A `TRUNCATE` message or an incompatible relation/schema message rolls back the
pending batch, marks the synchronization state invalid and stops without
advancing feedback or the checkpoint. Public read APIs reject an invalid
state with SQLSTATE `55000` and a reload hint. A fresh bootstrap and full load
are then required. A lost slot or invalidated synchronization position also
requires an explicit fresh full load; WAL cannot reconstruct changes that were
never applied to tracking metadata.

## Initial synchronization

`pgct_consumer bootstrap` creates the logical slot with `EXPORT_SNAPSHOT` and
keeps that replication connection idle while it imports the snapshot into a
`REPEATABLE READ` SQL transaction. It runs the initial load SQL under that
snapshot and persists the initial checkpoint, stable identity, consistent
point and LSNs in one transaction. Concurrent writes committed during the load
are after the snapshot and are captured later by the stream. If anything fails
before the final commit, the initial load rolls back and the consumer drops
only the slot it just created.

## Retention and WAL

Tracking metadata grows until `change_tracking.cleanup()` removes complete
versions. Retention starts only after a version is committed and has been
observed by cleanup. Cleanup removes complete versions across all tables in a
bounded batch and advances the minimum valid checkpoint atomically. An expired
checkpoint is rejected; the destination needs a fresh copy.

Metadata retention and WAL retention are independent. A stalled consumer
causes the replication slot to retain WAL even while metadata cleanup is
active. Cleanup never advances a replication slot. Run the consumer
continuously and monitor retained WAL and slot status.

## Table restrictions

Track permanent ordinary tables with a primary key and `REPLICA IDENTITY
DEFAULT`. Partitioned tables, row-level security, generated columns and key
columns named `change_version` or `change_operation` are unsupported.
Publications must be explicit, publish all columns and include insert, update,
delete and truncate; row filters and publication column lists are rejected.
Do not change publication membership or filters while streaming.

A protective event trigger blocks incompatible DDL on tracked relations, such
as dropping or renaming the table, changing its primary key, enabling
row-level security or making it unlogged. It also blocks changes to the bound
publication while synchronization state exists. Registration changes through
`enable()` or `disable()` are coordinated with bootstrap and rejected once
state exists; dropping the extension is the explicit reset path. Dropping the
extension removes tracking objects for all registered tables in the database
and leaves source tables intact.
