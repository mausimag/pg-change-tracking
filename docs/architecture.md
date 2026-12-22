# Architecture

A checkpoint answers one question for a destination. Which changes has it
already applied? Each destination saves its own version. The extension assigns
one version to all tracked changes in a source transaction.

## Capture

Choose one path for a table. Both paths write the same kind of change record.

```mermaid
flowchart TD
    W["INSERT, UPDATE or DELETE"] --> T["AFTER ROW trigger"]
    T --> S["Source commit publishes rows and changes"]
    W --> C["Source commit writes WAL"]
    C --> L["Logical slot and pgoutput"]
    L --> E["External consumer commits a batch"]
    S --> M["Change records and visible version"]
    E --> M
    M --> R["Read changes since checkpoint"]
    R --> D["Apply batch and save checkpoint"]
```

### Triggers

The first tracked write updates a counter in `_change_tracking.state`.
PostgreSQL holds the row lock until commit or rollback. Other tracked writers
wait, even on unrelated tables. Long transactions and cleanup can extend that
wait. Applications may need to retry deadlocks or serialization failures.

Why serialize writers? Suppose a sequence gives Alice version 41 and Bob
version 42. Bob commits first. A reader saves 42 before Alice commits and
will never ask for 41 again. The lock prevents that gap. Rollback also undoes
the counter update. Savepoint callbacks track which subtransaction allocated
the version.

### Logical decoding (experimental)

A publication selects the source tables. A persistent replication slot keeps
the write-ahead log (WAL) needed by the external consumer. The consumer reads
committed transactions in order and stores their changes in batches. Source
writers never take the tracking counter lock on this path.

The consumer commits the change records, visible version and WAL position
together before acknowledging the slot. The WAL position (LSN) tells the
consumer where to resume. Applications save the **version** returned by
`current_version()`. A source commit can be newer than that version, so a
join may already show a later value.

A stopped consumer can cause WAL to accumulate. Losing the slot can require
a new full load. [Setup and recovery](../experimental/logical/README.md)
are separate from the trigger workflow.

## Reading changes

Each tracked table has a private `_change_tracking.track_<id>` table and a
public `change_tracking.changes_<id>(checkpoint)` function. Primary keys keep
their column order, types and collations. Changing a key records a delete
for the old key and an insert for the new one.

The function combines events **after** the checkpoint and returns the latest
version for each affected key. The same history can yield different answers
for two destinations.

| Events since checkpoint | Result |
|---|---|
| Insert, then update | I |
| Update, then delete | D |
| Insert, then delete | No row |
| Delete, then insert | U |

For example, a destination that already copied the insert sees only the later
update. A destination that missed both sees an insert. See the [SQL example](usage.md#try-it-in-psql).

## Retention

Cleanup locks the counter and removes complete versions across all tables.
It advances the oldest valid checkpoint in the same transaction. Readers
already using an older snapshot still see the corresponding records and
boundary. An expired checkpoint requires a [fresh copy](usage.md#recover-from-an-invalid-checkpoint).

Metadata retention and slot retention are independent. Running
`change_tracking.cleanup()` cannot release WAL held by a stalled slot.

## Table restrictions

Use permanent, ordinary tables with a primary key. Partitioned tables, row-level
security and key columns named `change_version` or `change_operation` are
unsupported. Disable tracking before changing a table's identity or primary key.

Trigger capture rejects `TRUNCATE` and incompatible DDL. The logical consumer
can detect them after commit and invalidate synchronization. Dropping the
extension removes tracking objects and leaves the source tables intact.
