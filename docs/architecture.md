# Architecture

For commands and examples, see the [SQL reference](usage.md).

This document describes the current design and its operational limits. The
extension records keys and operations, not complete row histories.

## Capture and versions

`enable()` requires an ordinary permanent table with a primary key. It creates
an AFTER ROW trigger, a table of change metadata and a typed function for
reading that table's changes. The key columns retain their PostgreSQL types,
order and collation. Composite keys are supported. An update to a primary key
records a delete for the old key and an insert for the new key.

All changes captured by one transaction share a database-wide version. On its
first captured write, the transaction increments a counter stored in a row in
`_change_tracking.state`. PostgreSQL holds the row lock until commit or
rollback. Consequently, a second writer of any tracked table must wait for the
first writer, even when they modify different tables. Long transactions and
cleanup can increase write latency. Deadlocks and serialization failures remain
possible, so applications should retry transactions when appropriate.

The counter update and change records participate in the source transaction.
Rollback removes both. A sequence alone cannot safely assign checkpoints because
sequence allocation and transaction commit can happen in different orders.
Savepoint callbacks track which subtransaction owns a version allocation.

`current_version()` returns the latest visible committed version. A consumer
using one `REPEATABLE READ READ ONLY` snapshot obtains a checkpoint and reads
changes against that same snapshot. It applies all the changes before saving
the checkpoint at the destination. A retry can repeat a batch, so destination
operations should be idempotent.

## Reading changes

`tracked_relations` maps a tracked table to its generated `changes_<id>`
function. The function returns the original key columns, `change_version` and
`change_operation`. It consolidates events newer than the supplied checkpoint.

| Events since checkpoint | Result |
| --- | --- |
| Insert, then update | I |
| Update, then delete | D |
| Insert, then delete | No row |
| Delete, then insert | U |

A consumer that has already observed the insert sees a later update as U.
A consumer that has already observed a delete sees a later insert as I. The
returned version is the latest version for that key. A LEFT JOIN to the source
table retains deleted keys while returning NULL for their current values.

`min_valid_version(table)` identifies the oldest checkpoint that can be used
for that activation. A generated function rejects checkpoints outside the valid
range. Disabling and re-enabling tracking creates a new activation and requires
a fresh full load. A fresh extension installation also invalidates earlier
checkpoints.

## Retention and cleanup

`configure()` sets a database-wide retention interval, initially two days.
`cleanup(max_versions)` removes up to that many complete versions across all
tracked tables and advances the minimum valid version in the same transaction.
The original data is untouched. Readers with an older snapshot see the older
metadata and boundary through MVCC.

The first cleanup transaction that sees a committed version records the
observation time. Retention is measured from that time, so a version may be
kept longer than configured. The cleanup transaction does not start the clock
for its own uncommitted writes. Forcing deferred constraints to run early does
not alter the retention clock.

Cleanup takes the state-row lock also used by writers. Use bounded calls in
separate transactions and schedule enough batches to keep up with the write
rate. Cleanup is manual or externally scheduled. The extension does not start
workers or require pg_cron.

## Permissions and unsupported operations

`_change_tracking` stores internal metadata with restricted access. The public
schema is `change_tracking`. Administrative configuration and cleanup require
superuser privileges. Reading changes is subject to authorization on the source
table. Deleted keys can reveal information even after the source rows disappear.
Tables with row-level security are rejected.

TRUNCATE and incompatible DDL on tracked tables are rejected. Disable tracking
before changing the table identity or primary key. Partitioned tables and
primary-key columns named `change_version` or `change_operation` are currently
unsupported. `DROP EXTENSION` removes tracking objects while retaining source
tables.

## Tests

`make installcheck` runs SQL regression tests and the specs in `specs/`. The
specs control the order of operations in multiple sessions to exercise writer
serialization, rollback, same-key updates and cleanup with a concurrent reader.
