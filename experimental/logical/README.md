# Logical decoding (experimental)

This directory contains the standalone C program that reads committed
changes from PostgreSQL and writes tracking metadata back to the database.
It runs separately from the extension. If you use [triggers](../../docs/usage.md),
you can skip this directory entirely.

Use this path to evaluate asynchronous capture. A source transaction can
finish before its changes appear in `changes_<id>()`. The consumer must keep
running for tracking to advance. Monitor retained WAL even when it is stopped.

See the [capture diagram](../../docs/architecture.md#capture) and
[benchmark results](benchmarks.md).

## Components

- `change_tracking.enable_logical(regclass)` registers a table and creates the
  existing typed `changes_<id>` function and auxiliary metadata table without
  installing row triggers. The registration also stores the published-column
  baseline in `_change_tracking.logical_columns`; `_change_tracking.logical_state`
  stores the checkpoint and slot identity.
- `pgct_logical_consumer` is a single executable with `bootstrap` and `stream`
  modes. `stream` uses one replication connection (`replication=database`,
  `COPY BOTH`, `PQgetCopyData`/`PQputCopyData`) and one SQL connection in
  `synchronous_commit=on`. A reader thread parses and validates the stream and a
  writer thread applies batches, allowing protocol parsing and SQL work to
  overlap.
- `prepare_example.sql` is a minimal preparation example.
- `tests/` contains the functional, failure, initial-load, and idle/memory
  checks. `benchmark.sh` runs the timed comparison and
  `sustained.sh` measures visibility lag at a configurable write rate.

## Build and cluster setup

Run the commands from the repository root inside the development container.

```bash
make
make install
make logical-consumer
make check-format
make installcheck
```

The extension is still version `0.0.1`. Run this only in a disposable
PostgreSQL 18 cluster. The validated test cluster used:

- `wal_level=logical`
- `max_replication_slots=8`
- `max_wal_senders=8`
- `track_commit_timestamp=off`
- `max_slot_wal_keep_size=8GB` for the sustained runs
- a local Unix socket and `--auth-local=trust`, no passwords in code or logs

Prepare the database before the slot:

```bash
psql -d mydb -f experimental/logical/prepare_example.sql
```

The publication must be explicit (`CREATE PUBLICATION ... FOR TABLE ...`), not
`FOR ALL TABLES`, must publish insert/update/delete/truncate, and must publish
all columns initially. Bootstrap and stream startup reject row filters.
Do not alter publication membership or filters while streaming. Startup
validation cannot recover changes omitted by a filter during a live session. Tables must have a primary key and
`REPLICA IDENTITY DEFAULT`. Generated columns, RLS, partitioning, and dynamic
publication changes are outside this prototype.

## Bootstrap and stream

`bootstrap` creates the logical slot with `EXPORT_SNAPSHOT`, keeps that
replication connection idle, imports the snapshot in a `REPEATABLE READ` SQL
transaction, executes the load SQL file, and persists the initial checkpoint,
stable identity, consistent point, and commit/end LSN in one transaction. If
anything fails before that commit, it drops only the slot it just created and
rolls back the load. It refuses to adopt an existing slot or rebuild over an
existing logical state.

```bash
experimental/logical/pgct_logical_consumer bootstrap \
  --conninfo "host=/tmp/pgct-sock port=55432 user=postgres dbname=mydb" \
  --slot pgct_example_slot --publication pgct_example_pub \
  --load-sql /path/to/initial-copy.sql

experimental/logical/pgct_logical_consumer stream \
  --conninfo "host=/tmp/pgct-sock port=55432 user=postgres dbname=mydb" \
  --slot pgct_example_slot --publication pgct_example_pub
```

`/path/to/initial-copy.sql` is executed under the exported snapshot and may
contain the initial copy/write of the destination state; it must not contain
transaction control. The initial checkpoint is the extension's activation
version, and `last_applied_commit_lsn`/`last_applied_end_lsn` start at the
consistent point.

## Applying events

For each source transaction the consumer extracts original typed primary-key
values from `pgoutput`, preserving key order from the primary index (INCLUDE
columns ignored), type OIDs, typmods, and native key equality/collation for
primary-key changes. Events are written to the existing
`_change_tracking.track_<id>` tables as `I`, `U`, or `D` with the transaction's
single version and a per-transaction order. A primary-key change emits a `D`
for the old key and an `I` for the new key in the same version. Updates use
`D`/`I` only when the protocol supplies an old key and native comparison finds
a change.

SQL values are sent as typed array parameters (no SQL value concatenation and
no key-as-JSON). Event rows are flushed progressively in bounded chunks
(`EVENT_CHUNK_MAX=2000` events) so a large transaction does not accumulate all
rows in RAM. Completed source transactions are batched into one durable
destination transaction (up to `BATCH_MAX_TX=20000` source transactions or
`BATCH_IDLE_MS=5` ms of stream inactivity; a single transaction with at least
`BATCH_LARGE_EVENTS=1000` events is committed at its own boundary). Each source
transaction still receives exactly one version, its events and progress are in
the same SQL application transaction, and no partial source transaction is
visible. The destination commit is durable (`synchronous_commit=on`). Feedback
`write/flush/apply` is sent only after that commit and only up to the durable
`end_lsn`.

Within each source transaction the order is: `INSERT -> I`; `UPDATE` without
old key `-> U`; `UPDATE` with an old key compares the whole primary key, equal
`-> U`, changed `-> D old + I new`; `DELETE -> D`; byte/format/type/identity
mismatches stop with a diagnostic. `Type` and `Origin` messages are parsed and
ignored. `TRUNCATE`, unsupported message types, and incompatible `Relation`
messages roll back the pending batch, mark `logical_state.status='invalid'`
with a reason, and stop without advancing feedback or the checkpoint. A new
bootstrap/full load is then required.

## Recovery and slot safety

- On startup the consumer verifies cluster system identifier, database OID and
  name, slot name/type/plugin/database, publication table/column baseline,
  persisted state status, state version/checkpoint agreement, and that the
  slot's `confirmed_flush_lsn`/`restart_lsn` are not ahead of the durable
  checkpoint. Missing, invalid, incompatible, or active slots fail explicitly
  without deleting or advancing unknown resources.
- `Begin.final_lsn` is the transaction's final/commit LSN and must equal
  `Commit.commit_lsn`. Redelivered transactions whose `commit_lsn` is at or
  below `last_applied_commit_lsn` are parsed but do not consume a version or
  insert events; their `end_lsn` is checked against the durable end position.
- The persistent start LSN for feedback is `end_lsn`; the last durable
  `commit_lsn` and `end_lsn` are stored separately as `pg_lsn`.
- A crash before destination `COMMIT` rolls back the batch; restart reapplies
  it once. A crash after `COMMIT` before feedback leaves the slot behind the
  durable checkpoint; restart rereads the checkpoint and skips the redelivered
  transaction without duplicating events or versions. Connection loss during
  `COMMIT` is resolved by restarting and rereading `logical_state` for the same
  reason.
- Keepalive replies use the last durable position, never the keepalive WAL end.
  Only keepalives requesting an immediate reply (or the periodic 1-second
  status update and post-commit notifications) trigger a status update to avoid
  a keepalive feedback storm.

For fault-injection tests only:
`PGCT_CONSUMER_TEST_CRASH=before-commit` exits with code 77 after staging the
batch but before `COMMIT`; `PGCT_CONSUMER_TEST_CRASH=after-commit` exits with
code 77 after durable `COMMIT` and before feedback.

## Consistency semantics and limitations

The public bigint checkpoint is the last applied version, not the WAL LSN,
transaction ID, or client clock. Reading changes uses the existing
`changes_<id>(checkpoint)` functions and is atomic with the consumer's batch
commit. As in the synchronous design, a `LEFT JOIN` to the source table can see
a value newer than the saved checkpoint, including while the consumer is
behind. Convergence is eventual: after draining the queue, source and
destination states were verified in both directions with `EXCEPT`.

The prototype stores keys and operations, not full row images. Exact
per-version row images are not available; if the application requires an exact
historical image at each checkpoint, stop and reconsider before integrating
because keys alone cannot reconstruct prior non-key values. Consumer clients
use independent checkpoints; only one consumer may hold the slot at a time.

Not implemented or out of contract: streaming in-progress transactions,
two-phase decoding, new output plugins, internal background workers, preload
requirements, Kafka, dynamic publication changes, RLS, partitioning, and
automatic metadata cleanup. Use the existing manual `change_tracking.cleanup()`
(optionally scheduled externally with `pg_cron`). `disable()` on a logical
relation should only be used after its slot is no longer needed, because
disabling removes the registration while the slot still exists.

## Validation commands

Run with the disposable container connection environment (`PGHOST`, `PGPORT`,
`PGUSER`; `PGDATA` for the restart test) and a fresh results directory:

```bash
PGCT_RESULTS_DIR=/results/functional-final bash experimental/logical/tests/functional.sh
PGCT_RESULTS_DIR=/results/initial-load-final bash experimental/logical/tests/initial_load.sh
PGCT_RESULTS_DIR=/results/failures-final bash experimental/logical/tests/failures.sh
PGCT_RESULTS_DIR=/results/idle-memory-final bash experimental/logical/tests/idle_memory.sh
```

The scripts save logs and raw TSVs in the results directory and remove only
their own databases, slots, and publications on exit. Their failure paths
verify explicit diagnostics, checkpoint protection, and cleanup.

For load tests, see [benchmark commands and results](benchmarks.md).
