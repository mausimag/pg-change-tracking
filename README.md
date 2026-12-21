# pg-change-tracking

> **Prototype:** For testing and evaluation only. Not suitable for production use.

A PostgreSQL 18 extension for incremental synchronization. It records primary
keys changed by INSERT, UPDATE and DELETE and returns one consolidated result
per key since a checkpoint. It is inspired by SQL Server Change Tracking.

**Early development.** The versioning algorithm serializes writes to tracked
tables. Measure its impact before using it with a write-heavy workload.

## Installation

Build with PostgreSQL 18 server headers and PGXS installed.

```bash
make
make install
```

```sql
CREATE EXTENSION pg_change_tracking;
SELECT change_tracking.enable('public.products');
```

The table must already exist and have a primary key. Capture needs no preload,
replication slot or background worker.

## Synchronization

See the [SQL reference and complete psql example](docs/usage.md) for a working
example that includes inserts, updates, and deletes.

During the first load, open a `REPEATABLE READ READ ONLY` transaction, read
`change_tracking.current_version()` and copy the table in the same snapshot.
Save that version only after the destination has applied the entire load.

For later loads, get the typed function for the table.

```sql
SELECT change_function
FROM change_tracking.tracked_relations
WHERE relation = 'public.products'::regclass;
```

For example, if it returns `changes_1` and the saved checkpoint is `42`, the
following query returns changed keys. Replace the function name and checkpoint
with the values obtained above.

```sql
BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;
SELECT change_tracking.current_version();
SELECT * FROM change_tracking.changes_1(42);
COMMIT;
```

The result contains the original primary-key columns, `change_version`, and
`change_operation` (`I`, `U`, or `D`). Join the result to the source table for
current values. A deleted key has no matching source row. Synchronize all
needed tables in the same snapshot and save the new version only after the
whole batch succeeds. An expired checkpoint raises an error and requires a
new full load. See [how versioning works](docs/architecture.md).

## Retention and cleanup

Retention defaults to two days. Cleanup removes only tracking metadata and
requires superuser privileges. The retention clock starts when cleanup first
observes a committed version, so metadata can remain longer than configured.

```sql
SELECT change_tracking.configure(change_retention => interval '2 days');
SELECT change_tracking.cleanup(1000);
```

Each call removes up to 1,000 versions in one transaction. Run further batches
in separate transactions when needed. Without cleanup the metadata grows.
A scheduler is optional. With [pg_cron](https://github.com/citusdata/pg_cron)
already configured, an administrator can schedule a batch in the target database.

```sql
SELECT cron.schedule('pgct-cleanup', '*/30 * * * *',
                     'SELECT change_tracking.cleanup(1000)');
```

The job runs with the scheduling user's privileges. Check that its rate keeps
up with writes. A batch of 1,000 versions every 30 minutes removes at most
48,000 versions per day.

## Development

The Dev Container includes PostgreSQL 18 and the build tools.

```bash
make
make install
make check-format
make installcheck
```

`make installcheck` runs SQL regression tests and the deterministic concurrency
specs against a running PostgreSQL server. It creates a test database. Use a
disposable server for the tests.

`make benchmark` writes local results to `benchmark-results/`.

`make test-memory` requires an instrumented PostgreSQL build. The manually
triggered memory workflow builds PostgreSQL with assertions, ASan and UBSan.
It disables ASan leak detection and therefore cannot prove the absence of leaks.

## License

See [LICENSE](LICENSE).
