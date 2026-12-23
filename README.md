# pg-change-tracking

> **Prototype for testing only. Do not use in production.**

Find out which rows changed since your last sync. This PostgreSQL 18 extension
returns one row per changed primary key, including keys of deleted rows. It
follows the model of SQL Server Change Tracking.

For example, if a product was updated twice and another was deleted after
your last checkpoint, the result might look like this.

| id | change_version | change_operation |
|---:|---:|:---:|
| 17 | 43 | U |
| 23 | 44 | D |

Use `I` (insert) and `U` (update) to fetch current values from the source.
Use `D` (delete) to remove the key at the destination.

## Requirements

- PostgreSQL 18 with `wal_level = logical`.
- PGXS and PostgreSQL 18 server headers to build the extension.
- libpq development headers to build the standalone consumer.
- An explicit publication for tracked tables.
- A persistent logical replication slot managed by the consumer.

## Installation

```sh
make
make install
```

The build produces the `pg_change_tracking` extension and the standalone
`pgct_consumer` executable, and installs both into the PostgreSQL
installation.

## How it works

Changes are captured through native PostgreSQL logical decoding. An explicit
publication selects the tracked tables, and a persistent replication slot
retains the WAL needed by `pgct_consumer`. The consumer reads committed
transactions through `pgoutput`, writes typed change records and a durable
checkpoint in one destination transaction, and acknowledges the slot only
after that commit.

Writers do not run trigger code and do not take a global tracking lock.
Changes become visible after the consumer applies them, so source and
destination converge asynchronously. While synchronization state exists, the
tracked table set and bound publication are protected against incompatible
changes. Run `pgct_consumer bootstrap` once for the consistent initial
snapshot, then keep `pgct_consumer stream` running.

See [usage](docs/usage.md) for a complete setup and synchronization example,
and [architecture](docs/architecture.md) for ordering, checkpoints, replay,
retention and recovery.

## Validation

Run `make check-format` and `make installcheck` against a disposable
PostgreSQL 18 cluster configured with `wal_level = logical`. Consumer
integration tests live in `tests/`. `make test-memory` requires an
instrumented PostgreSQL build.

## License

See [LICENSE](LICENSE).
