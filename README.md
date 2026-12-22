# pg-change-tracking

> **Prototype for testing only. Do not use in production.**

Find out which rows changed since your last sync. This PostgreSQL 18 extension
returns one row per changed primary key, including keys of deleted rows.
It follows the model of SQL Server Change Tracking.

For example, if a product was updated twice and another was deleted after
your last checkpoint, the result might look like this.

| id | change_version | change_operation |
|---:|---:|:---:|
| 17 | 43 | U |
| 23 | 44 | D |

Use `I` (insert) and `U` (update) to fetch current values from the source.
Use `D` (delete) to remove the key at the destination. The extension keeps
keys and operations only. It cannot reconstruct previous row values.

## Getting started

Build with PostgreSQL 18 server headers and PGXS. The Dev Container includes both.

```sh
make
make install
```

For an existing table with a primary key, run the following in your database.

```sql
CREATE EXTENSION pg_change_tracking;
SELECT change_tracking.enable('public.products');
```

Tracking starts with future writes. [Copy existing rows and read your first
batch of changes](docs/usage.md#try-it-in-psql).

## How changes are captured

| Mode | When changes become visible | Main trade-off |
|---|---|---|
| [Triggers](docs/usage.md) (default) | At source commit | Writers to tracked tables wait on a shared counter. |
| [Logical decoding](experimental/logical/README.md) (experimental) | After a separate consumer applies the commit | Reads can lag. You must run the consumer and monitor its replication slot. |

The default installation needs no preload, replication slot or background
worker. The [architecture diagram](docs/architecture.md#capture) shows where
each mode records changes and how they share the read API.

## Maintenance

Tracking metadata grows until you run cleanup. Retention defaults to two days.
See [manual cleanup and optional pg_cron scheduling](docs/usage.md#retention-and-cleanup).

## Development

Run `make check-format` and `make installcheck` against a disposable PostgreSQL
server. The latter runs SQL regression tests and multi-session isolation tests
from `specs/`. The [logical consumer tests](experimental/logical/README.md#validation-commands)
run separately.

`make test-memory` requires an instrumented PostgreSQL build. The manual memory
workflow enables assertions, ASan and UBSan with leak detection disabled.

## License

See [LICENSE](LICENSE).
