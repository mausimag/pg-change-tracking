# Synchronizing a table with triggers

This guide uses `enable()`. For `enable_logical()`, follow the [logical decoding
guide](../experimental/logical/README.md) from the start. It uses a different
initial snapshot and requires a running consumer.

All public objects live in `change_tracking`. A **checkpoint** is the database
version through which the destination has applied changes. Each consumer stores
its own checkpoint.

## SQL reference

Prefix the names below with `change_tracking.` in SQL.

| Call or view | Result | When to use it |
| --- | --- | --- |
| `enable('public.products')` | `void` | Start tracking future writes. Copy existing rows separately. |
| `tracked_relations` | `relation`, `tracking_id`, `change_function` | Look up the function generated for a table. |
| `current_version()` | `bigint` | Read the checkpoint for the current snapshot across all tracked tables. |
| `min_valid_version('public.products')` | `bigint` | Find the oldest checkpoint still accepted for this table. Equality is valid. |
| `changes_<id>(since_version)` | Key columns, `change_version`, `change_operation` | Get at most one row per key changed **after** the checkpoint. Use the function name from the view. |
| `configure(change_retention => interval '7 days')` | `void` | Set a positive retention interval for this database. The default is two days. |
| `cleanup(1000)` | `bigint` | Remove up to 1,000 eligible versions across tables and return the number removed. The default batch size is 1,000. |
| `disable('public.products')` | `void` | Remove tracking history, triggers and the generated function for this table. Source rows remain. |

The table owner or a superuser can enable and disable tracking. Readers need
table-level `SELECT` or ownership, or must be superusers. Readers can see
deleted keys. Only superusers can configure retention or run cleanup.

## Try it in psql

Run the blocks in order in one `psql` session in a disposable database with
the extension installed on the server. `\gset` stores query results as client
variables. In application code, store the returned values yourself, quote the
function name as an identifier and bind the checkpoint as a query parameter.

### 1. Start tracking and copy the initial data

```sql
CREATE EXTENSION IF NOT EXISTS pg_change_tracking;
CREATE TABLE public.products (id integer PRIMARY KEY, name text);
INSERT INTO public.products VALUES (1, 'Mouse'), (2, 'Keyboard');
SELECT change_tracking.enable('public.products');

BEGIN ISOLATION LEVEL REPEATABLE READ, READ ONLY;
SELECT change_tracking.current_version() AS checkpoint \gset
SELECT * FROM public.products ORDER BY id;
COMMIT;
```

Copy both rows to the destination. Save `checkpoint` after the copy succeeds.
Reading both in one snapshot prevents a concurrent commit from falling between
the copy and the saved version.

### 2. Make changes

```sql
BEGIN;
UPDATE public.products SET name = 'Wireless mouse' WHERE id = 1;
DELETE FROM public.products WHERE id = 2;
INSERT INTO public.products VALUES (3, 'Monitor');
COMMIT;
```

### 3. Fetch changes since the saved checkpoint

```sql
BEGIN ISOLATION LEVEL REPEATABLE READ, READ ONLY;
SELECT change_tracking.current_version() AS next_version \gset
SELECT change_function AS fn
FROM change_tracking.tracked_relations
WHERE relation = 'public.products'::regclass \gset

SELECT ct.id, ct.change_operation, ct.change_version, p.name
FROM change_tracking.:"fn"(:checkpoint) AS ct
LEFT JOIN public.products AS p ON p.id = ct.id
ORDER BY ct.id;
COMMIT;
```

All three rows share the same version because they committed together.
On a fresh installation with no other writers, expect the following result.

| id | change_operation | change_version | name |
| ---: | :---: | ---: | --- |
| 1 | U | 2 | Wireless mouse |
| 2 | D | 2 | NULL |
| 3 | I | 2 | Monitor |

Use the key from `ct` to delete row 2 at the destination. The `LEFT JOIN`
keeps that key even though the source row is gone. Insert or update rows 1
and 3 using their current values. For a composite key, join on every key column.

Save `next_version` only after applying the entire batch successfully, ideally
in the same destination transaction. If several tables share a checkpoint,
read them all in the same source snapshot. Save the snapshot version even
when a table returns no changes.

## Recover from an invalid checkpoint

```sql
SELECT change_tracking.min_valid_version('public.products') AS oldest,
       change_tracking.current_version() AS latest;
```

The generated function checks the range itself. If the saved version is
below `oldest`, repeat the initial copy in a new snapshot, reconciling rows
deleted from the source. Simply advancing the checkpoint would skip changes.
If it exceeds `latest`, check that you connected to the right database and
that the checkpoint belongs to this installation. After disabling and
re-enabling tracking, discover the new function and take a fresh copy.

## Retention and cleanup

```sql
SELECT change_tracking.configure(change_retention => interval '7 days');
SELECT change_tracking.cleanup();
```

Retention starts when cleanup first observes a committed version. A return
value of zero can mean that the batch has just started aging. Run cleanup
regularly in separate transactions. Cleanup removes tracking metadata only.
It cannot remove the source rows.

With [pg_cron](https://github.com/citusdata/pg_cron) configured, a superuser
can schedule a batch in the target database.

```sql
SELECT cron.schedule('pgct-cleanup', '*/30 * * * *',
                     'SELECT change_tracking.cleanup(1000)');
```

This schedule removes at most 48,000 versions a day. Adjust the frequency or
batch size to keep up with the number of transactions that change tracked rows.

## Stop tracking

To discard the demo's tracking metadata, run the following as the table owner.

```sql
SELECT change_tracking.disable('public.products');
```

See [architecture](architecture.md) for consolidation rules and writer locking.
