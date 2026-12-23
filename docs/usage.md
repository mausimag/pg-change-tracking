# Usage

This guide uses `pgct_consumer` and the public API in `change_tracking`. A
**checkpoint** is the database version through which the destination has
applied changes. Each destination stores its own checkpoint.

## SQL reference

Prefix the names below with `change_tracking.` in SQL.

| Call or view | Result | When to use it |
| --- | --- | --- |
| `enable('public.products')` | `void` | Register a table and generate its typed `changes_<id>` function. |
| `tracked_relations` | `relation`, `tracking_id`, `change_function` | Look up the generated function for a table. |
| `current_version()` | `bigint` | Read the checkpoint for the current snapshot across all tracked tables. |
| `min_valid_version('public.products')` | `bigint` | Find the oldest checkpoint still accepted for this table. Equality is valid. |
| `changes_<id>(since_version)` | Key columns, `change_version`, `change_operation` | Get at most one row per key changed **after** the checkpoint. |
| `configure(change_retention => interval '7 days')` | `void` | Set a positive retention interval for this database. The default is two days. |
| `cleanup(1000)` | `bigint` | Remove up to 1,000 eligible versions across tables and return the number removed. The default batch size is 1,000. |
| `disable('public.products')` | `void` | Remove tracking history and the generated function for this table before bootstrap. Source rows remain. |

The table owner or a superuser can enable and disable tracking. Readers need
table-level `SELECT` or ownership, or must be superusers. Readers can see
deleted keys. Only superusers can configure retention or run cleanup.

The set of tracked tables is fixed once bootstrap persists synchronization
state. `enable()` and `disable()` are rejected after bootstrap; drop and
recreate the extension to change the table set. If synchronization state is
invalid, `current_version()`, `min_valid_version()` and `changes_<id>()` reject
reads with SQLSTATE `55000` until a fresh bootstrap and full reload. A stopped
consumer with valid state does not block reads.

## Executable example

The example uses one database for the source table and a destination replica
table so every block can be run with `psql`. In production the initial load
and destination updates typically target another database through your own
client or SQL script.

### 1. Configure PostgreSQL

Set logical decoding parameters in `postgresql.conf` and restart the server:

```conf
wal_level = logical
max_replication_slots = 8
max_wal_senders = 8
```

Verify the setting:

```sql
SHOW wal_level;
```

### 2. Install the extension

Build and install the extension and consumer, then create the extension in
`mydb`:

```sh
make
make install
psql -d mydb -c "CREATE EXTENSION pg_change_tracking;"
```

### 3. Create the example table

```sql
CREATE TABLE public.products (
    id integer PRIMARY KEY,
    name text
);
CREATE TABLE public.products_replica (
    id integer PRIMARY KEY,
    name text
);
CREATE TABLE public.products_checkpoint (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    version bigint NOT NULL
);
INSERT INTO public.products VALUES (1, 'Mouse'), (2, 'Keyboard');
```

### 4. Register the table

```sql
SELECT change_tracking.enable('public.products');
```

### 5. Create an explicit publication

```sql
CREATE PUBLICATION pgct_pub FOR TABLE public.products;
```

The publication must be explicit and publish all columns and
insert/update/delete/truncate. Row filters and publication column lists are
not supported.

### 6. Prepare the initial load

Create `initial-copy.sql`. It replaces the entire demonstration replica set
and its checkpoint inside the exported-snapshot transaction. It never modifies
or truncates the source table, and a failed load rolls back both the replica
replacement and the checkpoint update:

```sql
DELETE FROM public.products_replica;
DELETE FROM public.products_checkpoint;
INSERT INTO public.products_replica (id, name)
SELECT id, name FROM public.products;
INSERT INTO public.products_checkpoint (singleton, version)
VALUES (true, change_tracking.current_version());
```

### 7. Bootstrap the consumer

```sh
pgct_consumer bootstrap \
  --conninfo "dbname=mydb" \
  --slot pgct_slot \
  --publication pgct_pub \
  --load-sql initial-copy.sql
```

Bootstrap creates the logical slot with `EXPORT_SNAPSHOT`, runs the load SQL
under that exported snapshot, and commits the initial checkpoint, slot
identity, consistent point and LSNs together. Replacing the replica avoids
duplicate-key errors and removes keys deleted since an earlier load.
Concurrent writes during the load are captured by the stream after bootstrap.

### 8. Start streaming

Run the consumer continuously in its own terminal:

```sh
pgct_consumer stream \
  --conninfo "dbname=mydb" \
  --slot pgct_slot \
  --publication pgct_pub
```

The consumer validates slot, publication and catalog state on startup and
prints `streaming` when ready.

### 9. Make changes

Make a source transaction:

```sql
BEGIN;
UPDATE public.products SET name = 'Wireless mouse' WHERE id = 1;
DELETE FROM public.products WHERE id = 2;
INSERT INTO public.products VALUES (3, 'Monitor');
COMMIT;
```

In this isolated single-writer demonstration, wait for the consumer to catch
up with the saved checkpoint. This bounded wait is valid only in the isolated
demo: in a concurrent database, `current_version()` advancing does not prove
that a specific write was applied. Use an identifiable barrier row or wait for
your own marker there.

```sql
SELECT set_config('pgct.checkpoint',
                  (SELECT version::text FROM public.products_checkpoint),
                  false);
DO $$
DECLARE
    target bigint := current_setting('pgct.checkpoint')::bigint;
    i integer;
BEGIN
    FOR i IN 1..1000 LOOP
        IF change_tracking.current_version() > target THEN
            RETURN;
        END IF;
        PERFORM pg_sleep(0.05);
    END LOOP;
    RAISE EXCEPTION 'consumer did not apply the transaction';
END
$$;
```

### 10. Read changes in the apply snapshot

Start one `REPEATABLE READ` transaction for the destination. Read the previous
destination checkpoint and the next source checkpoint at the start of the
snapshot, then read changes through the generated function:

```sql
BEGIN ISOLATION LEVEL REPEATABLE READ;

SELECT version AS checkpoint
FROM public.products_checkpoint \gset

SELECT change_tracking.current_version() AS next_checkpoint \gset

SELECT change_function AS fn
FROM change_tracking.tracked_relations
WHERE relation = 'public.products'::regclass \gset

SELECT ct.id, ct.change_operation, ct.change_version, p.name
FROM change_tracking.:"fn"(:checkpoint) AS ct
LEFT JOIN public.products AS p ON p.id = ct.id
ORDER BY ct.id;
```

On a fresh installation expect one row per affected key:

| id | change_operation | change_version | name |
|---:|---:|---:|---|
| 1 | U | 2 | Wireless mouse |
| 2 | D | 2 | NULL |
| 3 | I | 2 | Monitor |

All three changes share one version because they committed together. Keep this
transaction open for step 11. With several tracked tables, read and apply all
of them in this same transaction and save their shared checkpoint.

### 11. Apply changes and save the checkpoint

Continue in the same transaction. Use the key columns to delete `D` keys at
the destination and insert or update `I` and `U` rows from the source. Update
the destination checkpoint in the same transaction before committing:

```sql
INSERT INTO public.products_replica (id, name)
SELECT ct.id, p.name
FROM change_tracking.:"fn"(:checkpoint) AS ct
JOIN public.products AS p ON p.id = ct.id
WHERE ct.change_operation IN ('I', 'U')
ON CONFLICT (id) DO UPDATE SET name = EXCLUDED.name;

DELETE FROM public.products_replica AS r
WHERE EXISTS (
    SELECT 1
    FROM change_tracking.:"fn"(:checkpoint) AS ct
    WHERE ct.id = r.id AND ct.change_operation = 'D'
);

UPDATE public.products_checkpoint
SET version = :'next_checkpoint';

COMMIT;
```

The previous `checkpoint` remains in use until `COMMIT` succeeds; if the
transaction rolls back, both the replica changes and the checkpoint update
roll back together. A source insert committed by the consumer after the
snapshot started is not visible in this transaction and is not included in
`next_checkpoint`. A later transaction reads the saved `next_checkpoint` and
applies it in the next batch.

For an external destination, read `next_checkpoint` and all tracked functions
in one `REPEATABLE READ` snapshot on the source, apply the destination writes,
and commit the destination checkpoint in the same destination transaction.
A `JOIN` to a source row may observe a value newer than the capture checkpoint
while the consumer is behind; that is expected eventual consistency, and the
destination must keep applying changes through its saved checkpoint until it
catches up. In application code, bind the checkpoint as a query parameter,
quote the function name as an identifier, and never persist `next_checkpoint`
before its destination transaction commits.

### 12. Handle deleted keys

`D` rows contain only the primary key; the source row is already gone. Delete
by every key column, as in the example above. A `LEFT JOIN` to the source
table keeps deleted keys visible with `NULL` payload columns.

### 13. Configure retention

```sql
SELECT change_tracking.configure(
    change_retention => interval '2 days'
);
```

Retention starts when cleanup first observes a committed version. The default
retention is two days.

### 14. Run manual cleanup

```sql
SELECT change_tracking.cleanup(1000);
```

Cleanup removes complete versions in batches of at most 1,000 and returns the
number removed. It advances the minimum valid checkpoint atomically and keeps
all changes still needed by retained versions. It does not drop source rows,
touch replication slots or advance WAL positions.

### 15. Schedule cleanup externally (optional)

With [pg_cron](https://github.com/citusdata/pg_cron) configured, a superuser
can schedule cleanup in the target database:

```sql
SELECT cron.schedule(
    'pgct-cleanup',
    '*/30 * * * *',
    'SELECT change_tracking.cleanup(1000)'
);
```

pg_cron is optional. Do not advance a replication slot to clean up metadata.

### 16. Stop the consumer

Send `SIGINT` or `SIGTERM` (Ctrl-C in the terminal), or run:

```sh
kill -TERM <pgct_consumer_pid>
```

The consumer stops gracefully without dropping the slot or advancing its
checkpoint.

### 17. Remove the replication slot safely

Stop `pgct_consumer` first. The slot name alone does not prove ownership or
identity. Before dropping anything, verify the slot's database, plugin, slot
type, inactivity and known persisted identity as an administrator:

```sql
SELECT s.slot_name, s.database, s.plugin, s.slot_type, s.active,
       cs.database_name, cs.plugin, cs.slot_name, cs.publication_name
FROM pg_replication_slots AS s
LEFT JOIN _change_tracking.consumer_state AS cs
  ON cs.slot_name = s.slot_name
WHERE s.slot_name = 'pgct_slot';
```

The slot must be logical, use `pgoutput`, belong to the current database, be
inactive, and match the persisted consumer state for this installation. If
any value differs or you are unsure, stop and do not drop it. Never drop an
unrelated slot. Removing the slot ends WAL retention for this consumer.

Drop only the verified slot using the persisted identity and inactivity guard:

```sql
SELECT pg_drop_replication_slot(s.slot_name)
FROM pg_replication_slots AS s
JOIN _change_tracking.consumer_state AS cs
  ON cs.slot_name = s.slot_name
 AND cs.database_name = s.database
 AND cs.plugin = s.plugin
WHERE s.slot_name = 'pgct_slot'
  AND s.slot_type = 'logical'
  AND s.plugin = 'pgoutput'
  AND s.database = current_database()
  AND NOT s.active
  AND cs.database_name = current_database()
  AND cs.plugin = 'pgoutput';
```

If this returns no row, the slot did not match the verified identity or was
still active; nothing was dropped. When all synchronization for this database
is finished, tear down tracking metadata with:

```sql
DROP EXTENSION pg_change_tracking;
DROP PUBLICATION pgct_pub;
```

`DROP EXTENSION` removes tracking metadata, generated functions, auxiliary
tables and the bound state for **all** tables registered in this database;
source tables and their rows remain. It must run before dropping the bound
publication because publication changes are rejected while synchronization
state exists. Do not drop unrelated publications or slots.

### 18. Recover when replication state is lost

If the slot is missing or invalidated, or the consumer reports an invalid
synchronization state after `TRUNCATE` or incompatible DDL, it stops with a
diagnostic and leaves the durable checkpoint untouched. Public synchronization
reads reject the invalid state with SQLSTATE `55000` and a fresh-reload hint.
Do not continue streaming, do not silently recreate the slot over existing
synchronized state, and do not edit tracking metadata to repair the
checkpoint.

Recovery is an explicit destructive reset, appropriate only for this
disposable demonstration database. Stop `pgct_consumer` first and verify the
slot as in step 17. If the slot exists and matches the known persisted
identity, is inactive and is the expected `pgoutput` slot for this database,
drop it with the guarded query from step 17. If it is missing, skip that step.
If any value is uncertain, stop and do not drop anything.

Then reset tracking metadata in this demonstration database:

```sql
DROP EXTENSION pg_change_tracking;
DROP PUBLICATION IF EXISTS pgct_pub;
CREATE EXTENSION pg_change_tracking;
SELECT change_tracking.enable('public.products');
CREATE PUBLICATION pgct_pub FOR TABLE public.products;
```

`DROP EXTENSION` affects all registered tables in this database and removes
the old state. Then repeat the fresh bootstrap and full load from steps 6 and
7 using `initial-copy.sql`, which replaces the demonstration replica and
checkpoint inside the exported snapshot. Versions restart at the new
installation, so never reuse any old destination checkpoint: it may be
rejected or, worse, match a new version and skip changes. Discard all old
checkpoints and continue only from the checkpoint written by the new initial
load. Source tables are not dropped by this reset.

## Expired or invalid checkpoints

```sql
SELECT change_tracking.min_valid_version('public.products') AS oldest,
       change_tracking.current_version() AS latest;
```

The generated function rejects checkpoints below `oldest` or above `latest`,
and rejects reads while synchronization state is invalid. A checkpoint below
`oldest` requires a fresh copy and reconciliation of rows deleted from the
source. A checkpoint above `latest` usually means you are connected to the
wrong database or using a checkpoint from another installation. After a full
extension reset and fresh bootstrap, take a fresh copy, discard all old
checkpoints, and use only the checkpoint written by the new initial load.
