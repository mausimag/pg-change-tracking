#!/usr/bin/env bash
set -euo pipefail

source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

: "${PGDATA:?PGDATA must point at the disposable test cluster for the restart test}"
DB="${PGCT_FUNC_DB:-pgct_test_functional}"
SLOT="${PGCT_FUNC_SLOT:-pgct_test_func_slot}"
PUB="${PGCT_FUNC_PUB:-pgct_test_func_pub}"
RESULTS_DIR="${PGCT_RESULTS_DIR:-/results/functional-$(date -u +%Y%m%dT%H%M%SZ)-$$}"
mkdir -p "$RESULTS_DIR"
CONSUMER_LOG="$RESULTS_DIR/consumer.log"
TMP=$(mktemp -d /tmp/pgct-functional.XXXXXX)
DB_CREATED=0
SLOT_OWNED=0
PUB_OWNED=0
CONSUMER_PID=

exec > >(tee "$RESULTS_DIR/functional.log") 2>&1

cleanup() {
    local rc=$?
    set +e
    if [ -n "${CONSUMER_PID:-}" ] && kill -0 "$CONSUMER_PID" 2>/dev/null; then
        kill -TERM "$CONSUMER_PID" 2>/dev/null
        wait "$CONSUMER_PID" 2>/dev/null
    fi
    if [ "${KEEP_TEST_DB:-0}" != "1" ]; then
        if [ "$SLOT_OWNED" = "1" ] && [ "$DB_CREATED" = "1" ]; then
            pq_db postgres -c "SELECT pg_drop_replication_slot('$SLOT')" \
                >/dev/null 2>&1 || true
        fi
        if [ "$DB_CREATED" = "1" ]; then
            dropdb --if-exists "$DB" >/dev/null 2>&1 || true
        fi
    fi
    rm -rf "$TMP"
    exit "$rc"
}
trap cleanup EXIT

if psql -X -q -At -d postgres -c "SELECT 1 FROM pg_database WHERE datname='$DB'" | grep -q 1; then
    fail "database $DB already exists"
fi
if pq_db postgres -c "SELECT 1 FROM pg_replication_slots WHERE slot_name='$SLOT'" | grep -q 1; then
    fail "slot $SLOT already exists"
fi

createdb "$DB"
DB_CREATED=1

echo "=== setup ==="
pq <<'SQL'
CREATE EXTENSION pg_change_tracking;
CREATE TABLE public.items (id integer PRIMARY KEY, v text);
CREATE TABLE public.items_replica (id integer PRIMARY KEY, v text);
CREATE TABLE public.comp (
    k text COLLATE "C",
    d date,
    n integer,
    v text,
    PRIMARY KEY (k, d)
);
CREATE TABLE public.comp_replica (
    k text COLLATE "C",
    d date,
    n integer,
    v text,
    PRIMARY KEY (k, d)
);
CREATE TABLE public.typed (
    u uuid,
    label text COLLATE "C",
    day date,
    amount numeric(8,2),
    PRIMARY KEY (label, day, u) INCLUDE (amount)
);
CREATE TABLE public.uuid_items (id uuid PRIMARY KEY, v text);
CREATE TABLE public.barrier (id integer PRIMARY KEY, v integer);
CREATE SCHEMA "odd schema";
CREATE TABLE "odd schema"."Odd ""Items""" (
    "Key ""One""" text COLLATE "C",
    "Key, Two" integer,
    payload text,
    PRIMARY KEY ("Key, Two", "Key ""One""")
);
INSERT INTO public.items
SELECT g, 'init' || g FROM generate_series(1, 10) AS g;
INSERT INTO public.comp VALUES
    ('a', '2026-01-01', 1, 'x'),
    ('collate', '2026-01-02', 2, 'y');
INSERT INTO public.typed VALUES
    ('aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa', 'base', '2026-01-03', 1.00),
    ('bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb', 'lower', '2026-01-04', 2.00);
INSERT INTO public.uuid_items VALUES
    ('11111111-1111-1111-1111-111111111111', 'base');
INSERT INTO public.barrier VALUES (1, 0);
SELECT change_tracking.enable('public.items');
SELECT change_tracking.enable('public.comp');
SELECT change_tracking.enable('public.typed');
SELECT change_tracking.enable('public.uuid_items');
SELECT change_tracking.enable('public.barrier');
SELECT change_tracking.enable(
    '"odd schema"."Odd ""Items"""');
CREATE PUBLICATION pgct_test_func_pub
    FOR TABLE public.items, public.comp, public.typed, public.uuid_items,
              public.barrier, "odd schema"."Odd ""Items""";
SQL
PUB_OWNED=1

LOAD_SQL="$TMP/load.sql"
cat > "$LOAD_SQL" <<'SQL'
INSERT INTO public.items_replica SELECT * FROM public.items;
INSERT INTO public.comp_replica SELECT * FROM public.comp;
SQL

echo "=== bootstrap ==="
"$CONSUMER" bootstrap \
    --conninfo "$CONNINFO dbname=$DB" \
    --slot "$SLOT" --publication "$PUB" --load-sql "$LOAD_SQL"
SLOT_OWNED=1
assert_eq "bootstrap slot exists" "t" \
    "$(pq -c "SELECT EXISTS (SELECT 1 FROM pg_replication_slots WHERE slot_name='$SLOT' AND slot_type='logical' AND plugin='pgoutput')")"
assert_eq "bootstrap state ready" "ready" \
    "$(pq -c "SELECT status FROM _change_tracking.consumer_state")"
CP0=$(pq -c "SELECT last_applied_version FROM _change_tracking.consumer_state")
ITEMS_FN=$(pq -c "SELECT change_function FROM change_tracking.tracked_relations WHERE relation='public.items'::regclass")
COMP_FN=$(pq -c "SELECT change_function FROM change_tracking.tracked_relations WHERE relation='public.comp'::regclass")
TYPED_FN=$(pq -c "SELECT change_function FROM change_tracking.tracked_relations WHERE relation='public.typed'::regclass")
UUID_FN=$(pq -c "SELECT change_function FROM change_tracking.tracked_relations WHERE relation='public.uuid_items'::regclass")
ODD_FN=$(pq -c "SELECT change_function FROM change_tracking.tracked_relations WHERE relation='\"odd schema\".\"Odd \"\"Items\"\"\"'::regclass")
ITEMS_TID=$(pq -c "SELECT tracking_id FROM _change_tracking.relations WHERE relid='public.items'::regclass")
init_barrier

start_consumer
echo "consumer active (initial checkpoint $CP0)"

echo "=== case 1: concurrent writers, later transaction commits first ==="
mkfifo "$TMP/fifo_a"
psql "${PQ_OPTS[@]}" -d "$DB" < "$TMP/fifo_a" > "$TMP/session_a.out" 2>&1 &
SESSION_A_PID=$!
exec 3>"$TMP/fifo_a"
printf '%s\n' "BEGIN;" \
    "INSERT INTO public.items VALUES (101, 'A');" \
    "\\! touch $TMP/a_inserted" >&3
wait_for_file "$TMP/a_inserted"
pq -c "INSERT INTO public.items VALUES (102, 'B')" >/dev/null
bump_barrier
assert_eq "B applied with A open" "1|I" \
    "$(pq -c "SELECT count(*), max(change_operation) FROM change_tracking.$ITEMS_FN($CP0) WHERE id=102" | sed 's/|/|/')"
assert_eq "A not visible before commit" "0" \
    "$(pq -c "SELECT count(*) FROM change_tracking.$ITEMS_FN($CP0) WHERE id=101")"
kill -0 "$SESSION_A_PID" || fail "session A exited early"
printf '%s\n' "COMMIT;" "\\! touch $TMP/a_committed" "\\q" >&3
exec 3>&-
wait_for_file "$TMP/a_committed"
wait "$SESSION_A_PID"
! grep -q "ERROR" "$TMP/session_a.out" || fail "session A SQL error"
bump_barrier
assert_eq "A visible after commit" "1|I" \
    "$(pq -c "SELECT count(*), max(change_operation) FROM change_tracking.$ITEMS_FN($CP0) WHERE id=101")"

echo "=== case 2: full and partial rollback ==="
pq >/dev/null <<SQL
BEGIN;
INSERT INTO public.items VALUES (110, 'aborted');
UPDATE public.items SET v = 'bad' WHERE id = 1;
ROLLBACK;
BEGIN;
INSERT INTO public.items VALUES (111, 'kept');
SAVEPOINT s;
INSERT INTO public.items VALUES (112, 'aborted_sub');
UPDATE public.items SET v = 'ghost' WHERE id = 2;
ROLLBACK TO SAVEPOINT s;
INSERT INTO public.items VALUES (113, 'kept_after_savepoint');
COMMIT;
SQL
bump_barrier
assert_eq "full rollback no event" "0" \
    "$(pq -c "SELECT count(*) FROM change_tracking.$ITEMS_FN($CP0) WHERE id=110")"
assert_eq "partial rollback no event" "0" \
    "$(pq -c "SELECT count(*) FROM change_tracking.$ITEMS_FN($CP0) WHERE id=112")"
assert_eq "kept rows present" "2" \
    "$(pq -c "SELECT count(*) FROM change_tracking.$ITEMS_FN($CP0) WHERE id IN (111,113) AND change_operation='I'")"

echo "=== case 3: one transaction, two tables, one shared version ==="
CP3=$(pq -c "SELECT change_tracking.current_version()")
pq >/dev/null <<SQL
BEGIN;
UPDATE public.items SET v = 'two_tables' WHERE id = 1;
UPDATE public.comp SET v = 'two_tables'
    WHERE k = 'a' AND d = '2026-01-01';
COMMIT;
SQL
bump_barrier
V_ITEMS=$(pq -c "SELECT change_version FROM change_tracking.$ITEMS_FN($CP3) WHERE id=1")
V_COMP=$(pq -c "SELECT change_version FROM change_tracking.$COMP_FN($CP3) WHERE k='a' AND d='2026-01-01'")
[ -n "$V_ITEMS" ] || fail "items change missing for two-table transaction"
assert_eq "two tables share version" "$V_ITEMS" "$V_COMP"
[ "$V_ITEMS" -gt "$CP3" ] || fail "version did not advance"
echo "ok - shared version $V_ITEMS"

echo "=== case 4: same key sequences ==="
CP4=$(pq -c "SELECT change_tracking.current_version()")
pq >/dev/null <<SQL
BEGIN;
INSERT INTO public.items VALUES (20, 'i');
UPDATE public.items SET v = 'u' WHERE id = 20;
INSERT INTO public.items VALUES (21, 'i');
DELETE FROM public.items WHERE id = 21;
DELETE FROM public.items WHERE id = 10;
INSERT INTO public.items VALUES (10, 'reinserted');
COMMIT;
SQL
bump_barrier
assert_eq "I then U is I" "I" \
    "$(pq -c "SELECT change_operation FROM change_tracking.$ITEMS_FN($CP4) WHERE id=20")"
assert_eq "I then D is omitted" "0" \
    "$(pq -c "SELECT count(*) FROM change_tracking.$ITEMS_FN($CP4) WHERE id=21")"
assert_eq "D then I is U" "U" \
    "$(pq -c "SELECT change_operation FROM change_tracking.$ITEMS_FN($CP4) WHERE id=10")"

echo "=== case 5: typed composite key, uuid, text and date ==="
assert_eq "primary key order ignores INCLUDE" "label,day,u" \
    "$(pq -c "SELECT string_agg(column_name, ',' ORDER BY position)
              FROM _change_tracking.key_columns kc
              JOIN _change_tracking.relations r USING (tracking_id)
              WHERE r.relid = 'public.typed'::regclass")"
CP5=$(pq -c "SELECT change_tracking.current_version()")
pq >/dev/null <<SQL
BEGIN;
UPDATE public.uuid_items
SET id = '44444444-4444-4444-4444-444444444444'
WHERE id = '11111111-1111-1111-1111-111111111111';
UPDATE public.typed
SET u = 'cccccccc-cccc-cccc-cccc-cccccccccccc'
WHERE label = 'base' AND day = '2026-01-03'
  AND u = 'aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa';
UPDATE public.typed
SET label = 'LOWER'
WHERE label = 'lower' AND day = '2026-01-04'
  AND u = 'bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb';
UPDATE public.typed
SET amount = 3.50
WHERE label = 'LOWER' AND day = '2026-01-04'
  AND u = 'bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb';
COMMIT;
SQL
bump_barrier
assert_eq "uuid key change emits D and I" "D:11111111-1111-1111-1111-111111111111,I:44444444-4444-4444-4444-444444444444" \
    "$(pq -c "SELECT string_agg(change_operation || ':' || id::text, ',' ORDER BY change_operation)
              FROM change_tracking.$UUID_FN($CP5)")"
assert_eq "uuid D and I share version" "1" \
    "$(pq -c "SELECT count(DISTINCT change_version) FROM change_tracking.$UUID_FN($CP5)")"
assert_eq "composite partial key change full D/I pair" "D:base:2026-01-03:aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa,D:lower:2026-01-04:bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb,I:LOWER:2026-01-04:bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb,I:base:2026-01-03:cccccccc-cccc-cccc-cccc-cccccccccccc" \
    "$(pq -c "SELECT string_agg(change_operation || ':' || label || ':' || day || ':' || u::text, ',' ORDER BY change_operation, label, day)
              FROM change_tracking.$TYPED_FN($CP5)")"
assert_eq "composite changes share one version" "1" \
    "$(pq -c "SELECT count(DISTINCT change_version) FROM change_tracking.$TYPED_FN($CP5)")"
CP5B=$(pq -c "SELECT change_tracking.current_version()")
pq -c "UPDATE public.typed SET amount = 4.00 WHERE label='LOWER' AND day='2026-01-04' AND u='bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb'" >/dev/null
bump_barrier
assert_eq "non-key typed update is U" "U" \
    "$(pq -c "SELECT change_operation FROM change_tracking.$TYPED_FN($CP5B)")"

CP_ODD=$(pq -c "SELECT change_tracking.current_version()")
pq >/dev/null <<'SQL'
BEGIN;
INSERT INTO "odd schema"."Odd ""Items"""
    ("Key ""One""", "Key, Two", payload)
VALUES ('a,b"c\d', 1, 'one');
UPDATE "odd schema"."Odd ""Items""" SET payload = 'two'
WHERE "Key ""One""" = 'a,b"c\d' AND "Key, Two" = 1;
COMMIT;
SQL
bump_barrier
assert_eq "special identifiers and array escaping" "1|I|a,b\"c\\d|1" \
    "$(pq -c "SELECT count(*), max(change_operation),
                     max(\"Key \"\"One\"\"\"), max(\"Key, Two\")
              FROM change_tracking.$ODD_FN($CP_ODD)")"
CP_ODD2=$(pq -c "SELECT change_tracking.current_version()")
pq >/dev/null <<'SQL'
UPDATE "odd schema"."Odd ""Items""" SET "Key, Two" = 2
WHERE "Key ""One""" = 'a,b"c\d' AND "Key, Two" = 1;
SQL
bump_barrier
assert_eq "special composite key change pair" "D|1,I|2" \
    "$(pq -c "SELECT string_agg(change_operation || '|' || \"Key, Two\"::text, ',' ORDER BY change_operation)
              FROM change_tracking.$ODD_FN($CP_ODD2)")"

echo "=== case 6: consumer crash before destination commit ==="
stop_consumer
V0=$(pq -c "SELECT last_applied_version FROM _change_tracking.consumer_state")
T0=$(pq -c "SELECT applied_transactions FROM _change_tracking.consumer_state")
E0=$(pq -c "SELECT applied_events FROM _change_tracking.consumer_state")
FLUSH0=$(pq -c "SELECT confirmed_flush_lsn::text FROM pg_replication_slots WHERE slot_name='$SLOT'")
start_consumer "PGCT_CONSUMER_TEST_CRASH=before-commit"
pq >/dev/null <<SQL
BEGIN;
INSERT INTO public.items VALUES (301, 'crash_before');
UPDATE public.items SET v = 'crash_before' WHERE id = 1;
COMMIT;
SQL
wait_consumer_exit 77
wait_until "slot inactive after crash" pq -c \
    "SELECT NOT active FROM pg_replication_slots WHERE slot_name='$SLOT'"
assert_eq "no durable state advance before commit" "$V0|$T0|$E0" \
    "$(pq -c "SELECT last_applied_version || '|' || applied_transactions || '|' || applied_events FROM _change_tracking.consumer_state")"
assert_eq "no visible event before commit" "0" \
    "$(pq -c "SELECT count(*) FROM _change_tracking.track_$ITEMS_TID WHERE id=301")"
assert_eq "no feedback before commit" "$FLUSH0" \
    "$(pq -c "SELECT confirmed_flush_lsn::text FROM pg_replication_slots WHERE slot_name='$SLOT'")"
start_consumer
bump_barrier
assert_eq "retry applied batch once" "$((V0 + 2))|$((T0 + 2))|$((E0 + 3))" \
    "$(pq -c "SELECT last_applied_version || '|' || applied_transactions || '|' || applied_events FROM _change_tracking.consumer_state")"
assert_eq "retry has one raw event for key" "1" \
    "$(pq -c "SELECT count(*) FROM _change_tracking.track_$ITEMS_TID WHERE id=301")"
assert_eq "target transaction raw events once" "2" \
    "$(pq -c "SELECT count(*) FROM _change_tracking.track_$ITEMS_TID WHERE change_version=$((V0 + 1))")"

echo "=== case 7: consumer crash after durable commit before feedback ==="
stop_consumer
V1=$(pq -c "SELECT last_applied_version FROM _change_tracking.consumer_state")
T1=$(pq -c "SELECT applied_transactions FROM _change_tracking.consumer_state")
E1=$(pq -c "SELECT applied_events FROM _change_tracking.consumer_state")
FLUSH1=$(pq -c "SELECT confirmed_flush_lsn::text FROM pg_replication_slots WHERE slot_name='$SLOT'")
start_consumer "PGCT_CONSUMER_TEST_CRASH=after-commit"
pq -c "INSERT INTO public.items VALUES (302, 'crash_after')" >/dev/null
wait_consumer_exit 77
wait_until "slot inactive after crash" pq -c \
    "SELECT NOT active FROM pg_replication_slots WHERE slot_name='$SLOT'"
assert_eq "durable state advanced once" "$((V1 + 1))|$((T1 + 1))|$((E1 + 1))" \
    "$(pq -c "SELECT last_applied_version || '|' || applied_transactions || '|' || applied_events FROM _change_tracking.consumer_state")"
assert_eq "raw event persisted once" "1" \
    "$(pq -c "SELECT count(*) FROM _change_tracking.track_$ITEMS_TID WHERE id=302")"
assert_eq "feedback did not advance" "$FLUSH1" \
    "$(pq -c "SELECT confirmed_flush_lsn::text FROM pg_replication_slots WHERE slot_name='$SLOT'")"
start_consumer
bump_barrier
assert_eq "redelivery preserved counts and version" "$((V1 + 2))|$((T1 + 2))|$((E1 + 2))" \
    "$(pq -c "SELECT last_applied_version || '|' || applied_transactions || '|' || applied_events FROM _change_tracking.consumer_state")"
assert_eq "redelivery did not duplicate raw event" "1" \
    "$(pq -c "SELECT count(*) FROM _change_tracking.track_$ITEMS_TID WHERE id=302")"
assert_eq "one version row per transaction" "2" \
    "$(pq -c "SELECT count(*) FROM _change_tracking.versions WHERE version IN ($((V1 + 1)), $((V1 + 2)))")"

echo "=== case 11: server restart with consumer down ==="
stop_consumer
V2=$(pq -c "SELECT last_applied_version FROM _change_tracking.consumer_state")
T2=$(pq -c "SELECT applied_transactions FROM _change_tracking.consumer_state")
E2=$(pq -c "SELECT applied_events FROM _change_tracking.consumer_state")
pq -c "INSERT INTO public.items VALUES (303, 'across_restart')" >/dev/null
pg_ctl -D "$PGDATA" stop -m fast -w >/dev/null
pg_ctl -D "$PGDATA" -l "$PGDATA/server.log" start -w >/dev/null
for i in $(seq 1 100); do
    if pq_db postgres -c "SELECT 1" >/dev/null 2>&1; then
        break
    fi
    [ "$i" -lt 100 ] || fail "server did not start"
    sleep 0.05
done
assert_eq "state durable across restart" "$V2|$T2|$E2" \
    "$(pq -c "SELECT last_applied_version || '|' || applied_transactions || '|' || applied_events FROM _change_tracking.consumer_state")"
start_consumer
bump_barrier
assert_eq "restart resumed without loss or duplicate" "$((V2 + 2))|$((T2 + 2))|$((E2 + 2))" \
    "$(pq -c "SELECT last_applied_version || '|' || applied_transactions || '|' || applied_events FROM _change_tracking.consumer_state")"
assert_eq "raw event across restart once" "1" \
    "$(pq -c "SELECT count(*) FROM _change_tracking.track_$ITEMS_TID WHERE id=303")"

echo "=== case 12: checkpoint saved with replica snapshot keeps concurrent insert ==="
pq >/dev/null <<SQL
CREATE TABLE public.snapshot_replica (id integer PRIMARY KEY, v text);
CREATE TABLE public.snapshot_checkpoint (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    version bigint NOT NULL
);
BEGIN ISOLATION LEVEL REPEATABLE READ;
SELECT change_tracking.current_version() AS cp \gset
TRUNCATE public.snapshot_replica;
INSERT INTO public.snapshot_replica SELECT id, v FROM public.items;
INSERT INTO public.snapshot_checkpoint (singleton, version)
VALUES (true, :cp);
COMMIT;
SQL

pq -c "INSERT INTO public.items VALUES (401, 'first_batch')" >/dev/null
bump_barrier
CP_FIRST=$(pq -c "SELECT change_tracking.current_version()")

mkfifo "$TMP/fifo_checkpoint"
psql "${PQ_OPTS[@]}" -d "$DB" < "$TMP/fifo_checkpoint" \
    > "$TMP/session_checkpoint.out" 2>&1 &
SESSION_CP_PID=$!
exec 4>"$TMP/fifo_checkpoint"
printf '%s\n' \
    "BEGIN ISOLATION LEVEL REPEATABLE READ;" \
    "SELECT version AS saved_checkpoint FROM public.snapshot_checkpoint \\gset" \
    "SELECT change_tracking.current_version() AS next_checkpoint \\gset" \
    "\\! touch $TMP/checkpoint_ready" >&4
wait_for_file "$TMP/checkpoint_ready"

pq -c "INSERT INTO public.items VALUES (402, 'second_batch')" >/dev/null
bump_barrier
CP_SECOND=$(pq -c "SELECT change_tracking.current_version()")

printf '%s\n' \
    "INSERT INTO public.snapshot_replica (id, v)" \
    "SELECT ct.id, s.v" \
    "FROM change_tracking.$ITEMS_FN(:saved_checkpoint) AS ct" \
    "JOIN public.items AS s ON s.id = ct.id" \
    "WHERE ct.change_operation IN ('I', 'U')" \
    "ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v;" \
    "DELETE FROM public.snapshot_replica AS r" \
    "WHERE EXISTS (" \
    "    SELECT 1 FROM change_tracking.$ITEMS_FN(:saved_checkpoint) AS ct" \
    "    WHERE ct.id = r.id AND ct.change_operation = 'D'" \
    ");" \
    "UPDATE public.snapshot_checkpoint SET version = :next_checkpoint;" \
    "COMMIT;" \
    "\\q" >&4
exec 4>&-
wait "$SESSION_CP_PID"
if grep -q "ERROR" "$TMP/session_checkpoint.out"; then
    cat "$TMP/session_checkpoint.out"
    fail "checkpoint snapshot session reported an error"
fi

assert_eq "first batch applied only its visible insert" "1|0" \
    "$(pq -c "SELECT count(*) FILTER (WHERE id = 401), count(*) FILTER (WHERE id = 402) FROM public.snapshot_replica")"
assert_eq "first batch saved its snapshot checkpoint" "$CP_FIRST" \
    "$(pq -c "SELECT version FROM public.snapshot_checkpoint")"
assert_eq "concurrent commit advanced source checkpoint" "$CP_SECOND" \
    "$(pq -c "SELECT change_tracking.current_version()")"

pq >/dev/null <<SQL
BEGIN ISOLATION LEVEL REPEATABLE READ;
SELECT version AS saved_checkpoint FROM public.snapshot_checkpoint \gset
SELECT change_tracking.current_version() AS next_checkpoint \gset
INSERT INTO public.snapshot_replica (id, v)
SELECT ct.id, s.v
FROM change_tracking.$ITEMS_FN(:saved_checkpoint) AS ct
JOIN public.items AS s ON s.id = ct.id
WHERE ct.change_operation IN ('I', 'U')
ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v;
DELETE FROM public.snapshot_replica AS r
WHERE EXISTS (
    SELECT 1 FROM change_tracking.$ITEMS_FN(:saved_checkpoint) AS ct
    WHERE ct.id = r.id AND ct.change_operation = 'D'
);
UPDATE public.snapshot_checkpoint SET version = :next_checkpoint;
COMMIT;
SQL
assert_eq "second batch applied concurrent insert" "1" \
    "$(pq -c "SELECT count(*) FROM public.snapshot_replica WHERE id = 402")"
assert_eq "second batch saved newer checkpoint" "$CP_SECOND" \
    "$(pq -c "SELECT version FROM public.snapshot_checkpoint")"
DIFF_SNAPSHOT=$(pq -c "SELECT count(*) FROM (
    (SELECT id, v FROM public.items EXCEPT SELECT id, v FROM public.snapshot_replica)
    UNION ALL
    (SELECT id, v FROM public.snapshot_replica EXCEPT SELECT id, v FROM public.items)
) diff")
assert_eq "snapshot replica converges after second batch" "0" "$DIFF_SNAPSHOT"

echo "=== convergence after drain ==="
pq >/dev/null <<SQL
INSERT INTO public.items_replica (id, v)
SELECT ct.id, s.v
FROM change_tracking.$ITEMS_FN($CP0) AS ct
JOIN public.items AS s ON s.id = ct.id
WHERE ct.change_operation IN ('I', 'U')
ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v;
DELETE FROM public.items_replica AS r
WHERE EXISTS (
    SELECT 1 FROM change_tracking.$ITEMS_FN($CP0) AS ct
    WHERE ct.id = r.id AND ct.change_operation = 'D'
);
INSERT INTO public.comp_replica (k, d, n, v)
SELECT ct.k, ct.d, s.n, s.v
FROM change_tracking.$COMP_FN($CP0) AS ct
JOIN public.comp AS s ON s.k = ct.k AND s.d = ct.d
WHERE ct.change_operation IN ('I', 'U')
ON CONFLICT (k, d) DO UPDATE SET n = EXCLUDED.n, v = EXCLUDED.v;
DELETE FROM public.comp_replica AS r
WHERE EXISTS (
    SELECT 1 FROM change_tracking.$COMP_FN($CP0) AS ct
    WHERE ct.k = r.k AND ct.d = r.d AND ct.change_operation = 'D'
);
SQL
DIFF_ITEMS=$(pq -c "SELECT count(*) FROM (
    (SELECT id, v FROM public.items EXCEPT SELECT id, v FROM public.items_replica)
    UNION ALL
    (SELECT id, v FROM public.items_replica EXCEPT SELECT id, v FROM public.items)
) diff")
assert_eq "items replica converges in both directions" "0" "$DIFF_ITEMS"
DIFF_COMP=$(pq -c "SELECT count(*) FROM (
    (SELECT k, d, n, v FROM public.comp EXCEPT SELECT k, d, n, v FROM public.comp_replica)
    UNION ALL
    (SELECT k, d, n, v FROM public.comp_replica EXCEPT SELECT k, d, n, v FROM public.comp)
) diff")
assert_eq "comp replica converges in both directions" "0" "$DIFF_COMP"

echo "=== cleanup ==="
stop_consumer
pq -c "DROP EXTENSION pg_change_tracking" >/dev/null
assert_eq "slot inactive before drop" "t" \
    "$(pq -c "SELECT NOT active FROM pg_replication_slots WHERE slot_name='$SLOT'")"
pq -c "SELECT pg_drop_replication_slot('$SLOT')" >/dev/null
SLOT_OWNED=0
assert_eq "slot removed" "0" \
    "$(pq -c "SELECT count(*) FROM pg_replication_slots WHERE slot_name='$SLOT'")"
pq -c "DROP PUBLICATION $PUB" >/dev/null
PUB_OWNED=0
assert_eq "publication removed" "0" \
    "$(pq -c "SELECT count(*) FROM pg_publication WHERE pubname='$PUB'")"
dropdb "$DB"
DB_CREATED=0
echo "results: $RESULTS_DIR"
