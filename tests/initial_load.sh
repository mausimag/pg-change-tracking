#!/usr/bin/env bash
set -euo pipefail

source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

DB="${PGCT_LOAD_DB:-pgct_test_initial_load}"
SLOT="${PGCT_LOAD_SLOT:-pgct_test_load_slot}"
PUB="${PGCT_LOAD_PUB:-pgct_test_load_pub}"
RESULTS_DIR="${PGCT_RESULTS_DIR:-/results/initial-load-$(date -u +%Y%m%dT%H%M%SZ)-$$}"
mkdir -p "$RESULTS_DIR"
CONSUMER_LOG="$RESULTS_DIR/consumer.log"
TMP=$(mktemp -d /tmp/pgct-initial-load.XXXXXX)
DB_CREATED=0
SLOT_OWNED=0
CONSUMER_PID=

exec > >(tee "$RESULTS_DIR/initial_load.log") 2>&1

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
    v text,
    PRIMARY KEY (k, d)
);
CREATE TABLE public.comp_replica (
    k text COLLATE "C",
    d date,
    v text,
    PRIMARY KEY (k, d)
);
CREATE TABLE public.barrier (id integer PRIMARY KEY, v integer);
CREATE TABLE public.extra (id integer PRIMARY KEY);
INSERT INTO public.items SELECT g, 'init' || g FROM generate_series(1, 20) AS g;
INSERT INTO public.comp VALUES
    ('a', '2026-01-01', 'x'),
    ('b', '2026-01-02', 'y');
INSERT INTO public.items_replica VALUES (1, 'stale'), (999, 'obsolete');
INSERT INTO public.comp_replica VALUES ('z', '2000-01-01', 'obsolete');
INSERT INTO public.barrier VALUES (1, 0);
SELECT change_tracking.enable('public.items');
SELECT change_tracking.enable('public.comp');
SELECT change_tracking.enable('public.barrier');
CREATE PUBLICATION pgct_test_load_pub
    FOR TABLE public.items, public.comp, public.barrier;
SQL

LOAD_SQL="$TMP/load.sql"
cat > "$LOAD_SQL" <<'SQL'
SELECT pg_sleep(2);
DELETE FROM public.items_replica;
DELETE FROM public.comp_replica;
INSERT INTO public.items_replica SELECT * FROM public.items;
INSERT INTO public.comp_replica SELECT * FROM public.comp;
SQL

echo "=== bootstrap with concurrent writer during snapshot load ==="
"$CONSUMER" bootstrap \
    --conninfo "$CONNINFO dbname=$DB" \
    --slot "$SLOT" --publication "$PUB" --load-sql "$LOAD_SQL" \
    >"$RESULTS_DIR/bootstrap.log" 2>&1 &
BOOT_PID=$!
SLOT_OWNED=1

for i in $(seq 1 200); do
    if [ "$(pq -c "SELECT count(*) FROM pg_replication_slots WHERE slot_name='$SLOT'")" = "1" ]; then
        break
    fi
    [ "$i" -lt 200 ] || fail "slot did not appear during bootstrap"
    sleep 0.01
done

ENABLE_LOG="$TMP/enable-during-bootstrap.log"
set +e
timeout 30 psql -X -q -v ON_ERROR_STOP=1 -v VERBOSITY=verbose -At -d "$DB" \
    -c "SELECT change_tracking.enable('public.extra')" \
    > "$ENABLE_LOG" 2>&1 &
ENABLE_PID=$!
set -e

pq >/dev/null <<SQL
BEGIN;
INSERT INTO public.items VALUES (50, 'during_load');
UPDATE public.comp SET v = 'during_load'
    WHERE k = 'a' AND d = '2026-01-01';
COMMIT;
SQL
touch "$TMP/writer_committed"
echo "writer committed while bootstrap load snapshot was open"

wait "$BOOT_PID"
grep -q "bootstrap complete" "$RESULTS_DIR/bootstrap.log" ||
    { cat "$RESULTS_DIR/bootstrap.log"; fail "bootstrap failed"; }
echo "ok - bootstrap completed after concurrent write"

set +e
wait "$ENABLE_PID"
ENABLE_RC=$?
set -e
if [ "$ENABLE_RC" -eq 0 ] || [ "$ENABLE_RC" -eq 124 ] ||
   ! grep -q "ERROR:  55000: cannot change tracked relations while another change tracking administrative operation is in progress" "$ENABLE_LOG"; then
    cat "$ENABLE_LOG"
    fail "concurrent enable was not rejected with SQLSTATE 55000"
fi
echo "ok - concurrent enable rejected after bootstrap"
assert_eq "racing enable left extra unregistered" "0" \
    "$(pq -c "SELECT count(*) FROM change_tracking.tracked_relations WHERE relation = 'public.extra'::regclass")"
assert_eq "racing enable left version unchanged" "3|3" \
    "$(pq -c "SELECT last_version || '|' || change_tracking.current_version() FROM _change_tracking.state")"

assert_eq "snapshot replica excludes concurrent insert" "0" \
    "$(pq -c "SELECT count(*) FROM public.items_replica WHERE id=50")"
assert_eq "source contains concurrent insert" "1" \
    "$(pq -c "SELECT count(*) FROM public.items WHERE id=50")"
assert_eq "snapshot replica excludes concurrent update" "x" \
    "$(pq -c "SELECT v FROM public.comp_replica WHERE k='a' AND d='2026-01-01'")"
assert_eq "source contains concurrent update" "during_load" \
    "$(pq -c "SELECT v FROM public.comp WHERE k='a' AND d='2026-01-01'")"
assert_eq "snapshot replica replaced existing key" "init1" \
    "$(pq -c "SELECT v FROM public.items_replica WHERE id=1")"
assert_eq "snapshot replica removed obsolete key" "0" \
    "$(pq -c "SELECT count(*) FROM public.items_replica WHERE id=999")"
assert_eq "comp replica removed obsolete key" "0" \
    "$(pq -c "SELECT count(*) FROM public.comp_replica WHERE k='z'")"

CP0=$(pq -c "SELECT last_applied_version FROM _change_tracking.consumer_state")
ITEMS_FN=$(pq -c "SELECT change_function FROM change_tracking.tracked_relations WHERE relation='public.items'::regclass")
COMP_FN=$(pq -c "SELECT change_function FROM change_tracking.tracked_relations WHERE relation='public.comp'::regclass")
init_barrier

echo "=== start consumer and drain concurrent write ==="
start_consumer
bump_barrier
assert_eq "concurrent write captured once" "1" \
    "$(pq -c "SELECT count(*) FROM change_tracking.$ITEMS_FN($CP0) WHERE id=50 AND change_operation='I'")"
assert_eq "concurrent update captured once" "1" \
    "$(pq -c "SELECT count(*) FROM change_tracking.$COMP_FN($CP0) WHERE k='a' AND d='2026-01-01' AND change_operation='U'")"
assert_eq "transactions applied" "2" \
    "$(pq -c "SELECT applied_transactions FROM _change_tracking.consumer_state")"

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
INSERT INTO public.comp_replica (k, d, v)
SELECT ct.k, ct.d, s.v
FROM change_tracking.$COMP_FN($CP0) AS ct
JOIN public.comp AS s ON s.k = ct.k AND s.d = ct.d
WHERE ct.change_operation IN ('I', 'U')
ON CONFLICT (k, d) DO UPDATE SET v = EXCLUDED.v;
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
assert_eq "items converge in both directions after drain" "0" "$DIFF_ITEMS"
DIFF_COMP=$(pq -c "SELECT count(*) FROM (
    (SELECT k, d, v FROM public.comp EXCEPT SELECT k, d, v FROM public.comp_replica)
    UNION ALL
    (SELECT k, d, v FROM public.comp_replica EXCEPT SELECT k, d, v FROM public.comp)
) diff")
assert_eq "comp converges in both directions after drain" "0" "$DIFF_COMP"

echo "=== cleanup ==="
stop_consumer
pq -c "DROP EXTENSION pg_change_tracking" >/dev/null
pq -c "SELECT pg_drop_replication_slot('$SLOT')" >/dev/null
SLOT_OWNED=0
assert_eq "slot removed" "0" \
    "$(pq -c "SELECT count(*) FROM pg_replication_slots WHERE slot_name='$SLOT'")"
pq -c "DROP PUBLICATION $PUB" >/dev/null
dropdb "$DB"
DB_CREATED=0
echo "results: $RESULTS_DIR"
