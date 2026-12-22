#!/usr/bin/env bash
set -euo pipefail

source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

RESULTS_DIR="${PGCT_RESULTS_DIR:-/results/failures-$(date -u +%Y%m%dT%H%M%SZ)-$$}"
mkdir -p "$RESULTS_DIR"
CONSUMER_LOG="$RESULTS_DIR/consumer.log"
TMP=$(mktemp -d /tmp/pgct-failures.XXXXXX)
CREATED_DBS=()
CREATED_SLOTS=()
CONSUMER_PID=

exec > >(tee "$RESULTS_DIR/failures.log") 2>&1

cleanup_all() {
    set +e
    if [ -n "${CONSUMER_PID:-}" ] && kill -0 "$CONSUMER_PID" 2>/dev/null; then
        kill -TERM "$CONSUMER_PID" 2>/dev/null
        wait "$CONSUMER_PID" 2>/dev/null
    fi
    CONSUMER_PID=
    if [ "${KEEP_TEST_DB:-0}" != "1" ]; then
        for slot in "${CREATED_SLOTS[@]:-}"; do
            [ -n "$slot" ] || continue
            pq_db postgres -c "SELECT pg_drop_replication_slot('$slot')" \
                >/dev/null 2>&1 || true
        done
        for db in "${CREATED_DBS[@]:-}"; do
            [ -n "$db" ] || continue
            dropdb --if-exists "$db" >/dev/null 2>&1 || true
        done
    fi
    rm -rf "$TMP"
}
cleanup() {
    local rc=$?
    cleanup_all
    exit "$rc"
}
trap cleanup EXIT

new_db() {
    local db=$1
    if psql -X -q -At -d postgres -c "SELECT 1 FROM pg_database WHERE datname='$db'" | grep -q 1; then
        fail "database $db already exists"
    fi
    createdb "$db"
    CREATED_DBS+=("$db")
}

ensure_slot_free() {
    local slot=$1
    if pq_db postgres -c "SELECT 1 FROM pg_replication_slots WHERE slot_name='$slot'" | grep -q 1; then
        fail "slot $slot already exists"
    fi
}

setup_basic() {
    local db=$1
    local pub=$2
    pq_db "$db" >/dev/null <<SQL
CREATE EXTENSION pg_change_tracking;
CREATE TABLE public.items (id integer PRIMARY KEY, v text);
CREATE TABLE public.items_replica (id integer PRIMARY KEY, v text);
CREATE TABLE public.barrier (id integer PRIMARY KEY, v integer);
INSERT INTO public.items VALUES (1, 'one'), (2, 'two');
INSERT INTO public.barrier VALUES (1, 0);
SELECT change_tracking.enable_logical('public.items');
SELECT change_tracking.enable_logical('public.barrier');
CREATE PUBLICATION $pub FOR TABLE public.items, public.barrier;
SQL
}

make_load_sql() {
    local path=$1
    cat > "$path" <<'SQL'
INSERT INTO public.items_replica SELECT * FROM public.items;
SQL
}

stream_expect_error() {
    local label=$1
    local db=$2
    local slot=$3
    local pub=$4
    local pattern=$5
    local log=$TMP/stream-error.log
    local rc=0
    set +e
    timeout 10 "$CONSUMER" stream \
        --conninfo "$CONNINFO dbname=$db" \
        --slot "$slot" --publication "$pub" >"$log" 2>&1
    rc=$?
    set -e
    if [ "$rc" -eq 0 ] || [ "$rc" -eq 124 ]; then
        cat "$log"
        fail "$label: expected nonzero error exit, got $rc"
    fi
    if ! grep -q "$pattern" "$log"; then
        cat "$log"
        fail "$label: missing diagnostic pattern [$pattern]"
    fi
    echo "ok - $label"
}

echo "=== bootstrap failure cleans only its own slot and can be retried ==="
DB="pgct_exp2_bootfail"
SLOT="pgct_exp2_bootfail_slot"
PUB="pgct_exp2_bootfail_pub"
new_db "$DB"
setup_basic "$DB" "$PUB"
ensure_slot_free "$SLOT"
filter_items() {
    pq_db "$DB" -c "ALTER PUBLICATION $PUB SET TABLE public.items WHERE (id > 1), public.barrier"
}
filter_items
make_load_sql "$TMP/filtered.sql"
if "$CONSUMER" bootstrap --conninfo "$CONNINFO dbname=$DB" \
    --slot "$SLOT" --publication "$PUB" --load-sql "$TMP/filtered.sql" \
    >"$TMP/filter.log" 2>&1; then
    fail "bootstrap accepted a row filter"
fi
grep -q 'row filter' "$TMP/filter.log" || fail "missing row filter diagnostic"
ensure_slot_free "$SLOT"
echo "ok - bootstrap refused row filter"
pq_db "$DB" -c "ALTER PUBLICATION $PUB SET TABLE public.items, public.barrier"
BAD_SQL="$TMP/bad-load.sql"
cat > "$BAD_SQL" <<'SQL'
INSERT INTO public.items_replica SELECT * FROM public.items;
SELECT 1 / 0;
SQL
set +e
"$CONSUMER" bootstrap \
    --conninfo "$CONNINFO dbname=$DB" \
    --slot "$SLOT" --publication "$PUB" --load-sql "$BAD_SQL" \
    >"$TMP/bootfail.log" 2>&1
BOOT_RC=$?
set -e
[ "$BOOT_RC" -ne 0 ] || fail "bootstrap with invalid load should fail"
grep -q "initial load failed" "$TMP/bootfail.log" || {
    cat "$TMP/bootfail.log"
    fail "bootstrap failure diagnostic missing"
}
echo "ok - bootstrap failed on invalid load"
assert_eq "failed bootstrap left no slot" "0" \
    "$(pq_db "$DB" -c "SELECT count(*) FROM pg_replication_slots WHERE slot_name='$SLOT'")"
assert_eq "failed bootstrap left no logical state" "0" \
    "$(pq_db "$DB" -c "SELECT count(*) FROM _change_tracking.logical_state")"
assert_eq "failed bootstrap rolled back load" "0" \
    "$(pq_db "$DB" -c "SELECT count(*) FROM public.items_replica")"
GOOD_SQL="$TMP/good-load.sql"
make_load_sql "$GOOD_SQL"
"$CONSUMER" bootstrap \
    --conninfo "$CONNINFO dbname=$DB" \
    --slot "$SLOT" --publication "$PUB" --load-sql "$GOOD_SQL"
CREATED_SLOTS+=("$SLOT")
assert_eq "retried bootstrap persisted load" "2" \
    "$(pq_db "$DB" -c "SELECT count(*) FROM public.items_replica")"

filter_items
stream_expect_error "restart refused row filter" "$DB" "$SLOT" "$PUB" "row filter"

echo "=== missing slot fails explicitly and keeps checkpoint ==="
DB="pgct_exp2_missing"
SLOT="pgct_exp2_missing_slot"
PUB="pgct_exp2_missing_pub"
new_db "$DB"
setup_basic "$DB" "$PUB"
ensure_slot_free "$SLOT"
"$CONSUMER" bootstrap \
    --conninfo "$CONNINFO dbname=$DB" \
    --slot "$SLOT" --publication "$PUB" --load-sql "$GOOD_SQL"
pq_db "$DB" -c "SELECT pg_drop_replication_slot('$SLOT')" >/dev/null
stream_expect_error "missing slot" "$DB" "$SLOT" "$PUB" "does not exist"
assert_eq "missing slot checkpoint untouched" "0|ready" \
    "$(pq_db "$DB" -c "SELECT applied_transactions || '|' || status FROM _change_tracking.logical_state")"

echo "=== slot identity mismatch fails explicitly ==="
DB="pgct_exp2_slotid"
SLOT="pgct_exp2_slotid_slot"
PUB="pgct_exp2_slotid_pub"
new_db "$DB"
setup_basic "$DB" "$PUB"
ensure_slot_free "$SLOT"
"$CONSUMER" bootstrap \
    --conninfo "$CONNINFO dbname=$DB" \
    --slot "$SLOT" --publication "$PUB" --load-sql "$GOOD_SQL"
pq_db "$DB" -c "SELECT pg_drop_replication_slot('$SLOT')" >/dev/null
pq_db "$DB" -c "SELECT pg_create_physical_replication_slot('$SLOT')" >/dev/null
stream_expect_error "slot identity mismatch" "$DB" "$SLOT" "$PUB" "identity does not match"
pq_db "$DB" -c "SELECT pg_drop_replication_slot('$SLOT')" >/dev/null

echo "=== slot ahead of durable checkpoint fails explicitly ==="
DB="pgct_exp2_ahead"
SLOT="pgct_exp2_ahead_slot"
PUB="pgct_exp2_ahead_pub"
new_db "$DB"
setup_basic "$DB" "$PUB"
ensure_slot_free "$SLOT"
"$CONSUMER" bootstrap \
    --conninfo "$CONNINFO dbname=$DB" \
    --slot "$SLOT" --publication "$PUB" --load-sql "$GOOD_SQL"
CREATED_SLOTS+=("$SLOT")
init_barrier
start_consumer
bump_barrier
stop_consumer
INITIAL=$(pq_db "$DB" -c "SELECT initial_version FROM _change_tracking.logical_state")
pq_db "$DB" >/dev/null <<SQL
DELETE FROM _change_tracking.versions WHERE version > $INITIAL;
UPDATE _change_tracking.state SET last_version = $INITIAL;
UPDATE _change_tracking.logical_state
SET last_applied_version = $INITIAL,
    last_applied_commit_lsn = consistent_point,
    last_applied_end_lsn = consistent_point,
    applied_transactions = 0,
    applied_events = 0;
SQL
stream_expect_error "slot ahead of checkpoint" "$DB" "$SLOT" "$PUB" "ahead of durable checkpoint"

echo "=== TRUNCATE invalidates state and protects checkpoint ==="
DB="pgct_exp2_truncate"
SLOT="pgct_exp2_truncate_slot"
PUB="pgct_exp2_truncate_pub"
new_db "$DB"
setup_basic "$DB" "$PUB"
ensure_slot_free "$SLOT"
"$CONSUMER" bootstrap \
    --conninfo "$CONNINFO dbname=$DB" \
    --slot "$SLOT" --publication "$PUB" --load-sql "$GOOD_SQL"
CREATED_SLOTS+=("$SLOT")
init_barrier
CONSUMER_LOG="$RESULTS_DIR/truncate-consumer.log"
start_consumer
bump_barrier
V_BEFORE=$(pq_db "$DB" -c "SELECT last_applied_version || '|' || last_applied_end_lsn || '|' || applied_transactions || '|' || applied_events FROM _change_tracking.logical_state")
pq_db "$DB" -c "TRUNCATE public.items" >/dev/null
wait_consumer_exit 1
assert_eq "truncate preserved durable checkpoint" "$V_BEFORE" \
    "$(pq_db "$DB" -c "SELECT last_applied_version || '|' || last_applied_end_lsn || '|' || applied_transactions || '|' || applied_events FROM _change_tracking.logical_state")"
assert_eq "truncate marked state invalid" "invalid" \
    "$(pq_db "$DB" -c "SELECT status FROM _change_tracking.logical_state")"
assert_eq "truncate diagnostic persisted" "t" \
    "$(pq_db "$DB" -c "SELECT invalid_reason ILIKE '%TRUNCATE%' FROM _change_tracking.logical_state")"
stream_expect_error "restart after truncate refused" "$DB" "$SLOT" "$PUB" "logical state is invalid"

echo "=== incompatible DDL invalidates state and protects checkpoint ==="
DB="pgct_exp2_ddl"
SLOT="pgct_exp2_ddl_slot"
PUB="pgct_exp2_ddl_pub"
new_db "$DB"
setup_basic "$DB" "$PUB"
ensure_slot_free "$SLOT"
"$CONSUMER" bootstrap \
    --conninfo "$CONNINFO dbname=$DB" \
    --slot "$SLOT" --publication "$PUB" --load-sql "$GOOD_SQL"
CREATED_SLOTS+=("$SLOT")
init_barrier
CONSUMER_LOG="$RESULTS_DIR/ddl-consumer.log"
start_consumer
bump_barrier
V_BEFORE=$(pq_db "$DB" -c "SELECT last_applied_version || '|' || last_applied_end_lsn || '|' || applied_transactions || '|' || applied_events FROM _change_tracking.logical_state")
pq_db "$DB" -c "ALTER TABLE public.items ADD COLUMN extra integer" >/dev/null
pq_db "$DB" -c "UPDATE public.items SET v = 'after_ddl' WHERE id = 1" >/dev/null
wait_consumer_exit 1
assert_eq "ddl preserved durable checkpoint" "$V_BEFORE" \
    "$(pq_db "$DB" -c "SELECT last_applied_version || '|' || last_applied_end_lsn || '|' || applied_transactions || '|' || applied_events FROM _change_tracking.logical_state")"
assert_eq "ddl marked state invalid" "invalid" \
    "$(pq_db "$DB" -c "SELECT status FROM _change_tracking.logical_state")"
assert_eq "ddl relation diagnostic persisted" "t" \
    "$(pq_db "$DB" -c "SELECT invalid_reason ILIKE '%Relation message%' FROM _change_tracking.logical_state")"
stream_expect_error "restart after ddl refused" "$DB" "$SLOT" "$PUB" "logical state is invalid"

echo "=== cleanup ==="
for slot in "${CREATED_SLOTS[@]}"; do
    wait_until "slot $slot inactive" pq_db postgres -c \
        "SELECT NOT active FROM pg_replication_slots WHERE slot_name='$slot'"
    pq_db postgres -c "SELECT pg_drop_replication_slot('$slot')" >/dev/null
done
assert_eq "all owned slots removed" "0" \
    "$(pq_db postgres -c "SELECT count(*) FROM pg_replication_slots WHERE slot_name LIKE 'pgct_exp2_%'")"
for db in "${CREATED_DBS[@]}"; do
    dropdb "$db"
done
CREATED_SLOTS=()
CREATED_DBS=()
echo "results: $RESULTS_DIR"
