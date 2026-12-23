#!/usr/bin/env bash
set -euo pipefail

source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

DB="${PGCT_IDLE_DB:-pgct_test_idle_memory}"
SLOT="${PGCT_IDLE_SLOT:-pgct_test_idle_slot}"
PUB="${PGCT_IDLE_PUB:-pgct_test_idle_pub}"
RESULTS_DIR="${PGCT_RESULTS_DIR:-/results/idle-memory-$(date -u +%Y%m%dT%H%M%SZ)-$$}"
mkdir -p "$RESULTS_DIR"
CONSUMER_LOG="$RESULTS_DIR/consumer.log"
TMP=$(mktemp -d /tmp/pgct-idle.XXXXXX)
DB_CREATED=0
SLOT_OWNED=0
CONSUMER_PID=

exec > >(tee "$RESULTS_DIR/idle_memory.log") 2>&1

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
CREATE TABLE public.barrier (id integer PRIMARY KEY, v integer);
CREATE TABLE public.unpublished (id integer PRIMARY KEY, v text);
INSERT INTO public.items SELECT g, 'init' || g FROM generate_series(1, 20) AS g;
INSERT INTO public.barrier VALUES (1, 0);
SELECT change_tracking.enable('public.items');
SELECT change_tracking.enable('public.barrier');
CREATE PUBLICATION pgct_test_idle_pub FOR TABLE public.items, public.barrier;
SQL

LOAD_SQL="$TMP/load.sql"
cat > "$LOAD_SQL" <<'SQL'
INSERT INTO public.items_replica SELECT * FROM public.items;
SQL
"$CONSUMER" bootstrap \
    --conninfo "$CONNINFO dbname=$DB" \
    --slot "$SLOT" --publication "$PUB" --load-sql "$LOAD_SQL"
SLOT_OWNED=1
ITEMS_FN=$(pq -c "SELECT change_function FROM change_tracking.tracked_relations WHERE relation='public.items'::regclass")
ITEMS_TID=$(pq -c "SELECT tracking_id FROM _change_tracking.relations WHERE relid='public.items'::regclass")
init_barrier

start_consumer
bump_barrier

slot_query() {
    pq -c "SELECT slot_name, active, restart_lsn, confirmed_flush_lsn,
                  wal_status, invalidation_reason, safe_wal_size,
                  pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)::bigint
           FROM pg_replication_slots WHERE slot_name='$SLOT'"
}

echo "=== idle: no source writers, versions and progress stop growing ==="
STATE_BEFORE=$(pq -c "SELECT last_applied_version || '|' || applied_transactions || '|' || applied_events || '|' || updated_at FROM _change_tracking.consumer_state")
VERSIONS_BEFORE=$(pq -c "SELECT count(*) FROM _change_tracking.versions")
AUX_BEFORE=$(pq -c "SELECT count(*) FROM _change_tracking.track_$ITEMS_TID")
echo "idle state before: $STATE_BEFORE"
sleep 2
STATE_AFTER=$(pq -c "SELECT last_applied_version || '|' || applied_transactions || '|' || applied_events || '|' || updated_at FROM _change_tracking.consumer_state")
assert_eq "idle versions/progress stop growing" "$STATE_BEFORE" "$STATE_AFTER"
assert_eq "idle version rows unchanged" "$VERSIONS_BEFORE" \
    "$(pq -c "SELECT count(*) FROM _change_tracking.versions")"
assert_eq "idle raw events unchanged" "$AUX_BEFORE" \
    "$(pq -c "SELECT count(*) FROM _change_tracking.track_$ITEMS_TID")"

echo "=== WAL retention from unpublished table ==="
RET_BEFORE=$(pq -c "SELECT pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)::bigint FROM pg_replication_slots WHERE slot_name='$SLOT'")
slot_query
pq -c "INSERT INTO public.unpublished SELECT g, 'wal' FROM generate_series(1, 3000) AS g" >/dev/null
RET_UNPUB=$(pq -c "SELECT pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)::bigint FROM pg_replication_slots WHERE slot_name='$SLOT'")
slot_query
[ "$RET_UNPUB" -gt "$RET_BEFORE" ] || fail "unpublished writes did not increase retained WAL"
echo "ok - unpublished WAL increased retained bytes from $RET_BEFORE to $RET_UNPUB"
assert_eq "unpublished writes consumed no version" "$STATE_AFTER" \
    "$(pq -c "SELECT last_applied_version || '|' || applied_transactions || '|' || applied_events || '|' || updated_at FROM _change_tracking.consumer_state")"
bump_barrier
DURABLE_END=$(pq -c "SELECT last_applied_end_lsn::text FROM _change_tracking.consumer_state")
CONFIRMED=$(pq -c "SELECT confirmed_flush_lsn::text FROM pg_replication_slots WHERE slot_name='$SLOT'")
assert_eq "barrier confirmed durable end" "$DURABLE_END" "$CONFIRMED"
slot_query
RET_BARRIER=$(pq -c "SELECT pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)::bigint FROM pg_replication_slots WHERE slot_name='$SLOT'")
echo "retained bytes before=$RET_BEFORE unpublished=$RET_UNPUB after_barrier=$RET_BARRIER"

echo "=== large transaction and many changes on one key ==="
rss() {
    awk '/^VmRSS:|^VmHWM:/ {printf "%s%s", sep, $0; sep="; "}' \
        "/proc/$CONSUMER_PID/status"
}
RSS_BEFORE=$(rss)
TEMP_BEFORE=$(pq -c "SELECT temp_files || '|' || temp_bytes FROM pg_stat_database WHERE datname=current_database()")
CP_LARGE=$(pq -c "SELECT change_tracking.current_version()")
STATE_LARGE_BEFORE=$(pq -c "SELECT applied_transactions || '|' || applied_events FROM _change_tracking.consumer_state")
START_NS=$(date +%s%N)
pq >/dev/null <<SQL
BEGIN;
DO \$\$
BEGIN
    FOR i IN 1..5000 LOOP
        UPDATE public.items SET v = 'many' WHERE id = 1;
    END LOOP;
END
\$\$;
INSERT INTO public.items
SELECT g, 'bulk' FROM generate_series(10000, 14999) AS g;
COMMIT;
SQL
COMMIT_NS=$(date +%s%N)
bump_barrier
DRAIN_NS=$(date +%s%N)
RSS_AFTER=$(rss)
SOURCE_MS=$(((COMMIT_NS - START_NS) / 1000000))
DRAIN_MS=$(((DRAIN_NS - COMMIT_NS) / 1000000))
echo "source_tx_ms=$SOURCE_MS drain_ms=$DRAIN_MS"
echo "rss_before=[$RSS_BEFORE]"
echo "rss_after=[$RSS_AFTER]"
assert_eq "large transaction consumed one version plus barrier" "$((CP_LARGE + 2))" \
    "$(pq -c "SELECT last_applied_version FROM _change_tracking.consumer_state")"
assert_eq "large transaction event counts" "$((${STATE_LARGE_BEFORE%%|*} + 2))|$((${STATE_LARGE_BEFORE##*|} + 10001))" \
    "$(pq -c "SELECT applied_transactions || '|' || applied_events FROM _change_tracking.consumer_state")"
assert_eq "many changes raw rows once" "5000" \
    "$(pq -c "SELECT count(*) FROM _change_tracking.track_$ITEMS_TID WHERE id=1 AND change_version=$((CP_LARGE + 1))")"
assert_eq "bulk inserts raw rows once" "5000" \
    "$(pq -c "SELECT count(*) FROM _change_tracking.track_$ITEMS_TID WHERE id BETWEEN 10000 AND 14999 AND change_version=$((CP_LARGE + 1))")"
assert_eq "consolidated many-change key" "1|U" \
    "$(pq -c "SELECT count(*), max(change_operation) FROM change_tracking.$ITEMS_FN($CP_LARGE) WHERE id=1")"
assert_eq "consolidated total changed keys" "5001" \
    "$(pq -c "SELECT count(*) FROM change_tracking.$ITEMS_FN($CP_LARGE)")"
EXPLAIN_START_NS=$(date +%s%N)
"${PSQL:-psql}" "${PQ_OPTS[@]}" -d "$DB" \
    -c "EXPLAIN (ANALYZE, BUFFERS, COSTS OFF) SELECT * FROM change_tracking.$ITEMS_FN($CP_LARGE)" \
    > "$RESULTS_DIR/large_explain.txt"
EXPLAIN_NS=$(date +%s%N)
TEMP_AFTER=$(pq -c "SELECT temp_files || '|' || temp_bytes FROM pg_stat_database WHERE datname=current_database()")
echo "consolidation_ms=$(((EXPLAIN_NS - EXPLAIN_START_NS) / 1000000))"
echo "temp_before=$TEMP_BEFORE temp_after=$TEMP_AFTER"
echo "explain saved at $RESULTS_DIR/large_explain.txt"
grep -E "Execution Time|Disk|Spill|Sort Method|HashAggregate|Planning" \
    "$RESULTS_DIR/large_explain.txt" || true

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
