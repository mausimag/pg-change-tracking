#!/usr/bin/env bash
set -euo pipefail

source "$(dirname "${BASH_SOURCE[0]}")/tests/lib.sh"

BINDIR=$(pg_config --bindir)
PSQL=${PSQL:-"$BINDIR/psql"}
PGBENCH=${PGBENCH:-"$BINDIR/pgbench"}
CREATEDB=${CREATEDB:-"$BINDIR/createdb"}
DROPDB=${DROPDB:-"$BINDIR/dropdb"}

DURATION=${DURATION:-60}
CLIENTS=${CLIENTS:-8}
RATE=${RATE:-0}
rate_args=()
[[ "$RATE" =~ ^(0|[1-9][0-9]*)$ ]] || fail "invalid RATE"
if ((RATE)); then rate_args=(-R "$RATE"); fi
[[ "$DURATION" =~ ^[1-9][0-9]*$ ]] || fail "invalid DURATION"
MARKER_INTERVAL=${MARKER_INTERVAL:-0.5}
[[ "$MARKER_INTERVAL" =~ ^[0-9]+([.][0-9]+)?$ ]] || fail "invalid MARKER_INTERVAL"
WARMUP=${WARMUP:-50}
INITIAL_ROWS=${INITIAL_ROWS:-10000}
INSERT_MAX=$((INITIAL_ROWS * 20))
MAX_RETAINED_BYTES=${MAX_RETAINED_BYTES:-200000000}
DB="pgct_exp2_sustained_$$"
SLOT="pgct_exp2_sus_slot_$$"
PUB="pgct_exp2_sus_pub_$$"
RESULTS_DIR=${PGCT_RESULTS_DIR:-/results/sustained-$(date -u +%Y%m%dT%H%M%SZ)-$$}
mkdir -p "$RESULTS_DIR"
if [ -e "$RESULTS_DIR/sustained.tsv" ]; then
    echo "refusing to overwrite $RESULTS_DIR/sustained.tsv" >&2
    exit 1
fi
TMP=$(mktemp -d /tmp/pgct-sustained.XXXXXX)
CONSUMER_LOG="$RESULTS_DIR/consumer.log"
WORKLOAD="$TMP/workload.sql"
printf '\\set k random(1, %s)\n\\set k2 random(%s, %s) + :client_id * %s\n' \
    "$INITIAL_ROWS" "$((INITIAL_ROWS + 1))" "$INSERT_MAX" "$INSERT_MAX" \
    > "$WORKLOAD"
cat >> "$WORKLOAD" <<'SQL'
BEGIN;
INSERT INTO public.bench_items VALUES (:k2, :k)
ON CONFLICT (id) DO UPDATE SET value = EXCLUDED.value;
UPDATE public.bench_items SET value = value + 1 WHERE id = :k;
DELETE FROM public.bench_items WHERE id = :k2;
COMMIT;
SQL

exec > >(tee "$RESULTS_DIR/sustained.log") 2>&1

DB_CREATED=0
SLOT_CREATED=0
CONSUMER_PID=
MARKER_PID=
OBSERVER_PID=
MONITOR_PID=
PGBENCH_PID=
SENT_PID=
WAIT_BARRIER_TRIES=24000

stop_pid() {
    local name=$1
    local pid=$2
    if [ -n "$pid" ] && kill -0 "$pid" 2>/dev/null; then
        kill -TERM "$pid" 2>/dev/null || true
        sleep 0.05
        kill -KILL "$pid" 2>/dev/null || true
        wait "$pid" 2>/dev/null || true
    fi
    echo "$name stopped"
}

cleanup() {
    local rc=$?
    set +e
    if [ -n "${SENT_PID:-}" ]; then
        printf '\\q\n' >&9 2>/dev/null || true
        exec 9>&- 2>/dev/null || true
    fi
    stop_pid sentinel "$SENT_PID"
    stop_pid observer "$OBSERVER_PID"
    stop_pid marker "$MARKER_PID"
    stop_pid monitor "$MONITOR_PID"
    stop_pid pgbench "$PGBENCH_PID"
    if [ -n "${CONSUMER_PID:-}" ] && kill -0 "$CONSUMER_PID" 2>/dev/null; then
        kill -TERM "$CONSUMER_PID" 2>/dev/null || true
        wait "$CONSUMER_PID" 2>/dev/null || true
    fi
    if [ "${KEEP_TEST_DB:-0}" != "1" ]; then
        if [ "$SLOT_CREATED" = "1" ] && [ "$DB_CREATED" = "1" ]; then
            pq_db postgres -c "SELECT pg_drop_replication_slot('$SLOT')" \
                >/dev/null 2>&1 || true
        fi
        if [ "$DB_CREATED" = "1" ]; then
            "$DROPDB" --if-exists "$DB" >/dev/null 2>&1 || true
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
pq <<SQL
CREATE EXTENSION pg_change_tracking;
SELECT change_tracking.configure(change_retention => interval '1 day');
CREATE TABLE public.bench_items (
    id integer PRIMARY KEY,
    value integer
);
INSERT INTO public.bench_items
SELECT g, g FROM generate_series(1, $INITIAL_ROWS) AS g;
CREATE TABLE public.bench_replica (
    id integer PRIMARY KEY,
    value integer
);
CREATE TABLE public.barrier (id integer PRIMARY KEY, v integer);
INSERT INTO public.barrier VALUES (1, 0);
CREATE TABLE public.bench_marks (
    id bigint PRIMARY KEY,
    committed_at timestamptz NOT NULL
);
SELECT change_tracking.enable_logical('public.bench_items');
SELECT change_tracking.enable_logical('public.barrier');
SELECT change_tracking.enable_logical('public.bench_marks');
CREATE PUBLICATION $PUB
    FOR TABLE public.bench_items, public.barrier, public.bench_marks;
SQL

cat > "$TMP/load.sql" <<'SQL'
INSERT INTO public.bench_replica SELECT * FROM public.bench_items;
SQL
"$CONSUMER" bootstrap \
    --conninfo "$CONNINFO dbname=$DB" \
    --slot "$SLOT" --publication "$PUB" --load-sql "$TMP/load.sql"
SLOT_CREATED=1
ITEMS_FN=$(pq -c "SELECT change_function FROM change_tracking.tracked_relations WHERE relation='public.bench_items'::regclass")
ITEMS_TID=$(pq -c "SELECT tracking_id FROM _change_tracking.relations WHERE relid='public.bench_items'::regclass")
MARKS_TID=$(pq -c "SELECT tracking_id FROM _change_tracking.relations WHERE relid='public.bench_marks'::regclass")
BARRIER_TID=$(pq -c "SELECT tracking_id FROM _change_tracking.relations WHERE relid='public.barrier'::regclass")

pq >/dev/null <<SQL
CREATE FUNCTION public.pgct_bench_wait_barrier(target_count bigint,
                                                timeout_ms integer)
RETURNS bigint
LANGUAGE plpgsql AS \$fn\$
DECLARE
    deadline timestamptz;
    c bigint;
BEGIN
    deadline := clock_timestamp() + make_interval(secs => timeout_ms / 1000.0);
    LOOP
        SELECT count(*) INTO c
        FROM _change_tracking.track_$BARRIER_TID WHERE id = 1;
        IF c >= target_count THEN
            RETURN (extract(epoch FROM clock_timestamp()) * 1000000)::bigint;
        END IF;
        IF clock_timestamp() >= deadline THEN
            RAISE EXCEPTION 'barrier timeout';
        END IF;
        PERFORM pg_sleep(0.001);
    END LOOP;
END
\$fn\$;
CREATE FUNCTION public.pgct_wait_mark(mark_id bigint, timeout_ms integer)
RETURNS text
LANGUAGE plpgsql AS \$fn\$
DECLARE
    deadline timestamptz;
    committed timestamptz;
    observed timestamptz;
    lag_us bigint;
BEGIN
    deadline := clock_timestamp() + make_interval(secs => timeout_ms / 1000.0);
    LOOP
        IF EXISTS (SELECT 1 FROM _change_tracking.track_$MARKS_TID
                   WHERE id = mark_id) THEN
            SELECT committed_at INTO committed
            FROM public.bench_marks WHERE id = mark_id;
            observed := clock_timestamp();
            lag_us := (extract(epoch FROM (observed - committed)) * 1000000)::bigint;
            RETURN mark_id::text || '|' || lag_us || '|' ||
                   (extract(epoch FROM observed) * 1000000)::bigint;
        END IF;
        IF clock_timestamp() >= deadline THEN
            RAISE EXCEPTION 'mark % timeout', mark_id;
        END IF;
        PERFORM pg_sleep(0.001);
    END LOOP;
END
\$fn\$;
SQL

start_consumer
init_barrier
BARRIER_TRACKING_ID=$BARRIER_TID
BARRIER_TARGET=$(pq -c "SELECT count(*) FROM _change_tracking.track_$BARRIER_TID WHERE id = 1")

echo "=== warmup ==="
warmup_out=$(PGOPTIONS='-c synchronous_commit=off' PGAPPNAME=pgct_bench_writer LC_ALL=C \
    "$PGBENCH" -n -M prepared -c "$CLIENTS" -j "$CLIENTS" \
    -t "$WARMUP" -f "$WORKLOAD" "$DB" 2>&1)
warmup_processed=$(printf '%s\n' "$warmup_out" |
    sed -n 's/^number of transactions actually processed: \([0-9]*\).*/\1/p' |
    head -n 1)
[ "$warmup_processed" = "$((CLIENTS * WARMUP))" ] ||
    fail "warmup processed $warmup_processed"
bump_barrier
pq -c "TRUNCATE public.bench_replica;
       INSERT INTO public.bench_replica SELECT * FROM public.bench_items" >/dev/null
CP_START=$(pq -c "SELECT last_applied_version FROM _change_tracking.logical_state")
TX_BEFORE=$(pq -c "SELECT applied_transactions FROM _change_tracking.logical_state")
EV_BEFORE=$(pq -c "SELECT applied_events FROM _change_tracking.logical_state")

echo "=== sustained logical load: clients=$CLIENTS duration=${DURATION}s ==="
sentinel_fifo="$TMP/sentinel.fifo"
sentinel_out="$TMP/sentinel.out"
mkfifo "$sentinel_fifo"
PGOPTIONS='-c synchronous_commit=off' PGAPPNAME=pgct_bench_sentinel \
    stdbuf -oL "$PSQL" -X -q -At -v ON_ERROR_STOP=1 -d "$DB" \
    < "$sentinel_fifo" > "$sentinel_out" 2>&1 &
SENT_PID=$!
exec 9>"$sentinel_fifo"
printf '\\echo SENT_READY\n' >&9
for i in $(seq 1 400); do
    grep -q SENT_READY "$sentinel_out" && break
    [ "$i" -lt 400 ] || fail "sentinel session did not start"
    sleep 0.005
done

marker_script="$TMP/markers.sql"
observer_script="$TMP/observer.sql"
n_markers=$(python3 -c "import math; print(math.ceil($DURATION / $MARKER_INTERVAL))")
echo 'SELECT clock_timestamp() AS started \gset' > "$marker_script"
for i in $(seq 1 "$n_markers"); do
    printf "SELECT pg_sleep_until(:'started'::timestamptz + %d * interval '%s seconds');\n" \
        "$((i - 1))" "$MARKER_INTERVAL" >> "$marker_script"
    printf 'INSERT INTO public.bench_marks (id, committed_at) VALUES (%d, clock_timestamp());\n' "$i" >> "$marker_script"
    printf 'SELECT public.pgct_wait_mark(%d, 120000);\n' "$i" >> "$observer_script"
done

cpu_before="$TMP/cpu_before"
cpu_after="$TMP/cpu_after"
python3 - "$cpu_before" <<'PY'
import sys
want = {"usage_usec": 0, "user_usec": 0, "system_usec": 0}
with open("/sys/fs/cgroup/cpu.stat") as f:
    for line in f:
        p = line.split()
        if len(p) == 2 and p[0] in want:
            want[p[0]] = int(p[1])
open(sys.argv[1], "w").write("%d %d %d\n" % (want["usage_usec"], want["user_usec"], want["system_usec"]))
PY

before_lsn=$(pq -c "SELECT pg_current_wal_insert_lsn()::text")
rm -f "$TMP"/pgbench_log.*
start_ns=$(date +%s%N)
PGOPTIONS='-c synchronous_commit=off' PGAPPNAME=pgct_bench_writer LC_ALL=C \
    "$PGBENCH" -n -M prepared -l --log-prefix="$TMP/pgbench_log" \
    -c "$CLIENTS" -j "$CLIENTS" -T "$DURATION" "${rate_args[@]}" -f "$WORKLOAD" "$DB" \
    > "$TMP/pgbench.out" 2>&1 &
PGBENCH_PID=$!

PGOPTIONS='-c synchronous_commit=off' PGAPPNAME=pgct_bench_marks \
    stdbuf -oL "$PSQL" -X -q -At -v ON_ERROR_STOP=1 -d "$DB" \
    -f "$marker_script" >/dev/null 2>"$RESULTS_DIR/marker.err" &
MARKER_PID=$!
PGAPPNAME=pgct_bench_observer stdbuf -oL "$PSQL" -X -q -At -v ON_ERROR_STOP=1 -d "$DB" \
    -f "$observer_script" > "$RESULTS_DIR/lag-samples.tsv" \
    2> "$RESULTS_DIR/observer.err" &
OBSERVER_PID=$!

monitor_file="$RESULTS_DIR/monitor.tsv"
printf 'observed_us|current_wal_lsn|restart_lsn|confirmed_flush_lsn|wal_status|invalidation_reason|safe_wal_size|retained_bytes|last_applied_version|last_applied_end_lsn|applied_transactions|applied_events|active|walsender_pid|writer_pid|walsender_utime|walsender_stime|consumer_utime|consumer_stime|writer_utime|writer_stime\n' > "$monitor_file"
(
    while :; do
        line=$("$PSQL" -X -q -At -F'|' -v ON_ERROR_STOP=1 -d "$DB" \
            -c "SELECT (extract(epoch FROM clock_timestamp()) * 1000000)::bigint,
                       pg_current_wal_lsn(), s.restart_lsn,
                       s.confirmed_flush_lsn, s.wal_status,
                       COALESCE(s.invalidation_reason::text, ''),
                       COALESCE(s.safe_wal_size::text, 'NULL'),
                       pg_wal_lsn_diff(pg_current_wal_lsn(), s.restart_lsn)::bigint,
                       ls.last_applied_version, ls.last_applied_end_lsn,
                       ls.applied_transactions, ls.applied_events, s.active,
                       COALESCE((SELECT pid::text FROM pg_stat_activity
                                 WHERE application_name = 'pgct_logical_consumer'
                                   AND backend_type = 'walsender' LIMIT 1), ''),
                       COALESCE((SELECT pid::text FROM pg_stat_activity
                                 WHERE application_name = 'pgct_logical_consumer'
                                   AND backend_type = 'client backend' LIMIT 1), '')
                FROM pg_replication_slots s
                CROSS JOIN _change_tracking.logical_state ls
                WHERE s.slot_name = '$SLOT'" 2>/dev/null || true)
        if [ -n "$line" ]; then
            wpid=$(printf '%s' "$line" | cut -d'|' -f14)
            wut=-1; wst=-1
            if [ -n "$wpid" ] && [ -r "/proc/$wpid/stat" ]; then
                read -r wut wst < <(awk '{print $14, $15}' "/proc/$wpid/stat" 2>/dev/null || echo -1 -1)
            fi
            cut=-1; cst=-1
            if [ -n "${CONSUMER_PID:-}" ] && [ -r "/proc/$CONSUMER_PID/stat" ]; then
                read -r cut cst < <(awk '{print $14, $15}' "/proc/$CONSUMER_PID/stat" 2>/dev/null || echo -1 -1)
            fi
            spid=$(printf '%s' "$line" | cut -d'|' -f15)
            sut=-1; sst=-1
            if [ -n "$spid" ] && [ -r "/proc/$spid/stat" ]; then
                read -r sut sst < <(awk '{print $14, $15}' "/proc/$spid/stat" 2>/dev/null || echo -1 -1)
            fi
            printf '%s|%s|%s|%s|%s|%s|%s\n' "$line" "${wut:-0}" "${wst:-0}" "${cut:-0}" "${cst:-0}" "${sut:-0}" "${sst:-0}" >> "$monitor_file"
            wal_status=$(printf '%s' "$line" | cut -d'|' -f5)
            invalidation=$(printf '%s' "$line" | cut -d'|' -f6)
            retained=$(printf '%s' "$line" | cut -d'|' -f8)
            if [ "$wal_status" = "lost" ] || [ -n "$invalidation" ] ||
               { [[ "$retained" =~ ^[0-9]+$ ]] && [ "$retained" -gt "$MAX_RETAINED_BYTES" ]; }; then
                printf 'guard triggered: status=%s invalidation=%s retained=%s\n' \
                    "$wal_status" "$invalidation" "$retained" > "$TMP/aborted"
                if [ -n "${PGBENCH_PID:-}" ]; then
                    kill -TERM "$PGBENCH_PID" 2>/dev/null || true
                fi
                break
            fi
        fi
        sleep 1
    done
) &
MONITOR_PID=$!

set +e
wait "$PGBENCH_PID"
PB_RC=$?
set -e
PGBENCH_PID=
end_ns=$(date +%s%N)

if [ -e "$TMP/aborted" ]; then fail "$(cat "$TMP/aborted")"; fi
[ "$PB_RC" -eq 0 ] || fail "pgbench exited with $PB_RC"
grep -q '^number of failed transactions: 0 ' "$TMP/pgbench.out" ||
    fail "pgbench reported failed transactions"
wait "$MARKER_PID" || fail "marker producer failed"
MARKER_PID=

sentinel_target=$((BARRIER_TARGET + 1))
sent_send_ns=$(date +%s%N)
printf '%s\n' \
    "UPDATE public.barrier SET v = v + 1 WHERE id = 1;" \
    "SELECT public.pgct_bench_wait_barrier($sentinel_target, 600000);" \
    '\echo SENTINEL_DONE' >&9
for i in $(seq 1 120000); do
    grep -q SENTINEL_DONE "$sentinel_out" && break
    [ "$i" -lt 120000 ] || { cat "$sentinel_out" >&2; fail "sentinel wait timeout"; }
    sleep 0.005
done
apply_us=$(grep -E '^[0-9]+$' "$sentinel_out" | tail -n 1)
[ -n "$apply_us" ] || fail "no sentinel apply timestamp"
apply_end_ns=$((apply_us * 1000))
echo "timing: end_us=$((end_ns / 1000)) sent_send_us=$((sent_send_ns / 1000)) apply_us=$apply_us sentinel_wait_us=$((apply_us - sent_send_ns / 1000))"
BARRIER_TARGET=$sentinel_target
printf '\\q\n' >&9 2>/dev/null || true
exec 9>&- 2>/dev/null || true
wait "$SENT_PID" 2>/dev/null || true
SENT_PID=

wait "$OBSERVER_PID" || fail "marker observer failed"
OBSERVER_PID=
stop_pid monitor "$MONITOR_PID"
MONITOR_PID=
python3 - "$cpu_after" <<'PY'
import sys
want = {"usage_usec": 0, "user_usec": 0, "system_usec": 0}
with open("/sys/fs/cgroup/cpu.stat") as f:
    for line in f:
        p = line.split()
        if len(p) == 2 and p[0] in want:
            want[p[0]] = int(p[1])
open(sys.argv[1], "w").write("%d %d %d\n" % (want["usage_usec"], want["user_usec"], want["system_usec"]))
PY
after_lsn=$(pq -c "SELECT pg_current_wal_insert_lsn()::text")

PB_TPS=$(sed -n 's/^tps = \([0-9.]*\).*/\1/p' "$TMP/pgbench.out" | head -n 1)
PB_LATENCY=$(sed -n 's/^latency average = \([0-9.]*\) ms.*/\1/p' "$TMP/pgbench.out" | head -n 1)
PB_PROCESSED=$(sed -n 's/^number of transactions actually processed: \([0-9]*\).*/\1/p' "$TMP/pgbench.out" | head -n 1)
[ -n "$PB_TPS" ] && [ -n "$PB_LATENCY" ] && [ -n "$PB_PROCESSED" ] || {
    cat "$TMP/pgbench.out" >&2
    fail "could not parse sustained pgbench output"
}
[ "$PB_PROCESSED" -gt 0 ] || fail "sustained load processed zero transactions"

p95=$(python3 - "$TMP" <<'PY'
import glob, sys
vals = []
for fn in glob.glob(sys.argv[1] + "/pgbench_log.*"):
    with open(fn) as f:
        for line in f:
            p = line.split()
            if len(p) >= 3:
                vals.append(int(p[2]))
vals.sort()
n = len(vals)
idx = max(0, int((n * 95 + 99) / 100) - 1)
print("%.3f" % (vals[idx] / 1000.0))
print(n, file=sys.stderr)
PY
)
[ -n "$p95" ] || fail "could not calculate p95"

duration_ms=$(((apply_end_ns - start_ns) / 1000000))
drain_ms=$(((apply_end_ns - end_ns) / 1000000))
[ "$drain_ms" -ge 0 ] || drain_ms=0
effective_tps=$(python3 -c "print('%.3f' % ($PB_PROCESSED / ($duration_ms / 1000.0)))")
wal_bytes=$(pq -c "SELECT pg_wal_lsn_diff('$after_lsn'::pg_lsn, '$before_lsn'::pg_lsn)::bigint")
wal_per_iter=$(python3 -c "print('%.3f' % ($wal_bytes / $PB_PROCESSED))")

read -r cpu_total_ms cpu_user_ms cpu_system_ms < <(python3 - "$cpu_before" "$cpu_after" <<'PY'
import sys
b = [int(x) for x in open(sys.argv[1]).read().split()]
a = [int(x) for x in open(sys.argv[2]).read().split()]
print("%.3f %.3f %.3f" % ((a[0]-b[0])/1000.0, (a[1]-b[1])/1000.0, (a[2]-b[2])/1000.0))
PY
)

M=$(pq -c "SELECT count(*) FROM public.bench_marks")
AUX_M=$(pq -c "SELECT count(*) FROM _change_tracking.track_$MARKS_TID")
RAW_ITEMS=$(pq -c "SELECT count(*) FROM _change_tracking.track_$ITEMS_TID WHERE change_version > $CP_START")
RAW_MARKS=$(pq -c "SELECT count(*) FROM _change_tracking.track_$MARKS_TID WHERE change_version > $CP_START")
RAW_BARRIER=$(pq -c "SELECT count(*) FROM _change_tracking.track_$BARRIER_TID WHERE change_version > $CP_START")
VERSION_ROWS=$(pq -c "SELECT count(*) FROM _change_tracking.versions WHERE version > $CP_START")
STATE_DELTA=$(pq -c "SELECT last_applied_version - $CP_START FROM _change_tracking.logical_state")
TX_DELTA=$(pq -c "SELECT applied_transactions - $TX_BEFORE FROM _change_tracking.logical_state")
EV_DELTA=$(pq -c "SELECT applied_events - $EV_BEFORE FROM _change_tracking.logical_state")

assert_eq "marker rows applied" "$M" "$AUX_M"
assert_eq "raw workload events exact" "$((3 * PB_PROCESSED))" "$RAW_ITEMS"
assert_eq "raw marker events exact" "$M" "$RAW_MARKS"
assert_eq "raw sentinel event exact" "1" "$RAW_BARRIER"
assert_eq "version rows exact" "$((PB_PROCESSED + M + 1))" "$VERSION_ROWS"
assert_eq "version delta exact" "$((PB_PROCESSED + M + 1))" "$STATE_DELTA"
assert_eq "transaction delta exact" "$((PB_PROCESSED + M + 1))" "$TX_DELTA"
assert_eq "event delta exact" "$((3 * PB_PROCESSED + M + 1))" "$EV_DELTA"

echo "=== convergence after sustained drain ==="
if [ "${PGCT_SKIP_CONVERGENCE:-0}" != "1" ]; then
    pq >/dev/null <<SQL
INSERT INTO public.bench_replica (id, value)
SELECT ct.id, s.value
FROM change_tracking.$ITEMS_FN($CP_START) AS ct
JOIN public.bench_items AS s ON s.id = ct.id
WHERE ct.change_operation IN ('I', 'U')
ON CONFLICT (id) DO UPDATE SET value = EXCLUDED.value;
DELETE FROM public.bench_replica AS r
WHERE EXISTS (
    SELECT 1 FROM change_tracking.$ITEMS_FN($CP_START) AS ct
    WHERE ct.id = r.id AND ct.change_operation = 'D'
);
SQL
    DIFF=$(pq -c "SELECT count(*) FROM (
        (SELECT id, value FROM public.bench_items EXCEPT SELECT id, value FROM public.bench_replica)
        UNION ALL
        (SELECT id, value FROM public.bench_replica EXCEPT SELECT id, value FROM public.bench_items)
    ) d")
    assert_eq "sustained replica converges in both directions" "0" "$DIFF"
fi

LAG_STATS=$(python3 - "$RESULTS_DIR/lag-samples.tsv" <<'PY'
import statistics, sys
lags = []
with open(sys.argv[1]) as f:
    for line in f:
        p = line.strip().split('|')
        if len(p) == 3 and p[0].isdigit() and p[1].lstrip('-').isdigit():
            lags.append(int(p[1]) / 1000.0)
if lags:
    lags.sort()
    idx = max(0, int((len(lags) * 95 + 99) / 100) - 1)
    print("%d %.3f %.3f %.3f" % (len(lags), statistics.median(lags), lags[idx], max(lags)))
else:
    print("0 0 0 0")
PY
)
read -r LAG_N LAG_MEDIAN LAG_P95 LAG_MAX < <(printf '%s\n' "$LAG_STATS")

assert_eq "all markers observed" "$n_markers" "$LAG_N"
RETAINED_MAX=$(awk -F'|' 'NR > 1 && $8 ~ /^[0-9]+$/ { if ($8 + 0 > m) m = $8 + 0 } END { print m + 0 }' "$monitor_file")
FINAL_WAL_STATUS=$(awk -F'|' 'NR > 1 { s = $5 } END { print s }' "$monitor_file")
if [ "$drain_ms" -gt "$((DURATION * 100))" ]; then
    echo "WARNING: drain ${drain_ms}ms exceeds 10% of duration"
fi

echo "=== cleanup ==="
stop_consumer
pq -c "SELECT pg_drop_replication_slot('$SLOT')" >/dev/null
SLOT_CREATED=0
assert_eq "slot removed" "0" \
    "$(pq -c "SELECT count(*) FROM pg_replication_slots WHERE slot_name='$SLOT'")"
pq -c "DROP PUBLICATION $PUB" >/dev/null
"$DROPDB" "$DB"
DB_CREATED=0

printf 'scenario\tclients\tduration_s\tprocessed\ttps\tlatency_ms\tp95_ms\teffective_tps\tdrain_ms\tevents_applied\tversions_applied\tmarkers\twal_bytes\twal_bytes_per_iter\tcpu_total_ms\tcpu_user_ms\tcpu_system_ms\tlag_samples\tlag_ms_median\tlag_ms_p95\tlag_ms_max\tretained_max_bytes\twal_status\taborted\tfailures\ttarget_tps\n' \
    > "$RESULTS_DIR/sustained.tsv"
printf 'logical\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n' \
    "$CLIENTS" "$DURATION" "$PB_PROCESSED" "$PB_TPS" "$PB_LATENCY" "$p95" \
    "$effective_tps" "$drain_ms" "$((3 * PB_PROCESSED))" "$PB_PROCESSED" \
    "$M" "$wal_bytes" "$wal_per_iter" "$cpu_total_ms" "$cpu_user_ms" \
    "$cpu_system_ms" "$LAG_N" "$LAG_MEDIAN" "$LAG_P95" "$LAG_MAX" \
    "$RETAINED_MAX" "$FINAL_WAL_STATUS" 0 0 "$RATE" \
    >> "$RESULTS_DIR/sustained.tsv"
cat "$RESULTS_DIR/sustained.tsv"
echo "results: $RESULTS_DIR"
