#!/usr/bin/env bash
set -euo pipefail

source "$(dirname "${BASH_SOURCE[0]}")/tests/lib.sh"

BINDIR=$(pg_config --bindir)
PSQL=${PSQL:-"$BINDIR/psql"}
PGBENCH=${PGBENCH:-"$BINDIR/pgbench"}
CREATEDB=${CREATEDB:-"$BINDIR/createdb"}
DROPDB=${DROPDB:-"$BINDIR/dropdb"}

MODE=${MODE:-full}
if [ "$MODE" = "triage" ]; then
    CLIENTS_LIST=${CLIENTS_LIST:-"1 8"}
else
    CLIENTS_LIST=${CLIENTS_LIST:-"1 2 4 8"}
fi
RUNS=${RUNS:-3}
DURATION=${DURATION:-30}
[[ "$DURATION" =~ ^[1-9][0-9]*$ ]] || fail "DURATION must be positive"
WARMUP=${WARMUP:-50}
INITIAL_ROWS=${INITIAL_ROWS:-10000}
INSERT_MAX=$((INITIAL_ROWS * 20))
SCENARIOS=(off trigger logical)
RESULTS_DIR=${PGCT_RESULTS_DIR:-/results/benchmark-$MODE-$(date -u +%Y%m%dT%H%M%SZ)-$$}
mkdir -p "$RESULTS_DIR"
if [ -e "$RESULTS_DIR/results.tsv" ]; then
    echo "refusing to overwrite $RESULTS_DIR/results.tsv" >&2
    exit 1
fi
TMP=$(mktemp -d /tmp/pgct-benchmark.XXXXXX)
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

exec > >(tee "$RESULTS_DIR/benchmark.log") 2>&1

CURRENT_DB=
CURRENT_SLOT=
CURRENT_PUB=
CURRENT_SCENARIO=
CURRENT_CLIENTS=
CURRENT_RUN=
DB_CREATED=0
SLOT_CREATED=0
PUB_CREATED=0
CONSUMER_PID=
SAMPLER_PID=
SENT_PID=
RUN_ACTIVE=0
WAIT_BARRIER_TRIES=${WAIT_BARRIER_TRIES:-24000}

stop_sentinel() {
    if [ -n "${SENT_PID:-}" ]; then
        if kill -0 "$SENT_PID" 2>/dev/null; then
            printf '\\q\n' >&9 2>/dev/null || true
            sleep 0.01
            kill "$SENT_PID" 2>/dev/null || true
        fi
        wait "$SENT_PID" 2>/dev/null || true
        exec 9>&- 2>/dev/null || true
    fi
    SENT_PID=
}

wait_output_pattern() {
    local file=$1
    local pattern=$2
    local tries=${3:-400}
    local i=0
    while ! grep -q "$pattern" "$file" 2>/dev/null; do
        i=$((i + 1))
        if [ "$i" -ge "$tries" ]; then
            cat "$file" >&2 || true
            fail "timeout waiting for output pattern [$pattern]"
        fi
        sleep 0.005
    done
}

stop_sampler() {
    if [ -n "${SAMPLER_PID:-}" ] && kill -0 "$SAMPLER_PID" 2>/dev/null; then
        kill "$SAMPLER_PID" 2>/dev/null || true
        wait "$SAMPLER_PID" 2>/dev/null || true
    fi
    SAMPLER_PID=
}

drop_current_resources() {
    stop_sampler
    stop_sentinel
    if [ -n "${CONSUMER_PID:-}" ] && kill -0 "$CONSUMER_PID" 2>/dev/null; then
        kill -TERM "$CONSUMER_PID" 2>/dev/null || true
        wait "$CONSUMER_PID" 2>/dev/null || true
    fi
    CONSUMER_PID=
    if [ "$SLOT_CREATED" = "1" ] && [ -n "$CURRENT_DB" ]; then
        pq_db postgres -c "SELECT pg_drop_replication_slot('$CURRENT_SLOT')" \
            >/dev/null 2>&1 || true
        SLOT_CREATED=0
    fi
    if [ "$DB_CREATED" = "1" ] && [ -n "$CURRENT_DB" ]; then
        "$DROPDB" --if-exists "$CURRENT_DB" >/dev/null 2>&1 || true
        DB_CREATED=0
    fi
    CURRENT_DB=
    CURRENT_SLOT=
    CURRENT_PUB=
    RUN_ACTIVE=0
}

cleanup() {
    local rc=$?
    set +e
    drop_current_resources
    rm -rf "$TMP"
    exit "$rc"
}
trap cleanup EXIT

write_failure() {
    local scenario=$1
    local clients=$2
    local run=$3
    local reason=$4
    printf '%s\t%s\t%s\t%s\n' "$scenario" "$clients" "$run" "$reason" \
        >> "$RESULTS_DIR/failures.tsv"
}

prepare_run() {
    local scenario=$1
    local clients=$2
    local run=$3
    current_pid=${BASHPID:-$$}
    CURRENT_DB="pgct_bench_${MODE:0:1}_${scenario:0:1}_${clients}_${run}_${current_pid}"
    CURRENT_SLOT="pgct_bs_${MODE:0:1}_${scenario:0:1}_${clients}_${run}_${current_pid}"
    CURRENT_PUB="pgct_bp_${MODE:0:1}_${scenario:0:1}_${clients}_${run}_${current_pid}"
    DB=$CURRENT_DB
    SLOT=$CURRENT_SLOT
    PUB=$CURRENT_PUB
    CURRENT_SCENARIO=$scenario
    CURRENT_CLIENTS=$clients
    CURRENT_RUN=$run
    if pq_db postgres -c "SELECT 1 FROM pg_database WHERE datname='$DB'" | grep -q 1; then
        fail "database $DB already exists"
    fi
    if pq_db postgres -c "SELECT 1 FROM pg_replication_slots WHERE slot_name='$SLOT'" | grep -q 1; then
        fail "slot $SLOT already exists"
    fi
    "$CREATEDB" "$DB"
    DB_CREATED=1
    RUN_ACTIVE=1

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
CREATE TABLE public.barrier (
    id integer PRIMARY KEY,
    v integer
);
INSERT INTO public.barrier VALUES (1, 0);
SQL
    if [ "$scenario" = "trigger" ]; then
        pq -c "SELECT change_tracking.configure(change_retention => interval '1 day');
               SELECT change_tracking.enable('public.bench_items')" >/dev/null
    elif [ "$scenario" = "logical" ]; then
        pq -c "SELECT change_tracking.enable_logical('public.bench_items');
               SELECT change_tracking.enable_logical('public.barrier');
               CREATE PUBLICATION $PUB FOR TABLE public.bench_items, public.barrier" >/dev/null
        PUB_CREATED=1
        cat > "$TMP/load.sql" <<'SQL'
INSERT INTO public.bench_replica SELECT * FROM public.bench_items;
SQL
        "$CONSUMER" bootstrap \
            --conninfo "$CONNINFO dbname=$DB" \
            --slot "$SLOT" --publication "$PUB" --load-sql "$TMP/load.sql"
        SLOT_CREATED=1
        CONSUMER_LOG="$RESULTS_DIR/consumer-${scenario}-${clients}-${run}.log"
        start_consumer
        init_barrier
        ITEMS_FN=$(pq -c "SELECT change_function FROM change_tracking.tracked_relations WHERE relation='public.bench_items'::regclass")
        ITEMS_TID=$(pq -c "SELECT tracking_id FROM _change_tracking.relations WHERE relid='public.bench_items'::regclass")
        BARRIER_TID=$BARRIER_TRACKING_ID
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
SQL
    fi
}

run_warmup() {
    local scenario=$1
    local clients=$2
    local out
    out=$(PGOPTIONS='-c synchronous_commit=off' PGAPPNAME=pgct_bench_writer LC_ALL=C \
        "$PGBENCH" -n -M prepared -c "$clients" -j "$clients" \
        -t "$WARMUP" -f "$WORKLOAD" "$DB" 2>&1)
    local processed
    processed=$(printf '%s\n' "$out" |
        sed -n 's/^number of transactions actually processed: \([0-9]*\).*/\1/p' |
        head -n 1)
    local expected=$((clients * WARMUP))
    [ "$processed" = "$expected" ] ||
        { printf '%s\n' "$out" >&2; fail "warmup processed $processed, expected $expected"; }
    if [ "$scenario" = "logical" ]; then
        bump_barrier
    fi
}

reset_replica_and_checkpoint() {
    local scenario=$1
    pq -c "TRUNCATE public.bench_replica;
           INSERT INTO public.bench_replica SELECT * FROM public.bench_items" >/dev/null
    if [ "$scenario" = "trigger" ]; then
        CP_START=$(pq -c "SELECT change_tracking.current_version()")
    elif [ "$scenario" = "logical" ]; then
        CP_START=$(pq -c "SELECT last_applied_version FROM _change_tracking.logical_state")
        local cv
        cv=$(pq -c "SELECT change_tracking.current_version()")
        [ "$CP_START" = "$cv" ] || fail "logical checkpoint $CP_START differs from current_version $cv"
        TX_BEFORE=$(pq -c "SELECT applied_transactions FROM _change_tracking.logical_state")
        EV_BEFORE=$(pq -c "SELECT applied_events FROM _change_tracking.logical_state")
    fi
}

cgroup_snapshot() {
    local path=$1
    python3 - "$path" <<'PY'
import sys
want = {"usage_usec": 0, "user_usec": 0, "system_usec": 0}
with open("/sys/fs/cgroup/cpu.stat") as f:
    for line in f:
        parts = line.split()
        if len(parts) == 2 and parts[0] in want:
            want[parts[0]] = int(parts[1])
with open(sys.argv[1], "w") as out:
    out.write("%d %d %d\n" % (want["usage_usec"], want["user_usec"], want["system_usec"]))
PY
}

cpu_delta_ms() {
    local before=$1
    local after=$2
    local metric=$3
    python3 - "$before" "$after" "$metric" <<'PY'
import sys
b = [int(x) for x in open(sys.argv[1]).read().split()]
a = [int(x) for x in open(sys.argv[2]).read().split()]
idx = {"total": 0, "user": 1, "system": 2}[sys.argv[3]]
print("%.3f" % ((a[idx] - b[idx]) / 1000.0))
PY
}

start_lock_sampler() {
    local db=$1
    local out=$2
    : > "$out"
    (
        while :; do
            ts=$(date +%s%N)
            line=$("${PSQL}" -X -q -v ON_ERROR_STOP=1 -At -F'|' -d "$db" \
                -c "SELECT count(*) FILTER (WHERE wait_event_type = 'Lock'),
                           count(*) FILTER (WHERE wait_event_type = 'IO'),
                           count(*)
                    FROM pg_stat_activity
                    WHERE datname = current_database()
                      AND application_name = 'pgct_bench_writer'" 2>/dev/null || true)
            if [ -n "$line" ]; then
                printf '%s|%s\n' "$ts" "$line" >> "$out"
            fi
            sleep 0.1
        done
    ) &
    SAMPLER_PID=$!
}

parse_pgbench_output() {
    local output=$1
    PB_TPS=$(printf '%s\n' "$output" |
        sed -n 's/^tps = \([0-9.]*\).*/\1/p' | head -n 1)
    PB_LATENCY=$(printf '%s\n' "$output" |
        sed -n 's/^latency average = \([0-9.]*\) ms.*/\1/p' | head -n 1)
    PB_PROCESSED=$(printf '%s\n' "$output" |
        sed -n 's/^number of transactions actually processed: \([0-9]*\).*/\1/p' |
        head -n 1)
    [ -n "$PB_TPS" ] && [ -n "$PB_LATENCY" ] && [ -n "$PB_PROCESSED" ] ||
        { printf '%s\n' "$output" >&2; fail "could not parse pgbench output"; }
}

run_scenario_once() {
    local scenario=$1
    local clients=$2
    local run=$3
    local order_pos=$4

    echo "=== $scenario clients=$clients run=$run order_pos=$order_pos ==="
    prepare_run "$scenario" "$clients" "$run"
    run_warmup "$scenario" "$clients"
    reset_replica_and_checkpoint "$scenario"

    local log_prefix="$TMP/pgbench_log"
    rm -f "$TMP"/pgbench_log.*
    local cpu_before="$TMP/cpu_before"
    local cpu_after="$TMP/cpu_after"
    local samples="$RESULTS_DIR/lock-samples-${scenario}-${clients}-${run}.tsv"
    local pgbench_out

    local sentinel_out="$TMP/sentinel.out"
    if [ "$scenario" = "logical" ]; then
        local sentinel_fifo="$TMP/sentinel.fifo"
        rm -f "$sentinel_fifo" "$sentinel_out"
        mkfifo "$sentinel_fifo"
        PGOPTIONS='-c synchronous_commit=off' PGAPPNAME=pgct_bench_sentinel \
            stdbuf -oL "${PSQL:-psql}" -X -q -At -v ON_ERROR_STOP=1 -d "$DB" \
            < "$sentinel_fifo" > "$sentinel_out" 2>&1 &
        SENT_PID=$!
        exec 9>"$sentinel_fifo"
        printf '\\echo SENT_READY\n' >&9
        wait_output_pattern "$sentinel_out" "SENT_READY"
    fi

    cgroup_snapshot "$cpu_before"
    local before_lsn
    before_lsn=$(pq -c "SELECT pg_current_wal_insert_lsn()::text")
    start_lock_sampler "$DB" "$samples"
    local start_ns
    start_ns=$(date +%s%N)
    pgbench_out=$(PGOPTIONS='-c synchronous_commit=off' PGAPPNAME=pgct_bench_writer LC_ALL=C \
        "$PGBENCH" -n -M prepared -l --log-prefix="$log_prefix" \
        -c "$clients" -j "$clients" -T "$DURATION" \
        -f "$WORKLOAD" "$DB" 2>&1)
    local end_ns
    end_ns=$(date +%s%N)
    local apply_end_ns=$end_ns
    if [ "$scenario" = "logical" ]; then
        local sentinel_target=$((BARRIER_TARGET + 1))
        local apply_us
        local sent_send_ns
        sent_send_ns=$(date +%s%N)
        printf '%s\n' \
            "UPDATE public.barrier SET v = v + 1 WHERE id = 1;" \
            "SELECT public.pgct_bench_wait_barrier($sentinel_target, 600000);" \
            '\echo SENTINEL_DONE' >&9
        wait_output_pattern "$sentinel_out" "SENTINEL_DONE" 240000
        apply_us=$(grep -E '^[0-9]+$' "$sentinel_out" | tail -n 1)
        [ -n "$apply_us" ] || { cat "$sentinel_out" >&2; fail "no apply timestamp"; }
        apply_end_ns=$((apply_us * 1000))
        echo "timing: end_us=$((end_ns / 1000)) sent_send_us=$((sent_send_ns / 1000)) apply_us=$apply_us sentinel_commit_wait_us=$((apply_us - sent_send_ns / 1000))" >&2
        BARRIER_TARGET=$sentinel_target
        stop_sentinel
    fi
    stop_sampler
    cgroup_snapshot "$cpu_after"
    local after_lsn
    after_lsn=$(pq -c "SELECT pg_current_wal_insert_lsn()::text")

    parse_pgbench_output "$pgbench_out"
    [ "$PB_PROCESSED" -gt 0 ] || fail "no transactions processed"
    grep -q '^number of failed transactions: 0 ' <<< "$pgbench_out" ||
        fail "pgbench reported failed transactions"

    local p95
    p95=$(awk '{print $3}' "$TMP"/pgbench_log.* | sort -n |
        awk -v n="$PB_PROCESSED" 'NR == int((n * 95 + 99) / 100) {printf "%.3f", $1 / 1000}')
    [ -n "$p95" ] || fail "could not calculate p95 latency"

    local duration_ms=$(((end_ns - start_ns) / 1000000))
    local drain_ms=0
    if [ "$scenario" = "logical" ]; then
        drain_ms=$(((apply_end_ns - end_ns) / 1000000))
    fi
    local effective_ms=$(((apply_end_ns - start_ns) / 1000000))
    [ "$effective_ms" -gt 0 ] || effective_ms=1
    local effective_tps
    effective_tps=$(python3 -c "print('%.3f' % ($PB_PROCESSED / ($effective_ms / 1000.0)))")
    local wal_bytes
    wal_bytes=$(pq -c "SELECT pg_wal_lsn_diff('$after_lsn'::pg_lsn, '$before_lsn'::pg_lsn)::bigint")
    local wal_per_iter
    wal_per_iter=$(python3 -c "print('%.3f' % ($wal_bytes / $PB_PROCESSED))")

    local cpu_total_ms cpu_user_ms cpu_system_ms
    cpu_total_ms=$(cpu_delta_ms "$cpu_before" "$cpu_after" total)
    cpu_user_ms=$(cpu_delta_ms "$cpu_before" "$cpu_after" user)
    cpu_system_ms=$(cpu_delta_ms "$cpu_before" "$cpu_after" system)

    local lock_samples=0 lock_wait_samples=0 lock_wait_max=0
    if [ -f "$samples" ]; then
        read -r lock_wait_max lock_wait_samples lock_samples < <(
            awk -F'|' 'BEGIN { m=0; bad=0; n=0 }
                { n++; if (($2 + 0) > m) m = $2 + 0; if (($2 + 0) > 0) bad++ }
                END { print m, bad, n }' "$samples")
    fi

    local events_applied=0
    local versions_applied=0
    local cleanup_ms=0
    local retained_bytes=
    local wal_status=
    local aux_bytes

    if [ "$scenario" = "logical" ]; then
        local slot_line
        slot_line=$(pq -c "SELECT slot_name, active, restart_lsn, confirmed_flush_lsn,
                wal_status, invalidation_reason, safe_wal_size,
                pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn) AS retained_bytes
                FROM pg_replication_slots WHERE slot_name = '$SLOT'")
        printf '%s\t%s\t%s\t%s\n' "$scenario" "$clients" "$run" "$slot_line" \
            >> "$RESULTS_DIR/slot-monitor.tsv"
        wal_status=$(printf '%s' "$slot_line" | cut -d'|' -f5)
        retained_bytes=$(printf '%s' "$slot_line" | cut -d'|' -f8)

        local raw_events version_rows state_versions tx_delta ev_delta
        raw_events=$(pq -c "SELECT count(*) FROM _change_tracking.track_$ITEMS_TID WHERE change_version > $CP_START")
        version_rows=$(pq -c "SELECT count(*) FROM _change_tracking.versions WHERE version > $CP_START")
        state_versions=$(pq -c "SELECT last_applied_version - $CP_START FROM _change_tracking.logical_state")
        tx_delta=$(pq -c "SELECT applied_transactions - $TX_BEFORE FROM _change_tracking.logical_state")
        ev_delta=$(pq -c "SELECT applied_events - $EV_BEFORE FROM _change_tracking.logical_state")
        [ "$raw_events" = "$((3 * PB_PROCESSED))" ] ||
            fail "raw event count $raw_events, expected $((3 * PB_PROCESSED))"
        [ "$version_rows" = "$((PB_PROCESSED + 1))" ] ||
            fail "version rows $version_rows, expected $((PB_PROCESSED + 1))"
        [ "$state_versions" = "$((PB_PROCESSED + 1))" ] ||
            fail "version delta $state_versions, expected $((PB_PROCESSED + 1))"
        [ "$tx_delta" = "$((PB_PROCESSED + 1))" ] ||
            fail "transaction delta $tx_delta, expected $((PB_PROCESSED + 1))"
        [ "$ev_delta" = "$((3 * PB_PROCESSED + 1))" ] ||
            fail "event delta $ev_delta, expected $((3 * PB_PROCESSED + 1))"
        events_applied=$raw_events
        versions_applied=$PB_PROCESSED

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
        local diff
        diff=$(pq -c "SELECT count(*) FROM (
            (SELECT id, value FROM public.bench_items EXCEPT SELECT id, value FROM public.bench_replica)
            UNION ALL
            (SELECT id, value FROM public.bench_replica EXCEPT SELECT id, value FROM public.bench_items)
        ) d")
        [ "$diff" = "0" ] || fail "logical replica differs by $diff rows"
    elif [ "$scenario" = "trigger" ]; then
        local raw_events last_version version_rows
        last_version=$(pq -c "SELECT change_tracking.current_version()")
        [ "$((last_version - CP_START))" = "$PB_PROCESSED" ] ||
            fail "version delta differs from completed transactions"
        raw_events=$(pq -c "SELECT count(*) FROM _change_tracking.track_1 WHERE change_version > $CP_START")
        version_rows=$(pq -c "SELECT count(*) FROM _change_tracking.versions WHERE version > $CP_START")
        [ "$raw_events" = "$((3 * PB_PROCESSED))" ] ||
            fail "raw event count $raw_events, expected $((3 * PB_PROCESSED))"
        [ "$version_rows" = "$PB_PROCESSED" ] ||
            fail "version rows $version_rows, expected $PB_PROCESSED"
        events_applied=$raw_events
        versions_applied=$((last_version - CP_START))
        pq >/dev/null <<SQL
INSERT INTO public.bench_replica (id, value)
SELECT ct.id, s.value
FROM change_tracking.changes_1($CP_START) AS ct
JOIN public.bench_items AS s ON s.id = ct.id
WHERE ct.change_operation IN ('I', 'U')
ON CONFLICT (id) DO UPDATE SET value = EXCLUDED.value;
DELETE FROM public.bench_replica AS r
WHERE EXISTS (
    SELECT 1 FROM change_tracking.changes_1($CP_START) AS ct
    WHERE ct.id = r.id AND ct.change_operation = 'D'
);
SQL
        local diff
        diff=$(pq -c "SELECT count(*) FROM (
            (SELECT id, value FROM public.bench_items EXCEPT SELECT id, value FROM public.bench_replica)
            UNION ALL
            (SELECT id, value FROM public.bench_replica EXCEPT SELECT id, value FROM public.bench_items)
        ) d")
        [ "$diff" = "0" ] || fail "trigger replica differs by $diff rows"
    fi

    aux_bytes=$(pq -c "SELECT COALESCE(sum(pg_total_relation_size(c.oid)), 0)
        FROM pg_class c
        JOIN pg_namespace n ON n.oid = c.relnamespace
        WHERE n.nspname = '_change_tracking' AND c.relkind = 'r'")

    if [ "$scenario" != "off" ]; then
        pq -c "UPDATE _change_tracking.versions
               SET committed_at = now() - interval '1 day'" >/dev/null
        local cleanup_start
        cleanup_start=$(date +%s%N)
        while :; do
            local cleaned
            cleaned=$(pq -c "SELECT change_tracking.cleanup(100000)")
            [ "$cleaned" -gt 0 ] || break
        done
        cleanup_ms=$((($(date +%s%N) - cleanup_start) / 1000000))
        local remaining
        remaining=$(pq -c "SELECT count(*) FROM _change_tracking.versions")
        [ "$remaining" = "0" ] || fail "cleanup left $remaining versions"
        local remaining_items
        remaining_items=$(pq -c "SELECT count(*) FROM _change_tracking.track_1")
        [ "$remaining_items" = "0" ] || fail "cleanup left $remaining_items raw rows"
        if [ "$scenario" = "logical" ]; then
            local remaining_barrier
            remaining_barrier=$(pq -c "SELECT count(*) FROM _change_tracking.track_$BARRIER_TID")
            [ "$remaining_barrier" = "0" ] || fail "cleanup left $remaining_barrier barrier rows"
        fi
    fi

    if [ "$scenario" = "logical" ]; then
        stop_consumer
        pq -c "SELECT pg_drop_replication_slot('$SLOT')" >/dev/null
        SLOT_CREATED=0
        local remaining_slot
        remaining_slot=$(pq -c "SELECT count(*) FROM pg_replication_slots WHERE slot_name='$SLOT'")
        [ "$remaining_slot" = "0" ] || fail "slot still exists after drop"
        pq -c "DROP PUBLICATION $PUB" >/dev/null
        PUB_CREATED=0
        local remaining_pub
        remaining_pub=$(pq -c "SELECT count(*) FROM pg_publication WHERE pubname='$PUB'")
        [ "$remaining_pub" = "0" ] || fail "publication still exists after drop"
    fi
    "$DROPDB" "$DB"
    DB_CREATED=0
    RUN_ACTIVE=0

    printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n' \
        "$scenario" "$clients" "$run" "$order_pos" "$PB_TPS" "$PB_LATENCY" \
        "$p95" "$duration_ms" "$PB_PROCESSED" "$events_applied" \
        "$versions_applied" "$drain_ms" "$effective_tps" "$wal_bytes" \
        "$wal_per_iter" "$cleanup_ms" "$aux_bytes" "$cpu_total_ms" \
        "$cpu_user_ms" "$cpu_system_ms" "$lock_samples" \
        "$lock_wait_samples" "$lock_wait_max" "${retained_bytes:-}" \
        "${wal_status:-}" >> "$RESULTS_DIR/results.tsv"
    echo "ok - $scenario clients=$clients run=$run order=$order_pos tps=$PB_TPS effective_tps=$effective_tps p95=$p95 drain_ms=$drain_ms"
    CURRENT_DB=
    CURRENT_SLOT=
    CURRENT_PUB=
}

echo "PostgreSQL: $(psql -X -q -At -d postgres -c 'SELECT version()')"
echo "mode=$MODE clients=$CLIENTS_LIST runs=$RUNS duration=${DURATION}s warmup=$WARMUP initial_rows=$INITIAL_ROWS"
printf 'scenario\tclients\trun\torder_pos\ttps\tlatency_ms\tp95_ms\tduration_ms\tprocessed\tevents_applied\tversions_applied\tdrain_ms\teffective_tps\twal_bytes\twal_bytes_per_iter\tcleanup_ms\taux_bytes\tcpu_total_ms\tcpu_user_ms\tcpu_system_ms\tlock_samples\tlock_wait_samples\tlock_wait_max\tretained_bytes\twal_status\n' \
    > "$RESULTS_DIR/results.tsv"
: > "$RESULTS_DIR/failures.tsv"
: > "$RESULTS_DIR/slot-monitor.tsv"

orders=("off trigger logical" "logical trigger off" "trigger logical off")
order_idx=0
for clients in $CLIENTS_LIST; do
    for run in $(seq 1 "$RUNS"); do
        rotation=$(((order_idx + run - 1) % 3))
        order_pos=0
        for scenario in ${orders[$rotation]}; do
            order_pos=$((order_pos + 1))
            run_scenario_once "$scenario" "$clients" "$run" "$order_pos"
        done
    done
    order_idx=$((order_idx + 1))
done

python3 - "$RESULTS_DIR/results.tsv" "$RESULTS_DIR/failures.tsv" \
    "$RESULTS_DIR/summary.tsv" <<'PY'
import csv, statistics, sys
raw_path, fail_path, out_path = sys.argv[1:4]
rows = list(csv.DictReader(open(raw_path), delimiter='\t'))
failures = {}
with open(fail_path) as f:
    for line in f:
        parts = line.rstrip('\n').split('\t')
        if len(parts) >= 4:
            failures[(parts[0], parts[1])] = failures.get((parts[0], parts[1]), 0) + 1
metrics = [
    ("tps", "tps"), ("latency_ms", "latency_ms"), ("p95_ms", "p95_ms"),
    ("duration_ms", "duration_ms"), ("drain_ms", "drain_ms"),
    ("effective_tps", "effective_tps"), ("events_applied", "events_applied"),
    ("versions_applied", "versions_applied"), ("wal_bytes_per_iter", "wal_bytes_per_iter"),
    ("cleanup_ms", "cleanup_ms"), ("cpu_total_ms", "cpu_total_ms"),
    ("lock_wait_max", "lock_wait_max"),
]
groups = {}
for r in rows:
    groups.setdefault((r["scenario"], int(r["clients"])), []).append(r)
fields = ["scenario", "clients", "n"]
for m, _ in metrics:
    fields += [m + "_median", m + "_min", m + "_max"]
fields += ["failures"]
with open(out_path, "w", newline='') as f:
    w = csv.writer(f, delimiter='\t')
    w.writerow(fields)
    for (scenario, clients), rs in sorted(groups.items()):
        vals = [scenario, clients, len(rs)]
        for m, col in metrics:
            xs = [float(r[col]) for r in rs]
            vals += ["%.3f" % statistics.median(xs), "%.3f" % min(xs), "%.3f" % max(xs)]
        vals.append(failures.get((scenario, str(clients)), 0))
        w.writerow(vals)
PY

echo "results: $RESULTS_DIR"
cat "$RESULTS_DIR/summary.tsv"
