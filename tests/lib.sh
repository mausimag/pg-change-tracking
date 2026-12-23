#!/usr/bin/env bash
set -euo pipefail

if command -v pg_config >/dev/null 2>&1; then
    PATH="$(pg_config --bindir):$PATH"
    export PATH
fi

: "${PGHOST:?PGHOST must point at the disposable test cluster socket}"
: "${PGPORT:=55432}"
: "${PGUSER:=postgres}"
export PGHOST PGPORT PGUSER

SCRIPT_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
REPO_ROOT=$(cd "$SCRIPT_DIR/.." && pwd)
CONSUMER=${CONSUMER:-"$REPO_ROOT/pgct_consumer"}
CONNINFO="host=$PGHOST port=$PGPORT user=$PGUSER"

fail() {
    echo "FAIL: $*" >&2
    if [ -n "${CONSUMER_LOG:-}" ] && [ -f "$CONSUMER_LOG" ]; then
        echo "--- consumer log ---" >&2
        cat "$CONSUMER_LOG" >&2
        echo "--- end consumer log ---" >&2
    fi
    exit 1
}

PQ_OPTS=(-X -q -v ON_ERROR_STOP=1 -At)
pq_db() {
    local db=$1
    shift
    "${PSQL:-psql}" "${PQ_OPTS[@]}" -d "$db" "$@"
}
pq() {
    pq_db "$DB" "$@"
}

assert_eq() {
    local label=$1 expected=$2 actual=$3
    if [ "$expected" != "$actual" ]; then
        fail "$label: expected [$expected], got [$actual]"
    fi
    echo "ok - $label"
}

wait_for_file() {
    local path=$1
    local tries=${2:-400}
    local i=0
    while [ ! -e "$path" ]; do
        i=$((i + 1))
        if [ "$i" -ge "$tries" ]; then
            fail "timeout waiting for marker $path"
        fi
        sleep 0.025
    done
}

wait_until() {
    local label=$1
    shift
    local tries=${WAIT_TRIES:-400}
    local i=0
    local output
    while :; do
        if output=$("$@" 2>/dev/null) && [ "$output" = "t" ]; then
            return 0
        fi
        i=$((i + 1))
        if [ "$i" -ge "$tries" ]; then
            fail "timeout waiting for $label (last output: ${output:-empty})"
        fi
        sleep 0.05
    done
}

init_barrier() {
    local tid
    tid=$(pq -c "SELECT tracking_id FROM _change_tracking.relations
                 WHERE relid = 'public.barrier'::regclass")
    [ -n "$tid" ] || fail "barrier relation is not registered"
    BARRIER_TRACKING_ID=$tid
    BARRIER_TARGET=$(pq -c "SELECT count(*) FROM _change_tracking.track_$tid
                            WHERE id = 1")
}

bump_barrier() {
    pq -c "UPDATE public.barrier SET v = v + 1 WHERE id = 1" >/dev/null
    BARRIER_TARGET=$((BARRIER_TARGET + 1))
    wait_barrier
}

wait_barrier() {
    local target=${1:-$BARRIER_TARGET}
    local tries=${WAIT_BARRIER_TRIES:-2400}
    local i=0
    local count
    while :; do
        count=$(pq -c "SELECT count(*) FROM _change_tracking.track_$BARRIER_TRACKING_ID
                       WHERE id = 1")
        if [ "$count" -ge "$target" ]; then
            return 0
        fi
        i=$((i + 1))
        if [ "$i" -ge "$tries" ]; then
            fail "timeout waiting for barrier row $target (have $count)"
        fi
        sleep 0.025
    done
}

start_consumer() {
    local extra_env=${1:-}
    local wait_active=${2:-true}
    : > "$CONSUMER_LOG"
    if [ -n "$extra_env" ]; then
        env $extra_env "$CONSUMER" stream \
            --conninfo "$CONNINFO dbname=$DB" \
            --slot "$SLOT" --publication "$PUB" \
            >"$CONSUMER_LOG" 2>&1 &
    else
        "$CONSUMER" stream \
            --conninfo "$CONNINFO dbname=$DB" \
            --slot "$SLOT" --publication "$PUB" \
            >"$CONSUMER_LOG" 2>&1 &
    fi
    CONSUMER_PID=$!
    if [ "$wait_active" = "true" ]; then
        wait_until "consumer active" pq -c \
            "SELECT active FROM pg_replication_slots WHERE slot_name='$SLOT'"
    fi
}

stop_consumer() {
    if [ -n "${CONSUMER_PID:-}" ] && kill -0 "$CONSUMER_PID" 2>/dev/null; then
        kill -TERM "$CONSUMER_PID" 2>/dev/null || true
    fi
    if [ -n "${CONSUMER_PID:-}" ]; then
        wait "$CONSUMER_PID" 2>/dev/null || true
    fi
    CONSUMER_PID=
    if [ -n "${DB:-}" ] && [ -n "${SLOT:-}" ]; then
        wait_until "slot inactive" pq -c \
            "SELECT NOT active FROM pg_replication_slots WHERE slot_name='$SLOT'"
    fi
}

wait_consumer_exit() {
    local expected=$1
    local tries=800
    local i=0
    local rc=0
    while kill -0 "$CONSUMER_PID" 2>/dev/null; do
        i=$((i + 1))
        if [ "$i" -ge "$tries" ]; then
            kill -KILL "$CONSUMER_PID" 2>/dev/null || true
            fail "timeout waiting for consumer exit"
        fi
        sleep 0.025
    done
    set +e
    wait "$CONSUMER_PID"
    rc=$?
    set -e
    CONSUMER_PID=
    if [ "$rc" -ne "$expected" ]; then
        fail "consumer exited $rc, expected $expected"
    fi
    echo "ok - consumer exited $rc as expected"
}
