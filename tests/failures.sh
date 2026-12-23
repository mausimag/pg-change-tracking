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
STALE_PID=
EXTRA_PIDS=()
READER_ROLE=pgct_test_reader

exec > >(tee "$RESULTS_DIR/failures.log") 2>&1

psql -X -q -d postgres -v ON_ERROR_STOP=1 <<SQL
DO \$\$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = '$READER_ROLE') THEN
        CREATE ROLE $READER_ROLE;
    END IF;
END
\$\$;
SQL

cleanup_all() {
    set +e
    if [ -n "${CONSUMER_PID:-}" ] && kill -0 "$CONSUMER_PID" 2>/dev/null; then
        kill -TERM "$CONSUMER_PID" 2>/dev/null
        wait "$CONSUMER_PID" 2>/dev/null
    fi
    CONSUMER_PID=
    if [ -n "${STALE_PID:-}" ] && kill -0 "$STALE_PID" 2>/dev/null; then
        kill -TERM "$STALE_PID" 2>/dev/null
        wait "$STALE_PID" 2>/dev/null
    fi
    STALE_PID=
    for pid in "${EXTRA_PIDS[@]:-}"; do
        [ -n "$pid" ] || continue
        if kill -0 "$pid" 2>/dev/null; then
            kill -TERM "$pid" 2>/dev/null
            wait "$pid" 2>/dev/null
        fi
    done
    EXTRA_PIDS=()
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
        psql -X -q -d postgres -c "DROP ROLE IF EXISTS $READER_ROLE" \
            >/dev/null 2>&1 || true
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
    pq_db "$db" >/dev/null <<'SQL'
CREATE FUNCTION public.pgct_expect_sync_error(query text) RETURNS text
LANGUAGE plpgsql AS $$
DECLARE
    state text;
    msg text;
    hint text;
BEGIN
    EXECUTE query;
    RETURN 'no error';
EXCEPTION WHEN OTHERS THEN
    GET STACKED DIAGNOSTICS state = RETURNED_SQLSTATE,
                            msg = MESSAGE_TEXT,
                            hint = PG_EXCEPTION_HINT;
    RETURN state || '|' || msg || '|' || COALESCE(hint, '');
END
$$;
SQL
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
GRANT SELECT ON public.items TO $READER_ROLE;
SELECT change_tracking.enable('public.items');
SELECT change_tracking.enable('public.barrier');
CREATE PUBLICATION $pub FOR TABLE public.items, public.barrier;
SQL
}

make_load_sql() {
    local path=$1
    cat > "$path" <<'SQL'
DELETE FROM public.items_replica;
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

expect_query_error() {
    local label=$1
    local db=$2
    local query=$3
    local pattern=$4
    local out
    local rc=0
    set +e
    out=$(pq_db "$db" -c "$query" 2>&1)
    rc=$?
    set -e
    if [ "$rc" -eq 0 ]; then
        echo "$out"
        fail "$label: expected an error"
    fi
    if ! grep -q "$pattern" <<<"$out"; then
        echo "$out"
        fail "$label: missing diagnostic pattern [$pattern]"
    fi
    echo "ok - $label"
}

expect_sync_api_error() {
    local label=$1
    local db=$2
    local role=$3
    local query=$4
    local expected='55000|change tracking synchronization state is invalid|Perform a fresh bootstrap and full reload of tracked relations.'
    local actual

    if [ -n "$role" ]; then
        actual=$(pq_db "$db" -c \
            "SET ROLE $role; SELECT public.pgct_expect_sync_error(\$q\$$query\$q\$)" |
            tail -n 1)
    else
        actual=$(pq_db "$db" -c \
            "SELECT public.pgct_expect_sync_error(\$q\$$query\$q\$)" |
            tail -n 1)
    fi
    assert_eq "$label" "$expected" "$actual"
}

wait_for_log_pattern() {
    local label=$1
    local file=$2
    local pattern=$3
    local i
    for i in $(seq 1 800); do
        grep -q "$pattern" "$file" 2>/dev/null && return 0
        sleep 0.025
    done
    cat "$file" >&2 || true
    fail "$label: timeout waiting for pattern [$pattern]"
}

wait_applied_above() {
    local db=$1
    local initial=$2
    local deadline="$(( $(date +%s) + 30 ))"
    local value
    while :; do
        value=$(pq_db "$db" -c "SELECT last_applied_version FROM _change_tracking.consumer_state" 2>/dev/null || echo 0)
        if [ "$value" -gt "$initial" ]; then
            return 0
        fi
        if [ "$(date +%s)" -ge "$deadline" ]; then
            fail "timeout waiting for applied version above $initial (have $value)"
        fi
        sleep 0.05
    done
}

run_stale_publication_case() {
    local kind=$1
    local with_member=0
    [ "$kind" = member ] && with_member=1
    local ddl
    DB="pgct_test_stale_pub_${kind}"
    SLOT="pgct_test_stale_pub_${kind}_slot"
    PUB="pgct_test_stale_pub_${kind}_pub"
    new_db "$DB"
    ensure_slot_free "$SLOT"
    pq_db "$DB" >/dev/null <<SQL
CREATE EXTENSION pg_change_tracking;
CREATE TABLE public.products (id integer PRIMARY KEY);
SELECT change_tracking.enable('public.products');
SQL
    pq_db "$DB" -c "CREATE PUBLICATION $PUB FOR TABLE public.products" >/dev/null
    if [ "$with_member" = 1 ]; then
        pq_db "$DB" >/dev/null <<SQL
CREATE TABLE public.barrier (id integer PRIMARY KEY);
SELECT change_tracking.enable('public.barrier');
ALTER PUBLICATION $PUB ADD TABLE public.barrier;
SQL
    fi
    case "$kind" in
        filter)
            ddl="ALTER PUBLICATION $PUB SET TABLE public.products WHERE (id > 1)"
            ;;
        exclude_all)
            ddl="ALTER PUBLICATION $PUB SET TABLE public.products WHERE (false)"
            ;;
        member)
            ddl="ALTER PUBLICATION $PUB DROP TABLE public.barrier"
            ;;
        rename)
            ddl="ALTER PUBLICATION $PUB RENAME TO ${PUB}_renamed"
            ;;
        drop)
            ddl="DROP PUBLICATION $PUB"
            ;;
        *)
            fail "unknown stale publication case $kind"
            ;;
    esac
    local fifo="$TMP/stale_pub_${kind}.fifo"
    local out="$TMP/stale_pub_${kind}.out"
    local ready="$TMP/stale_pub_${kind}.ready"
    mkfifo "$fifo"
    "${PSQL:-psql}" "${PQ_OPTS[@]}" -d "$DB" < "$fifo" > "$out" 2>&1 &
    STALE_PID=$!
    exec 6>"$fifo"
    printf '%s\n' \
        "BEGIN ISOLATION LEVEL REPEATABLE READ;" \
        "SELECT count(*) FROM _change_tracking.consumer_state;" \
        "\\! touch $ready" >&6
    wait_for_file "$ready"
    grep -qx 0 "$out" || fail "$kind: expected zero state rows in stale snapshot"
    printf 'SELECT 1;\n' > "$TMP/stale_pub_empty.sql"
    "$CONSUMER" bootstrap --conninfo "$CONNINFO dbname=$DB" \
        --slot "$SLOT" --publication "$PUB" \
        --load-sql "$TMP/stale_pub_empty.sql" >/dev/null 2>&1
    CREATED_SLOTS+=("$SLOT")
    CONSUMER_LOG="$RESULTS_DIR/stale-pub-${kind}-consumer.log"
    start_consumer
    wait_for_log_pattern "stale publication $kind stream" "$CONSUMER_LOG" \
        "streaming slot="
    local cp
    cp=$(pq_db "$DB" -c "SELECT initial_version FROM _change_tracking.consumer_state")
    printf '%s\n' "$ddl;" "COMMIT;" "\\q" >&6
    exec 6>&-
    set +e
    wait "$STALE_PID"
    local rc=$?
    set -e
    STALE_PID=
    if [ "$rc" -eq 0 ] || ! grep -q "used by change tracking" "$out"; then
        cat "$out"
        fail "stale publication $kind: DDL was not rejected"
    fi
    echo "ok - stale snapshot rejects publication $kind"
    local expected_members=1
    [ "$with_member" = 1 ] && expected_members=2
    assert_eq "stale publication $kind preserved publication" "$expected_members|0" \
        "$(pq_db "$DB" -c "SELECT count(*) || '|' || count(*) FILTER (WHERE rowfilter IS NOT NULL) FROM pg_publication_tables WHERE pubname = '$PUB'")"
    pq_db "$DB" -c "INSERT INTO public.products VALUES (1), (2)" >/dev/null
    wait_applied_above "$DB" "$cp"
    local applied fn result
    applied=$(pq_db "$DB" -c "SELECT last_applied_version FROM _change_tracking.consumer_state")
    fn=$(pq_db "$DB" -c "SELECT change_function FROM change_tracking.tracked_relations WHERE relation = 'public.products'::regclass")
    result=$(pq_db "$DB" -c "SELECT string_agg(id::text || ':' || change_operation::text || ':' || change_version::text, ',' ORDER BY id) FROM change_tracking.$fn($cp)")
    assert_eq "stale publication $kind captured both ids once" "1:I:$applied,2:I:$applied" "$result"
    stop_consumer
    pq_db postgres -c "SELECT pg_drop_replication_slot('$SLOT')" >/dev/null
}

run_stale_registration_case() {
    local tag=$1
    local isolation=$2
    local query=$3
    DB="pgct_test_stale_reg_${tag}"
    SLOT="pgct_test_stale_reg_${tag}_slot"
    PUB="pgct_test_stale_reg_${tag}_pub"
    new_db "$DB"
    ensure_slot_free "$SLOT"
    pq_db "$DB" >/dev/null <<SQL
CREATE EXTENSION pg_change_tracking;
CREATE TABLE public.products (id integer PRIMARY KEY);
CREATE TABLE public.extra (id integer PRIMARY KEY);
SELECT change_tracking.enable('public.products');
CREATE PUBLICATION $PUB FOR TABLE public.products;
SQL
    local fifo="$TMP/stale_reg_${tag}.fifo"
    local out="$TMP/stale_reg_${tag}.out"
    local ready="$TMP/stale_reg_${tag}.ready"
    mkfifo "$fifo"
    "${PSQL:-psql}" "${PQ_OPTS[@]}" -d "$DB" < "$fifo" > "$out" 2>&1 &
    STALE_PID=$!
    exec 6>"$fifo"
    printf '%s\n' \
        "BEGIN ISOLATION LEVEL $isolation;" \
        "SELECT count(*) FROM _change_tracking.consumer_state;" \
        "\\! touch $ready" >&6
    wait_for_file "$ready"
    grep -qx 0 "$out" || fail "stale registration $tag: expected zero state rows"
    printf 'SELECT 1;\n' > "$TMP/stale_reg_empty.sql"
    if ! "$CONSUMER" bootstrap --conninfo "$CONNINFO dbname=$DB" \
        --slot "$SLOT" --publication "$PUB" \
        --load-sql "$TMP/stale_reg_empty.sql" > "$TMP/stale_reg_${tag}_boot.log" 2>&1; then
        cat "$TMP/stale_reg_${tag}_boot.log"
        fail "stale registration $tag: bootstrap failed"
    fi
    CREATED_SLOTS+=("$SLOT")
    printf '%s\n' "$query;" "COMMIT;" "\\q" >&6
    exec 6>&-
    set +e
    wait "$STALE_PID"
    local rc=$?
    set -e
    STALE_PID=
    if [ "$rc" -eq 0 ] || ! grep -q "cannot change tracked relations after bootstrap" "$out"; then
        cat "$out"
        fail "stale registration $tag: operation was not rejected"
    fi
    echo "ok - stale snapshot rejects registration $tag"
    assert_eq "stale registration $tag left metadata unchanged" "1|1|1|1|1|0" \
        "$(pq_db "$DB" -c "SELECT last_version || '|' || change_tracking.current_version() || '|' || (SELECT last_applied_version FROM _change_tracking.consumer_state) || '|' || (SELECT count(*) FROM change_tracking.tracked_relations) || '|' || (CASE WHEN to_regprocedure('change_tracking.changes_1(bigint)') IS NOT NULL THEN 1 ELSE 0 END) || '|' || (CASE WHEN to_regprocedure('change_tracking.changes_2(bigint)') IS NOT NULL THEN 1 ELSE 0 END) FROM _change_tracking.state")"
    CONSUMER_LOG="$RESULTS_DIR/stale-reg-${tag}-consumer.log"
    start_consumer
    wait_for_log_pattern "stale registration $tag stream" "$CONSUMER_LOG" \
        "streaming slot="
    local cp
    cp=$(pq_db "$DB" -c "SELECT initial_version FROM _change_tracking.consumer_state")
    pq_db "$DB" -c "INSERT INTO public.products VALUES (1)" >/dev/null
    wait_applied_above "$DB" "$cp"
    assert_eq "stale registration $tag stream applies normally" "1|I" \
        "$(pq_db "$DB" -c "SELECT count(*) || '|' || max(change_operation)::text FROM change_tracking.changes_1($cp) WHERE id = 1")"
    stop_consumer
    pq_db postgres -c "SELECT pg_drop_replication_slot('$SLOT')" >/dev/null
}

run_independent_publication_case() {
    local tag=$1
    local with_extension=$2
    DB="pgct_test_independent_${tag}"
    SLOT="pgct_test_independent_${tag}_slot"
    PUB="pgct_test_independent_${tag}_bound_pub"
    new_db "$DB"
    if [ "$with_extension" = 1 ]; then
        ensure_slot_free "$SLOT"
        pq_db "$DB" >/dev/null <<SQL
CREATE EXTENSION pg_change_tracking;
CREATE TABLE public.products (id integer PRIMARY KEY);
SELECT change_tracking.enable('public.products');
CREATE PUBLICATION $PUB FOR TABLE public.products;
SQL
        printf 'SELECT 1;\n' > "$TMP/independent_load.sql"
        "$CONSUMER" bootstrap --conninfo "$CONNINFO dbname=$DB" \
            --slot "$SLOT" --publication "$PUB" \
            --load-sql "$TMP/independent_load.sql" >/dev/null 2>&1
        CREATED_SLOTS+=("$SLOT")
    fi
    pq_db "$DB" >/dev/null <<'SQL'
CREATE TABLE public.t1 (id integer PRIMARY KEY);
CREATE TABLE public.t2 (id integer PRIMARY KEY);
CREATE PUBLICATION independent1 FOR TABLE public.t1;
CREATE PUBLICATION independent2 FOR TABLE public.t2;
SQL
    local fifo="$TMP/independent_${tag}.fifo"
    local out="$TMP/independent_${tag}.out"
    local bout="$TMP/independent_${tag}_b.out"
    local ready="$TMP/independent_${tag}.ready"
    mkfifo "$fifo"
    "${PSQL:-psql}" "${PQ_OPTS[@]}" -d "$DB" < "$fifo" > "$out" 2>&1 &
    STALE_PID=$!
    exec 6>"$fifo"
    printf '%s\n' \
        "BEGIN;" \
        "ALTER PUBLICATION independent1 SET (publish = 'insert');" \
        "\\! touch $ready" >&6
    wait_for_file "$ready"
    if grep -q "ERROR" "$out"; then
        cat "$out"
        fail "independent publication $tag first ALTER failed"
    fi
    "${PSQL:-psql}" "${PQ_OPTS[@]}" -d "$DB" \
        -c "SET lock_timeout = '2s'; ALTER PUBLICATION independent2 SET (publish = 'update');" \
        > "$bout" 2>&1 &
    local bpid=$!
    local i
    for i in $(seq 1 400); do
        if ! kill -0 "$bpid" 2>/dev/null; then
            break
        fi
        sleep 0.025
    done
    if kill -0 "$bpid" 2>/dev/null; then
        kill -TERM "$bpid" 2>/dev/null || true
        wait "$bpid" 2>/dev/null || true
        cat "$bout"
        fail "independent publication $tag second ALTER did not finish before COMMIT"
    fi
    set +e
    wait "$bpid"
    local brc=$?
    set -e
    if [ "$brc" -ne 0 ]; then
        cat "$bout"
        fail "independent publication $tag second ALTER failed"
    fi
    printf '%s\n' "COMMIT;" "\\q" >&6
    exec 6>&-
    set +e
    wait "$STALE_PID"
    local arc=$?
    set -e
    STALE_PID=
    if [ "$arc" -ne 0 ]; then
        cat "$out"
        fail "independent publication $tag first transaction failed"
    fi
    echo "ok - independent publication $tag concurrent DDL completed before COMMIT"
    assert_eq "independent publication $tag operations applied" \
        "independent1:true,false|independent2:false,true" \
        "$(pq_db "$DB" -c "SELECT string_agg(pubname::text || ':' || pubinsert::text || ',' || pubupdate::text, '|' ORDER BY pubname) FROM pg_publication WHERE pubname IN ('independent1', 'independent2')")"
    if [ "$with_extension" = 1 ]; then
        assert_eq "independent publication $tag bound publication unchanged" \
            "true|true|true|true|0" \
            "$(pq_db "$DB" -c "SELECT pubinsert::text || '|' || pubupdate::text || '|' || pubdelete::text || '|' || pubtruncate::text || '|' || (SELECT count(*) FROM pg_publication_tables WHERE pubname = '$PUB' AND rowfilter IS NOT NULL)::text FROM pg_publication WHERE pubname = '$PUB'")"
    fi
}

echo "=== bootstrap failure cleans only its own slot and can be retried ==="
DB="pgct_test_bootfail"
SLOT="pgct_test_bootfail_slot"
PUB="pgct_test_bootfail_pub"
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

pq_db "$DB" >/dev/null <<'SQL'
INSERT INTO public.items_replica VALUES (1, 'stale'), (99, 'obsolete');
SQL
BAD_SQL="$TMP/bad-load.sql"
cat > "$BAD_SQL" <<'SQL'
DELETE FROM public.items_replica;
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
assert_eq "failed bootstrap left no consumer state" "0" \
    "$(pq_db "$DB" -c "SELECT count(*) FROM _change_tracking.consumer_state")"
assert_eq "failed bootstrap rolled back replacement load" "2|stale|obsolete" \
    "$(pq_db "$DB" -c "SELECT count(*) || '|' || max(v) FILTER (WHERE id = 1) || '|' || max(v) FILTER (WHERE id = 99) FROM public.items_replica")"
GOOD_SQL="$TMP/good-load.sql"
make_load_sql "$GOOD_SQL"
"$CONSUMER" bootstrap \
    --conninfo "$CONNINFO dbname=$DB" \
    --slot "$SLOT" --publication "$PUB" --load-sql "$GOOD_SQL"
CREATED_SLOTS+=("$SLOT")
assert_eq "retried bootstrap replaced replica set" "2|one|0" \
    "$(pq_db "$DB" -c "SELECT count(*) || '|' || max(v) FILTER (WHERE id = 1) || '|' || count(*) FILTER (WHERE id = 99) FROM public.items_replica")"
assert_eq "reads remain available while consumer is stopped" "2|1|0" \
    "$(pq_db "$DB" -c "SELECT change_tracking.current_version() || '|' || change_tracking.min_valid_version('public.items') || '|' || (SELECT count(*) FROM change_tracking.changes_1(1))")"

echo "=== publication changes are rejected while synchronization state exists ==="
DB="pgct_test_pubprotect"
SLOT="pgct_test_pubprotect_slot"
PUB="pgct_test_pubprotect_pub"
new_db "$DB"
ensure_slot_free "$SLOT"
pq_db "$DB" >/dev/null <<SQL
CREATE EXTENSION pg_change_tracking;
CREATE TABLE public.products (id integer PRIMARY KEY, name text);
CREATE TABLE public.barrier (id integer PRIMARY KEY, v integer);
CREATE TABLE public.unrelated (id integer PRIMARY KEY);
CREATE PUBLICATION other_pub FOR TABLE public.unrelated;
INSERT INTO public.barrier VALUES (1, 0);
SELECT change_tracking.enable('public.products');
SELECT change_tracking.enable('public.barrier');
CREATE PUBLICATION $PUB FOR TABLE public.products, public.barrier;
SQL
printf 'SELECT 1;\n' > "$TMP/empty-load.sql"
"$CONSUMER" bootstrap \
    --conninfo "$CONNINFO dbname=$DB" \
    --slot "$SLOT" --publication "$PUB" --load-sql "$TMP/empty-load.sql"
CREATED_SLOTS+=("$SLOT")
init_barrier
start_consumer
CP_PUB=$(pq_db "$DB" -c "SELECT last_applied_version FROM _change_tracking.consumer_state")
PRODUCTS_FN=$(pq_db "$DB" -c "SELECT change_function FROM change_tracking.tracked_relations WHERE relation = 'public.products'::regclass")

expect_query_error "publication row filter rejected" "$DB" \
    "ALTER PUBLICATION $PUB SET TABLE public.products WHERE (id > 1), public.barrier" \
    "used by change tracking"
expect_query_error "publication exclude-all filter rejected" "$DB" \
    "ALTER PUBLICATION $PUB SET TABLE public.products WHERE (false), public.barrier" \
    "used by change tracking"
expect_query_error "publication member removal rejected" "$DB" \
    "ALTER PUBLICATION $PUB DROP TABLE public.barrier" \
    "used by change tracking"
expect_query_error "publication column list rejected" "$DB" \
    "ALTER PUBLICATION $PUB SET TABLE public.products (id), public.barrier" \
    "used by change tracking"
expect_query_error "publication operations rejected" "$DB" \
    "ALTER PUBLICATION $PUB SET (publish = 'insert')" \
    "used by change tracking"
expect_query_error "publication rename rejected" "$DB" \
    "ALTER PUBLICATION $PUB RENAME TO ${PUB}_renamed" \
    "used by change tracking"
expect_query_error "publication drop rejected" "$DB" \
    "DROP PUBLICATION $PUB" \
    "used by change tracking"

pq_db "$DB" -c "ALTER PUBLICATION other_pub SET TABLE public.unrelated WHERE (id > 0)" >/dev/null
pq_db "$DB" -c "ALTER PUBLICATION other_pub SET (publish = 'insert')" >/dev/null
pq_db "$DB" -c "DROP PUBLICATION other_pub" >/dev/null
echo "ok - unrelated publication remains usable"

pq_db "$DB" -c "INSERT INTO public.products VALUES (1, 'one')" >/dev/null
pq_db "$DB" -c "INSERT INTO public.products VALUES (2, 'two')" >/dev/null
bump_barrier
assert_eq "both keys captured once after rejected publication DDL" "2|2|1:I,2:I" \
    "$(pq_db "$DB" -c "SELECT count(*) || '|' || count(DISTINCT id) || '|' || string_agg(id::text || ':' || change_operation::text, ',' ORDER BY id) FROM change_tracking.$PRODUCTS_FN($CP_PUB)")"

stop_consumer
expect_query_error "publication filter rejected with consumer stopped" "$DB" \
    "ALTER PUBLICATION $PUB SET TABLE public.products WHERE (id > 1), public.barrier" \
    "used by change tracking"
pq_db "$DB" -c "INSERT INTO public.products VALUES (3, 'three')" >/dev/null
start_consumer
bump_barrier
assert_eq "rejected DDL while stopped preserved stream resume" "3|3|1:I,2:I,3:I" \
    "$(pq_db "$DB" -c "SELECT count(*) || '|' || count(DISTINCT id) || '|' || string_agg(id::text || ':' || change_operation::text, ',' ORDER BY id) FROM change_tracking.$PRODUCTS_FN($CP_PUB)")"

stop_consumer
pq_db "$DB" -c "ALTER EVENT TRIGGER pgct_protect_publication DISABLE; ALTER EVENT TRIGGER pgct_protect_ddl DISABLE" >/dev/null
pq_db "$DB" -c "ALTER PUBLICATION $PUB SET TABLE public.products WHERE (id > 1), public.barrier" >/dev/null
stream_expect_error "restart refused row filter" "$DB" "$SLOT" "$PUB" "row filter"

echo "=== independent publications allow concurrent DDL ==="
run_independent_publication_case noext 0
run_independent_publication_case ext 1

echo "=== stale snapshot before bootstrap cannot change bound publication ==="
for kind in filter exclude_all member rename drop; do
    run_stale_publication_case "$kind"
done

DB="pgct_test_stale_pub_independent"
SLOT="pgct_test_stale_pub_independent_slot"
PUB="pgct_test_stale_pub_independent_pub"
OTHER="pgct_test_stale_pub_unrelated"
new_db "$DB"
ensure_slot_free "$SLOT"
pq_db "$DB" >/dev/null <<SQL
CREATE EXTENSION pg_change_tracking;
CREATE TABLE public.products (id integer PRIMARY KEY);
CREATE TABLE public.unrelated (id integer PRIMARY KEY);
SELECT change_tracking.enable('public.products');
CREATE PUBLICATION $PUB FOR TABLE public.products;
CREATE PUBLICATION $OTHER FOR TABLE public.unrelated;
SQL
mkfifo "$TMP/stale_independent.fifo"
"${PSQL:-psql}" "${PQ_OPTS[@]}" -d "$DB" < "$TMP/stale_independent.fifo" > "$TMP/stale_independent.out" 2>&1 &
STALE_PID=$!
exec 6>"$TMP/stale_independent.fifo"
printf '%s\n' \
    "BEGIN ISOLATION LEVEL REPEATABLE READ;" \
    "SELECT count(*) FROM _change_tracking.consumer_state;" \
    "\\! touch $TMP/stale_independent.ready" >&6
wait_for_file "$TMP/stale_independent.ready"
printf 'SELECT 1;\n' > "$TMP/stale_independent_load.sql"
"$CONSUMER" bootstrap --conninfo "$CONNINFO dbname=$DB" \
    --slot "$SLOT" --publication "$PUB" \
    --load-sql "$TMP/stale_independent_load.sql" >/dev/null 2>&1
CREATED_SLOTS+=("$SLOT")
printf '%s\n' \
    "ALTER PUBLICATION $OTHER SET TABLE public.unrelated WHERE (id > 1);" \
    "COMMIT;" "\\q" >&6
exec 6>&-
set +e
wait "$STALE_PID"
INDEP_RC=$?
set -e
STALE_PID=
if [ "$INDEP_RC" -ne 0 ]; then
    cat "$TMP/stale_independent.out"
    fail "unrelated publication DDL was rejected"
fi
assert_eq "independent publication DDL remains allowed" "1|0" \
    "$(pq_db "$DB" -c "SELECT (SELECT count(*) FROM pg_publication_tables WHERE pubname = '$OTHER' AND rowfilter IS NOT NULL) || '|' || (SELECT count(*) FROM pg_publication_tables WHERE pubname = '$PUB' AND rowfilter IS NOT NULL)")"
pq_db postgres -c "SELECT pg_drop_replication_slot('$SLOT')" >/dev/null

echo "=== stale snapshot cannot change registered relations ==="
run_stale_registration_case enable_rr "REPEATABLE READ" \
    "SELECT change_tracking.enable('public.extra')"
run_stale_registration_case disable_rr "REPEATABLE READ" \
    "SELECT change_tracking.disable('public.products')"
run_stale_registration_case enable_ser "SERIALIZABLE" \
    "SELECT change_tracking.enable('public.extra')"
run_stale_registration_case disable_ser "SERIALIZABLE" \
    "SELECT change_tracking.disable('public.products')"

echo "=== publication DDL during bootstrap is rejected explicitly ==="
DB="pgct_test_race_c_fwd"
SLOT="pgct_test_race_c_fwd_slot"
PUB="pgct_test_race_c_fwd_pub"
new_db "$DB"
ensure_slot_free "$SLOT"
pq_db "$DB" >/dev/null <<SQL
CREATE EXTENSION pg_change_tracking;
CREATE TABLE public.products (id integer PRIMARY KEY);
SELECT change_tracking.enable('public.products');
CREATE PUBLICATION $PUB FOR TABLE public.products;
SQL
cat > "$TMP/c_forward_load.sql" <<'SQL'
SELECT pg_advisory_xact_lock(81773);
SQL
mkfifo "$TMP/c_fwd_a.fifo"
"${PSQL:-psql}" "${PQ_OPTS[@]}" -d "$DB" < "$TMP/c_fwd_a.fifo" > "$TMP/c_fwd_a.out" 2>&1 &
STALE_PID=$!
exec 6>"$TMP/c_fwd_a.fifo"
printf '%s\n' \
    "SELECT pg_advisory_lock(81773);" \
    "\\! touch $TMP/c_fwd_lock_ready" >&6
wait_for_file "$TMP/c_fwd_lock_ready"
timeout 30 "$CONSUMER" bootstrap --conninfo "$CONNINFO dbname=$DB" \
    --slot "$SLOT" --publication "$PUB" \
    --load-sql "$TMP/c_forward_load.sql" > "$TMP/c_fwd_boot.log" 2>&1 &
BPID=$!
EXTRA_PIDS+=("$BPID")
DBOID=$(pq_db postgres -c "SELECT oid FROM pg_database WHERE datname='$DB'")
LOAD_WAIT=0
for i in $(seq 1 400); do
    if [ "$(pq_db postgres -c "SELECT count(*) FROM pg_locks WHERE locktype='advisory' AND database=$DBOID AND objid=81773 AND granted=false")" -ge 1 ]; then
        LOAD_WAIT=1
        break
    fi
    sleep 0.025
done
[ "$LOAD_WAIT" = 1 ] || fail "bootstrap did not block in load SQL"
timeout 10 env PGOPTIONS='-c lock_timeout=5s' "${PSQL:-psql}" "${PQ_OPTS[@]}" \
    -v VERBOSITY=verbose -d "$DB" \
    -c "ALTER PUBLICATION $PUB SET TABLE public.products WHERE (id > 1)" \
    > "$TMP/c_fwd_ddl.out" 2>&1 &
CPID=$!
EXTRA_PIDS+=("$CPID")
for i in $(seq 1 400); do
    if ! kill -0 "$CPID" 2>/dev/null; then
        break
    fi
    if [ "$(pq_db postgres -c "SELECT count(*) FROM pg_locks WHERE locktype='advisory' AND database=$DBOID AND classid=1885823860 AND objid=1600286575 AND granted=false")" -ge 1 ]; then
        break
    fi
    sleep 0.025
done
printf '%s\n' "SELECT pg_advisory_unlock(81773);" "\\q" >&6
exec 6>&-
wait "$STALE_PID"
STALE_PID=
set +e
wait "$BPID"
BOOT_RC=$?
wait "$CPID"
DDL_RC=$?
set -e
if [ "$BOOT_RC" -ne 0 ] || ! grep -q "bootstrap complete" "$TMP/c_fwd_boot.log"; then
    cat "$TMP/c_fwd_boot.log"
    fail "bootstrap failed during concurrent publication DDL"
fi
if [ "$DDL_RC" -eq 0 ] || [ "$DDL_RC" -eq 124 ] ||
   ! grep -q "ERROR:  55000: cannot modify publication while another change tracking administrative operation is in progress" "$TMP/c_fwd_ddl.out"; then
    cat "$TMP/c_fwd_ddl.out"
    fail "publication DDL during bootstrap was not rejected with SQLSTATE 55000"
fi
assert_eq "bootstrap state ready without incompatible publication" "ready|0|1" \
    "$(pq_db "$DB" -c "SELECT status || '|' || (SELECT count(*) FROM pg_publication_tables WHERE pubname = '$PUB' AND rowfilter IS NOT NULL) || '|' || (SELECT count(*) FROM pg_replication_slots WHERE slot_name = '$SLOT') FROM _change_tracking.consumer_state")"
CREATED_SLOTS+=("$SLOT")
CONSUMER_LOG="$RESULTS_DIR/race-c-forward-consumer.log"
start_consumer
wait_for_log_pattern "race C forward stream" "$CONSUMER_LOG" "streaming slot="
CP_FWD=$(pq_db "$DB" -c "SELECT initial_version FROM _change_tracking.consumer_state")
pq_db "$DB" -c "INSERT INTO public.products VALUES (1), (2)" >/dev/null
wait_applied_above "$DB" "$CP_FWD"
PRODUCTS_FN=$(pq_db "$DB" -c "SELECT change_function FROM change_tracking.tracked_relations WHERE relation = 'public.products'::regclass")
assert_eq "race C forward stream captures both keys" "1:I,2:I" \
    "$(pq_db "$DB" -c "SELECT string_agg(id::text || ':' || change_operation::text, ',' ORDER BY id) FROM change_tracking.$PRODUCTS_FN($CP_FWD)")"
stop_consumer
pq_db postgres -c "SELECT pg_drop_replication_slot('$SLOT')" >/dev/null

echo "=== DDL started before bootstrap validation fails bootstrap recoverably ==="
DB="pgct_test_race_c_rev"
SLOT="pgct_test_race_c_rev_slot"
PUB="pgct_test_race_c_rev_pub"
new_db "$DB"
ensure_slot_free "$SLOT"
pq_db "$DB" >/dev/null <<SQL
CREATE EXTENSION pg_change_tracking;
CREATE TABLE public.products (id integer PRIMARY KEY);
SELECT change_tracking.enable('public.products');
CREATE PUBLICATION $PUB FOR TABLE public.products;
SQL
printf 'SELECT 1;\n' > "$TMP/c_rev_load.sql"
mkfifo "$TMP/c_rev_d.fifo"
"${PSQL:-psql}" "${PQ_OPTS[@]}" -d "$DB" < "$TMP/c_rev_d.fifo" > "$TMP/c_rev_d.out" 2>&1 &
STALE_PID=$!
exec 6>"$TMP/c_rev_d.fifo"
printf '%s\n' \
    "BEGIN;" \
    "ALTER PUBLICATION $PUB SET TABLE public.products WHERE (id > 1);" \
    "\\! touch $TMP/c_rev_ddl_ready" >&6
wait_for_file "$TMP/c_rev_ddl_ready"
timeout 30 "$CONSUMER" bootstrap --conninfo "$CONNINFO dbname=$DB" \
    --slot "$SLOT" --publication "$PUB" \
    --load-sql "$TMP/c_rev_load.sql" > "$TMP/c_rev_boot.log" 2>&1 &
BPID=$!
EXTRA_PIDS+=("$BPID")
DBOID=$(pq_db postgres -c "SELECT oid FROM pg_database WHERE datname='$DB'")
LOCK_WAIT=0
for i in $(seq 1 400); do
    if [ "$(pq_db postgres -c "SELECT count(*) FROM pg_locks WHERE locktype='advisory' AND database=$DBOID AND classid=1885823860 AND objid=1600286575 AND granted=false")" -ge 1 ]; then
        LOCK_WAIT=1
        break
    fi
    sleep 0.025
done
[ "$LOCK_WAIT" = 1 ] || fail "bootstrap did not wait for publication DDL lock"
kill -0 "$BPID" 2>/dev/null || fail "bootstrap exited before publication DDL committed"
printf '%s\n' "COMMIT;" "\\q" >&6
exec 6>&-
wait "$STALE_PID"
STALE_PID=
set +e
wait "$BPID"
REV_BOOT_RC=$?
set -e
if [ "$REV_BOOT_RC" -eq 0 ] || [ "$REV_BOOT_RC" -eq 124 ] ||
   ! grep -q "row filter" "$TMP/c_rev_boot.log"; then
    cat "$TMP/c_rev_boot.log"
    fail "bootstrap did not fail validation after prior publication DDL"
fi
assert_eq "reverse race left no state and no orphan slot" "0|0|1" \
    "$(pq_db "$DB" -c "SELECT (SELECT count(*) FROM _change_tracking.consumer_state) || '|' || (SELECT count(*) FROM pg_replication_slots WHERE slot_name = '$SLOT') || '|' || (SELECT count(*) FROM pg_publication_tables WHERE pubname = '$PUB' AND rowfilter IS NOT NULL)")"

echo "=== missing slot fails explicitly and keeps checkpoint ==="
DB="pgct_test_missing"
SLOT="pgct_test_missing_slot"
PUB="pgct_test_missing_pub"
new_db "$DB"
setup_basic "$DB" "$PUB"
ensure_slot_free "$SLOT"
"$CONSUMER" bootstrap \
    --conninfo "$CONNINFO dbname=$DB" \
    --slot "$SLOT" --publication "$PUB" --load-sql "$GOOD_SQL"
pq_db "$DB" -c "SELECT pg_drop_replication_slot('$SLOT')" >/dev/null
stream_expect_error "missing slot" "$DB" "$SLOT" "$PUB" "does not exist"
assert_eq "missing slot checkpoint untouched" "0|ready" \
    "$(pq_db "$DB" -c "SELECT applied_transactions || '|' || status FROM _change_tracking.consumer_state")"

echo "=== slot identity mismatch fails explicitly ==="
DB="pgct_test_slotid"
SLOT="pgct_test_slotid_slot"
PUB="pgct_test_slotid_pub"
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
DB="pgct_test_ahead"
SLOT="pgct_test_ahead_slot"
PUB="pgct_test_ahead_pub"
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
INITIAL=$(pq_db "$DB" -c "SELECT initial_version FROM _change_tracking.consumer_state")
pq_db "$DB" >/dev/null <<SQL
DELETE FROM _change_tracking.versions WHERE version > $INITIAL;
UPDATE _change_tracking.state SET last_version = $INITIAL;
UPDATE _change_tracking.consumer_state
SET last_applied_version = $INITIAL,
    last_applied_commit_lsn = consistent_point,
    last_applied_end_lsn = consistent_point,
    applied_transactions = 0,
    applied_events = 0;
SQL
stream_expect_error "slot ahead of checkpoint" "$DB" "$SLOT" "$PUB" "ahead of durable checkpoint"

echo "=== TRUNCATE invalidates state and protects checkpoint ==="
DB="pgct_test_truncate"
SLOT="pgct_test_truncate_slot"
PUB="pgct_test_truncate_pub"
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
assert_eq "authorized reader works before invalidation" "no error" \
    "$(pq_db "$DB" -c "SET ROLE $READER_ROLE; SELECT public.pgct_expect_sync_error('SELECT count(*) FROM change_tracking.changes_1(1)')" | tail -n 1)"
V_BEFORE=$(pq_db "$DB" -c "SELECT last_applied_version || '|' || last_applied_end_lsn || '|' || applied_transactions || '|' || applied_events FROM _change_tracking.consumer_state")
TRUNCATE_CP=$(pq_db "$DB" -c "SELECT last_applied_version FROM _change_tracking.consumer_state")
pq_db "$DB" -c "TRUNCATE public.items" >/dev/null
wait_consumer_exit 1
assert_eq "truncate preserved durable checkpoint" "$V_BEFORE" \
    "$(pq_db "$DB" -c "SELECT last_applied_version || '|' || last_applied_end_lsn || '|' || applied_transactions || '|' || applied_events FROM _change_tracking.consumer_state")"
assert_eq "truncate marked state invalid" "invalid" \
    "$(pq_db "$DB" -c "SELECT status FROM _change_tracking.consumer_state")"
assert_eq "truncate diagnostic persisted" "t" \
    "$(pq_db "$DB" -c "SELECT invalid_reason ILIKE '%TRUNCATE%' FROM _change_tracking.consumer_state")"
stream_expect_error "restart after truncate refused" "$DB" "$SLOT" "$PUB" "consumer state is invalid"
expect_sync_api_error "truncate rejects current_version for reader" "$DB" "$READER_ROLE" \
    "SELECT change_tracking.current_version()"
expect_sync_api_error "truncate rejects min_valid_version for reader" "$DB" "$READER_ROLE" \
    "SELECT change_tracking.min_valid_version('public.items')"
expect_sync_api_error "truncate rejects changes function for reader" "$DB" "$READER_ROLE" \
    "SELECT * FROM change_tracking.changes_1($TRUNCATE_CP)"

echo "=== incompatible DDL invalidates state and protects checkpoint ==="
DB="pgct_test_ddl"
SLOT="pgct_test_ddl_slot"
PUB="pgct_test_ddl_pub"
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
assert_eq "authorized reader works before DDL invalidation" "no error" \
    "$(pq_db "$DB" -c "SET ROLE $READER_ROLE; SELECT public.pgct_expect_sync_error('SELECT count(*) FROM change_tracking.changes_1(1)')" | tail -n 1)"
V_BEFORE=$(pq_db "$DB" -c "SELECT last_applied_version || '|' || last_applied_end_lsn || '|' || applied_transactions || '|' || applied_events FROM _change_tracking.consumer_state")
DDL_CP=$(pq_db "$DB" -c "SELECT last_applied_version FROM _change_tracking.consumer_state")
pq_db "$DB" -c "ALTER TABLE public.items ADD COLUMN extra integer" >/dev/null
pq_db "$DB" -c "UPDATE public.items SET v = 'after_ddl' WHERE id = 1" >/dev/null
wait_consumer_exit 1
assert_eq "ddl preserved durable checkpoint" "$V_BEFORE" \
    "$(pq_db "$DB" -c "SELECT last_applied_version || '|' || last_applied_end_lsn || '|' || applied_transactions || '|' || applied_events FROM _change_tracking.consumer_state")"
assert_eq "ddl marked state invalid" "invalid" \
    "$(pq_db "$DB" -c "SELECT status FROM _change_tracking.consumer_state")"
assert_eq "ddl relation diagnostic persisted" "t" \
    "$(pq_db "$DB" -c "SELECT invalid_reason ILIKE '%Relation message%' FROM _change_tracking.consumer_state")"
stream_expect_error "restart after ddl refused" "$DB" "$SLOT" "$PUB" "consumer state is invalid"
expect_sync_api_error "ddl rejects current_version for reader" "$DB" "$READER_ROLE" \
    "SELECT change_tracking.current_version()"
expect_sync_api_error "ddl rejects min_valid_version for reader" "$DB" "$READER_ROLE" \
    "SELECT change_tracking.min_valid_version('public.items')"
expect_sync_api_error "ddl rejects changes function for reader" "$DB" "$READER_ROLE" \
    "SELECT * FROM change_tracking.changes_1($DDL_CP)"

echo "=== registration changes are rejected after bootstrap ==="
DB="pgct_test_registration"
SLOT="pgct_test_registration_slot"
PUB="pgct_test_registration_pub"
new_db "$DB"
ensure_slot_free "$SLOT"
pq_db "$DB" >/dev/null <<SQL
CREATE EXTENSION pg_change_tracking;
CREATE TABLE public.products (id integer PRIMARY KEY, v text);
CREATE TABLE public.products_replica (id integer PRIMARY KEY, v text);
CREATE TABLE public.extra (id integer PRIMARY KEY, v text);
CREATE TABLE public.barrier (id integer PRIMARY KEY, v integer);
INSERT INTO public.products VALUES (1, 'one');
INSERT INTO public.barrier VALUES (1, 0);
SELECT change_tracking.enable('public.products');
SELECT change_tracking.enable('public.barrier');
CREATE PUBLICATION $PUB FOR TABLE public.products, public.barrier;
SQL
cat > "$TMP/reg-load.sql" <<'SQL'
DELETE FROM public.products_replica;
INSERT INTO public.products_replica SELECT * FROM public.products;
SQL
"$CONSUMER" bootstrap \
    --conninfo "$CONNINFO dbname=$DB" \
    --slot "$SLOT" --publication "$PUB" --load-sql "$TMP/reg-load.sql"
CREATED_SLOTS+=("$SLOT")
init_barrier
start_consumer
CP_REG=$(pq_db "$DB" -c "SELECT last_applied_version FROM _change_tracking.consumer_state")
PRODUCTS_FN=$(pq_db "$DB" -c "SELECT change_function FROM change_tracking.tracked_relations WHERE relation = 'public.products'::regclass")

expect_query_error "enable rejected while stream active" "$DB" \
    "SELECT change_tracking.enable('public.extra')" "after bootstrap"
assert_eq "rejected enable left metadata unchanged" "2|2|2|2|2" \
    "$(pq_db "$DB" -c "SELECT (SELECT last_version FROM _change_tracking.state) || '|' || (SELECT last_applied_version FROM _change_tracking.consumer_state) || '|' || (SELECT count(*) FROM change_tracking.tracked_relations) || '|' || (SELECT count(*) FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace WHERE n.nspname = 'change_tracking' AND p.proname LIKE 'changes_%') || '|' || (SELECT count(*) FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = '_change_tracking' AND c.relname LIKE 'track_%')")"

pq_db "$DB" -c "INSERT INTO public.products VALUES (2, 'two')" >/dev/null
bump_barrier
assert_eq "stream continues after rejected enable" "1|I" \
    "$(pq_db "$DB" -c "SELECT count(*) || '|' || max(change_operation)::text FROM change_tracking.$PRODUCTS_FN($CP_REG) WHERE id = 2")"

stop_consumer
STATE_QUERY="SELECT last_version || '|' || last_applied_version || '|' || status || '|' || (SELECT count(*) FROM change_tracking.tracked_relations) || '|' || (to_regprocedure('change_tracking.changes_1(bigint)') IS NOT NULL)::text || '|' || (to_regclass('_change_tracking.track_1') IS NOT NULL)::text FROM _change_tracking.state CROSS JOIN _change_tracking.consumer_state"
STATE_BEFORE=$(pq_db "$DB" -c "$STATE_QUERY")
expect_query_error "enable rejected with consumer stopped" "$DB" \
    "SELECT change_tracking.enable('public.extra')" "after bootstrap"
expect_query_error "disable rejected with consumer stopped" "$DB" \
    "SELECT change_tracking.disable('public.products')" "after bootstrap"
expect_query_error "barrier disable rejected with consumer stopped" "$DB" \
    "SELECT change_tracking.disable('public.barrier')" "after bootstrap"
assert_eq "rejected disable left metadata unchanged" "$STATE_BEFORE" \
    "$(pq_db "$DB" -c "$STATE_QUERY")"

start_consumer
CP_RESUME=$(pq_db "$DB" -c "SELECT last_applied_version FROM _change_tracking.consumer_state")
pq_db "$DB" -c "INSERT INTO public.products VALUES (3, 'three')" >/dev/null
bump_barrier
assert_eq "stream resumes after rejected registration changes" "1|I" \
    "$(pq_db "$DB" -c "SELECT count(*) || '|' || max(change_operation)::text FROM change_tracking.$PRODUCTS_FN($CP_RESUME) WHERE id = 3")"

stop_consumer
OLD_CP=$(pq_db "$DB" -c "SELECT last_applied_version FROM _change_tracking.consumer_state")
expect_query_error "publication drop rejected before reset" "$DB" \
    "DROP PUBLICATION $PUB" "used by change tracking"
pq_db "$DB" -c "DROP EXTENSION pg_change_tracking" >/dev/null
pq_db "$DB" -c "DROP PUBLICATION $PUB" >/dev/null
assert_eq "slot inactive before reset drop" "t" \
    "$(pq_db postgres -c "SELECT NOT active FROM pg_replication_slots WHERE slot_name = '$SLOT'")"
pq_db postgres -c "SELECT pg_drop_replication_slot('$SLOT')" >/dev/null
pq_db "$DB" >/dev/null <<SQL
CREATE EXTENSION pg_change_tracking;
SELECT change_tracking.enable('public.products');
SELECT change_tracking.enable('public.barrier');
CREATE PUBLICATION $PUB FOR TABLE public.products, public.barrier;
SQL
"$CONSUMER" bootstrap \
    --conninfo "$CONNINFO dbname=$DB" \
    --slot "$SLOT" --publication "$PUB" --load-sql "$TMP/reg-load.sql"
CREATED_SLOTS+=("$SLOT")
init_barrier
start_consumer
NEW_INITIAL=$(pq_db "$DB" -c "SELECT last_applied_version FROM _change_tracking.consumer_state")
assert_eq "old checkpoint rejected after fresh bootstrap" \
    "22023|checkpoint version $OLD_CP is greater than current version $NEW_INITIAL|" \
    "$(pq_db "$DB" -c "SELECT public.pgct_expect_sync_error('SELECT * FROM change_tracking.changes_1($OLD_CP)')")"
pq_db "$DB" -c "INSERT INTO public.products VALUES (4, 'four')" >/dev/null
bump_barrier
assert_eq "reloaded stream captures new changes" "1|I" \
    "$(pq_db "$DB" -c "SELECT count(*) || '|' || max(change_operation)::text FROM change_tracking.changes_1($NEW_INITIAL) WHERE id = 4")"

echo "=== cleanup ==="
stop_consumer
for slot in "${CREATED_SLOTS[@]}"; do
    if pq_db postgres -c "SELECT 1 FROM pg_replication_slots WHERE slot_name='$slot'" | grep -q 1; then
        wait_until "slot $slot inactive" pq_db postgres -c \
            "SELECT NOT active FROM pg_replication_slots WHERE slot_name='$slot'"
        pq_db postgres -c "SELECT pg_drop_replication_slot('$slot')" >/dev/null
    fi
done
assert_eq "all owned slots removed" "0" \
    "$(pq_db postgres -c "SELECT count(*) FROM pg_replication_slots WHERE slot_name LIKE 'pgct_test_%'")"
for db in "${CREATED_DBS[@]}"; do
    dropdb "$db"
done
CREATED_SLOTS=()
CREATED_DBS=()
psql -X -q -d postgres -c "DROP ROLE IF EXISTS $READER_ROLE" >/dev/null
echo "results: $RESULTS_DIR"
