#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."

export ASAN_OPTIONS="${ASAN_OPTIONS:-detect_leaks=0:abort_on_error=1:halt_on_error=1}"
export UBSAN_OPTIONS="${UBSAN_OPTIONS:-print_stacktrace=1:halt_on_error=1}"

pg_config=${PG_CONFIG:-pg_config}
bindir=$("$pg_config" --bindir)
libdir=$("$pg_config" --libdir)
version=$("$pg_config" --version)
configure=$("$pg_config" --configure || true)
san_flags="-O1 -g -fno-omit-frame-pointer -fsanitize=address,undefined"
san_ldflags="-fsanitize=address,undefined"

export LD_LIBRARY_PATH="$libdir${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"

log_dir="${MEMORY_LOG_DIR:-log}"

fail() {
    echo "memory test: $*" >&2
    exit 1
}

case "$version" in
    "PostgreSQL 18"*) ;;
    *) fail "PostgreSQL 18 is required, got '$version'" ;;
esac

case "$configure" in
    *--enable-cassert*) ;;
    *) fail "PostgreSQL must be built with --enable-cassert (configure: $configure)" ;;
esac

check_instrumented() {
    local file=$1
    local libs symbols

    libs=$(ldd "$file")
    grep -q 'libasan' <<<"$libs" ||
        fail "$file is not linked with AddressSanitizer"
    grep -q 'libubsan' <<<"$libs" ||
        fail "$file is not linked with UndefinedBehaviorSanitizer"
    symbols=$(nm -D "$file" 2>/dev/null || true)
    grep -q '__asan_init' <<<"$symbols" ||
        fail "$file does not contain ASan instrumentation"
    grep -q '__ubsan_handle' <<<"$symbols" ||
        fail "$file does not contain UBSan instrumentation"
}

check_instrumented "$bindir/postgres"

make clean >/dev/null
make PG_CONFIG="$pg_config" PG_CFLAGS="$san_flags" PG_LDFLAGS="$san_ldflags" \
    >/dev/null
make PG_CONFIG="$pg_config" PG_CFLAGS="$san_flags" PG_LDFLAGS="$san_ldflags" \
    install >/dev/null

check_instrumented "$PWD/pg_change_tracking.so"
check_instrumented "$PWD/pgct_consumer"

mkdir -p "$log_dir"
client_log="$log_dir/memory-client.log"
server_log="$log_dir/memory-server.log"
consumer_log="$log_dir/consumer-memory.log"
consumer_results="$log_dir/consumer-memory"
rm -rf "$consumer_results"
mkdir -p "$consumer_results"
: > "$client_log"
: > "$server_log"
: > "$consumer_log"

base=$(mktemp -d /tmp/pgct-memory.XXXXXX)
socket_dir="$base/socket"
mkdir -p "$socket_dir"
port=$((55000 + RANDOM % 5000))

if [ "$(id -u)" -eq 0 ]; then
    run_as=(runuser -u postgres -- env
        ASAN_OPTIONS="$ASAN_OPTIONS"
        UBSAN_OPTIONS="$UBSAN_OPTIONS"
        LD_LIBRARY_PATH="$LD_LIBRARY_PATH")
    chown postgres:postgres "$base" "$socket_dir"
else
    run_as=(env
        ASAN_OPTIONS="$ASAN_OPTIONS"
        UBSAN_OPTIONS="$UBSAN_OPTIONS"
        LD_LIBRARY_PATH="$LD_LIBRARY_PATH")
fi

cleanup() {
    if [ -f "$base/server.log" ]; then
        cp "$base/server.log" "$server_log" >/dev/null 2>&1 || true
    fi
    "${run_as[@]}" "$bindir/pg_ctl" -D "$base/data" -m fast stop \
        >/dev/null 2>&1 || true
    rm -rf "$base"
}
trap cleanup EXIT

"${run_as[@]}" "$bindir/initdb" -D "$base/data" -A trust --no-locale \
    -E UTF8 >/dev/null

cat >> "$base/data/postgresql.conf" <<EOF
listen_addresses = ''
unix_socket_directories = '$socket_dir'
port = $port
logging_collector = off
wal_level = logical
max_replication_slots = 4
max_wal_senders = 4
EOF

"${run_as[@]}" "$bindir/pg_ctl" -D "$base/data" -l "$base/server.log" \
    -w start >/dev/null

"$bindir/psql" -h "$socket_dir" -p "$port" -U postgres -X \
    -v ON_ERROR_STOP=1 -d postgres -f sql/memory_test.sql \
    2>&1 | tee "$client_log"

if ! "$bindir/pg_isready" -h "$socket_dir" -p "$port" -U postgres \
    >/dev/null 2>&1; then
    fail "PostgreSQL server is not alive after the extension memory test"
fi

PATH="$bindir:$PATH" PGHOST="$socket_dir" PGPORT="$port" PGUSER=postgres \
    CONSUMER="$PWD/pgct_consumer" PGCT_RESULTS_DIR="$consumer_results" \
    "$PWD/tests/idle_memory.sh" 2>&1 | tee "$consumer_log"
idle_rc=${PIPESTATUS[0]}
if [ "$idle_rc" -ne 0 ]; then
    fail "consumer memory test failed; logs preserved in $log_dir"
fi

if ! "$bindir/pg_isready" -h "$socket_dir" -p "$port" -U postgres \
    >/dev/null 2>&1; then
    fail "PostgreSQL server is not alive after the consumer memory test"
fi

diagnostics='AddressSanitizer|UndefinedBehaviorSanitizer|runtime error:|SUMMARY: (Address|Undefined)Sanitizer|SEGV on unknown|segmentation fault|server process .* was terminated by signal|terminating any other active server processes|database system is in recovery mode|PANIC:'
if grep -E -n "$diagnostics" \
    "$client_log" "$server_log" "$consumer_log" \
    "$consumer_results"/*.log >/dev/null 2>&1; then
    echo "memory test: sanitizer or server diagnostic found:" >&2
    grep -E -n "$diagnostics" \
        "$client_log" "$server_log" "$consumer_log" \
        "$consumer_results"/*.log >&2 || true
    fail "diagnostics detected; logs preserved in $log_dir"
fi

echo "Memory test passed; client log: $client_log; server log: $server_log; consumer log: $consumer_log"
