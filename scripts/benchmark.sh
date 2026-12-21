#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."

bindir=$(pg_config --bindir)
PSQL="$bindir/psql"
CREATEDB="$bindir/createdb"
DROPDB="$bindir/dropdb"
PGBENCH="$bindir/pgbench"

db="pgct_benchmark_$$"
temp_dir=$(mktemp -d /tmp/pgct-benchmark.XXXXXX)
"$CREATEDB" "$db"
cleanup() {
    "$DROPDB" --if-exists "$db" >/dev/null 2>&1 || true
    rm -rf "$temp_dir"
}
trap cleanup EXIT

clients_list=${CLIENTS_LIST:-"1 2 4 8"}
runs=${RUNS:-3}
transactions=${TRANSACTIONS:-500}
initial_rows=${INITIAL_ROWS:-10000}
insert_max=$((initial_rows * 20))

pq() {
    "$PSQL" -X -q -v ON_ERROR_STOP=1 -At -d "$db" "$@"
}

fail() {
    echo "benchmark: $*" >&2
    exit 1
}

command -v gnuplot >/dev/null 2>&1 || fail "gnuplot is required"

printf '\\set k random(1, %s)\n\\set k2 random(%s, %s) + :client_id * %s\n' \
    "$initial_rows" "$((initial_rows + 1))" "$insert_max" "$insert_max" > "$temp_dir/workload.sql"
cat >> "$temp_dir/workload.sql" <<'SQL'
BEGIN;
INSERT INTO public.bench_items VALUES (:k2, :k)
ON CONFLICT (id) DO UPDATE SET value = EXCLUDED.value;
UPDATE public.bench_items SET value = value + 1 WHERE id = :k;
DELETE FROM public.bench_items WHERE id = :k2;
COMMIT;
SQL

pq -c "CREATE EXTENSION pg_change_tracking;
       SELECT change_tracking.configure(
           change_retention => interval '1 day')"
pq -c "CREATE TABLE public.bench_replica (id integer PRIMARY KEY, value integer)"

create_work_table() {
    pq -c "SET client_min_messages = warning;
           DROP TABLE IF EXISTS public.bench_items;
           CREATE TABLE public.bench_items (
               id integer PRIMARY KEY,
               value integer
           );
           INSERT INTO public.bench_items
           SELECT g, g FROM generate_series(1, $initial_rows) AS g"
}

create_work_table

printf 'scenario\tclients\trun\ttps\tlatency_ms\tduration_ms\ttransactions\twal_bytes\taux_bytes\tcleanup_ms\tp95_ms\n' \
    > "$temp_dir/results.tsv"

for scenario in off on; do
    if [ "$scenario" = "on" ]; then
        create_work_table
        pq -c "SELECT change_tracking.enable('public.bench_items')"
        change_function=$(pq -c \
            "SELECT change_function FROM change_tracking.tracked_relations
             WHERE relation = 'public.bench_items'::regclass")
        [ -n "$change_function" ] || fail "could not find tracking function"
    fi

    for clients in $clients_list; do
        for run in $(seq 1 "$runs"); do
            PGOPTIONS='-c synchronous_commit=off' "$PGBENCH" -n -M prepared \
                -c "$clients" -j "$clients" -t 50 -f "$temp_dir/workload.sql" "$db" >/dev/null
            if [ "$scenario" = "on" ]; then
                pq -c "TRUNCATE public.bench_replica;
                       INSERT INTO public.bench_replica
                       SELECT * FROM public.bench_items"
                checkpoint=$(pq -c "SELECT change_tracking.current_version()")
            fi

            rm -f "$temp_dir"/pgbench_log.*
            before_lsn=$(pq -c "SELECT pg_current_wal_insert_lsn()::text")
            start_ns=$(date +%s%N)
            output=$(PGOPTIONS='-c synchronous_commit=off' LC_ALL=C \
                "$PGBENCH" -n -M prepared -l --log-prefix="$temp_dir/pgbench_log" -c "$clients" -j "$clients" \
                -t "$transactions" -f "$temp_dir/workload.sql" "$db" 2>&1)
            end_ns=$(date +%s%N)
            after_lsn=$(pq -c "SELECT pg_current_wal_insert_lsn()::text")

            tps=$(printf '%s\n' "$output" |
                sed -n 's/^tps = \([0-9.]*\).*/\1/p' | head -n 1)
            latency=$(printf '%s\n' "$output" |
                sed -n 's/^latency average = \([0-9.]*\) ms.*/\1/p' | head -n 1)
            processed=$(printf '%s\n' "$output" |
                sed -n 's/^number of transactions actually processed: \([0-9]*\).*/\1/p' |
                head -n 1)
            expected=$((clients * transactions))
            if [ -z "$tps" ] || [ -z "$latency" ] || [ -z "$processed" ]; then
                printf '%s\n' "$output" >&2
                fail "could not parse pgbench output"
            fi
            [ "$processed" = "$expected" ] ||
                fail "expected $expected transactions, got $processed"

            p95=$(awk '{print $3}' "$temp_dir"/pgbench_log.* | sort -n |
                awk -v n="$processed" 'NR == int((n * 95 + 99) / 100) {printf "%.3f", $1 / 1000}')
            [ -n "$p95" ] || fail "could not calculate p95 latency"
            duration_ms=$(((end_ns - start_ns) / 1000000))
            wal_bytes=$(pq -c \
                "SELECT pg_wal_lsn_diff('$after_lsn'::pg_lsn,
                                        '$before_lsn'::pg_lsn)::bigint")
            aux_bytes=$(pq -c \
                "SELECT COALESCE(sum(pg_total_relation_size(c.oid)), 0)
                 FROM pg_class c
                 JOIN pg_namespace n ON n.oid = c.relnamespace
                 WHERE n.nspname = '_change_tracking' AND c.relkind = 'r'")

            cleanup_ms=0
            if [ "$scenario" = "on" ]; then
                last_version=$(pq -c "SELECT change_tracking.current_version()")
                [ "$((last_version - checkpoint))" -eq "$processed" ] ||
                    fail "version count differs from completed transactions"
                "$PSQL" -X -q -v ON_ERROR_STOP=1 -d "$db" <<SQL
INSERT INTO public.bench_replica (id, value)
SELECT ct.id, s.value
FROM change_tracking.$change_function($checkpoint) AS ct
JOIN public.bench_items AS s ON s.id = ct.id
WHERE ct.change_operation IN ('I', 'U')
ON CONFLICT (id) DO UPDATE SET value = EXCLUDED.value;
DELETE FROM public.bench_replica AS r
WHERE EXISTS (
    SELECT 1
    FROM change_tracking.$change_function($checkpoint) AS ct
    WHERE ct.id = r.id AND ct.change_operation = 'D'
);
SQL
                replica_diff=$(pq -c \
                    "SELECT count(*) FROM (
                         (SELECT id, value FROM public.bench_items
                          EXCEPT
                          SELECT id, value FROM public.bench_replica)
                         UNION ALL
                         (SELECT id, value FROM public.bench_replica
                          EXCEPT
                          SELECT id, value FROM public.bench_items)
                     ) AS diff")
                [ "$replica_diff" = "0" ] ||
                    fail "replica differs from source by $replica_diff rows"

                pq -c "UPDATE _change_tracking.versions SET committed_at = now() - interval '1 day'"
                cleanup_start=$(date +%s%N)
                while :; do
                    cleaned=$(pq -c 'SELECT change_tracking.cleanup(1000)')
                    [ "$cleaned" -gt 0 ] || break
                done
                cleanup_ms=$((($(date +%s%N) - cleanup_start) / 1000000))
                remaining_versions=$(pq -c \
                    "SELECT count(*) FROM _change_tracking.versions")
                [ "$remaining_versions" = "0" ] ||
                    fail "cleanup left $remaining_versions versions"
            fi

            printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n' \
                "$scenario" "$clients" "$run" "$tps" "$latency" \
                "$duration_ms" "$processed" "$wal_bytes" "$aux_bytes" \
                "$cleanup_ms" "$p95" >> "$temp_dir/results.tsv"
        done
    done
done

awk 'BEGIN {
         FS = OFS = "\t";
         print "scenario", "clients", "tps", "latency_ms", "duration_ms",
               "transactions", "wal_bytes", "aux_bytes", "cleanup_ms", "p95_ms"
     }
     NR > 1 {
         key = $1 SUBSEP $2;
         count[key]++;
         for (i = 4; i <= 11; i++)
             sum[key, i] += $i;
     }
     END {
         for (key in count) {
             split(key, k, SUBSEP);
             printf "%s\t%s", k[1], k[2];
             for (i = 4; i <= 11; i++)
                 printf "\t%.3f", sum[key, i] / count[key];
             printf "\n";
         }
     }' "$temp_dir/results.tsv" | {
    read -r header
    printf '%s\n' "$header"
    sort -t $'\t' -k1,1 -k2,2n
} > "$temp_dir/averages.tsv"

{
    printf 'clients\ttps_off\ttps_on\tlatency_off\tlatency_on\n'
    awk 'BEGIN { FS = OFS = "\t" }
         NR > 1 {
             key = $2;
             if ($1 == "off") {
                 tps_off[key] += $3;
                 lat_off[key] += $4;
                 n_off[key]++;
             } else if ($1 == "on") {
                 tps_on[key] += $3;
                 lat_on[key] += $4;
                 n_on[key]++;
             }
         }
         END {
             for (key in n_off)
                 if (key in n_on)
                     printf "%s\t%.3f\t%.3f\t%.4f\t%.4f\n", key,
                         tps_off[key] / n_off[key],
                         tps_on[key] / n_on[key],
                         lat_off[key] / n_off[key],
                         lat_on[key] / n_on[key];
         }' "$temp_dir/averages.tsv" | sort -n
} > "$temp_dir/plot.tsv"

gnuplot -e "datafile='$temp_dir/plot.tsv'; outfile='$temp_dir/benchmark.png'" \
    scripts/benchmark.gnu

mkdir -p benchmark-results
cp "$temp_dir/results.tsv" "$temp_dir/averages.tsv" \
    "$temp_dir/plot.tsv" "$temp_dir/benchmark.png" benchmark-results/

echo "PostgreSQL: $(pq -c 'SHOW server_version')"
echo "clients=$clients_list runs=$runs transactions_per_client=$transactions initial_rows=$initial_rows"
cat benchmark-results/averages.tsv
echo 'Results: benchmark-results/'
