# Logical decoding benchmarks

Use a [disposable cluster](README.md#build-and-cluster-setup) in the container.
Run from the repository root with `PGHOST`, `PGPORT` and `PGUSER` set to that
cluster. The scripts write results under `/results` by default.

```bash
CLIENTS_LIST=8 RUNS=3 DURATION=30 WARMUP=50 bash experimental/logical/benchmark.sh
for rate in 5000 10000 20000 30000 40000; do
  RATE=$rate DURATION=120 MAX_RETAINED_BYTES=6000000000 \
    bash experimental/logical/sustained.sh || break
done
```

The comparison rotates scenarios and includes drain time in effective TPS.
Cleanup runs after measurement in batches of 100,000 versions. Use a dedicated
cluster because WAL and CPU counters include other activity.

For sustained runs, `RATE` is the requested aggregate pgbench rate (0 means
unlimited). Compare it with achieved TPS. With rate limiting, pgbench latency
includes scheduling delay. A separate session writes markers every 500 ms
against a fixed clock. Another session observes them in order through drain.
Lag includes marker insertion, commit and polling. Each marker must be observed.
Check the lag trend as well as the final drain and retained WAL. A short drain
alone does not establish sustainable throughput.

## Timed measurements (PostgreSQL 18.7, eight clients)

Medians of three 30-second runs per scenario, 50 warmup transactions per
client, no rate limit, writer sessions using `synchronous_commit=off`.

| Scenario | Writer TPS | Writer p95 ms | Effective TPS | Drain ms |
|---|---:|---:|---:|---:|
| Off | 57,013 | 0.191 | 56,952 | 0 |
| Trigger | 773 | 26.653 | 772 | 0 |
| Logical | 57,426 | 0.185 | 48,355 | 5,597 |

The logical path achieved 62.6 times the effective trigger throughput in this
workload. Writer TPS overlapped the untracked range. Median drain took 18.7%
of the timed interval, so the uncapped workload exceeded consumer capacity.

One 120-second run per rate, 240 markers each. All runs converged in both
directions and matched the expected event and version counts.

| Target TPS | Writer TPS | Effective TPS | Lag median ms | Lag p95 ms | Drain ms |
|---:|---:|---:|---:|---:|---:|
| 5,000 | 4,993 | 4,990 | 32 | 415 | 34 |
| 10,000 | 9,994 | 9,831 | 40 | 255 | 1,626 |
| 20,000 | 20,008 | 19,969 | 61 | 589 | 187 |
| 30,000 | 29,551 | 29,454 | 78 | 1,615 | 351 |
| 40,000 | 39,691 | 37,617 | 1,574 | 10,254 | 6,582 |

At 30,000 requested TPS, median lag per 30-second window was 74, 74, 817
and 71 ms. At 40,000 it rose from 224 to 863, 3,825 and 9,242 ms. The latter
fails the backlog criterion despite draining within 10% of the run duration.
These runs do not establish a permanent safe rate.

At the highest rate the WAL sender used about 89 CPU seconds, the consumer
54 and its SQL backend 35. A separate 10-second uncapped diagnostic run
(`PGCT_LOGICAL_DEBUG=1`) spent 3.23 of 3.43 seconds in the event insertion
function waiting on SQL execution. Profile both decoding and destination
writes before changing batch sizes. These timings overlap across processes.

## Historical measurements (fixed transaction count, December 2026)

These results predate the timed comparison and independent marker producer.
The old lag sampler waited for each marker before sending the next.

PostgreSQL 18.7 in the disposable Debian container, 12 logical CPUs, 10,000
initial rows, 500 transactions per client, 50 warmup transactions per client,
three alternating-order repetitions. Median values (details and dispersion in
the results TSVs):

| Scenario | Clients | Writer TPS | p95 ms | Effective TPS | Drain median ms |
| --- | ---: | ---: | ---: | ---: | ---: |
| off | 1 | 5,126 | 0.293 | 4,132 | 0 |
| trigger | 1 | 1,657 | 1.624 | 1,558 | 0 |
| logical | 1 | 4,537 | 0.362 | 3,185 | 29 |
| off | 2 | 11,122 | 0.375 | 9,009 | 0 |
| trigger | 2 | 1,978 | 2.554 | 1,887 | 0 |
| logical | 2 | 10,396 | 0.338 | 5,556 | 35 |
| off | 4 | 13,665 | 0.498 | 12,121 | 0 |
| trigger | 4 | 1,193 | 6.999 | 1,179 | 0 |
| logical | 4 | 15,167 | 0.537 | 8,264 | 83 |
| off | 8 | 32,266 | 0.555 | 25,641 | 0 |
| trigger | 8 | 953 | 20.895 | 947 | 0 |
| logical | 8 | 29,520 | 0.565 | 17,621 | 65 |

The optimized trigger from experiment 1 has no source changes in this
worktree and its experiment-1 runs used a different cluster configuration, so
it was not included as a compatible row.

The 60-second sustained logical run (8 clients, 2,597,127 iterations and
7,791,381 workload events) achieved 43,291 writer TPS, 39,723 effective TPS,
5,363 ms drain (8.9% of 60 s), 934 WAL bytes/iteration,
`wal_status=reserved`, and converged in both directions. However marker lag
grew over the run and reached 12,099 ms (median 3,356 ms); writer rate slightly
exceeded sustained consumer capacity, so visibility lag/backlog grew
continuously during the 60-second target load even though the 10% drain
screening bound was met. Per the experiment's rejection rule, the prototype is
not approved as-is for an unbounded 8-client write stream without rate control
or a different capture strategy.

Observed raw results live outside Git under `/results/` in the experiment
container, mounted from `/tmp/opencode/pgct-exp2-run1/` on the host:
`bench-triage-final2/`, `bench-full-final2/`, `sustained-final2/`,
`functional-final/`, `initial-load-final/`, `failures-final/`,
`idle-memory-final/`. The functional and failure checks all passed, including
crash-before-commit, crash-after-commit-before-feedback, server restart,
concurrent initial-load writes, missing/wrong/ahead slot errors, TRUNCATE, and
incompatible DDL with unchanged checkpoints. The large-transaction memory test
observed consumer RSS around 7.5 MB and no temp files for the consolidation
query; see `idle-memory-final/large_explain.txt` and logs.
