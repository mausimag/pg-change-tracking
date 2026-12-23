# Working on pg-change-tracking

This repository targets PostgreSQL 18, C and PGXS. Change capture uses native
logical decoding through PostgreSQL's `pgoutput` plugin and an external
`pgct_consumer` executable using libpq. There is one capture architecture:
no triggers, custom output plugins, background workers or preload settings.

See [architecture](docs/architecture.md) for the design and
[usage](docs/usage.md) for public commands, permissions and recovery.

## Before editing

- Check the current branch and worktree. Preserve existing edits and local
  results. Do not commit, push, switch branches or create worktrees unless
  explicitly asked.
- Run builds, PostgreSQL commands, tests and benchmarks inside the project
  container only. Never start PostgreSQL on the host. Check the target
  cluster before starting or stopping it, use disposable databases, and
  remove only resources created by your run.
- For structural code exploration, use the codebase-memory skill. Check index
  coverage and read any missing sections directly.

## Where changes belong

- [README](README.md) covers installation and a short overview.
- [SQL usage](docs/usage.md) covers the public API, consumer workflow and
  recovery.
- [Architecture](docs/architecture.md) covers ordering, checkpoints, replay,
  retention and WAL behavior.

Write documentation and code in English. Keep version 0.0.1 until a release
is requested. Keep benchmark artifacts and local results under ignored local
directories, not tracked files.

## Correctness invariants

- Process committed source transactions in commit order. Assign one version
  per relevant source transaction across all changed tables. Never expose
  uncommitted or rolled-back changes; preserve savepoint semantics through
  logical decoding. Do not use source XID, transaction start time or arbitrary
  sequence allocation as commit order.
- Persist change records, versions, applied checkpoint, commit LSN and end LSN
  atomically before sending replication feedback. Acknowledge only the durable
  end LSN. Replay must be safe and must not duplicate changes or versions.
- Never silently recreate a missing slot, reset a checkpoint or drop unrelated
  slots. Reject invalid slots, wrong database/plugin/publication, row filters,
  publication column lists, incompatible replica identity and schema changes.
- Preserve primary-key types, order, modifiers and collations; ignore INCLUDE
  columns. Consolidate changes relative to the caller's checkpoint. Preserve
  key updates as a delete for the old key and an insert for the new key under
  the same version.
- Keep the exported-snapshot bootstrap consistent with the slot consistent
  point. A failed bootstrap rolls back the load and cleans up only resources
  it created.
- Restrict access to `_change_tracking`. Check source privileges even for
  deleted keys. Qualify objects, quote identifiers, bind values and use a
  trusted `search_path` in privileged functions.
- Keep protective event-trigger DDL checks required for logical decoding,
  including rejecting changes to the bound publication while synchronization
  state exists. Coordinate bootstrap with registration changes, reject
  `enable()`/`disable()` after bootstrap, and reject public reads with a stable
  SQLSTATE and reload hint when synchronization state is invalid.
- Cleanup is manual or externally scheduled, starts retention only after
  commit, removes complete versions and advances the minimum valid checkpoint
  atomically. Never advance a replication slot to clean metadata.

## Validate the affected path

- **Extension** — Run `make`, `make install`, `make check-format` and
  `make installcheck`. Pair SQL cases in `sql/` with reviewed output in
  `expected/`. Keep meaningful isolation tests in `specs/`.
- **Consumer** — Run the integration scripts in `tests/` inside the container
  against a disposable PostgreSQL 18 cluster with `wal_level = logical`.
  For checkpoint changes, test crashes before and after the apply commit and
  server restart with a separate disposable cluster.
- **Memory** — Check memory context and pass-by-reference Datum lifetimes in
  extension code, and standalone consumer memory separately. Run
  `make test-memory` with an instrumented server. Do not claim leak detection
  when leak detection is disabled.
- **Performance** — Measure effective throughput including drain time and
  check lag, retained WAL, event counts and convergence before claiming a
  gain. Do not commit benchmark reports.
- **Documentation** — Check relative links and run changed examples where
  feasible. Report what you verified and any checks you skipped.
