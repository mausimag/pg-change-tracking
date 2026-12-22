# Working on pg-change-tracking

This repository targets PostgreSQL 18, C and PGXS. Trigger capture is the
default. Logical decoding is an experiment with a separately built consumer.
Keep the default installation independent of the consumer, replication slots
and preload settings.

## Before editing

- Check the current branch and worktree. Preserve existing edits and local
  results. Do not commit, push or switch branches unless asked.
- Run builds, PostgreSQL commands, tests and benchmarks inside the project
  container only. Check the target cluster before starting or stopping it.
  Use disposable databases and remove only resources created by your run.
- For structural code exploration, use the codebase-memory skill. Check index
  coverage and read any missing sections directly.

## Where changes belong

- [README](README.md) covers installation and getting started. Keep examples short.
- [SQL usage](docs/usage.md) covers public commands, permissions and recovery.
- [Architecture](docs/architecture.md) explains ordering, consolidation and retention.
- [Logical decoding](experimental/logical/README.md) covers consumer setup and
  recovery. Keep measurements in [benchmarks](experimental/logical/benchmarks.md).

Write documentation in English. Update the relevant guide when behavior changes.
Keep version 0.0.1 until a release is requested. Add upgrade tests when there
is a real prior release to upgrade from.

## Correctness checks

- A checkpoint must never skip a later commit. Give each tracked transaction
  one version across tables. Rollback to a savepoint must discard only the
  reverted changes. Preserve commit ordering if changing the trigger counter.
- For logical decoding, persist events, version and WAL position atomically
  before acknowledging the slot. Replay must be safe. Reject configurations
  that could silently omit changes, including publication row filters.
- Preserve primary key types, order, modifiers and collations. Exclude INCLUDE
  columns. Consolidate changes relative to the caller's checkpoint.
- Restrict access to `_change_tracking`. Check source privileges even for
  deleted keys. Qualify objects, quote identifiers, bind values and use a
  trusted `search_path` in privileged functions.
- Start retention only after commit. Delete complete versions and advance the
  minimum valid checkpoint atomically. Keep cleanup manual or externally
  scheduled. Never advance a replication slot to clean up metadata.

## Validate the affected path

- **Extension** — Run `make`, `make install`, `make check-format` and
  `make installcheck`. Pair SQL cases in `sql/` with reviewed output in
  `expected/`. Check SQLSTATE and database effects for errors. Use `specs/`
  for deterministic session ordering without sleeps.
- **Consumer** — Run `make logical-consumer` and the relevant
  [validation scripts](experimental/logical/README.md#validation-commands).
  For checkpoint changes, test crashes on both sides of the apply commit.
  The restart test requires its own disposable cluster.
- **Memory** — Check memory context and pass-by-reference Datum lifetimes in
  extension code. Use `make test-memory` with an instrumented server.
  Test the standalone consumer separately.
- **Performance** — Measure effective TPS including drain time. Check lag
  over time, retained WAL, event counts and convergence before claiming a gain.
- **Documentation** — Check relative links and run changed examples where
  feasible. Report what you verified and any checks you skipped.
