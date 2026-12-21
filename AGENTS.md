# Working on pg-change-tracking

Read README.md before changing the project. Document public contract changes
alongside the code, and keep README.md, docs/architecture.md, and the validated
commands in sync with actual behavior and tests.

## Scope

- Use C, PGXS, and PostgreSQL 18 as the baseline. Keep the container
  lightweight and avoid adding dependencies or preload requirements without a
  concrete need.
- Use AFTER triggers and persistent auxiliary tables; avoid external capture
  dependencies. Keep cleanup callable through SQL. Scheduling is external and optional.
  Do not add a launcher, internal worker, preload requirement or pg_cron dependency.
- Keep the public API in `change_tracking` and restrict direct access to
  `_change_tracking`. The underscore prefix does not provide access control.
- For structural code exploration, use the codebase-memory skill. Index the
  project if needed and check coverage for files you rely on.

## Synchronization invariants

1. A committed transaction receives one version shared by every tracked table
   it changed. Full or partial rollback must not leave ghost changes.
2. A consumer that saves version V must see every change committed after its
   snapshot in a later query, with a version greater than V. Do not treat a
   standalone sequence, XID, transaction start time, or an LSN read in a
   trigger as proof of commit order.
3. Test two writer sessions on distinct keys and one reader, including the
   case where A starts before B and B commits while A remains open. If the
   design serializes writers, measure and document the lock.
4. Consolidate by key relative to the consumer version. An INSERT followed by
   UPDATE must appear as I to a consumer that has not seen the insert and U to
   one that has. Define and test delete followed by reinsertion.
5. The transactional locked counter is the reference version algorithm.
   PRE_COMMIT callbacks require proof of ordering and atomicity before use.

## Keys and permissions

- Discover primary keys from the catalogs. Preserve order, types, modifiers,
  and collation. Ignore INCLUDE columns. Avoid converting keys to text or JSON.
  Reject tables without a primary key with a clear message.
- Test simple and composite keys using text, numbers, UUIDs, and dates. Cover
  partial composite-key changes, special SQL identifiers, and collisions with
  control-column names.
- Schema-qualify objects, quote identifiers, and parameterize values. In
  privileged functions, set a trusted search_path and validate privileges on
  the source table. Consider exposure of deleted keys and row-level security
  policies.
- Test TRUNCATE, primary-key changes, DROP, and re-enabling tracking.
  Invalidate old synchronization checkpoints or reject unsupported operations
  before they can produce incomplete results.

## Retention

- Calculate a safe cutoff of committed versions. A long-running transaction
  must receive the full retention period after it commits.
- Clean up in batches. Remove metadata and advance the minimum valid version
  atomically. Never expose a partially cleaned version as valid. Keep shared
  transaction records while any table still needs them.
- Test the exact cutoff, expired versions, cleanup concurrent with reads,
  interruption between batches, and manual cleanup without a scheduler.

## Validation

Use PostgreSQL memory contexts with appropriate lifetimes. Verify the lifecycle
of pass-by-reference Datum values and error handling. Measure memory use in a
persistent connection with repeated operations, large batches, and rollbacks.

Include regression and isolation coverage with each change. Run the available
build, formatting, regression, isolation, cleanup, memory, and benchmark
commands documented in README.md and record failures and gaps.

## Development and testing conventions

- Use the Dev Container, PGXS, clangd, bear, clang-format, `sql/`, `expected/`,
  and load-test scripts. Avoid copying unrelated ID generation, epoch, or
  preload configuration.
- Include `postgres.h` first. Use `static` for file-local functions and the
  `pgct_` prefix for C symbols shared across modules. Preserve project
  formatting.
- Add regression coverage with each change. For expected failures, verify
  SQLSTATE and database effects. Use DETAIL and HINT when they guide a fix.
  Review expected output before accepting it.
- Use `specs/` and PGXS ISOLATION to interleave sessions explicitly. Check
  returned keys and versions. Do not use sleeps to order transactions. Use
  pgbench for load and validate the number of completed operations.
- Automate memory tests in a diagnostic environment separate from the daily
  container. Exercise batches, errors, and rollbacks on the same connection.
  Fail automation on relevant diagnostics or server crashes. Preserve logs.
- The repository has one initial version, 0.0.1. Do not invent older versions
  to test migrations; add upgrade tests only when a real subsequent version
  requires migration.
- Run destructive tests only in a disposable database or cluster created by
  the test suite. Do not commit unless asked. Document commands actually
  validated in README.md.
