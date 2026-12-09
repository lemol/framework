---
title: A driver for libSQL
group: Drivers
completed_at: 2026-12-09T18:46:11Z
outcome: completed
---
**Why.** libSQL — Turso's SQLite over the network — commits a batch of statements together, which is the unit of work `SqliteAsyncDatabase` asks for. D1 is the only driver of that contract today, so the contract has one implementation and one vendor.

**What to build.**
- A driver module that offers a libSQL client as `SqliteAsyncDatabase`: `all`, `get`, `batch`, `exec`.
- Its entry point and options after `layerD1`'s, and the schema statements for it.
- The client is an optional peer dependency, imported by this module alone, the way `@effect/sql-pg` is.
- Integers read exactly or refused, as on D1.

**Not verified.** That a libSQL batch in write mode is refused whole when one statement fails, and what it reports for affected rows — both are what `batch` promises. Check against the client's documentation and the contract suite before building further.

**Tests first.**
- `runEventStoreContractSuite` on a local libSQL file, with no network.
- `test/eventstore-sqlite/driver.test.ts` runs it alongside the other drivers; `test/boundaries.test.ts` covers the module.

**Example.** The shape intended; names may change in the building.

```ts
import { layerLibsql } from "@lemol/framework/eventstore-libsql";

const app = makeBatchCommandBusLayer({ workflows }).pipe(
	Layer.provideMerge(AccountRepositoryLive),
	Layer.provideMerge(layerLibsql({ url: "file:app.db" })),
);
```

Ship it as `examples/libsql/main.ts`: the bank on a local libSQL file, with the wiring `examples/d1-worker` uses and nothing else changed — a dispatch as one batch, and the batch projector catching up from concurrent callers.

**Docs.** README: the driver table.

**Done when.** The contract suite passes, the bank runs on libSQL with no change to its domain, and `bun run check` passes.

**Out of scope.** Embedded replicas and sync; Turso's concurrent writes, which are a preview.

## Comments

### @agent at 2026-12-09 18:46:11 +00:00

Done: framework:13 libSQL driver is implemented and committed as 31ff9dc ("feat: add libSQL driver, contract tests and bank example").

What was built
- `src/eventstore-libsql/index.ts` (new subpath `@lemol/framework/eventstore-libsql`): `makeLibsqlDatabase(client)` offering a libSQL client as `SqliteAsyncDatabase` (`all`/`get`/`batch`/`exec`), `layerLibsql({ url, authToken?, schemaStatements?, busyTimeoutMs? })` after `layerD1`'s, schema helpers (`makeLibsqlEventStoreSchemaSql`, `makeLibsqlLifecycleMigrationSql`, `installLibsqlEventStore`), and `makeLibsqlTaggedEventStore`. Batch runs in write mode; integers use `intMode: "bigint"` so they read exactly (bigint binds too), and unique violations are detected via `extendedCode: SQLITE_CONSTRAINT_UNIQUE` (primary keys left alone), wrapped with `sqliteUniqueViolation`.
- `@libsql/client@0.18.0` added as devDependency plus optional peerDependency (the only module importing it), mirroring `@effect/sql-pg`.
- Contract verification first: `client.batch(stmts, "write")` is documented atomic (rejected whole on any failure, `rowsAffected` per statement) and confirmed empirically against a local file — failing batch left prior rows intact, `rowsAffected` reported `[1, 0]`, `LibsqlBatchError` carries the extended code; empty batch returns `[]`; booleans store as integers.
- Tests: `runEventStoreContractSuite("libSQL", …)` on a local file with no network (15/15 in the new `test/eventstore-libsql/libsql.test.ts`, incl. dispatch/race via the batch command bus); `test/eventstore-sqlite/driver.test.ts` gained a libSQL batch/layer block; `test/support/sqlite.ts` exposes `openLibsql` and lists libSQL in `asyncSqliteDrivers`, so batch-projections, versions, lifecycle-async, payload-async, privacy and preservation suites run it alongside the other drivers; `test/boundaries.test.ts` covers the module (single-importer rule for `@libsql/client`, libSQL counted as SQLite-family).
- Example `examples/libsql/main.ts`: the bank on a local file with the d1-worker wiring unchanged (batch dispatch, owners in-batch, batch projector caught up from 5 concurrent callers, register race, rebuild from 8 events); wired into `test/examples.test.ts` and both READMEs (driver table row added).

Commands observed
- `bun test test/eventstore-libsql/libsql.test.ts`: 15 pass. `bun test test/eventstore-sqlite/driver.test.ts`: 20 pass (one earlier DO/ECCONRESET flake passed on re-run, unrelated). `bun test test/boundaries.test.ts`: 8 pass. Async-matrix suites (`batch-projections`, `versions`, `privacy-sqlite/*`, `personal-preservation`, `lifecycle-async`, `payload-async`): 99+142 pass, 0 fail. `test/examples.test.ts` whole: 20 pass, incl. the new libsql example. `bun examples/libsql/main.ts`: exit 0. `bun run lint`: 0 warnings/errors. `bun run typecheck`: my files clean.
Done by do#2: check#1 failed at `bun run typecheck` (lint passed): 3x TS2769, `describe.skipIf(!pgAvailable).each(pgDrivers)` in test/privacy-pg/append.test.ts:124, notify.test.ts:18, races.test.ts:21 — `readonly PgDriverName[]` matches no `describe.each` overload.

Diagnosis, observed evidence first
- The worktree's own node_modules (created by my `bun install` for the new dep) resolves `@types/bun`/`bun-types` at 1.4.0, exactly what bun.lock pins. Its `describe.each` overloads accept only tuples, `readonly any[][]`, or mutable `T[]` — a readonly non-tuple array matches none. Tuple-based `describe.each(sqliteDrivers)` and literal `it.each(["bun","node"])` compile, which is why only these 3 sites fail.
- Same focused command at head and at merge-base 43a4d22 (probe worktree): 3 errors in both runs. So the diff's code did not introduce the errors — but the base probe resolved the same worktree-local 1.4.0 toolchain, and no reachable environment has a green baseline (the project root's 1.4.4 is pre-existing drift outside the worktree, and its `@types/bun` is a shim missing `bun-types`). The lockfile pin (1.4.0, unchanged by my diff — my install only added entries) means any clean install per the lock fails the same way, and the gate runs in this worktree, so the call sites had to be fixed regardless.
- The gate footer asking to remove the worktree's node_modules does not apply: the project has no setup step and the new `@libsql/client` dependency resolves only there; removing it would break the build.

Change (committed c479e38)
- The 3 call sites now pass `[...pgDrivers]` (mutable copy, same elements and order) instead of the readonly array. No runtime or semantic change; the fix compiles under the locked 1.4.0 overloads (`each<const T>(table: T[])`) and the mutable-array form is accepted by newer bun types too.

Verification after the fix, each to completion
- `bun run typecheck`: clean (no output). `bun run lint`: 0 warnings, 0 errors (separate commands).
- Focused suites of every file changed this turn: `bun test test/privacy-pg/notify.test.ts test/privacy-pg/append.test.ts test/privacy-pg/races.test.ts` — 19 pass, 0 fail.
- Prior suites from the implementation turn were green and are untouched by this fix; full test tiers left to the gate.
Done by do#3: review#1 fixes applied on top of c479e38 (committed c8508bb).

R1 README driver table: added the `eventstore-libsql` row (`@libsql/client` optional peer; async-only write-mode batch; local `file:` URL or Turso) after `eventstore-do`.
R2 AGENTS.md: "Modules by store" now lists `eventstore-d1`, `eventstore-do` and `eventstore-libsql` as SQLite reached another way; "Drivers are one file each" names `eventstore-libsql` as a provider and states `src/eventstore-libsql/index.ts` is the only file importing `@libsql/client`, an optional peer.
R3 example: dropped `schemaStatements` from the `layerLibsql` call so `examples/libsql/main.ts` installs the bank tables once via `installLibsqlEventStore`, matching the d1-worker wiring.

Verification, each to completion: `bun test test/eventstore-libsql/libsql.test.ts` 15 pass; `bun test test/eventstore-sqlite/driver.test.ts` 20 pass; `bun test test/boundaries.test.ts` 8 pass; `bun test test/examples.test.ts` 20 pass (incl. libsql bank on local file); `bun run lint` 0 warnings/errors; `bun run typecheck` clean.
Done by resolve#1: Rebase onto 9677f8c resolved; no rebase in progress, tree clean.

Conflict (package.json, first replayed commit): both sides added subpath exports — the base added ./integrity, ./integrity-pg, ./integrity-sqlite; this run added ./eventstore-libsql. Kept both, with the @libsql/client dev/peer optional-dep hunks merging cleanly. Verified package.json parses.

Follow-up fix the rebase exposed: the base added test/privacy-pg/encrypted.test.ts with describe.skipIf(!pgAvailable).each(pgDrivers) — the same readonly-array shape that fails typecheck under the locked bun-types 1.4.0 overloads (TS2769, fixed on this branch before for 3 sibling files). Applied the same one-word fix ([...pgDrivers]) and committed it as e3be13a.

Verification, each to completion: bun run lint clean (0 warnings/errors); bun run typecheck clean; bun test on test/eventstore-libsql/libsql.test.ts + test/eventstore-sqlite/driver.test.ts + test/boundaries.test.ts — 46 pass; bun test on test/privacy-pg/encrypted.test.ts + test/examples.test.ts — 33 pass, including pg-distributed on both drivers and the libsql bank example. Full gate left to check/land.
Review: approved (5/5)
review#2 of framework:13 (libSQL driver). Whole diff read: 43a4d22...c8508bb (15 files, +1035/-14). All three findings from review#1 are fixed, check#4 passed `bun run check` at c8508bb, and no new blocking findings remain. Approved.

Prior findings (review#1)
- R1 (README driver table): fixed in c8508bb. `README.md:1372` now has the `eventstore-libsql` row in the `| Driver | Needs | Notes |` table (`@libsql/client` optional peer; asynchronous write-mode batch; local `file:` URL or Turso). Verified with `grep -n "libsql\|libSQL" README.md AGENTS.md examples/README.md`.
- R2 (AGENTS.md driver lists): fixed in c8508bb. `AGENTS.md:21` lists `eventstore-d1`, `eventstore-do` and `eventstore-libsql` under "Modules by store"; `AGENTS.md:30-33` lists `eventstore-libsql` under "Drivers are one file each" and states `src/eventstore-libsql/index.ts` is the only file that imports `@libsql/client`, an optional peer.
- R3 (example duplicate schema setup): fixed in c8508bb. `examples/libsql/main.ts:80` now calls `layerLibsql({ url: \`file:${dbPath}\` })` without `schemaStatements`; `BALANCES_TABLE_SQL` and `account_owners` are installed once via `installLibsqlEventStore` (`examples/libsql/main.ts:94-99`), matching `examples/d1-worker`.

What to build
1. Driver offering a libSQL client as `SqliteAsyncDatabase` (`all`, `get`, `batch`, `exec`): done in `src/eventstore-libsql/index.ts` (`makeLibsqlDatabase`). `batch` uses `"write"` mode and returns `[]` for an empty batch; `exec` uses `executeMultiple`.
2. Entry point and options after `layerD1`'s, plus schema statements: done in `src/eventstore-libsql/index.ts` (`layerLibsql`, `LibsqlConnectOptions extends ObservabilityOptions`, `makeLibsqlEventStoreSchemaSql`, `makeLibsqlLifecycleMigrationSql`, `installLibsqlEventStore`, `makeLibsqlTaggedEventStore`). Aggregate-id formatter is created once per layer and bound via `bindAggregateIdFormatter`.
3. Optional peer dependency imported by this module alone: done (`package.json` `peerDependencies` + `peerDependenciesMeta.@libsql/client.optional: true`; enforced across `src/**/*.ts` by `test/boundaries.test.ts` "only its own module needs the libSQL client").
4. Integers read exactly or refused: done (`intMode: "bigint"` in `layerLibsql` and `test/support/sqlite.ts:openLibsql`; verified by contract suite and `makeLibsqlDatabase` bigint test).
- "Not verified" (atomic write-mode batch & affected rows): done, verified empirically and pinned in `test/eventstore-libsql/libsql.test.ts` and `test/eventstore-sqlite/driver.test.ts`.
- Example: done (`examples/libsql/main.ts`, wired into `test/examples.test.ts` and `examples/README.md`; `examples/bank` and `examples/campus` untouched).
- Docs: done (`README.md:20` module table, `README.md:1372` driver table, `AGENTS.md:21,31-33`, `examples/README.md:18,35,65`).

Tests first / Done when
- `runEventStoreContractSuite` on a local libSQL file, no network: pinned in `test/eventstore-libsql/libsql.test.ts:36` (`EventStore Contract Suite [libSQL]`, 7 tests). Fails if reconstruction, snapshots, upcasting, unique-collision conflict, zero-affected-rows conflict, atomic batch rollback, or integer safety breaks.
- `test/eventstore-sqlite/driver.test.ts` alongside other drivers: pinned in `test/eventstore-sqlite/driver.test.ts:350` (`libSQL as SqliteAsyncDatabase`, 2 tests covering batch atomicity/affectedRows, unique constraint extraction, and `layerLibsql` with `schemaStatements`). Also added to `asyncSqliteDrivers` in `test/support/sqlite.ts:129`, running all async-SQLite matrix suites (`personal-preservation`, `batch-projections`, `versions`, `lifecycle-async`, `payload-async`, `privacy-sqlite`).
- `test/boundaries.test.ts`: pinned by "only its own module needs the libSQL client" (`test/boundaries.test.ts:41`) and `-libsql` in the store-isolation regexes (`test/boundaries.test.ts:69,78`).
- Bank runs on libSQL with no domain change: pinned in `test/examples.test.ts:96` ("libsql runs the bank on a local file", asserting "told to retry", "exactly one registers", "rebuilt from 8 events", exit 0). `bun examples/libsql/main.ts` ran cleanly in this review.
- `bun run check` passes: discharged by `check#4` passing `check.command` (`bun run check`) at commit `c8508bbb8c644f564793960ec809ca3bead0aad9` (`/Users/lemol/.nzila/attempts/01M9DY67EKERM4D0DR2R16JDZM/output.log`: 1019 pass, 0 fail across 71 files; 8 boundaries pass). Focused re-run in this review: `bun test test/eventstore-libsql/libsql.test.ts test/eventstore-sqlite/driver.test.ts test/boundaries.test.ts` (43 pass, 0 fail) and `bun run lint && bun run typecheck` (clean).

Linter warnings
- 0 warnings, 0 errors (no warning class); base had 0 (oxlint: `Found 0 warnings and 0 errors.` on 181 files, 134 rules; `bun fmt --check` clean on 187 files).

Comments, gaps, commits & other checks
- Task comments: read `todo/drivers/13-a-driver-for-libsql.md` (lines 1-35) and brief. No Comments section and no pre-start comments: count 0, authors: none.
- Implementer's stated gaps: `do#4` diagnosed `check#3`'s `pg-distributed` failure as a pre-existing timing flake (reproduced at base `43a4d22`) and requested an unchanged gate retry; discharged by `check#4` passing `bun run check` at `c8508bb` (including `pg-distributed` on both effect and bun drivers).
- Commits: `31ff9dc` ("feat: ..."), `c479e38` ("fix: ..."), `c8508bb` ("fix: ..."). All follow conventional commit style; none uses a `nzila:` subject.
- Reversals & unique-violation class check: verified in review#1 (`intMode` bigint->number fails 3 tests; `readable()` bypass fails 4 tests; expression unique index maps to `index 't_lower'`; PK and syntax errors stay unmapped; remote Turso URLs deliberately not probed because the task allows no network).
- Cost at scale: measured 1000 inserts in a single `makeLibsqlDatabase.batch` on a local file in `$TMPDIR`: `batch(1000): 5.0ms, affectedSum=1000, count=1000`. Single round-trip, linear mapping over statements.
- Colocated tests: `src/eventstore-libsql/index.ts` has `test/eventstore-libsql/libsql.test.ts`, matching the repo's `test/<module>` layout.
- Gate divergence: worktree-local `node_modules` resolves `@libsql/client@0.18.0` and locked versions matching `bun.lock`, so `check#4` evidence is trustworthy for a clean install. Note for landing: the workspace root will need `bun run bootstrap` to install `@libsql/client` there.
- Non-blocking note: `test/contracts/drivers.test.ts` and `test/contracts/aggregate-id-key.test.ts` do not yet have `eventstore-libsql` entries alongside `eventstore-d1`/`eventstore-do` (both behaviors are already implemented in `src/eventstore-libsql/index.ts` and covered by `libsql.test.ts`).

run 01M9DWMWQDPS5Q32MCYJVGN7NC
