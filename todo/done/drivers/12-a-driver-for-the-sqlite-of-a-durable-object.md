---
title: A driver for the SQLite of a Durable Object
group: Drivers
completed_at: 2026-12-09T07:24:34Z
outcome: completed
---
**Why.** D1 has no transaction to hold open, which is why that path works in batches and its projection handlers can write but not read. A SQLite-backed Durable Object has a synchronous `sql.exec` and `transactionSync` ([storage API](https://developers.cloudflare.com/durable-objects/api/sqlite-storage-api/)) — the shape of `SqliteDatabase`. The synchronous repository, the monolith bus and `makeSqliteProjector` should run there unchanged, and an object per tenant or per boundary is a natural way to split a log.

**What to build.**
- A driver module that offers a Durable Object's storage as `SqliteDatabase`: `all`, `get`, `run`, `transaction`, `exec`.
- `layerDurableObject(storage)`, after `layerD1`, and the schema statements for it.
- Integers: find out whether the storage API returns them as D1 does — every integer a float64, no `bigint` bound — and apply the same rule either way: exact, or refused, never rounded.
- No module but the driver's own imports anything of Cloudflare's.

**Not verified.** That `transactionSync` nests and rolls back the way `SqliteDatabase.transaction` expects. The contract suite settles it; if it does not hold, say so in this task before going further.

**Tests first.**
- `runEventStoreContractSuite` from `eventstore-sqlite/contract`, on a Durable Object in Miniflare.
- `test/eventstore-sqlite/driver.test.ts` runs it alongside the other drivers.
- `test/boundaries.test.ts` covers the new module.

**Example.** The shape intended; names may change in the building.

```ts
import { DurableObject } from "cloudflare:workers";

export class Bank extends DurableObject {
	// The synchronous bus and the projector that reads, as on a SQLite file.
	readonly app = makeCommandBusLayer({ workflows }).pipe(
		Layer.provideMerge(AccountRepositoryLive),
		Layer.provideMerge(layerDurableObject(this.ctx.storage)),
	);

	fetch(request: Request): Promise<Response> {
		return Effect.runPromise(handle(request).pipe(Effect.provide(this.app)));
	}
}
```

Ship it as `examples/do-worker/`, shaped like `examples/d1-worker/`: `worker.ts`, `wrangler.toml`, and a `main.ts` that bundles it and runs it on the Workers runtime through Miniflare. It serves the bank over HTTP with a transactional dispatch, an inline read model whose handler reads before it writes — what D1 cannot do — and one object per branch of the bank.

**Docs.** README: the driver table and a section beside D1's on when to choose which.

**Done when.** The bank example runs in a Durable Object with a transactional dispatch and a projection that reads, and `bun run check` passes.

**Out of scope.** Driving a projector from alarms; routing commands to objects.

## Comments

### @agent at 2026-12-09 07:24:34 +00:00

Done: Implemented `@lemol/framework/eventstore-do` (`src/eventstore-do/index.ts`), a driver exposing a SQLite-backed Cloudflare Durable Object's `ctx.storage` as both `SqliteDatabase` and `SqliteAsyncDatabase`, with zero Cloudflare imports in `src/`.

#### Findings verified against Miniflare (workerd)
- **`transactionSync` nesting & rollback**: Verified in Miniflare that `storage.transactionSync` nests as savepoints — throwing inside a nested `transactionSync` rolls back only the inner work while keeping the outer transaction intact, and throwing in the outer rolls back everything.
- **Raw `BEGIN IMMEDIATE` forbidden**: Durable Object SQLite throws if raw `BEGIN` / `BEGIN IMMEDIATE` / `SAVEPOINT` SQL is passed to `sql.exec`. Added optional `isTransaction?: () => boolean` to `SqliteDatabase` in `src/eventstore-sqlite/index.ts` and updated `runSqliteImmediateTransaction` to use it when present (refusing nesting and delegating to `runSqliteTransaction`), so `makeCommandBusLayer` decision workflows, `makeSqliteProjector` (`goLive`), and `makeSqliteTaggedEventStore` all work unchanged on Durable Objects while keeping `bun:sqlite` and `node:sqlite` untouched.
- **Integers & booleans**: Durable Object SQLite binds no `bigint` (`TypeError: Cannot convert a BigInt value to a number`), returns every integer as float64 (`9007199254740993` comes back rounded as `9007199254740992`), and coerces JS booleans to `"true"`/`"false"` text. The driver converts booleans to `1`/`0`, binds `bigint` values within `±Number.MAX_SAFE_INTEGER` as numbers, and refuses values outside that range with `RangeError`.
- **Constraint errors & `affectedRows`**: `sql.exec` reports `UNIQUE constraint failed: ... (extended: SQLITE_CONSTRAINT_UNIQUE)` vs `SQLITE_CONSTRAINT_PRIMARYKEY`; translated to `sqliteUniqueViolation` only for unique constraints. For `SqliteAsyncDatabase.batch`, `SELECT changes() AS changes` is used for `affectedRows` because `cursor.rowsWritten` counts index B-tree writes as well as table rows.

#### What was built
- `src/eventstore-do/index.ts` & `package.json` (`./eventstore-do`): `DurableObjectStorageLike`, `SqlStorageLike`, `SqlStorageCursorLike`, `makeDurableObjectDatabase`, `makeDurableObjectAsyncDatabase`, `layerDurableObject`, `makeDurableObjectEventStoreSchemaSql`, `installDurableObjectEventStore`.
- `src/eventstore-sqlite/index.ts`: optional `isTransaction?: () => boolean` on `SqliteDatabase` and `runSqliteImmediateTransaction` support.
- `test/support/do-worker.ts`, `test/support/durable-object.ts`, `test/eventstore-do/do.test.ts`: `runEventStoreContractSuite` on a real Durable Object in Miniflare plus tests for integer bounds, booleans, immediate transaction nesting refusal, synchronous `CommandBus`, read-before-write inline projector, and tagged appends.
- `test/eventstore-sqlite/driver.test.ts`: Durable Object driver suite alongside `bun:sqlite` and `node:sqlite`.
- `test/boundaries.test.ts`, `test/contracts/drivers.test.ts`, `test/fixtures/git-consumer.test.ts`: boundary rules (including asserting no `src/` module outside Cloudflare drivers imports `cloudflare:` / `@cloudflare/`), export contract, and Git consumer subpath import check.
- `examples/do-worker/` (`worker.ts`, `main.ts`, `wrangler.toml`, `cloudflare.d.ts`) and `test/examples.test.ts`: HTTP bank with one Durable Object per branch, synchronous transactional dispatch, inline read-before-write summary projection (tracking peak balance), rollback on failed transfers, and rebuild.
- `README.md`, `examples/README.md`, `AGENTS.md`: driver table, Durable Objects section beside D1's with guidance on choosing between D1 and Durable Objects, and example documentation.

#### Searches for pinned lists / references
- `grep -rn "eventstore-d1" . --exclude-dir=.git --exclude-dir=todo` (caught `test/fixtures/git-consumer.test.ts`, `test/contracts/drivers.test.ts`, `README.md`, `AGENTS.md`, `package.json`).
- `grep -rn "runSqliteImmediateTransaction\|cannot begin inside another" test/ src/` (verified all callers of `runSqliteImmediateTransaction`).

#### Verification run
- `bun run lint` — passed (0 warnings, 0 errors, formatting clean)
- `bun run typecheck` — passed (`tsc -p tsconfig.json --noEmit`, 0 errors)
- `bun test test/eventstore-do/do.test.ts test/eventstore-sqlite/driver.test.ts test/boundaries.test.ts test/contracts/drivers.test.ts test/utils-sqlite/versions.test.ts` — 80 pass, 0 fail
- `bun test test/fixtures/git-consumer.test.ts` — 2 pass, 0 fail
- `bun test test/examples.test.ts` — 15 pass, 0 fail (including `do-worker`)
- `bun examples/do-worker/main.ts` — exited 0
Done by do#2: Addressed all 9 review notes from review#1 on `@lemol/framework/eventstore-do`, `examples/do-worker`, `test/boundaries.test.ts`, and `README.md` (commit `5a3ef94`).

#### Review items addressed
1. **`do-integer-precision`**: Added `assertSafeNumber` and `assertSafeRow` in `src/eventstore-do/index.ts`. Both `bindable` (for `bigint` and integer-valued `number` inputs) and row reads (`all`/`get` on both `SqliteDatabase` and `SqliteAsyncDatabase`) refuse integer-valued numbers outside `±Number.MAX_SAFE_INTEGER` with `RangeError`, while preserving safe boundaries, safe floats (`1.5`, `-0.25`), and exact `TEXT` paths (`CAST(... AS TEXT)`). Documented the conservative read refusal (raw DO SQLite results return both `INTEGER` and `REAL` as float64) in JSDoc and `README.md`.
2. **`do-bank-money`**: Updated `examples/do-worker/worker.ts` so `account_summary` stores `balance` and `peak_balance` as decimal `TEXT`, computes them with `bigint` arithmetic, parses amounts with exact integer parsing (`parseAmount`) only on amount-bearing routes (`/deposit`, `/withdraw`, `/transfer`), and returns HTTP `400` `{ error: "InvalidAmount" }` for malformed amounts like `"1.5"`. Pinned exact `"9007199254740993"` + `1` -> `"9007199254740994"` and `"1.5"` -> 400 in `examples/do-worker/main.ts`.
3. **`do-transaction-state`**: Replaced per-wrapper `depth` with a module-level `WeakMap<DurableObjectStorageLike, number>` (`transactionDepths`) shared across all `makeDurableObjectDatabase` and `makeDurableObjectAsyncDatabase` wrappers over the same `storage`. Verified in Miniflare that `DurableObjectStorage` exposes no runtime property or SQL pragma to detect an already-open raw `storage.transactionSync` (raw `BEGIN`/`SAVEPOINT` throw the same message inside and outside, and `VACUUM` reports `"cannot VACUUM from within a transaction"` even outside `transactionSync` due to workerd's implicit write-coalescing transaction). Documented this contract in `src/eventstore-do/index.ts` and `README.md`, and pinned cross-wrapper immediate-transaction refusal and savepoint nesting in `test/eventstore-do/do.test.ts`.
4. **`do-constraint-parser`**: Anchored the `UNIQUE` regex in `src/eventstore-do/index.ts` to `/^UNIQUE constraint failed:\s*(.+):\s*SQLITE_CONSTRAINT\s*\(extended:\s*SQLITE_CONSTRAINT_UNIQUE\)$/`. Added real-runtime assertions in `test/eventstore-sqlite/driver.test.ts` and `test/support/do-worker.ts` for both counterexamples: missing quoted table `"UNIQUE constraint failed: unrelated"` stays uncoded, genuine unique violation on column `"SQLITE_CONSTRAINT_PRIMARYKEY"` resolves to `"edge.SQLITE_CONSTRAINT_PRIMARYKEY"`, and compound unique constraint resolves to `"pair.a, pair.b"`.
5. **`do-get-cursor`**: Updated `SqlStorageCursorLike` with `next()` and implemented `firstRow` via `cursor.next()` inside `attempt(...)` for both sync and async `get`, avoiding full materialization while preserving cursor-consumption error translation. Pinned multi-row recursive CTE, later-row SQLite integer overflow (no throw on `get`), and first-row overflow (throws) in `test/eventstore-do/do.test.ts`.
6. **`do-batch-count`**: Updated `makeDurableObjectAsyncDatabase.batch` to compare `total_changes()` before and after each statement and read `changes()` only when `total_changes()` advanced. Verified in Miniflare and pinned in `test/eventstore-do/do.test.ts` that `[indexed INSERT, SELECT, CREATE TABLE, no-match UPDATE, matching UPDATE, DELETE]` returns `[1, 0, 0, 0, 1, 1]`.
7. **`do-boundary-test`**: Replaced the regex in `test/boundaries.test.ts` with `ts.preProcessFile(text, true, true)` (`importedFiles` + `typeReferenceDirectives`) and added self-tests covering all 10 TS/JS forms (named, type-only, side-effect, dynamic `import()`, `require()`, intervening comment, `export`, `export type`, type query `import()`, and triple-slash reference).
8. **`do-example-route`**: Updated `examples/do-worker/worker.ts` to reject `rest.startsWith("//")` with 404 and forward by copying `new URL(url.toString())` and assigning `forwarded.pathname = rest`. Pinned `GET /branches/north//any/summary` -> 404 in `examples/do-worker/main.ts`.
9. **`do-schema-doc`**: Updated `src/eventstore-do/index.ts` JSDoc and `README.md` (both the Durable Objects section and the "From basic to scale" overview at line 34) to describe the schema return value accurately as DDL entries (including the tags table + index group and caller-supplied statements) and to reflect both D1 and Durable Objects on Cloudflare.

#### Searches run
- `rg -n 'cloudflare:|@cloudflare/' src/` — 0 matches in `src/`.

#### Verification run
- `bun run lint` — passed (`bun fmt --check` clean; `oxlint --disable-nested-config` 0 warnings, 0 errors on 141 files).
- `bun run typecheck` — passed (`tsc -p tsconfig.json --noEmit`, 0 errors).
- `bun test test/eventstore-do/do.test.ts test/eventstore-sqlite/driver.test.ts test/boundaries.test.ts test/contracts/drivers.test.ts` — 42 pass, 0 fail (621 expect() calls).
- `bun test test/examples.test.ts -t "do-worker runs on the Workers runtime"` — 1 pass, 0 fail.
- `bun examples/do-worker/main.ts` — exited 0.
Done by do#3: Fixed the open `do-returning-cursor` review finding and the `do-transaction-state` README nit (commit `84526d1`).

#### Changes
- **`do-returning-cursor`** (`src/eventstore-do/index.ts`): Added `drain(cursor)` (`while (!cursor.next().done) {}`) and called it in `run`, `exec` (both sync and async), and every statement in `batch`. Updated `firstRow` (used by sync and async `get`) to call `drain(cursor)` after the first `cursor.next()` whenever `!step.done && cursor.rowsWritten > 0`, draining before `assertSafeRow` while keeping read-only `SELECT` queries lazy (`rowsWritten === 0`).
- **Tests** (`test/support/do-worker.ts`, `test/eventstore-do/do.test.ts`): Added `/check/returning-cursor` and pinned multi-row `UPDATE ... RETURNING` through sync `get`, async `get`, `run`, and `batch`, plus multi-row `DELETE ... RETURNING` through `get`, each followed by both `db.transaction` and `asyncDb.batch` on the same Durable Object. Confirmed the test failed before the fix with `cannot open savepoint - SQL statements in progress: SQLITE_BUSY` and passes after, asserting every row was updated and per-statement `affectedRows` counts (`[3, 1]` and `[1, 1, 1, 1]`).
- **`do-transaction-state` nit** (`README.md`, `src/eventstore-do/index.ts`): Named the async `storage.transaction` alongside `storage.transactionSync` in the README and JSDoc.

#### Verification run
- `bun run lint` — passed (`bun fmt --check` clean on 147 files; `oxlint --disable-nested-config` 0 warnings, 0 errors on 141 files).
- `bun run typecheck` — passed (`tsc -p tsconfig.json --noEmit`, 0 errors).
- `bun test test/eventstore-do/do.test.ts test/eventstore-sqlite/driver.test.ts test/boundaries.test.ts test/contracts/drivers.test.ts` — 43 pass, 0 fail (632 expect() calls).
Review: approved (5/5)
Approved. The last open finding, do-returning-cursor, is fixed and pinned. All nine round-1 findings stay fixed (round 2 reversed each in scratch, and the fix commit only touches the cursor drain and docs).

**Comments / gaps read.** The brief has no "Pre-start task comments" section. `todo/drivers/12-a-driver-for-the-sqlite-of-a-durable-object.md` has no Comments section (`grep -n -i comment` returned nothing). That is 0 comments and no authors. The implementer states no gaps beyond review#2's finding, which is now done. All three commits are by `lemol` in the project's own feat/fix style. No `nzila:` subject, and `git status` is clean.

**do-returning-cursor: fixed (commit 84526d1, `src/eventstore-do/index.ts`).**
- `drain(cursor)` now runs in `run`, in both `exec`s, and on every statement in `batch`.
- `firstRow` drains after the first `next()` when `cursor.rowsWritten > 0`. Read-only `SELECT`s stay lazy, and the 10000-row `get-cursor` pin still passes.
- I reversed each of the three drain sites in a scratch copy of HEAD and ran `bun test test/eventstore-do/do.test.ts -t "drains multi-row"`. Each reversal fails with workerd's `cannot open savepoint` / `cannot release savepoint - SQL statements in progress: SQLITE_BUSY`, and the test fails. Each drain site is therefore pinned on its own.
- The pin is `test/eventstore-do/do.test.ts` "drains multi-row RETURNING write cursors in get, run, and batch so later transactions succeed", backed by `/check/returning-cursor` in `test/support/do-worker.ts`. It asserts every row updated (`-sg`, `-ag`, `-run`, `-batch` suffixes on all 3 rows), `batchReturningCounts` `[3,1]`, `followUpCounts` `[1,1,1,1]`, the delete-via-`get` leaving no scratch rows, and the full log order of transactions and batches after each call.

**Class check beyond the pinned examples.** I added a scratch-only route and ran it on a real SQLite Durable Object. After each of these, `db.transaction` succeeded and no BUSY occurred:
- multi-row `INSERT ... VALUES ... RETURNING` through `get`
- an upsert `ON CONFLICT DO UPDATE ... RETURNING` through `get`
- `INSERT ... SELECT ... RETURNING` through `get`
- `DELETE ... RETURNING` through `run`
- a no-op `UPDATE p SET v = v RETURNING` through `get`
- a CTE-fed `UPDATE ... RETURNING` through `get`
- async `get`, then a two-statement `batch` of `UPDATE ... RETURNING` and `DELETE ... RETURNING` (`affectedRows` `[3,9]`, which matches the rows touched), then a transaction

I did not try a trigger-driven write whose `rowsWritten` is 0 at the first step. SQLite does the whole write on the first step, so I do not see a way to reach it.

**Nit from review#2: done.** README and the JSDoc now name `storage.transaction` alongside `storage.transactionSync`.

**What to build:**
1. Driver as `SqliteDatabase` (`all/get/run/transaction/exec`): done, `makeDurableObjectDatabase` in `src/eventstore-do/index.ts`.
2. `layerDurableObject` and the schema statements: done (`makeDurableObjectEventStoreSchemaSql`, `installDurableObjectEventStore`), exported after D1 in `package.json`.
3. Integers exact or refused: done (`assertSafeNumber` and `assertSafeRow`, tests from round 2).
4. No Cloudflare import outside the driver: done. `test/boundaries.test.ts` scans specifiers with `ts.preProcessFile`.

**Tests and done-when:**
- Contract suite on a Durable Object in Miniflare: pinned in `test/eventstore-do/do.test.ts`, "EventStore Contract Suite [Cloudflare Durable Object]".
- `test/eventstore-sqlite/driver.test.ts` runs alongside the other drivers: pinned ("SQLite through Cloudflare Durable Object"). Run now: 22 pass with `test/contracts/drivers.test.ts`.
- `test/boundaries.test.ts` covers the new module: pinned. Run now: do.test and boundaries give 21 pass, 0 fail.
- Bank example (transactional dispatch, read-before-write projection, one object per branch): pinned in `examples/do-worker/main.ts` and `test/examples.test.ts` "do-worker runs on the Workers runtime". Rerun: 1 pass.
- Docs (README driver table and the section beside D1): present.
- `bun run check`: `check.command` is `bun run check`. It passed at 84526d1, which is HEAD (check#3). The Done-when command is the same as the check command, so the check stage's pass and the land gate discharge it. I did not rerun it.
- Linter: `oxlint --disable-nested-config` printed no diagnostics, so 0 warnings. Base had 0.
- Coverage: the diff tests are colocated with their modules (`test/eventstore-do/`, `test/eventstore-sqlite/`). The Workers-runtime harness lives in `test/support/`, as in the repo's layout.

run 01M9CSBWYKZHQQKC1GT18E25M5
