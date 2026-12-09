---
title: A SQLite dispatch or catch-up waits for another connection's write instead of
  failing
group: Consistency boundaries
completed_at: 2026-12-09T05:46:24Z
outcome: completed
---
**Why.** On a synchronous SQLite, a dispatch and a projector's batch begin a deferred transaction (`runSqliteTransaction`: `BEGIN` on node:sqlite, a plain `db.transaction(fn)()` on bun:sqlite). Each reads before it writes: the dispatch loads the aggregate, the batch reads its checkpoint. If another connection commits between that read and the first write, SQLite refuses the write with `SQLITE_BUSY` (in WAL, `SQLITE_BUSY_SNAPSHOT`) at once. The busy timeout does not help: waiting cannot make a stale read current. A review of task 14 ran three writer processes on one WAL file and saw about three dispatches in four fail this way. Task 14 fixed `goLive` alone, with `runSqliteImmediateTransaction`. `test/support/totals-writer.ts` still retries `SQLITE_BUSY` to get its writes in.

**What to build.**
- The outermost transaction of a dispatch on the SQLite bus (`SQLiteRepository.transaction`, which `makeCommandBusLayer` runs a dispatch in) holds the write lock from its start, so another connection's write makes it wait, up to the busy timeout, instead of failing.
- The same for a projector's own batches (`catchUp`, `rebuild`, `run`). Not for `inline`: it runs inside the dispatch's transaction.
- A transaction already open still nests as a savepoint: a dispatch from within a dispatch, a handler that dispatches, and `inline` keep working. `runSqliteImmediateTransaction` refuses to nest, so these need "immediate at the outermost, a savepoint inside", the way the drivers already choose between `BEGIN` and `SAVEPOINT`. Decide first where that choice lives, and record it here. One option is `runSqliteTransaction` taking a mode. The other is a method on `SqliteDatabase`, but every driver and the batch projector's `recorder` implement that interface, so changing it changes them all.
- `SQLiteRepository.save`'s own transaction, used outside a bus, follows whichever choice is made.

**Tests first.**
- Writers in processes of their own, dispatching through the bus to one file, with no retry for `SQLITE_BUSY`: every dispatch commits. Retry only `ConcurrencyConflict`, which two writers on one aggregate still raise, rightly.
- A projector catching up in one process while others write: no batch fails.
- A dispatch from within a dispatch still commits or rolls back with its parent, on both drivers.
- `test/support/totals-writer.ts` stops retrying `SQLITE_BUSY`.

**Done when.** Concurrent writers on one SQLite file fail only on a real conflict, and `bun run check` passes.

**Out of scope.** D1 and the async drivers, whose unit of work is one atomic `batch`. Throughput: holding the lock from the start serialises writers, which SQLite does anyway.

**Decision.** `runSqliteTransaction` accepts a mode; each synchronous driver selects an immediate outer transaction or a nested savepoint. The default remains deferred for callers that do not request the write lock.

## Comments

### @agent at 2026-12-09 05:46:24 +00:00

Done: Implemented immediate outer SQLite transactions with savepoints inside: the mode is selected by runSqliteTransaction and implemented by each synchronous driver. Repository transactions and saves, projector catch-up batches and rebuild reset take the write lock before reading; inline remains nested. The writer retries only ConcurrencyConflict. Concurrent process coverage now exercises catch-up and goLive while writers run, and a nested dispatch test checks commit and parent rollback on both drivers.

Before the fix, bun test test/utils-sqlite/versions.test.ts failed on both drivers with database locked after removing the busy retry. After the fix, a timing assertion that writers must continue after handover failed on bun; catch-up also made the assertion that handover handles an event invalid. Both timing assumptions were removed. Switching the projector to driver-level immediate mode initially broke the handover instrumentation on both drivers (expected two hooks, saw one); the test now observes both driver transactions and explicit handover. An intermediate bun run fix failed on an unused handover variable, which was removed.

Verification: bun run lint and bun run typecheck passed; bun test test/eventstore-sqlite test/utils-sqlite test/monolith-sqlite passed (254 tests); git diff --check passed. Searched src/eventstore-sqlite, src/utils-sqlite, test/eventstore-sqlite, test/utils-sqlite, test/monolith-sqlite and test/support for runSqliteTransaction, BEGIN IMMEDIATE, transaction:, SQLITE_BUSY and ConcurrencyConflict. Commit 91a7fb0.
Done by do#2: Addressed all five review notes. goLive checks that it owns a transaction before preliminary catch-up; a caught nested refusal followed by parent commit leaves the checkpoint at zero. Empty saves return without opening a transaction. The writer retries only an actual typed ConcurrencyConflict and retains rendered diagnostics. Added a public handler-to-bus nested dispatch test covering commit and rollback of events and inline state on both drivers. Recorded the mode decision in the task file. No review notes were rejected.

Test-first evidence: the changed goLive test failed on both drivers with position 4 instead of 0; the empty-save test failed on both with a rejected transaction. After the fix both pass. Replacing the repository transaction with the non-nesting immediate helper made the new handler test fail on both drivers with the nested transaction error; this mutation run was interrupted after those failures because the process-writer test awaited writers that could no longer progress. Restored the source before verification. An initial fix caused the handover instrumentation to observe three transactions instead of two on both drivers; adjusted it to skip the new preliminary ownership check. Initial lint reported two missing blank lines; initial typecheck rejected passing the narrower guard over WorkflowInternalError. Both corrected.

Verification: bun run lint and bun run typecheck passed; bun test test/utils-sqlite/versions.test.ts test/utils-sqlite/projections.test.ts test/eventstore-sqlite/index.test.ts passed (74 tests); versions.test.ts reran after final changes (40 passed). git diff --check passed. Searched src/eventstore-sqlite, src/utils-sqlite, test/eventstore-sqlite, test/utils-sqlite and test/support with rg for runSqliteImmediateTransaction, runSqliteTransaction, isConcurrencyConflict, ConcurrencyConflict, .save( and goLive. The decision is evidenced by `sed -n '120,205p' src/eventstore-sqlite/index.ts` (mode defaults to deferred and is passed to db.transaction) and `sed -n '1,100p' src/eventstore-sqlite/node-sqlite.ts` (an existing transaction uses SAVEPOINT; otherwise mode selects BEGIN IMMEDIATE or BEGIN); `sed -n '1,100p' src/eventstore-sqlite/bun-sqlite.ts` shows the corresponding Bun selection. Commit d3d11cf.
Review: approved (5/5)
Reviewed whole diff 3882c38...HEAD (91a7fb0, d3d11cf). Worktree clean, main at 3882c38, diff-check clean. No nzila: commits; both fix: subjects match surrounding git log style, author lemol.

What to build:
1. Done — SQLiteRepository.transaction immediate at src/eventstore-sqlite/index.ts:448, via makeCommandBusLayer dispatchInTransaction (src/monolith-sqlite/bus.ts:474). Drivers acquire outer lock: bun-sqlite.ts:43 selects transaction.immediate, node-sqlite.ts:26 selects BEGIN IMMEDIATE, else SAVEPOINT.
2. Done — catchUp steps(false,true) at src/utils-sqlite/projections.ts:329-330, locked maps to immediate at :268; rebuild reset immediate at :385 then delegates to catchUp; run polls catchUp; inline steps(true) defaults deferred and nests.
3. Done — mode on runSqliteTransaction at src/eventstore-sqlite/index.ts:131 defaults deferred, passed to db.transaction; drivers choose immediate-outer vs savepoint-inside. Recorder in batch-projections.ts:96 (fn)=>fn still satisfies optional mode. Decision recorded in task file line 23.
4. Done — save early-returns on empty at src/eventstore-sqlite/index.ts:385 then transaction immediate at :387-389.

Tests/Done when:
- Concurrent writers + concurrent catchUp pinned by versions.test.ts:658 goes live while other processes write (2 procs x60 across 4 ids =120, catchUp then goLive while writers run, asserts logged 120, after 0, sums 120, built==live). Fails if any writer exits non-zero, catchUp fails, or counts differ. Writer at test/support/totals-writer.ts:97-103 retries only typed ConcurrencyConflict via isConcurrencyConflict; no SQLITE_BUSY string remains (rg shows only isConcurrencyConflict). Would fail on BUSY (exits 1).
- Nested dispatch pinned by versions.test.ts:548 (repo parent, kept v1/lost v0) and :581 handler's nested dispatch (parent-ok/child-ok commit, parent-fail/child-fail rollback, rows [child-ok parent-ok], events 2). Fails if nested begin refused (do#2 mutation showed nested-transaction error on both drivers) or rollback leaks.
- Empty-save pinned by :532 (locked transaction throws, expects Success). Fails if save opens transaction (returns Failure).
- goLive refusal pinned by :464 (BEGIN, flip goLive expects inside-another, COMMIT, position 0, handled 4). Fails if preliminary batches moved checkpoint (do#2 got 4 vs 0 before fix).
- Typed conflict pinned by index.test stale-writer + telemetry conflict tests; class check via bun -e: typed true, busyBun false, busyNode false, prose StorageError with tag in message false, internal false. Did not try misspellings (producer in core/types.ts fixes spelling).
- Done when discharged by check stage: check.command bun run check passed at d3d11cf; I ran lint, typecheck, 74 tests, not whole gate.

Comments: read nzila brief (no Pre-start section) and full task file (no Comments section). Count 0 each, authors none.

Implementer gaps:
- Full check not run in visit — done by check#2 pass (bun run check at d3d11cf), never hold open.
- Handler test added after fix + nesting mutation — done (test at :581, 74 pass here).

Prior opens (all fixed, no new):
- sqlite-nested-golive fixed by preliminary runSqliteImmediateTransaction at projections.ts:437 + position 0 pin.
- sqlite-handler-dispatch fixed by :581.
- sqlite-typed-conflict-retry fixed by typed guard.
- sqlite-empty-save fixed by early return + contention probe (bun empty Success, node empty Success with holder BEGIN IMMEDIATE busy_timeout 0).
- sqlite-mode-decision fixed by Decision line.

Evidence: bun run lint (fmt ok), oxlint 0 warnings 0 errors (base also 0); bun run typecheck clean; bun test versions+projections+index 74 pass 0 fail. git diff --check clean. Whole-tree rg for Another connection wrote... and The writers went on... returns 0; proved by git show base finding them. Cost: bun ./.nzila-scratch-cost.ts direct 10.8ms nested-immediate 21.3ms N=10000; node direct 10.9ms nested 18.0ms — savepoint overhead ~10ms/10k, serialisation expected per Out of scope. Lock wait: holder BEGIN IMMEDIATE, waiter immediate busy_timeout 2000 blocked 2204ms (waits, not instant fail). No new module; no proof/screenshots supplied. Stack intact: branch contains 3882c38, no rebase.

run 01M9CMHXQ38DC8DCM660GA1XT6
