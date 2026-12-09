---
title: A SQLite dispatch or catch-up waits for another connection's write instead of
  failing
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
