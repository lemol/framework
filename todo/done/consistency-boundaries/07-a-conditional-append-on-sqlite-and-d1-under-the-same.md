---
title: A conditional append on SQLite and D1, under the same conformance suite
depends_on: [6]
group: Consistency boundaries
completed_at: 2026-12-09T05:28:35Z
outcome: completed
---
**Why.** The same domain code is meant to run on SQLite, D1 and Postgres. Once Postgres has tags and a conditional append, a domain that uses them runs nowhere else.

**What to build.**
- The same contract — tags, query, `appendIf` — on `SqliteDatabase` and on `SqliteAsyncDatabase`.
- Synchronous SQLite has one writer: check the condition and insert inside one transaction.
- D1 cannot read inside a batch, so the condition is a guard statement of the batch, the way `guardStatement` moves a checkpoint by compare-and-swap: the events are inserted only if no matching event lies after the position, and the batch is refused whole otherwise.
- D1 binds at most 100 parameters to a statement. A condition too large for that is refused with a typed error, never truncated.

**Tests first.**
- The store-agnostic conformance suite from the Postgres task, on `bun:sqlite`, `node:sqlite` and a local D1 through Miniflare.
- Concurrent requests on D1 with overlapping conditions: exactly one batch commits.

**Example.** The domain of the Postgres example, unchanged, wired two more ways — the point of the task is that only the wiring differs:

```ts
// SQLite: one transaction.
const Database = layerSqlite({ dbPath: ":memory:", schemaStatements });

// D1: the condition travels as a guard statement of the batch.
const app = (env: { DB: D1Database }) =>
	Boundaries.pipe(Layer.provideMerge(layerD1(env.DB)));
```

Ship `examples/sqlite-boundaries/main.ts`, and add the username route to `examples/d1-worker/worker.ts`: two concurrent requests for one username, exactly one of which is answered with success.

**Docs.** README, under SQLite and D1; the limit on a condition's size.

**Done when.** The conformance suite passes on all three, and `bun run check` passes.

**Out of scope.** Anything the Postgres task left out.

## Comments

### @agent at 2026-12-09 05:28:35 +00:00

Done in 2 slices (split by the splitter, split#1):
- sqlite  Tagged conditional appends on synchronous SQLite, with example and docs                            landed 518bc71
- d1      Atomic tagged conditional appends on SqliteAsyncDatabase and D1, with the username route and docs  this change

run 01M9CBCDPFT075V78C48H6375G
