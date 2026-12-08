---
title: SQLite and D1 projectors refuse a retired version instead of replaying the log
  into it
---
**Why.** On SQLite and D1 a retired version is not kept retired. `checkpoints.read(name)` reads a missing row as position 0, so `catchUp`, `run` and `rebuild` of a retired version's projector (`src/utils-sqlite/projections.ts`, `src/utils-sqlite/batch-projections.ts`) replay the whole log into its tables, and the first batch writes the checkpoint back. The Postgres modules refuse this with `SubscriptionRemoved`; the SQLite ones have no equivalent. An old instance, a D1 cron or an operator script still holding the retired projector is enough. Found in review of task 18.

**What to build.**
- The SQLite checkpoint read tells a missing row from position 0.
- Once a projector's checkpoint is gone, `catchUp`, `run`, `rebuild` and `position` fail with a typed error, on the synchronous and the asynchronous (batch, D1) projector alike, and write nothing; `run` says so once and waits, as on Postgres.
- What both stores need (the error, its guard) goes in `core`, not shared between `*-sqlite` and `*-pg`.
- Decide, as task 18 did for Postgres, whether anything still makes a missing checkpoint on purpose, and say so in its doc.

**Tests first.**
- After `retire`, the retired version's `catchUp` and `rebuild` fail with the typed error, its checkpoint stays gone and its tables are untouched, on every SQLite driver and on D1.

**Done when.** No SQLite or D1 projector replays into a version that was retired, and `bun run check` passes.
