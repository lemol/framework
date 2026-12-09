---
title: SQLite and D1 projectors refuse a retired version instead of replaying the log
  into it
group: Projections and consumers
completed_at: 2026-12-09T02:00:07Z
outcome: completed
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

## Comments

### @agent at 2026-12-09 02:00:07 +00:00

Done: Implemented `framework:26`: SQLite and D1 projectors now refuse a retired version with `SubscriptionRemoved` instead of replaying the log into it.

#### What was built

- **Shared error and guard in `core` (`src/core/projection.ts`)**: Moved `SubscriptionRemoved`, `subscriptionRemoved`, and `isSubscriptionRemoved` into `@lemol/framework/core`, and re-exported them from both `@lemol/framework/utils-pg` (`src/utils-pg/subscription.ts`) and `@lemol/framework/utils-sqlite` (`src/utils-sqlite/index.ts`).
- **SQLite and async SQLite/D1 checkpoints (`src/eventstore-sqlite/index.ts`)**:
  - `SQLiteProjectionCheckpoints.read` and `AsyncSQLiteProjectionCheckpoints.read` now return `number | undefined` (`undefined` when no row exists, distinct from position `0`).
  - Added `ensure(name, start = 0)` to `SQLiteProjectionCheckpoints` and `ensure(name, start = 0)` / `ensureStatement(name, start = 0)` to `AsyncSQLiteProjectionCheckpoints`.
  - Updated `AsyncSQLiteProjectionCheckpoints.guardStatement(name, expected?)` to fail a batch with a `NOT NULL` constraint violation if the checkpoint row is missing (as well as when `expected` is provided and `global_seq` has moved).
- **Synchronous and batch/D1 projectors (`src/utils-sqlite/projections.ts`, `src/utils-sqlite/batch-projections.ts`)**:
  - `makeSqliteProjector` and `makeSqliteBatchProjector` call `checkpoints.ensure(name)` on construction (after checking `projection_versions` when `version > 1`).
  - Once a projector's checkpoint is gone, `catchUp`, `rebuild`, `position`, and `goLive` (sync) fail with `SubscriptionRemoved` without writing anything, emptying tables, or incrementing `Metrics.batchesFailed`.
  - `run` catches `SubscriptionRemoved`, logs a warning once, sleeps `pollInterval` without writing or replaying, and logs info once if the checkpoint is created again and resumes.
  - `inline` on `SqliteProjector` keeps `EventListener` compatibility by wrapping `SubscriptionRemoved` into `StorageError` (failing the dispatch loudly instead of replaying into retired tables).
- **Decision on creating a missing checkpoint**: As on Postgres, constructing a projector afresh (`makeSqliteProjector`, `makeSqliteBatchProjector`) creates a missing checkpoint at 0 via `ensure`, and `SQLiteProjectionCheckpoints.ensure`/`write` and `AsyncSQLiteProjectionCheckpoints.ensure`/`writeStatement` still create a missing checkpoint on purpose to bring a removed checkpoint back. Documented in JSDoc, `README.md`, and `examples/sqlite-monolith/main.ts`.

#### Searches for affected call sites and tests

- `grep -rn "ProjectionCheckpoints\|makeCheckpointStatement\|guardStatement\|writeStatement\|removeStatement" src/ test/ examples/`
- `grep -rn "\.read(" src/ test/ examples/`
- `grep -rn "projection_checkpoints" src/ test/ examples/`
- `grep -rn "\.inline" src/ test/ examples/`
- `grep -n "SubscriptionRemoved\|isSubscriptionRemoved\|subscriptionRemoved\|refuseRemoved" src/ README.md -r`

Updated `test/utils-sqlite/projections.test.ts` (rolled-back dispatch leaves the ensured checkpoint at `global_seq: 0n`), `test/eventstore-sqlite/index.test.ts` (`read` returns `undefined` when missing, `ensure` creates at 0 without moving an existing row), and `test/contracts/core.test.ts`.

#### Verification

- Test-first run (before implementation): `bun test test/eventstore-sqlite/index.test.ts test/utils-sqlite/batch-projections.test.ts test/utils-sqlite/versions.test.ts` — 14 new tests failed as expected (`read` returned `0` instead of `undefined`; `catchUp` replayed events instead of failing with `SubscriptionRemoved`; `run` replayed retired versions).
- `bun run lint` — passed (0 warnings, 0 errors, formatting clean).
- `bun run typecheck` — passed (`tsc -p tsconfig.json --noEmit`, 0 errors).
- `bun run test:boundaries` — 4 pass, 0 fail.
- `bun test test/eventstore-sqlite/index.test.ts test/utils-sqlite/projections.test.ts test/utils-sqlite/batch-projections.test.ts test/utils-sqlite/versions.test.ts test/monolith-sqlite/telemetry.test.ts test/contracts/core.test.ts test/contracts/utils-sqlite.test.ts test/contracts/postgres.test.ts test/eventstore-d1/d1.test.ts test/examples.test.ts` — 127 pass, 0 fail (covers `bun:sqlite`, `node:sqlite`, Cloudflare D1, telemetry, contracts, and examples).
- `bun test test/utils-pg/subscription.test.ts` — 28 pass, 0 fail (verifies Postgres `SubscriptionRemoved` re-export from `core`).
Review: approved (5/5)
review#1 of framework:26 (commit e7f2d08): approve. No SQLite or D1 projector replays into a retired version, and the gate passed.

What to build (4 items, all done):
- Checkpoint read tells missing from 0: `SQLiteProjectionCheckpoints.read` and `AsyncSQLiteProjectionCheckpoints.read` return `number | undefined` (`src/eventstore-sqlite/index.ts:866,1037`). Base returned 0 for a missing row (base lines 874,1023); reversal in a scratch copy restoring `: 0` fails `SQLiteProjectionCheckpoints > tells a missing checkpoint from zero, upserts on write, and removes it` (`test/eventstore-sqlite/index.test.ts`), so the test pins it.
- Refusal with typed error on sync and batch/D1: `catchUp`, `rebuild`, `position` (and sync `goLive`) fail with `SubscriptionRemoved` and write nothing; `run` warns once and waits, resuming with one info log when the checkpoint returns (`src/utils-sqlite/projections.ts`, `src/utils-sqlite/batch-projections.ts`). `batchesFailed` is not incremented for the typed error; sync `inline` wraps it into `StorageError` so a bus dispatch fails loudly instead of replaying.
- Shared error in core: `SubscriptionRemoved`, `subscriptionRemoved`, `isSubscriptionRemoved` live in `src/core/projection.ts` and are re-exported from `utils-pg/subscription.ts` and `utils-sqlite/index.ts`. PG consumers (`utils-pg/projections.ts`, `distributed-pg/partitions.ts`) keep importing via `utils-pg`; boundaries hold (`bun run test:boundaries` 4 pass).
- Decision on purposeful creation, documented: a projector made afresh creates its checkpoint via `ensure(name)` at construction; `ensure`/`write`/`writeStatement` recreate a missing row on purpose to bring a version back. Stated in JSDoc (`eventstore-sqlite/index.ts`, both projectors' `retire` docs), `README.md`, and `examples/sqlite-monolith/main.ts`. Matches the Postgres task-18 posture (construct-afresh recreates; a held instance never does).

Tests-first item (done, every driver + D1): after `retire`, the retired version's `catchUp` and `rebuild` fail with the typed error, its checkpoint stays gone, and its tables are untouched. Pinned in `test/utils-sqlite/versions.test.ts`: sync `refuses catchUp, rebuild, position and goLive once retired...` (runs on bun:sqlite, node:sqlite) and async `refuses catchUp, rebuild and position once retired...` (runs on bun:sqlite, node:sqlite, Cloudflare D1 via Miniflare); both assert `isSubscriptionRemoved`, checkpoint lists, table equality, and `batchesFailed == 0`. `run`-waits-once behavior pinned by `makes a running retired ... projector wait, saying so once...` on sync (both drivers) and async (all three incl. D1), asserting exactly 1 `no checkpoint` warning and 1 `has its checkpoint again` info. Guard race pinned by `refuses a batch when the checkpoint was removed since it was read` (`test/utils-sqlite/batch-projections.test.ts`). Observed: `bun test test/utils-sqlite/versions.test.ts` 34 pass 0 fail; `bun test test/eventstore-sqlite/index.test.ts test/utils-sqlite/batch-projections.test.ts test/utils-sqlite/projections.test.ts` 52 pass 0 fail; `bun run lint` 0 warnings 0 errors; `bun run typecheck` clean.

Done-when: no replay (above tests) and `bun run check` passes — discharged by the check stage pass on this commit (check.command `bun run check`, check.commit e7f2d08). No new per-event cost: one `ensure` INSERT at construction, one pre-read already present per step; rebuild adds one pre-read.

Comments: read the brief (no Pre-start task comments section) and inbox (no messages); no framework:26 task file with a Comments section found in todo/. Comment count: 0, authors: none.

Gaps: the brief names no implementer gaps and the report leaves none open for review.

Commits: one implementer commit e7f2d08 `fix: ...` matches project style; no `nzila: ` subject; base 8e502ee is an ancestor (no rewrite below base).

Notes (not findings): `goLive` refusal and the `inline`-to-`StorageError` wrap go slightly beyond the four named operations but are the same refusal class and documented; `inline`-after-retire has no dedicated test, while every named operation is pinned on every driver. Cost at scale measured as above; D1 evidence is the Miniflare-backed async driver runs, all passing.

run 01M9C7Q1RTQD0HQ99V4NZQECC9
