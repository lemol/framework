---
title: A paused catch-up waits out a held-back horizon instead of failing with
  SubscriptionPaused
caused_by: 01M9DWMWQDPS5Q32MCYJVGN7NC
---
**Why.** Seen live: the gate on framework:13's closing record (run 01M9DWMWQDPS5Q32MCYJVGN7NC, attempt 01M9DYB12MCNGE55Z4S02KFWAS) failed `test/utils-pg/status.test.ts` "a subscription's pause and status > catches up while paused when nothing it takes is left to handle" with `SubscriptionPaused`. The run was refused its close and parked waiting on a person. Task 13 adds a libSQL driver and touches no Postgres subscription code, so this is a flake on main.

The cause, from the code: `catchUpTo` in `src/utils-pg/subscription.ts` reads only `[outcome, final]` from `advance` and fails with `SubscriptionPaused` as soon as a paused outcome's final position is short of the target. `advance`'s paused branch also returns `heldBack` (`!page.settled`). When another transaction anywhere in the database holds the reader's horizon back, the events past the checkpoint are not visible yet. The paused look sees nothing owed but cannot reach the target, and the catch-up fails. The unpaused path sleeps and retries in the same situation ("an older transaction is still open").

**What to build.** In `catchUpTo`, a paused outcome that owes nothing but was held back (`heldBack`) sleeps and looks again, as the unpaused path does. It fails with `SubscriptionPaused` only when something is owed, or when the log is settled up to where it read.

**Tests first.** A paused subscription that owes nothing, with an open transaction holding the horizon behind the target: `catchUp` does not fail while that transaction is open, and returns 0 once it commits. Check the asynchronous SQLite subscription (if it has the same paused look) for the same shape.

**Done when.** That test passes on both Postgres drivers, and `bun run check` passes.
