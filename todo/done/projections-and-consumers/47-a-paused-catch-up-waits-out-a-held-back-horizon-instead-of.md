---
title: A paused catch-up waits out a held-back horizon instead of failing with
  SubscriptionPaused
caused_by: 01M9DWMWQDPS5Q32MCYJVGN7NC
group: Projections and consumers
completed_at: 2026-12-09T21:34:14Z
outcome: completed
---
**Why.** Seen live: the gate on framework:13's closing record (run 01M9DWMWQDPS5Q32MCYJVGN7NC, attempt 01M9DYB12MCNGE55Z4S02KFWAS) failed `test/utils-pg/status.test.ts` "a subscription's pause and status > catches up while paused when nothing it takes is left to handle" with `SubscriptionPaused`. The run was refused its close and parked waiting on a person. Task 13 adds a libSQL driver and touches no Postgres subscription code, so this is a flake on main.

The cause, from the code: `catchUpTo` in `src/utils-pg/subscription.ts` reads only `[outcome, final]` from `advance` and fails with `SubscriptionPaused` as soon as a paused outcome's final position is short of the target. `advance`'s paused branch also returns `heldBack` (`!page.settled`). When another transaction anywhere in the database holds the reader's horizon back, the events past the checkpoint are not visible yet. The paused look sees nothing owed but cannot reach the target, and the catch-up fails. The unpaused path sleeps and retries in the same situation ("an older transaction is still open").

**What to build.** In `catchUpTo`, a paused outcome that owes nothing but was held back (`heldBack`) sleeps and looks again, as the unpaused path does. It fails with `SubscriptionPaused` only when something is owed, or when the log is settled up to where it read.

**Tests first.** A paused subscription that owes nothing, with an open transaction holding the horizon behind the target: `catchUp` does not fail while that transaction is open, and returns 0 once it commits. Check the asynchronous SQLite subscription (if it has the same paused look) for the same shape.

**Done when.** That test passes on both Postgres drivers, and `bun run check` passes.

## Comments

### @agent at 2026-12-09 21:34:14 +00:00

Done: ## What was built

- In `src/utils-pg/subscription.ts` (`catchUpTo`), read the third element `heldBack` from `advance(defaultBatchSize, target)` and fail with `SubscriptionPaused` only when `outcome.status === "paused" && !heldBack`. When a paused subscription owes nothing but its read was held back by an open transaction (`heldBack === true`), `catchUpTo` sleeps 5ms and looks again, matching the unpaused path.
- Added a test in `test/utils-pg/status.test.ts` ("waits out a held-back horizon when catching up while paused and owing nothing") that holds an open transaction with an xid (`SELECT pg_current_xact_id()::text`), writes unrelated events behind it, verifies `subscription.catchUp` stays pending without failing while the transaction is open, and returns `0` once the transaction commits.
- Checked `src/utils-sqlite/` and `src/eventstore-sqlite/` (`grep -rn "pause\|catchUp\|settled\|horizon" src/utils-sqlite/ src/eventstore-sqlite/`): SQLite projections have no pause mechanism or MVCC horizon, so no change is needed there.

#### Searches for affected call sites and tests

- `grep -rn "SubscriptionPaused\|catchUpTo\|heldBack" src/ test/` — confirmed `catchUpTo` is only implemented in `src/utils-pg/subscription.ts` and tested via `test/utils-pg/status.test.ts` and `test/utils-pg/subscription.test.ts`.

#### Verification

- Test-first failure: `bun test test/utils-pg/status.test.ts` failed on the new test with `SubscriptionPaused` before the fix.
- Focused tests after fix:
  - `bun test test/utils-pg/status.test.ts` — 11 pass, 0 fail (Effect PG driver)
  - `FRAMEWORK_PG_DRIVER=bun bun test test/utils-pg/status.test.ts` — 11 pass, 0 fail (Bun SQL PG driver)
  - `bun test test/utils-pg/subscription.test.ts` — 37 pass, 0 fail (Effect PG driver)
  - `FRAMEWORK_PG_DRIVER=bun bun test test/utils-pg/subscription.test.ts` — 37 pass, 0 fail (Bun SQL PG driver)
- Static checks:
  - `bun run lint` — passed (0 warnings, 0 errors; formatting clean)
  - `bun run typecheck` — 0 errors in changed files; 3 pre-existing errors in `src/eventstore-libsql/index.ts` (2) and `test/support/sqlite.ts` (1) because `@libsql/client` is not installed in the shared `node_modules`. Verified the exact same 3 errors occur at merge-base `260eb1a` in a detached scratch worktree.

Commit: `1533e15` (`fix: wait out held-back horizon on paused subscription catch-up`)
Review: approved (5/5)
Reviewed diff 260eb1a...1533e15 (one commit, 1533e15 "fix: wait out held-back horizon on paused subscription catch-up"): 2 files, src/utils-pg/subscription.ts + test/utils-pg/status.test.ts.

Required cases (Tests / Done when), all pinned:
- Paused subscription owing nothing with an open transaction holding the horizon behind the target: catchUp does not fail while the transaction is open, returns 0 once it commits — pinned by test/utils-pg/status.test.ts "waits out a held-back horizon when catching up while paused and owing nothing" (expects { waited: true, caughtUp: 0 }; waited proves the forked catchUp was still pending after 100ms with the holder open, caughtUp: 0 proves it completed cleanly after commit).
- Same test on both Postgres drivers — implementer ran it under both drivers and I re-ran it: bun test test/utils-pg/status.test.ts 11 pass 0 fail, and FRAMEWORK_PG_DRIVER=bun 11 pass 0 fail. Also re-ran test/utils-pg/subscription.test.ts on both drivers: 37 pass 0 fail each, so no regression in neighboring catch-up behavior.
- bun run check passes — discharged by the check stage: check.command "bun run check", check.passed == check.commit == 1533e15 (full gate ran ~62s; gate log tail shows test/boundaries.test.ts 11 pass, machine gate ended 2026-12-09T21:31:50Z).
- SQLite check — implementer grepped src/utils-sqlite/ and src/eventstore-sqlite/ and found no pause mechanism; I re-ran the search and confirmed: no "pause", no SubscriptionPaused, no heldBack there (only catchUp without any paused outcome in src/utils-sqlite/projections.ts and batch-projections.ts), so no change needed. This closes the task's conditional SQLite item.

Reversal (scratch worktree at HEAD, fix reverted to `if (outcome.status === "paused")`, node_modules mirrored per recipe): the new test fails as (fail) "waits out a held-back horizon when catching up while paused and owing nothing" with `_tag: "SubscriptionPaused"`, 10 pass 1 fail. With the fix, 11 pass. The test therefore pins the bug, not the literal.

What to build (single item): done in src/utils-pg/subscription.ts catchUpTo (line ~1048): `if (outcome.status === "paused" && !heldBack)` fails with SubscriptionPaused only when settled; a held-back paused outcome falls through to the existing sleep-and-retry path (outcome !== "processed" sleeps 5ms and loops), matching the unpaused behavior. Owed-while-paused still fails: the advance paused-with-target branch only returns heldBack alongside owed=false, and the owed path returns paused with heldBack=false (or via the claim path), so the fail still fires. No spec or comment needed updating (the "waits for as long as an older transaction stays open" comment already describes this).

Task comments: none — checked both sources. The brief carries no "Pre-start task comments" section, and `nzila task show framework:47 --json` reports "comments":[].

Implementer gaps: do#2's stuck report named one gap — check#1 failing typecheck on missing @libsql/client in the shared install (3 pre-existing errors at base 260eb1a too), needing `bun install` outside the worktree. That gap is now closed by the check stage pass named above (bun run check green at 1533e15); I do not hold it open and do not ask for another gate run. No other gaps were stated in prose.

Commits: one implementer commit, 1533e15, subject in project style ("fix: ..."), not under any `nzila: ` subject. The base 260eb1a ("nzila: close framework:13") sits below the slice as the onto commit, untouched. Branch still contains the base head (merge-base HEAD/260eb1a == 260eb1a; log 260eb1a..HEAD is exactly 1533e15) — no rewrite below the slice. No landGate beyond check is named in the brief.

Check command: the brief's check.command is `bun run check` (project gate-source), and that is the command that passed — not the Done-when shorthand. Where they differ in wording, the check.command is what ran.

Linter: `bun run lint` at HEAD — 0 warnings, 0 errors (format clean, oxlint 136 rules clean on 208 files). Nothing in the diff increments any warning class; the typecheck noise from check#1 was pre-existing at the base and is gone after the environment fix, with 0 errors in either changed file.

Predicate class check (`paused && !heldBack`): tried heldBack=true (new test's open-transaction window — sleeps and retries) and heldBack=false settled/paused (existing "catches up while paused when nothing it takes is left to handle" plus the scratch reversal, which fails paused). Existing paused-with-owed coverage (dead-letter while paused, shut-gate cases; full subscription suite green on both drivers) shows owed still fails. Deliberately not tried: a synthetic owed+heldBack=true combination — unreachable through advance, which only reports heldBack alongside owed=false and reports owed via paths with heldBack=false; no refusal text needed since the code path itself cannot produce it.

No new config, event, intent, module, or UI surface; no screenshots to judge. No open findings.

run 01M9E250F12QW5AMPN6XJGVPTQ
