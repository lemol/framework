---
title: A paused subscription owed nothing past a full page of parked events still
  catches up
group: Projections and consumers
completed_at: 2026-12-09T02:37:08Z
outcome: completed
---
**Why.** While paused, `advance` reads one page of `defaultBatchSize` events past the checkpoint to tell whether anything is owed. If the page is full and every event in it belongs to a parked aggregate, nothing is owed but `caughtUp` is false, so the step says `paused` with no final position and `catchUpTo` fails with `SubscriptionPaused` though there is nothing to handle. It also ignores `step`'s `batchSize`. Found in review.

**What to build.** Keep reading while every event read belongs to a parked aggregate, or report the last event read as the final position so a target within it is reached.

**Tests first.** A paused subscription with a parked aggregate that has more waiting events than one page, and nothing else past the checkpoint: `catchUp` returns instead of failing with `SubscriptionPaused`.

**Done when.** A paused subscription that owes nothing catches up however many parked events lie ahead, and `bun run check` passes.

## Comments

### @agent at 2026-12-09 02:37:08 +00:00

Done: Paused subscriptions now catch up past any number of parked events.

What changed: `advance` in `src/utils-pg/subscription.ts` used to read a single page of `defaultBatchSize` events while paused, so a full page of parked-aggregate events looked like something owed and `catchUp` failed with `SubscriptionPaused`. It now keeps reading page after page while every event belongs to a parked aggregate, and only reports paused-without-position when a page holds an event that is actually owed. The paused look also uses the step's `batchSize` argument instead of always `defaultBatchSize`.

Test: added `catches up while paused past a full page of parked events` in `test/utils-pg/subscription.test.ts` — a paused subscription with batchSize 2 and ten parked a0 events past the checkpoint. It failed with `SubscriptionPaused` before the fix and returns 0 after.

Verified with: `bun run lint` (fmt --check plus oxlint, clean), `bun run typecheck` (clean), `bun test test/utils-pg/subscription.test.ts` (32 pass, 0 fail), `bun test test/utils-pg/status.test.ts test/utils-pg/projections.test.ts test/utils-pg/versions.test.ts` (30 pass), and `bun test test/distributed-pg/process.test.ts` (4 pass). Searched `test` and `src` for `batchSize` to find pinning suites and for `paused|SubscriptionPaused|retryParked` to find pause-related suites before running them.
Done by do#2: Both review notes are fixed in `src/utils-pg/subscription.ts` (`advance` now takes an optional fixed target, passed only by `catchUpTo`).

Saved target: the paused check pages while every event at or before the target belongs to a parked aggregate, and stops at the first event past the target, so `catchUpTo` to a saved tip returns 0 even when an owed event was appended later; a latest tip that covers the owed event still fails with `SubscriptionPaused`. Ordinary `step`/`run`/`drain` keep the old single-page bounded look (with the caller's `batchSize`), so a second paused poll on the same backlog costs one `readAll`, and a shut gate still falls through to the transaction that reports `closed`.

Tests first in `test/utils-pg/subscription.test.ts`: `catches up to a saved target while paused when only later events are owed` failed pre-fix with `SubscriptionPaused` on the saved target; `polls a parked backlog with one bounded look while paused` failed pre-fix with 6 `EventStoreReader.readAll` spans per step instead of 1. Both pass now, and the do#1 parked-only multi-page test still passes.

Verified: `bun run lint` clean (fmt + oxlint 0 warnings/0 errors), `bun run typecheck` clean, `bun test test/utils-pg/subscription.test.ts` 34 pass 0 fail (also with `FRAMEWORK_PG_DRIVER=bun`), `bun test test/utils-pg/status.test.ts test/utils-pg/projections.test.ts test/utils-pg/versions.test.ts test/distributed-pg/process.test.ts` 34 pass 0 fail. Searched `test`/`src` for `batchSize|SubscriptionPaused|pause|retryParked` to pick these suites. Committed as `23ec503 fix: a paused catch-up pages to its own fixed target`. Full `bun run check` left to the check stage.
Review: approved (4/5)
Approved. Both review#1 findings are fixed. One nit: the batch-size half of the task is not pinned by any test. Nothing new blocks.

Read the whole `git diff 699c094...HEAD`: `src/utils-pg/subscription.ts` (+97/-18) and `test/utils-pg/subscription.test.ts` (+185). Base 699c094 is still an ancestor (`git merge-base --is-ancestor` ok), and main is still 699c094.

Earlier findings
- saved-target: fixed. `advance(batchSize, target?)` gets a target only from `catchUpTo` (`advance(defaultBatchSize, target)`, subscription.ts:933). The target branch pages while `comparePositions(cursor, target) < 0`.
  - On the first event past the target it returns `page.next`. Every event before that point was parked, and an event past the target means the log is final up to it, so `final >= target`.
  - An owed event at or before the target sets `owed` and falls through to the transaction. That returns `paused` with no position, and `catchUpTo` fails.
  - Pinned by `catches up to a saved target while paused when only later events are owed`: the saved tip gives 0, and the latest tip covering a1 gives SubscriptionPaused. This also covers an owed event in a page after full parked pages (10 a0 events at batch 2, then a1).
- repeated-paused-scan: fixed. The ordinary branch (`target === undefined`) reads one page with `limit: batchSize`. Pinned by `polls a parked backlog with one bounded look while paused` (1 readAll per step).
  - Measured in a scratch copy at HEAD with a probe test: 1000 parked a0 events, batch 2, Effect driver, readAll spans. Output: `PROBE catchUp 0 readAll 502 ms 170.5`, `PROBE step 1 {"status":"paused"} readAll 1 ms 0.9`, `PROBE step 2 {"status":"paused"} readAll 1 ms 0.8`, `PROBE step(100) {"status":"paused"} readAll 1`, `PROBE checkpoint unchanged true`.
  - So a paused catch-up costs about one read per page up to its fixed target, which is the work the task asks for. Each paused poll costs one read.
  - Shut gate still handled: with a gate configured, the paused branch falls through to `inTransaction`, which checks the gate first and returns `closed`.

Tests first / Done when
- Required case (catchUp past more than one page of parked events, nothing else owed) is pinned by `catches up while paused past a full page of parked events`. It fails if catchUp rejects or returns nonzero. 0 is the contract's value: a paused catch-up handles nothing, and 0 is not a literal this diff introduces.
- Reversal in a detached scratch copy (base source, HEAD test file): `catches up while paused past a full page of parked events` and `catches up to a saved target while paused when only later events are owed` failed with `_tag: "SubscriptionPaused"`. The bounded-look test passes on base: base also looked at one page, and that test guards do#1's regression.
- Reversal at HEAD with catchUpTo calling `advance(defaultBatchSize)` (no target): the same 2 fail, 32 pass.
- "bun run check passes": discharged by check#2. `check.command` is `bun run check` at 23ec503: lint, typecheck, `bun test test` 336 pass 0 fail, boundaries 4 pass (gate.output log lines 1306-1320).
- Linter: 0 warnings and 0 errors, no warning class (gate output line 9). review#1 recorded the base at 0/0.
- My runs: `bun test test/utils-pg/subscription.test.ts` 34 pass 0 fail on the default driver and with `FRAMEWORK_PG_DRIVER=bun`. `bun run lint` formatting is clean.

What to build
- Keep reading while every event is parked, or report the last event read: done in the target branch of `advance`.
- `step`'s batchSize: done (`limit: batchSize` in both branches).
- Nit (tests): no test pins the batch size. Reverting the ordinary branch to `limit: defaultBatchSize` in a scratch copy left `bun test test/utils-pg/subscription.test.ts` at 34 pass, 0 fail. A test calling `step(n)` with n different from the configured size, and counting how many events the look reads, would pin it. Not blocking.

Class checks I tried
- Parked-only tail from 2 to 1000 events.
- Saved and latest targets.
- An owed event after full parked pages.
- Repeated paused steps, and `step(100)` on a batch-2 subscription.
- Not tried: a forced crash or reset during the scan. The scan writes no cursor or checkpoint, so a later call starts from the durable checkpoint.

Open question (not caused by this diff)
- With an older transaction held open, the reader's horizon (xmin) can sit below the `tip` (xmax). From the code, a paused catchUp that owes nothing would then get `final < target` and fail with SubscriptionPaused instead of waiting. Base returned `pending.next` the same way.
- My scratch probe returned Success before the holder released, but I could not confirm the holder really held the horizon: reading `reader.horizon` inside the probe hung until the timeout. So this is unverified.
- It may be worth filing as its own task if confirmed.

Comments: read `nzila brief` (no pre-start task comments) and todo/projections-and-consumers/21-a-paused-subscription-owed-nothing-past-a-full-page-of.md (no Comments section, 0 comments). No authors. No Decision or proof scenario in the brief.

Implementer gaps: the full `bun run check` was left to the check stage, and check#2 passed it at 23ec503 (above).

Commits: 0f7a28e and 23ec503, both by lemol, both in the project's `fix:` style, describing the code. No `nzila: ` subject among them.

run 01M9C7ZPC1R7TS5GBG2ANPDNE2
