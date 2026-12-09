---
title: A lag warning names a transaction only when it holds the subscription's events
  back
group: Projections and consumers
completed_at: 2026-12-09T03:04:15Z
outcome: completed
---
**Why.** `reader.lag` reports `settled: false` whenever any writing transaction is open in the database. `run`'s sample then warns, after `unsettledWarningAfter`, that the subscription is "waiting for" whatever `horizonBlocker` finds. Under steady write load a subscription that is behind only because its handler is slow keeps logging warnings that name some short, unrelated transaction, and sends operators after something that holds nothing back. Found in review.

**What to build.** `settled` is false only when an event the subscription has yet to handle is actually held back: its first unhandled event, or the tip it would read to, lies at or past the snapshot's horizon. The warning follows.

**Tests first.** A subscription behind on committed events, with another transaction open that wrote nothing it waits for: `lag` says settled and `run` does not warn. One whose next events sit behind an open transaction still warns, naming it.

**Done when.** The warning names a transaction only when it is the reason, and `bun run check` passes.

## Comments

### @agent at 2026-12-09 03:04:15 +00:00

Done: Fixed `reader.lag` in `src/eventstore-pg/reader.ts` so `settled` is `false` only when the consumer's first unhandled committed event actually lies at or past the snapshot's horizon (`snap.xmin`), rather than whenever `snap.xmin !== snap.xmax`.

Changes:
- `src/eventstore-pg/reader.ts`: Changed `reader.lag` to `LEFT JOIN LATERAL` the first unhandled event matching `(after, filter)`, selecting `e.transaction_id::text AS first_tx` alongside `behind` and `snap.xmin::text`. `settled` is now `row?.first_tx == null || BigInt(row.first_tx) < BigInt(row.xmin)`. Updated the `Lag.settled` JSDoc comment accordingly. Because `subscription.run`'s `sample` already gates warnings on `!measured.settled`, unrelated open transactions no longer trigger false lag warnings.
- `test/eventstore-pg/horizon.test.ts`: Added a test (written first and verified failing with `settled: false` before the fix) covering a slow subscription behind on committed final events while an open transaction and an unrelated post-holder commit cause `xmin` and `xmax` to diverge: `subscription.lag` stays `settled: true` (both while behind and once caught up) and `subscription.run` emits no warning.

Searches run for callers and pinned assertions:
- `rg -n "settled|horizonBlocker|unsettledWarningAfter" src/ test/ examples/`
- `rg -n "\.lag\b" src/ test/ examples/`

Verification:
- `bun run lint` — passed (0 warnings, 0 errors, formatting clean)
- `bun run typecheck` — passed
- `bun test test/eventstore-pg/horizon.test.ts` — 3 pass, 0 fail (Effect PG driver)
- `FRAMEWORK_PG_DRIVER=bun bun test test/eventstore-pg/horizon.test.ts` — 3 pass, 0 fail (Bun PG driver)
- `bun test test/utils-pg/subscription.test.ts` — 34 pass, 0 fail

Commit: `182e70a` (`fix: report lag as unsettled only when the first unhandled event lies past the horizon`)
Done by do#2: Diagnosed and fixed the `check#1` failures in `test/examples.test.ts` (`pg-monolith runs on the effect driver` and `pg-monolith runs on the bun driver`).

Diagnosis:
- Running `bun run examples/pg-monolith/main.ts` reproduced exit code 1 with:
  `the deposit is committed, but turnover is 327ms behind (settled: true)`
  `waiting for transaction ... (application forgotten-begin), open for 307ms`
  `Error: Unexpected outcome: ... blocked false, cleared true`
- In `examples/pg-monolith/main.ts`, `projector` (`account_turnover`) ran with the default 1s poll interval and no `LISTEN/NOTIFY`. Step 7 dispatched 40 deposits, and step 8 immediately opened the `forgotten-begin` transaction and dispatched one more deposit without catching `projector` up first.
- As a result, `projector`'s first unhandled event when `projector.lag` ran was still one of step 7's final committed deposits (older than `forgotten-begin`: 327ms vs 307ms), not the deposit committed behind `forgotten-begin`. Before `182e70a`, `examples/pg-monolith/main.ts` passed only because `reader.lag` reported `settled: false` whenever `xmin !== xmax` even though `turnover` was behind on final events. With `182e70a`, `projector.lag` accurately reported `settled: true`, making `result.blocked` (`!waiting.settled`) false.

Change:
- `examples/pg-monolith/main.ts`: Added `yield* projector.catchUp` at the start of step 8 (before opening `forgotten-begin`) so `turnover` has handled step 7's deposits and is genuinely blocked on the deposit dispatched behind `forgotten-begin`.

Verification:
- `bun run examples/pg-monolith/main.ts` — exited 0 (`turnover is 303ms behind (settled: false)`, `forgotten-begin ... open for 305ms`)
- `bun test test/examples.test.ts -t "pg-monolith"` — 2 pass, 0 fail (both `effect` and `bun` drivers)
- `bun run lint` — passed (0 warnings, 0 errors, formatting clean)
- `bun run typecheck` — passed

Commit: `e1f2b91` (`fix: catch turnover up before opening the blocking transaction in pg-monolith`)
Done by do#3: Addressed both review#1 findings (F1 and F2).

Changes:
- F1 (`README.md`, `src/utils-pg/subscription.ts`): Updated "What holds the log back" in `README.md`, the `unsettledWarningAfter` JSDoc, and the `sample` / `unsettledSince` comments in `src/utils-pg/subscription.ts` so they describe `settled` as false only when the consumer's next unhandled event (the first one its filter takes) is held back by an open transaction, and that `run` warns once it has been behind with that next unhandled event held back.
- F2 (`test/eventstore-pg/horizon.test.ts`): In "stays settled and does not warn when behind on committed events while an unrelated transaction is open", waited for the six appended events to become final (`reader.tip` reached by `reader.horizon` via `comparePositions`) before opening `holdTransaction`, so an unrelated concurrent writer in the database cannot hold those events back and flake the assertion.

Search run for affected docs and callers:
- `rg -n "settled|unsettledWarningAfter|held back" README.md src/ test/ examples/`

Verification:
- `bun run lint` — passed (0 warnings, 0 errors, formatting clean)
- `bun run typecheck` — passed
- `bun test test/eventstore-pg/horizon.test.ts` — 3 pass, 0 fail (Effect PG driver)
- `FRAMEWORK_PG_DRIVER=bun bun test test/eventstore-pg/horizon.test.ts` — 3 pass, 0 fail (Bun PG driver)

Commit: `1411343` (`docs: clarify settled semantics and wait for finality in horizon test`)
Done by do#4: Addressed review#2 finding F3 (warning-attribution race between `lagFrom` and `reader.horizonBlocker`).

Changes:
- `src/eventstore-pg/reader.ts`: Added `LagSample` and `reader.sampleLag(after, filter)`, which observes the snapshot (`xmin`/`xmax`), the first unhandled matching event (`first_tx`, `behind`), and `pg_stat_activity`'s oldest writing session in a single SQL statement, reusing shared `toLag` and `decodeBlocker` helpers (and keeping `Metrics.horizonAge` updated identically to `horizonBlocker`). Because `decodeBlocker` rejects any visible `backend_xid > snap.xmin` whenever `xmin !== xmax` and `settled` is false only when `first_tx >= snap.xmin`, a transaction newer than `first_tx` can never be attributed as the blocker of an unsettled sample.
- `src/utils-pg/subscription.ts`: Switched `run`'s `sample` from calling `lagFrom` followed by `reader.horizonBlocker` to calling `reader.sampleLag(state.position, config.filter)` (preserving the `Metrics.lag` gauge update and `"Subscription.lag"` span).
- `test/eventstore-pg/horizon.test.ts`: Added a deterministic regression test ("does not name a newer transaction when the original blocker commits mid-sample") written first and verified failing on `1411343` (logging `waiting for transaction ... (pid ..., application newer-writer)`). The test intercepts the `first_tx` query on the second sample (after `unsettledWarningAfter` has elapsed), opens a newer `newer-writer` transaction, releases the original `horizon-holder`, waits for the subscription to catch up while `newer-writer` remains open, and asserts no warning names the replacement transaction, PID, or application.

Searches run for callers and pinned assertions:
- `rg -n "horizonBlocker|PgEventStoreReader|\bLag\b|\.lag\b" src/ test/ examples/`
- `rg -n "horizonAge|framework_horizon_age_seconds" src/ test/ examples/ README.md`

Verification:
- `bun run lint` — passed (0 warnings, 0 errors, formatting clean)
- `bun run typecheck` — passed
- `bun test test/eventstore-pg/horizon.test.ts` — 4 pass, 0 fail (Effect PG driver)
- `FRAMEWORK_PG_DRIVER=bun bun test test/eventstore-pg/horizon.test.ts` — 4 pass, 0 fail (Bun PG driver)
- `bun test test/utils-pg/subscription.test.ts` — 34 pass, 0 fail
- `bun test test/eventstore-pg/reader.test.ts` — 9 pass, 0 fail
- `bun test test/boundaries.test.ts` — 4 pass, 0 fail

Commit: `4d05617` (`fix: sample lag and horizon blocker from the same snapshot`)
Done by catch-up#1: Resolved the catch-up rebase conflict onto `fbda5ca39155f4e3d86a7db2f747b9281a64e1c4` (from fork `4c12c53eae0072a280b374e65ebd92166afc5bb6`) in `src/eventstore-pg/reader.ts`.

Conflict resolution:
- `src/eventstore-pg/reader.ts`: In the `makePgEventStoreReader` return object (commit `146d87a` (landed as `4d05617`) rebased to `0787e00` (landed as `4d05617`)), kept both `query` (added on base `fbda5ca`) and `sampleLag` (added by this branch).

Search run for callers/implementers:
- `rg -n "PgEventStoreReader|makePgEventStoreReader|sampleLag" src/ test/ examples/`

Verification:
- `bun run lint` — passed (0 warnings, 0 errors, formatting clean)
- `bun run typecheck` — passed
- `bun test test/eventstore-pg/horizon.test.ts` — 4 pass, 0 fail (Effect PG driver)
- `FRAMEWORK_PG_DRIVER=bun bun test test/eventstore-pg/horizon.test.ts` — 4 pass, 0 fail (Bun PG driver)
- `bun test test/eventstore-pg/reader.test.ts test/eventstore-pg/tagged.test.ts test/utils-pg/subscription.test.ts test/boundaries.test.ts` — 79 pass, 0 fail
- `git status` — clean, no rebase in progress (`HEAD` at `0787e00` (landed as `4d05617`) on `fbda5ca`)
Review: approved (5/5)
review#3: approve. All three findings (F1 docs, F2 flaky fixture, F3 attribution race) are fixed on 4d05617, and the focused suites pass on both PG drivers.

What was checked
- Full diff base fbda5ca...HEAD read (5 files). Production: src/eventstore-pg/reader.ts (toLag shared helper, LagSample + sampleLag single-statement query, decodeBlocker visible>xmin guard), src/utils-pg/subscription.ts (sample uses sampleLag, settled gate unchanged). Docs: README.md "settled is false only when the next unhandled event is held back", unsettledWarningAfter JSDoc, sample/unsettledSince comments. Test: test/eventstore-pg/horizon.test.ts (+holdTransactionWith, interceptLagQuery, two new tests). Example: examples/pg-monolith/main.ts projector.catchUp before the open transaction.
- Ran: bun run lint (0 warnings, 0 errors), bun run typecheck (clean), bun test test/eventstore-pg/horizon.test.ts 4 pass / 0 fail on effect driver and with FRAMEWORK_PG_DRIVER=bun, bun test subscription + reader + boundaries 47 pass / 0 fail. git merge-base --is-ancestor ok, git diff --check clean.

What to build (one item): done. reader.ts:242 toLag reports settled false only when first_tx >= snap.xmin; reader.ts:564 sampleLag observes snapshot + first event + blocker in one statement; subscription.ts:1106 sample warns only off that sample (gate at :1118). The brief's "or the tip it would read to" stays as first-event-only per review#1's accepted reason (raw tip is xmax, testing it restores the old behavior; wording is "false only when").

Required cases (all pinned in test/eventstore-pg/horizon.test.ts)
- Behind on committed events with an unrelated open transaction: settled + no warning. Pinned by "stays settled and does not warn when behind on committed events while an unrelated transaction is open". Reversed in a scratch worktree (toBe(true)->toBe(false)): fails Expected false / Received true, so the test pins the value.
- Next events held behind an open transaction still warn, naming it. Pinned by "measures a subscription's lag behind an open transaction, and warns about it" (Warn contains holder pid, xid, application, state; zero lag after release).
- Replacement-holder race (F3): pinned by "does not name a newer transaction when the original blocker commits mid-sample" (no warning names newer xid/pid/application). Absence assertion, so no single-expect reversal applies; failing-before is evidenced by the implementer's 1411343 run and review#2's live reproduction (fresh sample settled yet warning named transaction 560051).

Earlier findings
- F1 fixed: README.md:763-768, subscription.ts:225 JSDoc, :1073 and sample comment now say next-unhandled-event. Phrase search for the old wordings ("while events are held back|with events held back|behind and held back|what it committed waits") over README.md src/ test/ examples/ returns nothing (exit 1).
- F2 fixed: the settled test waits for reader.horizon to reach reader.tip via comparePositions before opening the holder.
- F3 fixed: sampleLag (reader.ts:564-592) takes lag + blocker from one snapshot, and decodeBlocker (reader.ts:525) rejects any visible backend_xid > xmin while held, so a transaction newer than first_tx is never attributed.

Comments: none. The brief carries no "Pre-start task comments" and todo/projections-and-consumers/22-a-lag-warning-names-a-transaction-only-when-it-holds-the.md is 11 lines with no Comments section: 0 comments, no authors. Nothing to walk.

Implementer's gaps: none stated in do#1-do#3, and do#4 states no gaps. Done-when gate is discharged by check#5 (check.command `bun run check` passed at 4d05617); the land gate runs again. No other Done-when command or named test is left unrun by this review beyond the focused suites above.

nzila commits: 4 commits in base..HEAD, all `fix:`/`docs:` subjects authored lemol, none under a `nzila:` subject. No decision in the brief is contradicted without a reason.

Class check: predicate toLag is unchanged in logic (moved to shared helper); the new guard is decodeBlocker's held && visible>xmin branch, covered by the swap test. Deliberately not re-run: prepared transactions / separate-database holders (comparison reads only xmin; visibility affects only diagnostics, same reason as review#2).

Cost: not re-measured with EXPLAIN here (no postgres shell role in this environment). Prior round measured both lag shapes on a 200k-row temp table with identical index-scan-under-Limit plans and buffer counts; sampleLag is that lag lateral plus a single-row pg_stat_activity lateral in one statement instead of two round trips, so no regression is expected.

No new findings. No files edited and nothing committed by this review.

run 01M9CANC39AEVMHHXSTDZ4XN4A
