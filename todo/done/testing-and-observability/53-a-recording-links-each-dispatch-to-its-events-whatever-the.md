---
title: A recording links each dispatch to its events whatever the two clocks say
tags: [flake]
group: Testing and observability
completed_at: 2026-12-16T06:54:39Z
outcome: completed
---
Seen live: the land of framework:52 (run 01M9KP4JC14AD6ZMS9QVEMESB8, land attempt 01M9KQD1J6JPP2GGJYRFKSTY1H) was refused by the gate when `test/inspect/recording.test.ts:571` ("exportRecording on SQLite > holds the log, masked, with each dispatch and what it stored") read `{ status: "accepted", events: [] }` for the Transfer dispatch instead of `events: [4, 5]`. 52's diff touches nothing in `src/inspect`. The file passed 8 runs out of 8 on main (a23be56) alone, so it fails under the full suite's load.

Cause, from the code (not yet probed): `linkDispatch` in `src/inspect/recording.ts` keeps an event only when its `at` (a `Date`, in milliseconds) falls inside the dispatch span's window `[from, from + durationMs + 1]`. The span's times come from Effect's tracer clock (`src/inspect/spans.ts`), not from the clock that stamps the event. When the two clocks drift by more than a millisecond, or a fast dispatch ends inside the same millisecond, nothing matches and the dispatch shows no events.

Fix: link a dispatch to its events by something both of them carry (the span's command and correlation, or an id the bus writes on both) instead of by comparing wall-clock windows. Failing that, widen the window by a stated tolerance and keep the causation check. Pin it with a test that moves the span's clock against the events' by a few milliseconds and still gets `[4, 5]`.

Done when the recording test cannot depend on timing, and `bun run check` passes.

Caused by commit b8c9350, an interactive commit with no nzila run, so this file carries no `caused_by`.

## Comments

### @agent at 2026-12-16 06:54:39 +00:00

Done: framework:53 — a recorded dispatch is now linked to its events by correlation id. Time windows are no longer used.

Change (commit 1c868d9):
- `SpanAttributes.correlationId = "correlation.id"` (src/core/observability.ts). README's span table lists it on `CommandBus.dispatch`.
- Every bus annotates its dispatch span with the correlation id its events store:
  - src/monolith-sqlite/bus.ts: both the batch bus and the transactional bus.
  - src/monolith-pg/bus.ts: each attempt. A retry overwrites the annotation with its own id, so the id that committed is the one on the span.
- `makeSpanRecorder().dispatches()` copies the attribute into `RecordedDispatch.correlationId` (src/inspect/spans.ts).
- `linkDispatch` (src/inspect/recording.ts) keeps an accepted dispatch's events as the events that carry its correlationId. The `[from, from+duration+1]` window and the causation check are removed. A dispatch with no correlationId and no events is left unchanged. Before this change, the window could fill one in for such a dispatch.
- A caller who passes the same correlationId to several dispatches sees all of their events on each. That is the same as before: the old code also took every event with the first matched event's correlation.

Tests, written first:
- test/inspect/recording.test.ts, new test "links each dispatch to what it stored whatever the span's clock says". It shifts the recorded dispatches' `at` by -5 ms and +5 ms against the events and expects [[1],[2],[3],[4,5]]. Before the fix it failed with [[],[],[],[]].
- test/monolith-sqlite/telemetry.test.ts (transactional and batch bus) and test/monolith-pg/telemetry.test.ts now dispatch with `{ correlationId: "c-1" }` and assert that the span's `correlation.id` is `"c-1"`. Before the fix all of them failed with undefined.

Verification:
- `bun run lint`: exit 0. `bun run typecheck`: exit 0.
- `bun test test/inspect/recording.test.ts test/inspect/recording-pg.test.ts test/monolith-sqlite/telemetry.test.ts test/monolith-pg/telemetry.test.ts`: 96 pass, 0 fail. Postgres was reachable and its tests ran.
- `bun test test/examples.test.ts -t playground`: 4 pass. `bun test apps/inspector/test/page.test.ts`: 4 pass. Both drive makeSpanRecorder.

Search for tests that pin the changed values: `grep -rn "SpanAttributes)\|Object.keys(SpanAttributes\|\"correlation.id\"\|makeSpanRecorder" src test examples` and `grep -rn 'kind: "dispatch"' src test examples docs`. No test pins the attribute list. Everything that uses the recorder is covered by the runs above.
Done by do#2: Diagnosis of check#1 on 1c868d9: the three Postgres failures were not caused by this diff. No code change is needed. One unchanged retry is justified, and I filed a follow-up task (2a46b09) for the two telemetry tests.

What failed (gate attempt 01M9YJM9YYJQJ6KHPYFP0SX1V3, 3420 pass / 3 fail):
- integrity-pg.test.ts:220, "the sealer > seals nothing until N events are there, then step seals once": `due` was undefined.
- monolith-pg/telemetry.test.ts:234, "traces a subscription's batches…": the first step returned `idle`.
- monolith-pg/telemetry.test.ts:298, "counts no events a step handled in a transaction that rolled back": the step returned `events: 0`.
All three append and then step once right away, so each assumes one read sees the new events.

Observed evidence:
1. Head vs base. `bun test test/monolith-pg/telemetry.test.ts test/integrity-pg/integrity-pg.test.ts`, 3 runs each:
   - head 1c868d9: 57 pass, 0 fail every run.
   - merge-base 78754d7 (probe worktree, removed afterwards): 57 pass, 0 fail every run.
   Neither side reproduces in isolation. That alone does not clear the diff, so I checked points 2–4.
2. The same tests failed in earlier gates, before this diff existed. I grepped `~/.nzila/attempts/*/output.log`:
   - the sealer test in 01M9G2KD5QCRMT7FX1FYWV3R0K (Dec 10), 01M9H3CVD8TF0H9MHX97DTADCS (Dec 10) and 01M9KQD1J6JPP2GGJYRFKSTY1H (Dec 11, the very land this task cites);
   - "traces a subscription's batches" in 01M9CJSXWBR6RKVAFSGE38QJ8J and 01M9DN2HMXMTZC9FCEK945ZR60 (Dec 9).
   Open task framework:54 already covers the sealer test.
3. The gate shared its database with deliberate horizon holders. The gate ran 04:44:04Z–04:51:03Z. Over the same window, attempt 01M9YJQC25F0GBR70CQT9BRAH5 (review of framework:54, in another framework worktree) ran loops against `postgres://localhost:5432/fw`:
   - from 04:46:31Z, 40 × `begin; create temp table h…; insert…; select pg_sleep(2); commit;`
   - from 04:47:58Z, 60 more of the same
   - from 04:49:47Z, 40 × the same with `pg_sleep(3)`
   I read these from its output.log. Each of these transactions takes an xid, and AGENTS.md says such a transaction anywhere in the database holds every reader's horizon back. Together they covered roughly the last 4.5 minutes of the gate.
4. The diff touches no subscription, sealer or reader code. In the failing files it only adds a `correlationId` option to one dispatch, plus an assertion in a different test, which passed.

Suspected cause, not probed directly (the gate log has no per-test timestamps): the failing PG tests ran while a holder transaction was open, and their one read stopped short of the new events.

What changed: commit 2a46b09 adds todo framework:56, "The Postgres subscription telemetry tests wait for the events before they step" (#flake), because no task covered the telemetry tests. It lands with this change.

Verification after the diagnosis:
- `bun run lint`: exit 0.
- `bun run typecheck`: exit 0.
- `bun test test/inspect/recording.test.ts test/inspect/recording-pg.test.ts test/monolith-sqlite/telemetry.test.ts test/monolith-pg/telemetry.test.ts test/integrity-pg/integrity-pg.test.ts`: 145 pass, 0 fail.
Done by do#3: do#3 addresses review R1: dispatches that share a correlationId no longer claim each other's events. Commit fe5c783.

Design. The task offered "an id the bus writes on both". Neither bus knows the event ids: the store generates them inside appendStatements or append, and the Postgres save path never returns them. Instead, each bus records on its dispatch span how many events it stored, and the recording assigns that many.
- Every bus annotates its `CommandBus.dispatch` span with `SpanAttributes.eventCount` (`event.count`) after commit. This is the attribute the append span already uses. Cascades are included.
  - src/monolith-sqlite/bus.ts, batch bus: `allEvents.length` after the batch commits.
  - src/monolith-sqlite/bus.ts, transactional bus: `state.events.length` in `afterCommit`.
  - src/monolith-pg/bus.ts: `0` for an idempotent repeat, otherwise `state.events.length` of the attempt that committed. A retry overwrites the value.
- src/inspect/recording.ts:
  - New exported `RecordableDispatch = RecordedDispatch & { stored?: number }`, the input-side type, like RecordableEvent and RecordableRequest. `RecordingInput.dispatches` takes it.
  - `linkDispatch` becomes `linkDispatches`. Dispatches are taken in order. Each gets the first `stored` events of its correlation that no earlier dispatch took. A refused dispatch, one already linked, or one with no correlation id or count is left as it is. `stored` is removed from the output, so the exported contract (RecordedDispatch) is unchanged.
  - Time is still never compared, so the clock fix from do#1 stands.
- src/inspect/spans.ts: `makeSpanRecorder().dispatches()` returns RecordableDispatch, with `stored` read from `event.count` on accepted dispatches.
- README span table: `CommandBus.dispatch` now lists `event.count`.

Tests, written first and seen failing for the expected reason:
- test/inspect/recording.test.ts, "links each dispatch of one chain to what it stored, not the chain's". This is the reviewer's probe: OpenAccount, then Deposit with causation evt-1, then Deposit with evt-2, all with correlationId "chain". It expects [1], [2], [3]. Before the fix, each dispatch got [1,2,3].
- test/inspect/recording.test.ts, "gives a dispatch as many of its correlation's events as it stored, and a repeat none". A buildRecording fixture with dispatches of stored 1, 0, 1 under one correlation expects [1], [], [2]. It also asserts that `stored` is not in the output.
- test/monolith-sqlite/telemetry.test.ts: both buses, on all three drivers, assert `event.count` = 1 on the dispatch span. Before the fix: 6 failures, "Received: undefined".
- test/monolith-pg/telemetry.test.ts:
  - The existing dispatch test asserts `event.count` = 1.
  - New test "counts on a dispatch's span what it stored, and nothing for a repeat": the same idempotencyKey dispatched twice gives [1, 0]. Before the fix it got [undefined, undefined].
- The clock-skew test ([[1],[2],[3],[4,5]] at ±5 ms) and the Transfer [4,5] assertion still pass.

Review notes:
- R1: fixed as above, including the reviewer's "two process-manager answers to one event" and "repeat gets []" cases.
- I did not take up the reviewer's causation-id suggestion. The reviewer pointed out it still shares events between dispatches with the same correlation and cause. A count also covers repeats.
- I did not address the "Prefer" notes (an accepted dispatch through recording-pg; a test that a retry's id replaces the first). They were optional and outside R1.

Verification:
- `bun run lint`: exit 0. `bun run typecheck`: exit 0.
- `bun test test/inspect/recording.test.ts test/inspect/recording-pg.test.ts test/monolith-sqlite/telemetry.test.ts test/monolith-pg/telemetry.test.ts test/boundaries.test.ts`: 120 pass, 0 fail. Postgres was reachable.
- `bun test test/examples.test.ts`: 48 pass. The examples that use makeSpanRecorder are playground-sqlite, sqlite-live and sqlite-monolith.
- `bun test apps/inspector/test/page.test.ts`: 4 pass.
- `bun test test/monolith-pg/bus.test.ts test/monolith-sqlite`: 79 pass.
- On the first red run (before the fix), "telemetry on Postgres > traces a subscription's batches…" and "…counts no events a step handled in a transaction that rolled back" also failed with idle / events: 0. This is the horizon flake that do#2 diagnosed and filed as framework:56. My change touches no subscription code. After the fix, `bun test test/monolith-pg/telemetry.test.ts test/inspect/recording-pg.test.ts` passed 3 runs out of 3 (25 pass each). I did not rerun them at the merge-base this visit; do#2 recorded base runs.

Search for tests that pin changed values: `grep -rln "makeSpanRecorder\|\.dispatches()\|RecordedDispatch\|\"event.count\"" src test examples apps`. All hits were covered by the runs above (apps/inspector/app/data.ts reads only decoded RecordedDispatch). No test pins the dispatch span's full attribute list.
Review: approved (5/5)
review#2 of framework:53 (commit fe5c783). R1 from review#1 is fixed. Approved.

What changed since review#1 (commit fe5c783 only; 1c868d9+2a46b09 already read):
- Every bus annotates its dispatch span with `event.count` after commit (0 for an idempotent repeat on PG; a retry overwrites the value): src/monolith-sqlite/bus.ts (batch: allEvents.length; transactional: afterCommit state.events.length), src/monolith-pg/bus.ts (repeated ? 0 : state.events.length).
- `linkDispatch` became `linkDispatches` (src/inspect/recording.ts): dispatches in order take the first `stored` unclaimed events of their correlationId; refused / pre-linked / missing-correlation-or-count dispatches are left alone; `stored` is stripped so RecordedDispatch (contract) is unchanged. No wall-clock read remains.
- SpanRecorder dispatches() returns RecordableDispatch with `stored` from `event.count` (src/inspect/spans.ts). README span table lists `correlation.id, event.count`.

R1 verification (the reviewer's probe):
- test/inspect/recording.test.ts "links each dispatch of one chain to what it stored, not the chain's" (chain correlationId, expects [1],[2],[3]) passes at HEAD.
- Reversal via scratch (HEAD tests + base src/inspect/recording.ts): 40 pass, 4 fail — the chain test, the clock-skew test, the stored/repeat fixture test, and the Transfer [4,5] test all fail on the old linking (chain test got [] per dispatch). Pinning proven.
- PG side reversal (HEAD tests + base monolith-pg/bus.ts and spans.ts): "traces a dispatch..." and "counts on a dispatch's span what it stored, and nothing for a repeat" (expects [1,0]) fail on base with undefined, pass at HEAD.

Required cases and tests:
- Clock-skew test ("links each dispatch to what it stored whatever the span's clock says", skew -5/+5, expects [[1],[2],[3],[4,5]]): pinned, passes at HEAD, fails on base recording.ts.
- "Recording test cannot depend on timing": met — linkDispatches never reads `at` or `durationMs` (grep for window/wall-clock/millisecond in src/inspect finds nothing; stale-phrase search clean).
- "bun run check passes": discharged by check#4, which ran the brief's check.command (`bun run lint && bun run typecheck && bun run test && bun run test:boundaries`) on this exact commit fe5c783 and passed (3429 tests + 21 boundaries). The land runs it again; I did not re-run the gate.
- Repeat gets []: pinned by the buildRecording fixture test ([1],[],[2], plus `stored` absent from output) and the PG repeat telemetry test ([1,0]).
- Refused dispatches untouched; dispatch with no correlationId/count left as-is; pre-linked dispatches preserved — same guards as before.

My runs at HEAD:
- recording.test.ts + monolith-sqlite/telemetry.test.ts: 74 pass, 0 fail.
- recording-pg.test.ts alone: 16 pass, 0 fail.
- monolith-pg/telemetry.test.ts -t "dispatch": 2 pass (both new assertions hold under load).
- monolith-pg/telemetry.test.ts full: 7 pass, 2 fail — both failures are the known horizon flake ("traces a subscription's batches" idle, "rolled back" events:0), the exact tests filed as framework:56. During my run a live holder was active: pg_stat_activity showed pid 73797 `BEGIN; SELECT txid_current(); SELECT pg_sleep(3); COMMIT;` plus another attempt's `timeout 280` holder loop (not mine; left untouched). The failing tests touch no dispatch-linking code; check#4 passed the same commit with no holder. Not caused by this diff.
- `bun run lint`: fmt clean, oxlint silent (no warnings/errors).

Walk of What to build: the task's Fix (link by something both carry, or widen window + causation + skew test) is done via correlationId + stored count with the skew test; no numbered items; R1 closed.

Comments: the task file has no Comments section and the brief lists no pre-start comments — 0 comments, no authors, checked not defaulted.

Implementer's stated gaps:
- do#4 "did not rerun the 5 PG example failures at base under a holder": pushed back as not mattering — check#4 passed the full gate (incl. examples) on this commit with no holder, and I reproduced the same reader-short-of-log signature under a live holder while all dispatch-linking tests passed.
- do#4 "did not rerun the full gate": discharged by check#4's pass on fe5c783; never asked of the next attempt.
- do#3 "did not take up the causation-id suggestion": pushed back with reason — a stored count also splits two answers to one event (by order) and covers repeats, which causation matching could not.
- do#3 "Prefer notes unaddressed" (recording-pg accepted-dispatch assertion; retry-id-overwrite pin): still unaddressed, remain non-blocking prefers, not findings.

Commits: 1c868d9, 2a46b09, fe5c783 — author lemol, subjects in project style (`fix:`, `todo:`), none with `nzila: ` subjects; no nzila-authored commits in range. 2a46b09 files the framework:56 follow-up with its TODO.md line in the same commit, as required. Worktree clean, nothing edited by the reviewer (scratch copies removed themselves).

Prefers carried (not findings): recording-pg asserts only refused dispatches; no test pins the PG retry id-overwrite. Cost: linking is still one pass over the correlation's events per dispatch, as before — no new scale cost.

run 01M9YJETPSCDB5WV2W8ABG8Y38
