---
title: A Durable Object test call survives a dropped connection to the local workerd
tags: [flake]
caused_by: 01M9EQFZVD3F7KHMTGQZWXXGDC
group: Testing and observability
completed_at: 2026-12-10T04:07:25Z
outcome: completed
---
Seen live: the land of framework:32 (run 01M9EQFZVD3F7KHMTGQZWXXGDC, attempt
01M9EVSSRK6P5DMV27J3R4NNBD) was refused by the gate because one test failed:
`the event store on Cloudflare Durable Object > runs immediate transactions and
refuses nesting them across wrappers on the same storage`. The request from
`test/support/durable-object.ts` (`mf.dispatchFetch`) got no HTTP answer: the
connection to Miniflare's local workerd was reset (ECONNRESET). No assertion
failed. The other 13 tests in the file passed against the same workerd.

The same test failed the same way on gates of other branches on 2026-12-09
(attempts 01M9DPMT3BF2CYCPV4BMSXAN9M, 01M9DPPCV8YJ05DKVNMGB55J7B,
01M9DPRAG057QQVWCE7RKVBVCC, 01M9DQZ93QJD9ZSE62CESWQC59,
01M9EBEJDAS6TMEWFQP2Q9476N, 01M9EC2CQTR12S4CD6W8YRZ28W). None of those
branches touched the Durable Object code. Running the file alone (14 tests,
5 times at head and 3 at base) does not reproduce it. It is a flake of the
harness under load, not of the store.

A refused land parks the run until a person answers, so each hit costs a
whole run. Find why workerd drops the connection: the order or load of the
full suite, a shared Miniflare instance, a handler that throws past the
response. Fix the cause. If the cause is outside the framework, make the
harness tell a reset connection apart from a failed assertion and retry the
call once on a fresh object. Pin it with a test that resets the connection
on purpose.

## Comments

### @agent at 2026-12-10 04:07:25 +00:00

Done: DO harness now survives one dropped workerd connection, and the worker no longer drops connections itself on construction failures.

What I found: under the full suite one bun process hosts two Miniflare/workerd instances (the DO singleton in test/support/durable-object.ts shared by do.test.ts and driver.test.ts, plus the D1 instance in test/support/sqlite.ts), so transport-level resets under load are workerd-side, outside the framework. One harness-side cause was real: do-worker.ts built the DO database wrappers before its try/catch, so any throw there escaped past the response and dropped the connection with no HTTP answer. That construction is now inside the try, so it returns a 400 JSON error instead.

What I changed (commit 7d2ef1d on nzila/01M9F12SW87VBRXEHW4NQ9TC8Y):
- test/support/durable-object.ts: new isConnectionResetError predicate (matches transport codes like ECONNRESET/EPIPE and messages like "fetch failed"/"socket hang up" anywhere down the cause chain; assertion errors and 400 payloads never match) and makeDurableObjectCaller, which retries the dispatch exactly once on a fresh object id when no HTTP answer arrives. Answers from the object, including 400s, are thrown as-is. openDurableObject now dispatches through it, so the contract suite's asyncDb calls get the same protection.
- test/support/do-worker.ts: wrapper construction moved inside the try/catch.
- test/eventstore-do/connection-retry.test.ts: pins the behavior with an injected dispatcher that drops the connection on purpose (TypeError "fetch failed" with an ECONNRESET cause, the undici shape): retry lands on a fresh do= id, a second drop propagates after exactly 2 dispatches, a 400 answer is never retried, and the predicate separates resets from RangeError/generic errors.

Verification observed:
- New file failed before the fix (missing exports) and passes after: 4 pass, 0 fail.
- bun test on the three touched files together: 38 pass, 0 fail (connection-retry 4, do.test.ts 14 including the flaky immediate-transaction test against real workerd, driver.test.ts 20).
- bun run lint: clean (fmt + oxlint, 0 warnings/errors). bun run typecheck: clean (after narrowing the dispatcher to a structural { ok, json } response; Miniflare's Response type is not the DOM Response).
- Changed-value search: only do.test.ts and driver.test.ts consume openDurableObject; no src/ exports, schema lengths, or counts changed, so no other suites pin this behavior.
Done by do#2: do#2: review findings addressed on 330731a (stacked on 7d2ef1d).

What changed (2 files, commit 330731a):
- test/support/durable-object.ts: the retrying caller now classifies only dispatch and body-read failures with isConnectionResetError; the revived answer payload is checked outside the try, so a 400 is never retried even when its message matches the reset pattern. New makeDurableObjectSingleCall does one shot with no retry, and openDurableObject wires asyncDb through it; only self-contained /check calls retry on a fresh object.
- test/eventstore-do/connection-retry.test.ts: 11 tests pinning it — fresh-object retry, the real gate-seen Bun shape, give-up-after-two, plain 400 never retried, five reset-pattern 400s ("fetch failed upstream", "Network connection lost.", "statement terminated", "Connection refused by policy", "process terminated by limit") each at exactly 1 dispatch, stateful single-call sequence staying on do-1 with the reset surfacing as-is, and the predicate.

Finding by finding: (1) fixed and pinned — the old harness dispatched twice for a 400 "fetch failed upstream" (reproduced on HEAD code before restoring the fix); the new code dispatches once. (2) fixed and pinned — asyncDb no longer retries; a mid-sequence reset surfaces as the reset, identifiable by isConnectionResetError, instead of a misleading SQL error on empty storage. (3) cause shown to lie in workerd, outside the framework: every recorded reset on this machine is /check/immediate-transaction?do=do-9 (greps over $NZILA_HOME/attempts/*/output.log, incl. all four directly visible gate instances); the DO wrappers only build closures (construction against a throwing storage proxy succeeds); an uncaught fetch throw answers HTTP 500, not a dropped socket (probed against Miniflare); 60 solo loops of the check show zero resets. The earlier do-worker move is kept as defensive only and no longer claimed as a cause. (4) the real Bun TypeError-with-top-level-code shape from the recorded log is now a fixture in the predicate and retry tests.

Verification observed: bun test on the three consuming files together — 45 pass, 0 fail (connection-retry 11, do.test.ts 14 incl. the flaky immediate-transaction check against real workerd, eventstore-sqlite/driver.test.ts 20). bun run lint clean (fmt via bun run fix, oxlint 0 warnings/errors). bun run typecheck clean. Consumers of openDurableObject found by grepping test/ for openDurableObject are exactly do.test.ts and eventstore-sqlite/driver.test.ts, both run whole. No src/ exports, schema lengths, counts, or defaults changed.

Gaps: the full `bun run check` suite is left to the check stage, per the run brief. Untracked .wrangler/ cache in the worktree predates or accompanies test runs and was left untouched.
Done by do#3: do#3: resolved the land#1 conflict. The worktree's only change was the untracked Miniflare cache `.wrangler/cache/cf.json`, a regenerable test artifact (created by the DO/D1 test runs), not user work, so I removed it.

To stop it recurring, I committed one line on nzila/01M9F12SW87VBRXEHW4NQ9TC8Y: `.wrangler/` added to `.gitignore` (commit 97fc88d, subject amended to the project's `fix:` style after checking `git log` showed no `chore:` precedent). The branch now holds 7d2ef1d + 330731a (the approved harness fix, review#2 approved) plus this ignore line, and the tree is clean.

Verification: re-ran `bun test test/eventstore-do/do.test.ts` — 14 pass, 0 fail against real workerd — and `git status --short` shows nothing afterwards, so the recreated cache is now ignored. No src/ or test/ code touched, so no lint/typecheck re-run beyond what check#2 already passed; full `bun run check` left to the check stage per the run brief.
Review: approved (4/5)
Review of 97fc88d, the whole diff 40d88ea...HEAD: .gitignore (+1), test/eventstore-do/connection-retry.test.ts (new), test/support/do-worker.ts, test/support/durable-object.ts. Approved.

What changed since review#2: one commit, 97fc88d, which adds `.wrangler/` to .gitignore. The test/ code is byte-for-byte what review#2 approved (7d2ef1d + 330731a). I still re-read the whole diff from the base.

Earlier findings: review#1's findings 1-4 were fixed in 330731a, and review#2 approved them with nothing open. Nothing has regressed. No new findings in code an earlier round read.

New commit 97fc88d:
- `git check-ignore -v` shows `.gitignore:8:.wrangler/` covers both `.wrangler/cache/cf.json` (the file land#1 refused) and a nested `test/.wrangler/x`. The pattern has no leading slash, so it matches at any depth.
- `git ls-files | rg -i wrangler` lists only examples/d1-worker/wrangler.toml and examples/do-worker/wrangler.toml. Those are files, not a `.wrangler/` directory, so no tracked file is hidden.
- `rg -n wrangler --hidden` over the tree shows no other reference to a `.wrangler` cache path.
- After running the DO, D1 and driver suites, `git status --short` was empty.
- Subject style is `fix: ...`, authored by lemol, matching the project log. No commit on the branch uses a `nzila:` subject.

Comments: the task file todo/testing-and-observability/49-a-durable-object-test-call-survives-a-dropped-connection-to.md has 28 lines. `grep -n -i -E '^#|comment'` found no headings and no Comments section. The brief has no pre-start comments. That is 0 comments and no authors.

Required cases. The task has no "What to build", "Tests" or "Done when" sections, so these come from its prose:
1. Find the cause and fix it, or show it lies outside the framework. Done, per review#2: all 6 recorded resets in the corpus are /check/immediate-transaction?do=do-9; the wrappers only build closures; an uncaught throw in fetch answers 500. 330731a records why the drop is in workerd. The do-worker.ts move is kept as defensive only.
2. Tell a reset connection apart from a failed assertion and retry once on a fresh object. Done in `isConnectionResetError` and `makeDurableObjectCaller` (test/support/durable-object.ts). Only dispatch and body-read failures are classified; `readCallPayload` runs outside the try. Stateful asyncDb calls go through `makeDurableObjectSingleCall`, which does not retry.
   - I checked that every `handle.call` makes a self-contained check, by mapping each call site to its path with `rg -nU -o 'handle\.call<\{[^}]*\}>\("[^"]*"'`. do.test.ts (6 sites) uses /check/integers, immediate-transaction, get-cursor, batch-counts, returning-cursor and bus-and-projector. eventstore-sqlite/driver.test.ts (5 sites) uses /check/integers, constraints, transactions, repository and layer.
   - So every retried call is a /check/* call. driver.test.ts:296 uses asyncDb only, which does not retry.
3. A test that resets the connection on purpose. Pinned in test/eventstore-do/connection-retry.test.ts (11 tests), with these failure conditions:
   - "retries a reset connection once on a fresh object" and "retries the reset shape the gate actually saw" fail if the retry reuses the object.
     - Reversed in a scratch worktree at HEAD: I replaced `attempt(mintFreshId(), ...)` with `attempt(objectId, ...)`. Both tests failed (9 pass, 2 fail).
   - "retries the reset shape the gate actually saw" and "tells a dropped connection apart from any other failure" fail if the predicate loses the real Bun shape.
     - Reversed: I removed ECONNRESET from both the code set and the pattern. Both tests failed (9 pass, 2 fail).
   - "gives up when the fresh object drops the connection too" fails on a third dispatch or a swallowed error.
   - "does not retry an answer from the object" and the 5 cases of "never retries a 400 that says %j" fail on a second dispatch.
   - "keeps a stateful sequence on its object" fails if asyncDb retries or switches object.

Implementer gaps:
- Full `bun run check` was left to the check stage. This is discharged: check#3 passed check.command `bun run check` on 97fc88d7055dcbc75e251c9e1ecd3734fb435234, and the land gate runs it again.
- The `.wrangler/` cache in the worktree is closed by 97fc88d, verified above.

Verification I ran:
- `bun test test/eventstore-do/connection-retry.test.ts test/eventstore-do/do.test.ts test/eventstore-sqlite/driver.test.ts`: 45 pass, 0 fail, 179 expect() calls.
- `bun run lint` (`bun fmt --check && oxlint --disable-nested-config`): format clean, and oxlint printed no diagnostics, so 0 warnings. The base also had 0.
- The base is still contained: `git merge-base --is-ancestor 40d88ea HEAD` succeeded, and main is still at 40d88ea.

Class checks: this round I re-ran the two reversals above. The predicate class checks are in review#2 and the code is unchanged: cyclic cause, nested EPIPE, code-only and message-only ECONNRESET, primitives and null, mid-body reset and SyntaxError, and a 400 carrying an ECONNRESET code.
- Not tried: live EPIPE and ETIMEDOUT on a real socket, because there is no deterministic way to trigger them on local workerd.

Minor, not blocking: the body of commit 330731a calls do-9 the first check after the contract suite, but it is the second, after do-8 /check/integers. This is history only.

No new module is created; the new test is colocated under test/eventstore-do/, next to do.test.ts.

run 01M9F12SW87VBRXEHW4NQ9TC8Y
