---
title: Idempotency keys and completed queue rows are pruned
group: Retention and privacy
completed_at: 2026-12-09T03:32:56Z
outcome: completed
---
**Why.** The README ends its caveats with "`command_idempotency` and completed queue rows grow until pruned". Nothing prunes idempotency keys. Queue rows can be pruned with `layerCleanup` from `effect/persistence/PersistedQueue`, which the README mentions and no layer here wires.

**What to build.**
- `layerPgIdempotencyCleanup({ olderThan, every })`: deletes keys by `created_at` in bounded batches, with an index on that column. Safe to run on every instance at once.
- Queue cleanup as an option of `layerPgQueues`, over Effect's `layerCleanup`.
- Dead letters are kept: they are a record of something that went wrong, not a cache.

**Tests first.**
- Old keys are gone and recent ones remain.
- A repeated dispatch inside the retention still resolves to what the first one did.
- Three instances pruning at once neither fail nor block a dispatch.
- Installing over a schema created by 0.3.0 adds the index.

**Example.** The shape intended; names may change in the building.

```ts
const Housekeeping = Layer.mergeAll(
	layerPgIdempotencyCleanup({ olderThan: "7 days", every: "1 hour" }),
	layerPgQueues({ cleanup: { olderThan: "1 day" } }),
);
```

Extend `examples/pg-distributed/main.ts`: every node runs both layers with a retention of seconds, and the example checks that an old key is gone, that a recent one still answers a repeated dispatch with the first result, and that completed queue rows do not pile up.

**Docs.** README: the retention has to outlast the longest redelivery — a queue's `maxAttempts` across its retry schedule — because a pruned key lets its command run again.

**Done when.** Both tables stay bounded on a long-running deployment with defaults that are safe, and `bun run check` passes.

**Out of scope.** Pruning events, snapshots or dead letters.

## Comments

### @agent at 2026-12-09 03:32:56 +00:00

Done: Commit c127e28 "feat: prune idempotency keys and completed queue rows".

Built
- src/monolith-pg/cleanup.ts: `prunePgIdempotencyKeys({ olderThan?, batchSize?, idempotencyTable? })` deletes keys by created_at in batches (default 1000), one statement each (`SELECT ... ORDER BY created_at LIMIT n FOR UPDATE SKIP LOCKED` then DELETE USING), looping until a batch comes back short, and returns the count. `layerPgIdempotencyCleanup({ olderThan = "30 days", every = "1 hour", ... })` runs it on a forked `Schedule.spaced` loop and logs failed rounds. Both exported from monolith-pg.
- src/monolith-pg/bus.ts: `makePgIdempotencyTableSql` now also creates `<table>_created_at_idx`. It is wrapped in a DO block guarded by `to_regclass`, like the checkpoints ALTER. Evidence: on local PG, with another session holding an open INSERT txn on a table whose index already existed, `SET lock_timeout='300ms'; CREATE INDEX IF NOT EXISTS t_c ON lockprobe.t (created_at);` gave "ERROR: canceling statement due to lock timeout". So the bare IF NOT EXISTS would block dispatches on every start. I also checked that a schema-qualified table name (`qprobe.keys`) installs twice cleanly and puts the index in its schema.
- src/distributed-pg/outbox.ts: `layerPgQueues({ cleanup?: true | { olderThan = "7 days", every = "1 hour" } })` merges in Effect's `PersistedQueue.layerCleanup` (timeToLive/interval) over the same store. No failedTimeToLive is passed, so dead letters stay.
- examples/pg-distributed/main.ts: every node runs both, with a retention of 3s for keys and 1s for queue rows. New step 6 shows that the old key ("request-old") is eventually gone, that a recent key repeated twice returns "bob" both times with one dispatch counted (dispatch total is now 27), and that effect_queue ends with no rows ("queue rows: none"). test/examples.test.ts asserts those lines.
- README: a new "Housekeeping" section. The retention must outlast the longest redelivery (maxAttempts across retrySchedule; Effect's default is 1s doubling to 10 attempts ≈ 8.5 min, plus lockExpiration), because a pruned key lets its command run again. A pruned completed message stops deduplicating its id. Dead letters are kept. The caveat line now links to the section, and the upgrade note says installPgCommandBus adds the index, with CREATE INDEX CONCURRENTLY advice for large tables.

Tests (written first; idempotency suite failed on the missing export, queue cleanup failed with "notes completed": 4 left)
- test/monolith-pg/idempotency-cleanup.test.ts: old keys go and recent ones stay (batch 10 over 25 rows); a repeated dispatch inside the retention returns the first result and the balance is unchanged; three nodes run layerPgIdempotencyCleanup (batch 50, 3000 old keys) while 20 keyed concurrent dispatches complete inside a 10s timeout, all old keys go and the live keys remain; installing over a 0.3.0 table from 3 nodes at once adds the index and keeps the row. Reversal: with the guard set to `IF false` the 0.3.0 test fails; restored afterwards.
- test/distributed-pg/cleanup.test.ts: with cleanup on, completed rows are pruned while failed and pending rows are kept; without the option nothing is pruned.
- test/contracts/postgres.test.ts: checks the new exports.

Commands run
- bun run lint (exit 0), bun run typecheck (exit 0), bun test test/boundaries.test.ts (4 pass)
- bun test idempotency-cleanup, distributed-pg/cleanup, contracts/postgres, monolith-pg/bus, distributed-pg/queue, distributed-pg/process, monolith-pg/telemetry: 41 pass
- FRAMEWORK_PG_DRIVER=bun on idempotency-cleanup, distributed-pg/cleanup, monolith-pg/bus, distributed-pg/queue: 28 pass
- bun test test/examples.test.ts: 12 pass
Search for touched values: `grep -rn "makePgIdempotencyTableSql|DEFAULT_IDEMPOTENCY_TABLE|command_idempotency|layerPgQueues" src test` found outbox.ts, cleanup.ts, bus.ts, process/queue/cleanup tests, contracts/postgres and monolith-pg/telemetry, all of which were run above. `grep -rn README test` found only subscription.test.ts's migration test, which does not touch the idempotency table.
Done by do#2: Commit 02886f0 "fix: claim an expired key again, and guard the age index by the catalog", on top of c127e28. Every review note was addressed; I pushed back on none.

claim-race: src/monolith-pg/bus.ts `claim` now loops. It runs INSERT ON CONFLICT DO NOTHING, then SELECT, and if the row has gone it inserts again. A fresh READ COMMITTED snapshot then claims the key, the command runs, and the key keeps the new result. The loop stops at 10 rounds with a defect. New test "claims the key again when a prune deletes it between the claim and the read" sets up that exact interleaving. An AFTER INSERT statement trigger waits on an advisory lock the test holds. Once pg_locks shows the dispatch waiting, prunePgIdempotencyKeys deletes the expired key, and then the lock is released. Before the fix it failed with Received "" (watched). It now asserts the result is the account, the balance is 5n (the command ran once), and the key row is fresh with that result.

index-identity: makePgIdempotencyTableSql has a new catalog guard. It looks on the table `'<table>'::regclass` resolves to for a valid, ready, unconditional B-tree index whose first key is created_at. If there is none, it runs an unnamed `CREATE INDEX ON <table> (created_at)`, so Postgres picks a name that does not collide (the default table still gets command_idempotency_created_at_idx). The DO body is now a single-quoted literal with its quotes doubled, so no `$do$` delimiter is left to close early. installSchema's advisory schema lock still serializes concurrent installers, so they cannot build two indexes. New tests, each failing before the fix (watched):
- an index named like ours on another schema's table on the search_path
- a 63-character table name, installed twice, ending with exactly one index
- `<schema>.O'Hare$do$`, installed twice
- a failed `CREATE UNIQUE INDEX CONCURRENTLY` that leaves an invalid index of the same name; the installer builds a valid one beside it
- "installs again without waiting for a dispatch in flight": another node holds an uncommitted INSERT and the install runs under `SET LOCAL lock_timeout = '1s'`. Reverting to a bare CREATE INDEX IF NOT EXISTS makes it fail at the 1s lock timeout (REV3).
The README says the migration ignores an invalid index; drop it with DROP INDEX CONCURRENTLY.

concurrent-proof: the three-pruner test adds a BEFORE DELETE row trigger that takes a shared advisory lock the test holds exclusively. It waits until pg_locks shows exactly 3 waiters, so all three pruners are mid-batch. Then it runs 20 keyed dispatches with a 10s timeout and asserts the 3 are still waiting afterwards, which shows the dispatches finished while cleanup was in flight. After release it checks the drain, the live keys and the balance. Each pruner logs through makeTelemetry, and the test asserts no "Failed" lines. REV1 ([0] instead of [0,1,2]) now fails. REV5: a separate probe showed a failing round is captured by that logger, so the no-failures check is real.

queue-opt-out-proof: one node completes a message, and its updated_at is moved back 8 days (past our 7-day default, inside Effect's 30-day one). Nodes with cleanup omitted and with false keep it. A node with `cleanup: true` removes it. REV4 (defaulting to on when omitted) fails.

example-startup: examples/pg-distributed installs its schema from a runtime with only layerSchema, disposed before any node is built, so housekeeping never finds a missing table. A standalone run printed no warnings (grep -ci "failed|warn" gave 0). The queue poll now waits for an empty effect_queue, the same condition the example asserts.

retention-docs: the README Housekeeping section now covers:
- two clocks: a key ages from its claiming transaction's start, a queue row from when it completed, failed or was retried
- the key retention has to cover handler time and commit, acknowledgement, maxAttempts across retrySchedule, lockExpiration per crash (two minutes by default, from Effect's SQL store) and downtime
- retries alone wait 511s by default (nine doubling waits), and an outage has no bound of its own
- it no longer promises the key outlives the message; it says a shorter key retention leaves a republished command unguarded
- an "Install first" item
- the one-shot helper must run outside a transaction
The cleanup.ts docs say the same.

cleanup-inputs: in cleanup.ts, a batchSize that is not a positive safe integer and an `every` that is zero or infinite throw RangeError. For layerPgIdempotencyCleanup that happens at construction; for prunePgIdempotencyKeys it is a defect. An infinite olderThan makes prune return 0 without running SQL, and the layer returns Layer.empty. Tests: "keeps every key when the retention is infinite" (failed before with "Infinity milliseconds") and "refuses a batch size or a cadence it cannot use" (0, -1, 1.5, NaN, Infinity; every zero and infinity).

Commands run (all exit 0 unless noted)
- bun run lint; bun run typecheck
- bun test over contracts/postgres, distributed-pg/{cleanup,process,queue}, monolith-pg/{bus,idempotency-cleanup,telemetry}, utils-pg/{projections,versions}, boundaries: 73 pass, 0 fail
- FRAMEWORK_PG_DRIVER=bun over the same files without boundaries: 69 pass, 0 fail
- bun test test/examples.test.ts: 12 pass
- bun examples/pg-distributed/main.ts standalone: old key pruned, recent key answered bob again, queue rows: none, no warnings
- Scratch reversals REV1–REV5 as above. The scratch worktree was removed, and the worktree is clean.

Search for touched values: `grep -rln "makePgIdempotencyTableSql|installPgCommandBus|idempotencyKey|prunePgIdempotencyKeys|layerPgIdempotencyCleanup|layerPgQueues|command_idempotency" src test` found commands.ts, outbox.ts, bus.ts, cleanup.ts, and the test files listed above. All of those tests were run.
Done by do#3: Commit 674b6a8 "fix: refuse a negative retention or cadence for idempotency cleanup", on top of 02886f0. It addresses the one open review note, cleanup-inputs. I pushed back on nothing.

Changes in src/monolith-pg/cleanup.ts:
- `toInterval` now rejects `!Duration.isFinite(interval) || Duration.isLessThanOrEqualTo(interval, Duration.zero)`. Before, `every: -1` was accepted and Schedule.spaced spun in a tight loop. `-Infinity` was already refused, through isFinite.
- `toRetention` now throws a RangeError when `Duration.isLessThan(retention, Duration.zero)`. That covers -1, -1000 and Duration.negativeInfinity. -1000 used to delete live keys through `now() - '-1000 ms'`, and -Infinity used to pass silently as an infinite retention.
- For layerPgIdempotencyCleanup the error is thrown when the layer is built. For prunePgIdempotencyKeys it is a defect, the same as batchSize.
- The JSDoc on olderThan, every, prune and the layer was updated, and so was the README Housekeeping bullet.
- I checked the API first: `Duration.isLessThan(fromInputUnsafe(-1), zero)` returns true, as does `-Infinity`.

Tests in test/monolith-pg/idempotency-cleanup.test.ts, written first:
- "refuses a batch size or a cadence it cannot use" now also covers `every` of -1 and Duration.negativeInfinity.
- A new test, "refuses a negative retention", covers olderThan -1, -1000 and negativeInfinity. It checks that the layer throws RangeError, that the prune exit contains RangeError, and that a key claimed 1 second ago is still there afterwards.
- Before the fix, both failed with "expect(received).toThrow(expected)". I watched that happen. Both pass now.

Commands run, all exit 0:
- bun run fix, then bun run lint and bun run typecheck
- bun test test/monolith-pg/idempotency-cleanup.test.ts: 13 pass
- FRAMEWORK_PG_DRIVER=bun bun test test/monolith-pg/idempotency-cleanup.test.ts: 13 pass
- bun test test/contracts/postgres.test.ts test/distributed-pg/cleanup.test.ts: 7 pass

Search for touched values: `grep -rn "isZero|zero or infinite" src README.md test` found only the unrelated subscription.ts/subscription.test.ts usages. No other text still said "zero or infinite". The RangeError checks live only in cleanup.ts and its test file, and both were run.
Review: approved (5/5)
review#3: full diff 79d1eed3..674b6a8 (c127e28, 02886f0, 674b6a8, all by lemol, no nzila: implementer commits; base 79d1eed3 is nzila: close framework:22 by nzila@localhost). Task file todo/retention-and-privacy/08-idempotency-keys-and-completed-queue-rows-are-pruned.md is 32 lines, ends at Out of scope, no Comments section (grep Comments exit 1); brief pre-start comments zero, no authors. No Decision, proof scenario, or screenshots. Tests colocated in test/monolith-pg and test/distributed-pg.

review#2's single open item cleanup-inputs is fixed. src/monolith-pg/cleanup.ts:44-57 toInterval now rejects !isFinite || isLessThanOrEqualTo(zero) (was isZero), so every:-1 no longer spins Schedule.spaced; :63-75 toRetention throws RangeError on isLessThan(zero), covering -1, -1000, negativeInfinity (before: -1000 deleted live keys via now()-'-1000ms', -Infinity passed as infinite). JSDoc (:6-28, :77-88, :131-137) and README :544-547 agree. Pinned by test/monolith-pg/idempotency-cleanup.test.ts "refuses a batch size or a cadence it cannot use" (:409, now covers -1 and negativeInfinity for every) and new "refuses a negative retention" (:438, -1/-1000/negativeInfinity: layer throws, prune exit contains RangeError, 1-second-old key still present). Mutation check in detached scratch (reverted guard to isZero / if(false), scratch removed, worktree clean): each test 0 pass 1 fail with expect(...).toThrow RangeError failing, so the tests pin the fix. Duration API verified: fromInputUnsafe(-1) isFinite=true lte0=true lt0=true; negativeInfinity isFinite=false lt0=true; NaN coerces to 0 (every:NaN still refused via zero path).

What to build: (1) layerPgIdempotencyCleanup + index done (cleanup.ts bounded SKIP LOCKED batches; bus.ts:58-86 catalog guard, unnamed CREATE INDEX, single-quoted DO body). (2) queue cleanup option done (outbox.ts:98-133, PersistedQueue.layerCleanup, no failedTimeToLive). (3) dead letters kept done (outbox.ts:126-130 omits failed TTL).

Tests first: old-gone/recent-remain pinned (:179); repeat-inside-retention pinned (:207); three-instances pinned (:237, advisory-lock barrier asserting 3 waiters before/after 20 dispatches plus zero Failed telemetry lines); 0.3.0-index pinned (:469 plus :510/:554/:590/:599/:608). Where single-expect over supplied literals, failure modes stated in review#1/2 and re-verified by the mutation run above.

Example/docs: examples/pg-distributed/main.ts:145-160 every node runs both cleanups (1s/3s, 200ms); :255-265 installer runtime disposed before nodes; :435 poll waits Object.keys(counts).length===0 matching :464 assertion; test/examples.test.ts:72-73 asserts both lines; dispatches!==27 (:459) counts 6+6+12+1+2 housekeeping. README Housekeeping (:496-547) documents two clocks, 511s retry math, no outlive promise, install-first, outside-transaction, RangeError rules; caveat :862 links it; upgrade note names fifth migration and CONCURRENTLY guidance.

Earlier review#1 fixes intact at HEAD: claim retry loop bus.ts:428-457 with :318 test; catalog guard + 5 index tests; concurrent barrier + telemetry; queue opt-out backdate test distributed-pg/cleanup.test.ts:84-133; retention docs verified against Effect PersistedQueue sources.

Gaps: check#3 discharged full gate (check.command `bun run check` at 674b6a8: 412 pass + 4 boundary, 0 fail; land repeats it). No other implementer gaps stated. Linter: bun run lint exit 0, 0 warnings 0 errors; base 0. Focused runs: idempotency-cleanup 13 pass both drivers; distributed-pg/cleanup + contracts 7 pass both drivers; examples 12 pass. git diff --check clean.


Citations that do not open (the verdict stands; a finding may still be right):
- `distributed-pg/cleanup.test.ts:84-133` path does not exist

run 01M9CC6ZGBPBTKRN263CY35NXC
