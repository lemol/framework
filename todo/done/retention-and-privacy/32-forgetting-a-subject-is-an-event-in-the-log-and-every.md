---
title: Forgetting a subject is an event in the log, and every consumer follows it
depends_on: [30, 31]
group: Retention and privacy
completed_at: 2026-12-10T02:42:03Z
outcome: completed
---
**Why.** Destroying a subject's key protects the log and nothing else, and regulators ask for more than the act: the EDPB's 2025 review of the right to erasure expects a controller to verify that erasure was carried out, to be able to demonstrate it, and to keep track of requests so they can be met again on a restored system. A snapshot holds the decoded state, a read model holds rows, a queue holds commands, and other systems hold what was sent to them. No framework surveyed cleans these: Marten and Rails Event Store say "rebuild", Akka and Patchlevel say to publish a deletion event that read sides answer before the key goes. Done as a call beside the log, erasure also races with its consumers: a projector that decoded an event a moment before the key went writes the name back into a read model after its rows were deleted. Made an event in the log, the order of the log settles it — everything before it is handled before it, and everything read after it decodes as erased.

**What to build.**
- **`forget(subject, { reason, actor })`.** In one transaction: appends `SubjectForgotten` to a stream the framework owns, destroys the subject's keys, deletes the snapshot of every aggregate the subject index names, and closes the request below. It can be run again and changes nothing the second time.
- **No way back in.** An append that holds a forgotten subject's data fails with a typed `SubjectForgotten`, on every instance, whatever key an instance still has in memory. On Postgres the append and `forget` meet on the subject's key row, so no event of the subject can commit after the marker.
- **Read models follow the log.** `defineProjection({ forget: (subject) => … })` runs when the projection reaches the marker: in the forgetting transaction when it is inline, at the marker when it is behind a checkpoint, and at the same place in a rebuild. A projection that reads a source with declared personal fields and has neither `forget` nor an explicit `forget: "nothing to do"` is refused where it is defined.
- **Everyone else follows it too.** The marker is an event like any other: a process manager answers it with commands, which is how a system that was sent the subject's data is told (GDPR Art. 19).
- **A ledger of requests.** `requestErasure(subject)` records when the request came in; `forget` records when it was met. `erasureRequests({ status })` lists what is open and how old, so a deadline of a month can be watched. The ledger holds a subject's id and dates, nothing else.
- **Scrubbing.** Unlike a public ledger, a database can delete. `forget(subject, { scrub: true })` also overwrites the subject's stored values with an erased marker, through the rewrite of stored payloads once that exists, so that no ciphertext is left to outlive its cipher. A source whose records must not be obscured while they are kept is left out of it by its retention rule.
- **`verifyForgotten(subject)`** answers with whatever of the subject the framework's own tables still hold, by the subject index: an event still readable, a snapshot, a queued command. Its answer, with the ledger's entry, is the evidence that an erasure was done.
- On SQLite it is one transaction; on D1 one batch.

**Decide first.**
- What the marker's stream is called and that it holds the subject's id in the clear. It has to, to be of use, so a subject's id must be opaque — never an email address — and the declaring task says so.
- After a restore from a backup older than a `forget`, the key is back. Whether the ledger is also written somewhere the restore does not reach (an `onForgotten` hook), and a `reapplyErasures(since)` for the operator to run.
- Whether `forget` of a subject that has no key and no event is an error or a recorded no-op.

Record the choices in this task before building.

**Decided.**
- One step. `forget` destroys the key in its own transaction and cannot be undone; a projection's hook is given the subject's id, which is enough to find its rows without the key. Restriction is the state that can be reversed.
- Scrubbing is off unless asked. `forget` destroys the key and leaves stored events as they are; `scrub: true` asks for the overwrite as well.
- A scrub is not part of the forgetting transaction. It runs after it, in batches, through the rewrite of stored payloads, so `forget` does not wait for that task and stays one small transaction.
- The marker's stream is the framework's own aggregate type `$subject`, one stream per subject, its id the subject's id in the clear; the marker is that stream's version 1, so the store's own version guard is what makes a second `forget` append nothing. Its payload holds the subject, the reason and the actor, nothing else. A subject's id is therefore stored in the clear for good, and must be opaque — a generated id, never an email address or a name: `personal`'s subject declaration says so.
- The marker is read through `forgottenSource` (core), an `EventSource` like any other, so a process manager answers it with `react(forgottenSource, …)`. `defineProjection({ forget })` adds a source on that stream to the projection, so every projector, bus and rebuild reaches the hook at the marker's place in the log with no code of its own.
- A projection over a source with declared fields and neither `forget` nor `forget: "nothing to do"` throws in `defineProjection`. A process manager is not a projection and is not asked.
- `forget` is one function of an erasure service made over the store (`makePgErasure`, `makeSqliteErasure`, `makeSqliteAsyncErasure`), which is also given the inline projections: the bus never sees the marker, so the service applies it to them in its own transaction.
- On Postgres `forget` locks the subject's key row before it writes anything, then appends the marker, deletes the snapshots and closes the ledger entry in the same transaction. An append of a protected source reads that row `FOR SHARE` in its own transaction, so it either commits before the marker or reads the key destroyed and fails with `SubjectForgotten`, whatever key a node holds in memory. A source with declared fields and no protection would have no key to read and nothing to erase, so an erasure made over one is refused where it is made (review#1, unprotected-fence: the option of requiring protection, over fencing plaintext writes by the marker).
- `forget` of a subject with no key and no event is recorded, not an error: the marker is appended, a fence key row keeps any later key from being minted, and the ledger is closed. An erasure can be asked before any data arrives, and then no data can arrive.
- After a restore from a backup older than a `forget`, the database's own ledger is restored with it, so it cannot say what to redo. `onForgotten` is called with the ledger's entry once the forgetting transaction has committed, for the application to keep where the restore does not reach; `reapplyErasures(entries)` forgets each again and writes the entry's own dates back into the ledger, the earlier where the restored ledger has one. It takes the entries, not a date: nothing left in the restored database knows what came after. `onForgotten` is told on every `forget`, rerun included, with the same entry each time; the sink keys it by subject, and the ledger's met entries are what to reconcile a missed telling against.
- `verifyForgotten` reads the stored values, not the source's protection today (review#1, verify-payload): an indexed event is reported when a value at one of the subject's indexed paths is in the clear (`readable`), or sealed under a key still alive (`key-alive`) or under a key that is not the subject's; a snapshot of one of the subject's aggregates when it holds a value sealed under one of the subject's keys anywhere (`sealed`), or, read through the source's snapshot codec, a declared field of the subject's holding anything but its erased value or null (`readable`). Without the codec a snapshot is reported `unverifiable`. A snapshot a load writes after the `forget` holds only erased values, and is not reported. A sealed value is recognized by parsing it whole, never by its prefix. Queued commands have no subject index until their own task, and are not reported here.
- The subject index has to cover the log, source by source, before `forget` or `verifyForgotten` answer (review#1, index-coverage; review#2, coverage-scope). `<events>_subjects_coverage` holds one row per aggregate type and fingerprint — the source's schema version and the event, path and subject of each declared field — with the position it was swept through. Both fail, naming the aggregate types, for a declared source in the erasure's `sources` with no row under its current fingerprint: one left out of the install, or one that declared a field or moved to a new schema version since. `installPgErasure({ sources })` and the SQLite ones sweep such a source whole and upsert its index rows; an event written at an older schema version is upcast through the source's upcasters before the declarations read it, its paths are those of the payload once upcast, and `verifyForgotten` reads it the same way (`unverifiable` when no upcaster brings it up); an install fails for an event it cannot upcast. A source already covered has what is unindexed past its position swept on every run, so a run at each deploy indexes what a node still writing without the declarations left. On Postgres every run holds `LOCK TABLE … IN SHARE MODE` on the events table while it reads; on SQLite it is one immediate transaction; on D1, Durable Objects and libSQL, which cannot lock, each source is swept through the position read before it began, recorded, swept once more past it for what is unindexed, and recorded again, and a writer that missed the index and commits after that is left for the next run (review#2, async-install-remedy). A node writing with old declarations after the last install is not found until the next one: the README asks for the install once every node runs the current declarations.
- Every aggregate type starting with `$` is the framework's (review#1, reserved-marker): every repository and tagged store refuses one where it is made, and `forget` takes only a version-1 `SubjectForgotten` of schema version 1 whose payload names the subject as an earlier marker; anything else in that stream fails the `forget` and changes nothing. The Postgres marker is appended by a plain insert, as on SQLite.
- On Postgres `forget` refuses to run inside a caller's transaction, before it writes, and the erasure is refused when its `SubjectKeyStore` is not bound to the same `SqlClient` (`transactionBinding`) (review#1, pg-transaction-boundary): with either, the key and the marker could not commit together, or `onForgotten` could be told of an erasure later rolled back. The keys table must exist.
- An inline projection at a version after its first is admitted as the bus admits it (`PgProjectionVersions.admit`), before `forget` writes: while it builds its projector feeds it the marker, and once live `forget` applies it (review#1, version-handover).
- A partitioned reader puts every marker in every partition only when its filter asks (`markersInEveryPartition`), which a projector does: a subject's data can sit in aggregates of any lane, and each lane reaches the marker after its own events, so a projection's hook runs once per lane and has to be idempotent. A process manager does not ask, so the marker falls in the one lane its subject's id hashes to and is answered once (review#2, partition-process-manager); the flag is kept with the checkpoint's filter.
- A parked aggregate's retry and a dead letter's retry handle events after the checkpoint passed markers they precede; a projector then re-applies, in the retry's transaction, every marker at or before the checkpoint of a subject the retried events name (`ProjectionSource.subjectsOf`, the subscription's `late`).
- On synchronous SQLite an inline hook that suspends is interrupted before the transaction rolls back (the discipline of `utils-sqlite/projections.ts`), and after the commit `SubjectKeys.evict` drops the cached key and notifies without writing: one transaction or one batch, nothing after (review#1, sqlite-suspension, sqlite-second-write).
- `scrub: true` waits for the rewrite of stored payloads; until that lands `forget` has no `scrub` option, and task 50 carries it.

**Tests first.**
- After `forget`: `load` gives the erased values, the snapshot row is gone, an append for the subject fails with `SubjectForgotten`, and another subject is untouched.
- A projector paused before the subject's last event, then resumed after `forget`, ends with none of the subject's values in its table; so does a rebuild.
- Three nodes with the key in memory: once `forget` returns on one, none of them can append for the subject.
- `forget` twice appends one marker.
- A process manager answers the marker with one command, once.
- `verifyForgotten` is empty after, and names the snapshot when it is put back by hand.
- On both Postgres drivers, on SQLite and on D1.

**Example.** The shape intended; names may change in the building.

```ts
const customers = defineProjection({
	name: "customers",
	on: [on(customerSource, { CustomerRegistered: insertCustomer })],
	// Reached in log order, like any event.
	forget: (subject) =>
		Effect.flatMap(
			Effect.service(SqlClient),
			(sql) => sql`DELETE FROM customers WHERE id = ${subject}`,
		),
	reset,
});

yield* requestErasure("cus-1", { receivedAt: now });
yield* forget("cus-1", { reason: "erasure request", actor: "dpo-2" });

yield* erasureRequests({ status: "open" });
// []
yield* verifyForgotten("cus-1");
// { remaining: [] }
```

Rewrite `examples/pg-forget/main.ts` around it: two customers with snapshots, an inline read model and one behind a checkpoint that is paused across the `forget`, then checks that neither read model, no snapshot and no load still shows the forgotten customer, and that the other is whole.

**Docs.** README: what `forget` reaches and what it cannot — backups, replicas, logs the application wrote, anything exported — and what to do after a restore.

**Done when.** One call forgets a subject everywhere the framework stores or feeds, in an order no consumer can get wrong, and `bun run check` passes.

**Out of scope.** Deleting the subject's events; data in systems the outbox delivered to; backups.

## Comments

### @agent at 2026-12-10 02:42:03 +00:00

Done: ## What I built (framework:32), in 4 commits on the run branch

**Core** (`src/core/forget.ts`, `src/core/projection.ts`)
- The marker is a `SubjectForgotten` event, version 1 of the subject's stream of aggregate type `$subject`. Its payload is `{ subject, reason, actor }`. `forgottenSource` exposes that stream as an `EventSource`, so a process manager can use `react(forgottenSource, …)`.
- `defineProjection({ forget })` takes either a function or `"nothing to do"`. A function rides on a source added for the marker's stream, so every projector, bus, rebuild and batch projector reaches it in log order with no store code of its own.
- `ProjectionSource.personal` records whether a source declares personal fields. `defineProjection` throws for a projection over a source with declared fields that has no `forget`. A declaration the walk refuses still counts as personal.

**Shared** (`src/privacy/erasure.ts`)
- The `Erasure` interface: `forget`, `requestErasure`, `erasureRequests({status})` (entries carry `age`), `verifyForgotten`, `reapplyErasures`, plus the `onForgotten` option.
- The helpers that decide what counts as remaining, and `inlineForgetFailed`.

**Postgres** (`src/privacy-pg/erasure.ts`)
- `makePgErasure` and `installPgErasure` (ledger plus subject index).
- `forget` is one transaction, in this order:
  1. `SELECT … FOR UPDATE` on the subject's key row, before anything is written.
  2. `keys.destroy`.
  3. Append the marker only if absent, then run the inline projections on it.
  4. `DELETE` the snapshots of every aggregate the subject index names.
  5. Upsert the ledger, keeping the first `forgotten_at`.
- `onForgotten` is called after the transaction.

**SQLite and the async stores** (`src/privacy-sqlite/erasure.ts`)
- `makeSqliteErasure` runs everything in one immediate transaction. Afterwards it calls `keys.destroy` once more, outside the transaction, so every cache drops the key.
- `makeSqliteAsyncErasure` (D1, libSQL and the async adapters) does it in one batch:
  - The marker goes in with a plain insert, so a racing second batch is refused whole and runs again with nothing to append.
  - Inline projections' writes are recorded into the same batch.
- SQLite snapshot tables have no `aggregate_type` column, so the option is `snapshots: [{ aggregateType, table }]`.

**Existing code changed by the refusal**
- Every read model over declared fields now states its `forget`:
  - The bank balance models (`examples/bank`, `test/support/account.ts`, pg-monolith v2, pg-parking, sqlite-monolith v2, do-worker) copy `owner`, so they delete the account's row.
  - Models that keep no declared field say `"nothing to do"`.
  - Existing tests about erased reads say `"nothing to do"`.

**Examples, docs and tasks**
- `examples/pg-forget` is rewritten as the task describes:
  - A request is opened.
  - The last email change lands while the behind-checkpoint mailing list is paused.
  - `forget` runs. The inline directory loses the row in that transaction, the mailing list at the marker, and the snapshot is gone.
  - The load reads erased, a write is refused with `SubjectForgotten`, the request is met, `verifyForgotten` is empty, and the other customer is whole.
  - The master-key rotation is kept.
- `sqlite-forget` and `d1-worker` get `forget` hooks.
- README: a new section, "Forgetting a subject", covering what `forget` reaches, what it cannot (unprotected events, backups/replicas/WAL/Time Travel, application logs, exports, queued commands), and `onForgotten` plus `reapplyErasures` after a restore. `PersonalSubject` docs and the README say subject ids must be opaque.
- Decisions are recorded in task 32. New home task 48 carries `scrub: true`. A comment on task 34 covers queued commands.

#### Tests (written per behaviour; where code came first, mutation checks show they bite)
- `test/core/forget.test.ts`: the refusal, `"nothing to do"`, no demand over non-personal sources, and the hook running at the marker.
- `test/privacy-pg/erasure.test.ts`, on both the effect and bun drivers (24 pass):
  - Snapshot gone, load erased, append fails `SubjectForgotten`, other subject whole.
  - Forget twice gives one marker, and the ledger keeps the first date.
  - The inline projection runs in the transaction, and a failing one rolls back the whole forget.
  - A projector held by a gate after decoding with the live key, while `forget` commits, ends with no values; so does a rebuild.
  - Three nodes with keys cached: all refused, and the marker is the last event in the log.
  - A process manager queues exactly one command across two forgets and a reset/replay.
  - The ledger lists open requests with age, then met; entries hold only subject and dates.
  - `verifyForgotten` is empty after a post-forget load and names a snapshot put back by hand.
  - An unprotected source's events are named.
  - An unseen subject is recorded and fenced.
  - `onForgotten` plus `reapplyErasures` after a simulated restore (key bytes back, marker and ledger deleted).
- `test/privacy-sqlite/erasure.test.ts` (28 pass):
  - Sync bun:sqlite and node:sqlite: erase/refuse/twice, inline plus rollback, behind-checkpoint plus rebuild, verify plus ledger plus put-back.
  - Async bun, node, Cloudflare D1 (Miniflare) and libSQL: erase/refuse/twice/verify, three nodes, inline batch, gated batch projector plus rebuild, and two racing forgets giving one marker.
- Mutation checks:
  - Dropping the forget source from `defineProjection` fails 6 PG tests.
  - Dropping the async constraint-retry fails the race test on all 4 async drivers.
  - Both files were restored; `git diff` was empty.

#### Commands run (all green at the end)
- `bun run lint`, `bun run typecheck`, `bun test test/boundaries.test.ts` (11 pass).
- `bun test test/privacy-pg/erasure.test.ts`, `bun test test/privacy-sqlite/erasure.test.ts test/core/forget.test.ts`.
- `bun test test/examples.test.ts`, whole, because it is touched (24 pass, every example on every driver).
- Focused non-PG set (745 pass): test/core, test/eventstore-sqlite/{encrypted,encrypted-async,payload,payload-async,tagged-encrypted,tagged-encrypted-async}.test.ts, test/integrity, test/integrity-sqlite, test/monolith-sqlite/telemetry.test.ts, test/privacy, test/privacy-sqlite, test/testing/stored-events.test.ts, test/utils-sqlite.
- Focused PG set (268 pass): test/distributed-pg/{context,process,queue,scheduled}, test/eventstore-pg/{payload,tagged-encrypted}, test/integrity-pg, test/monolith-pg/{bus,context,decision,idempotency-cleanup,telemetry}, test/privacy-pg, test/utils-pg/{failure-text,projections,subscription,versions}.
- Before the fixes, the first examples run failed 12 examples, all on the new refusal (bank `account_balances` and pg-parking `parked_balances`). Several encrypted and subject-index tests failed the same way. All were fixed by the hooks above.

Searches for what the change alters: `grep -rln defineProjection src test examples | xargs grep -lE "personal\(|protect:|encrypted\("`; `grep -rln "defineProjection\|balancesProjection" test`; `grep -rln "support/account\|support/customer" test` (users of the changed harness); `grep -n pg-forget test/examples.test.ts README.md examples/README.md` (pinned output and docs).

#### Evidence for load-bearing claims in the decisions
- The append reads the key row `FOR SHARE` in its own transaction: `grep -n "FOR SHARE" src/privacy-pg/store.ts` → `162: FOR SHARE` (in `bySubject`).
- `keyFor` reads that row on every call rather than from a row cache: `grep -n "const row = yield\* store.bySubject(subject)" src/privacy/keys.ts` → lines 374 and 463.
- SQLite reads the key row in the append transaction: `grep -n "const raw = db.get(latestSql(table), subject)" src/privacy-sqlite/append.ts` → line 88.
- The D1 batch guard checks `destroyed_at IS NULL`: append.ts line 229.

No review notes were in the brief. Nothing is filed abroad.
Done by do#2: ## Do#2 on framework:32: answers to all ten review#1 notes, in 2 commits on top of ce4977b

- e0dd0ea fix: answer review on forget: covered index, stored-value evidence, reserved stream and every consumer's order
- 7be328b docs: say what forget asks of the application and how onForgotten is delivered

Each note was checked against the code first. I accepted all of them. For unprotected-fence I took the reviewer's second option (require protection) instead of a plaintext fence. Why is below.

#### 1. index-coverage (accepted)
- `installPgErasure({ sources })`, `installSqliteErasure({ sources })` and `installSqliteAsyncErasure({ sources })` now take the sources.
- On the first run they index every event of a declared source that has no index row (`subjectsOfEvent` over the stored payload). Then they write a row to `<events>_subjects_coverage`.
- Postgres does this inside `withSchemaLock` with `LOCK TABLE events IN SHARE MODE`. Sync SQLite uses one immediate transaction. The async face sweeps, records coverage, then sweeps again from where it began.
- `forget` and `verifyForgotten` fail with "not known to cover the log" until coverage is recorded.
- Tests: "indexes a log written before its index, and forgets what it finds there", on PG (both drivers), sync SQLite and every async driver.
  - Each drops the index and coverage tables, seeds through the protected repository, and shows the forget is refused with no marker.
  - After install it asserts the index rows by subject and path, including a `CustomerReferred` in cus-2 (subject different from the aggregate id). The snapshot deletion covers both aggregates (2 on PG), and the verification comes back empty.

#### 2. verify-payload (accepted)
- `eventRemainder` and `snapshotRemainder` (src/privacy/erasure.ts) read the stored values. The substring check is gone.
- Events: the value at each indexed path. A value in the clear is `readable`. A value sealed under a live key is `key-alive`. A value under a key that is not the subject's is `readable`. A sealed value is recognised only by a full `parseProtectedValue` parse.
- Snapshots:
  - Ciphertext under the subject's keys anywhere is `sealed`.
  - Through the source's `snapshots.codec`, any value at the subject's declared fields other than the erased value or null is `readable`.
  - A snapshot with no codec, or one that is not an object, is `unverifiable`.
- `ErasureRemainder` now has a `reason`. Sources are `ErasureSource` (a repository config fits).
- Tests:
  - PG "names an event written in the clear before its source was protected, and a readable snapshot put back": a legacy plaintext event is `readable`, a plaintext Ada snapshot is `readable`, and a `pd1.A256GCM.<keyId>.1.` lookalike is `readable`.
  - Async "names a snapshot put back by hand, sealed or readable" on bun, node, D1 and libSQL.
  - The existing sealed put-back tests now assert `reason: "sealed"`.

#### 3. version-handover (accepted)
- `makePgErasure` admits versions after the first through `makePgProjectionVersions().admit` before it writes, and caches the ones it has seen live, as the bus does.
- Test "feeds a version still building from its projector, and inline once it has gone live" (before and after goLive).
- Partitions: the reader puts `$subject` markers in every partition (`aggregate_type = $subject OR mod(md5…)`). Test "reaches the marker in every partition": the referral sits in another lane than its subject. My first version deadlocked because a gated lane holds the horizon; it now has the referral's lane fall behind across the forget instead.
- Parked retries: new `PgSubscriptionConfig.late` runs after events handled out of place (`retryParked`, `retryDeadLetter`). The projector supplies `forgetAgain`, which re-applies passed markers for the subjects `ProjectionSource.subjectsOf` finds.
  - Test "forgets again what a parked aggregate's retry writes after the marker went by" drives a real `run` with `park: "aggregate"`.

#### 4. pg-transaction-boundary (accepted)
- `forget` fails inside `client.transactionService` before it writes or tells `onForgotten` anything. The test checks no marker, no met entry, the name still loads, and `onForgotten` was not called.
- The erasure is refused unless `SubjectKeyStore.transactionBinding` (new, set by the PG store) is its own `SqlClient`. The keys table must exist.

#### 5. sqlite-suspension (accepted)
- The sync body runs with `runSyncExit`. An `AsyncFiberError` fiber is interrupted, the same discipline as `utils-sqlite/projections.ts`.
- Test: a hook awaits a Deferred and then INSERTs. After release: no hook row, no marker, snapshots intact.

#### 6. sqlite-second-write (accepted)
- New `SubjectKeys.evict` (drop the cached key and notify, no write) replaces the post-commit `keys.destroy` on both SQLite faces.
- Test "forgets in one batch, and writes nothing after it" counts exactly 1 `batch` call on bun, node, D1 and libSQL.

#### 7. reserved-marker (accepted)
- `refuseReservedAggregateType` (any type starting with `$`) is called at every repository and tagged-store constructor (PG 2, SQLite 5). The PG marker now goes in by a raw INSERT.
- `isForgottenMarker` takes only a version-1 `SubjectForgotten` of schema version 1 that names the subject. Anything else in the stream fails the forget and rolls everything back.
- Tests: core unit tests, plus PG and sync "keeps the marker's stream to itself" (repository and tagged refused, a raw foreign row refused, ledger not met, name still loads).

#### 8. unprotected-fence (accepted, the "require protection" option)
- `refuseUnprotectedSources`: an erasure over a source with declared fields and no `protect` is refused where it is made.
- Why not the fence: a fence would have to reach every unprotected writer, and with no key row there is nothing for it to read. The reviewer offered either option. Recorded in task 32.
- Test "refuses to be made over a source with declared fields and no protection". The old test that "names every event of a source with no protection" is removed.

#### 9. restore-evidence (accepted)
- `reapplyErasures` takes `ErasureLedgerEntry { subject, requestedAt?, forgottenAt? }`. The ledger upsert keeps the earlier dates (`least` on PG; `min` with a CASE on SQLite, because SQLite's `min` returns NULL if either side is NULL).
- The `onForgotten` contract is now in the code docs and the README: told after commit, on every forget, with the same entry each time; the sink keys by subject; reconcile from met entries.
- Tests on PG and async SQLite: restore from before the request, then reapply. The ledger holds the original requestedAt and forgottenAt, and the three tellings are identical.

#### 10. d1-put-back (accepted)
- Covered by the async put-back test in note 2 (D1 included).

#### Docs
- README "Forgetting a subject": what it asks of the application (protection, coverage, the reserved stream, a transaction of its own); building versions, partitions and parked retries; evidence reasons; the `onForgotten` delivery contract; reapply dates.
- Task 32's decisions are updated, citing each review note.
- examples/pg-forget passes its source with the snapshot codec to install and erasure.

#### Commands run (all green at the end)
- `bun run lint` (exit 0), `bun run typecheck` (exit 0), `bun test test/boundaries.test.ts` (11 pass).
- `bun test test/privacy-pg/erasure.test.ts`: 40 pass (20 tests on each driver).
- `bun test test/privacy-sqlite/erasure.test.ts test/core/forget.test.ts`: 57 pass.
- `bun test test/examples.test.ts`, whole: 24 pass.
- Non-PG focused set: test/core, test/privacy, test/privacy-sqlite, test/eventstore-sqlite/{encrypted,encrypted-async,tagged-encrypted,tagged-encrypted-async}, test/integrity-sqlite, test/boundaries: 585 pass.
- PG focused set: test/contracts/postgres, test/distributed-pg/process, test/eventstore-pg/{reader,horizon,payload,tagged-encrypted}, test/utils-pg, test/monolith-pg/telemetry, test/integrity-pg, test/privacy-pg: 250 pass.
- `FRAMEWORK_PG_DRIVER=bun` over reader, subscription, projections, process, privacy-pg/store and contracts/postgres: 83 pass.
- First runs failed and were fixed:
  - PG erasure: 4 failures. On bun, `${json}::jsonb` bound a JSON string, so the classifier walked past it; the tests now use `::text::jsonb` and non-object snapshots count as `unverifiable`. The partition test deadlocked on the horizon (my test design).
  - The SQLite suite was green on its first run.

#### Mutation checks (each reverted; the files are byte-identical after)
I ran a temp script in $TMPDIR that backs up the file, applies a perl mutation, runs the named test and restores the file. Every one of these made its test fail on every driver: interrupt removed; evict changed back to destroy; marker check bypassed (PG and SQLite); coverage check bypassed (PG and SQLite); backfill emptied; partition broadcast removed; admission bypassed; outer-transaction check removed; binding check removed; legacy event not classified; ledger dates not kept (PG and SQLite); readable snapshot not reported; unprotected refusal removed; `late: forgetAgain` removed.

#### Searches for what the change alters
- `grep -rln "partition" test`
- `grep -rln "retryParked\|retryDeadLetter\|makePgSubscription" test`
- `grep -rln "SubjectKeyStore\|layerSubjectKeys\|layerPgSubjectKeys\|layerSqlite.*SubjectKeys\|subject-keys-suite" test`
- `grep -rln "projectionSource\|defineProjection" test/core`
- `grep -rn 'aggregateType: "\$' src test examples` (only the new tests)
- `grep -rn "installPgErasure\|installSqliteErasure\|installSqliteAsyncErasure" src test examples` (callers updated)

#### Evidence for load-bearing claims
- Effect exposes the transaction service: `grep -n "transactionService" node_modules/effect/dist/sql/SqlClient.d.ts` → line 40, `readonly transactionService: Context.Service<TransactionConnection, …>`. utils-pg/projections.ts:271 already refuses goLive with it.
- `open` reads the key row before the cache on every call, so a retry after forget decodes erased values: `grep -n "const row = yield\* store.byKeyId(keyId, version)" src/privacy/keys.ts` → inside `open`, before `cached(row)`.
- Parked and dead-letter retries take the checkpoint lock a batch takes: `grep -n "claimWaiting(name)" src/utils-pg/subscription.ts` → in both retryDeadLetter and retryParked.

Nothing is filed abroad.
Done by do#3: ## Do#3 on framework:32: answers to review#2's three notes, plus the dead-letter test, in one commit

7d5f614 fix: answer review on forget: coverage by source and declarations, markers in one lane for a process manager, and an install that sweeps on

I checked all three notes against the code and accepted them.

#### coverage-scope (accepted)
- `<events>_subjects_coverage` now holds one row per (aggregate_type, fingerprint), plus `swept_through`. The fingerprint (`coverageFingerprint`, src/privacy/erasure.ts) is the source's schemaVersion and the sorted (event, path, subject) of each declared field.
- `forget` and `verifyForgotten` fail with "not known to cover the log for <types> under its current declarations" for any declared source in the erasure's `sources` that has no row under its current fingerprint (`uncoveredTypes`). This covers both PROBE-A and the declaration-change case.
- Install (PG, sync SQLite, async):
  - A source with no row under its fingerprint is swept whole, with an upsert (`ON CONFLICT (event_id, subject) DO UPDATE SET paths`).
  - A covered source has the unindexed events past `swept_through` swept on every run.
- Upcasting:
  - The sweep upcasts an event stored at an older schema version through the source's upcasters before it reads the declarations (`storedEventSubjects`). An event no upcaster brings up fails the install ("refuse coverage for events it cannot index").
  - `verifyForgotten` reads the indexed paths on the upcast payload (`storedEventRemainder`), and says `unverifiable` when the upcast fails.
- PROBE-B, the node that writes with nothing declared: the next install indexes what it wrote, and `verifyForgotten` then names the event `readable`. Writes after the last install are still not found until the next one. That is documented and listed as a gap.

#### partition-process-manager (accepted, first option)
- New `EventFilter.markersInEveryPartition`, kept with the checkpoint's filter (checkpoints.ts `filterJson`). Only `makePgProjector` sets it.
- A process manager keeps the hash partition, so the marker falls in its subject's lane only.

#### async-install-remedy (accepted, the reviewer's suggestion)
- Each run reads the position before it sweeps, records it, sweeps once more past it for unindexed events, and records the new position. The next run sweeps on from there.
- The `installSqliteAsyncErasure` doc, the README and task 32 now describe exactly that, and name what is left for the next run.

#### Also from review#2
- The dead-letter retry is now a test of its own. The parked-retry test is parameterised over `park: "aggregate"` and `park: "event"` (`retryDeadLetter`).
- The README gives the install cost figure, attributed to review#2's measurement at 7be328b.

#### Tests
Written test-first.
- New PG tests, run on effect and bun: 4 new, plus the dead-letter variant. All 8 PG failures before the fix were for the expected reasons: forget was not refused, there was no re-index, and the marker was handled in lanes [0,1].
  - "refuses to forget over a source the index was not swept for, until it is"
  - "sweeps a source again when its declarations change, reading old events through its upcasters". This includes an install with `upcasters: {}` failing, index paths `[name,email,since]`/`[contactEmail]`, and a hand-written v1 plaintext event named `readable` after a re-install.
  - "indexes, when installed again, what a node still writing without the declarations left" (PROBE-B)
  - "tells a partitioned process manager once, in the subject's own lane". It empties `effect_queue` between the lanes, as PROBE-E did.
- SQLite:
  - The first three, on sync bun:sqlite and node:sqlite.
  - "refuses to forget over a source…" and "indexes, when installed again, what a writer that had not seen the index left", on async bun, node, D1 and libSQL.
  - I wrote these after the code, so I ran them in a scratch worktree at the unchanged HEAD 7be328b with only the test files copied in: the 14 new ones fail and the 50 old ones pass.
- `test/support/customer.ts` gains `CustomerEventUndeclaredCodec` (the app before `personal()`).

#### Mutation checks
I reverted each one; `git diff` was clean after.
- `markersInEveryPartition: false` in the projector: "reaches the marker in every partition" fails on both drivers.
- The upcast skipped in `storedEventRemainder`: the upcaster test fails on PG ×2 and sync ×2.
- `late: forgetAgain` removed: the parked and dead-letter tests fail, 4 of 4.

#### Commands run (all green at the end)
- `bun run lint`: exit 0. The first run flagged 4 padding errors and `no-unmodified-loop-condition`; `bun run fix` and a refactor fixed them.
- `bun run typecheck`: exit 0.
- `bun test test/privacy-pg/erasure.test.ts`: 50 pass.
- `bun test test/privacy-sqlite/erasure.test.ts test/core/forget.test.ts`: 71 pass.
- `bun test test/boundaries.test.ts`: 11 pass.
- `bun test test/examples.test.ts`, whole: 24 pass.
- `bun test test/eventstore-pg/reader.test.ts test/utils-pg test/distributed-pg/process.test.ts test/contracts/postgres.test.ts`: 94 pass.
- `FRAMEWORK_PG_DRIVER=bun bun test test/eventstore-pg/reader.test.ts test/utils-pg/{subscription,status,projections}.test.ts test/distributed-pg/process.test.ts`: 73 pass.
- `bun test test/privacy test/privacy-sqlite test/core test/privacy-pg`: 431 pass.

#### Searches for what the change alters
- `grep -rn "subjects_coverage\|SubjectsCoverage" src test examples`: only the erasure modules and the erasure tests' DROPs.
- `grep -rln "installPgErasure\|installSqliteErasure\|installSqliteAsyncErasure\|EventFilter" test examples src`: the PG and SQLite erasure tests, examples/pg-forget, examples/pg-distributed, reader, checkpoints, subscription, partitions, the contracts test and the process test. I ran the tests among them.
- `grep -rln '"partition"\|filter:.*partition' test`: the stored filter JSON is pinned nowhere. Its shape only gains a key for projector partitions.

#### Evidence for load-bearing claims
- The stored filter is read back whole as an `EventFilter`: `grep -n "JSON.parse(row.filter) as EventFilter" src/eventstore-pg/checkpoints.ts` → line 134.
- A process manager passes only its partition, never the new flag: `grep -n "partition: config.partition" src/distributed-pg/process-manager.ts` → line 223.
- `upcast` is a pure, synchronous JSON→JSON walk that fails on a gap: `grep -n "No upcaster registered" src/core/stored.ts` → line 75.

Nothing is filed abroad.
Done by resolve#1: ## Resolve#1: replayed onto 4bec82c, conflicts resolved, no rebase in progress

Replayed with `git rebase --onto 4bec82c449a7 4e4c4c998b7a` (rebase.fork). The rebase finished with no rebase in progress; the head is now f4ed62b.

#### Textual conflicts: every one kept both sides
Each side added one line or one section in the same place.
- src/core/index.ts: `./access` (base) and `./forget` (run).
- src/privacy/index.ts: `./access` and `./erasure`.
- src/privacy-sqlite/index.ts (a conflict in the second commit): `./access` and `./erasure`.
- README.md (a conflict in the fourth commit): the base's "Recording who read protected data" section and this run's "Forgetting a subject" section, in that order.
- The other three commits replayed cleanly.

#### Semantic conflicts, fixed in one new commit (f4ed62b)
- The base's new test/privacy-pg/access.test.ts and test/privacy-sqlite/access.test.ts define an `emails` projection over the declared Customer source with no `forget`. This run's refusal threw at module load, so 2 files errored: "Projection emails reads Customer, which declares personal fields…". The handler keeps nothing, so both now say `forget: "nothing to do"`.
- Task id clash: the base filed framework:48 (sealing the access record, cited by number in done task 43) and 49 (the DO flake). This run's scrub task, also 48, is renamed to 50: the file, its todo/TODO.md entry, and task 32's "task 50 carries it". `todo list` shows 48, 49 and 50 as distinct tasks.

#### Checks, all at f4ed62b
- `bun run lint`: exit 0.
- `bun run typecheck`: exit 0.
- Access, erasure and boundaries files (test/privacy/access, privacy-pg/access, privacy-sqlite/access, core/forget, privacy-pg/erasure, privacy-sqlite/erasure, boundaries): 173 pass, 0 fail. Before the fix: 135 pass, 2 fail, 2 errors.
- `bun test test/examples.test.ts`, whole: 26 pass. That includes the base's pg-access example.
- Files both sides changed: test/core, test/privacy, test/privacy-sqlite, test/eventstore-sqlite, eventstore-pg/{repository,payload}, utils-pg/projections, monolith-pg/bus: 834 pass, 0 fail.

#### Searches
- `comm -12` over the files each side changed against the fork: core/projection.ts, eventstore-pg/repository.ts, eventstore-sqlite/index.ts, privacy/keys.ts, the index files, README, examples, TODO.md. The tests run above cover them.
- `grep -rln defineProjection` over the base's changed files: only the two access tests and README.md, which is prose.
- `ls -R todo | grep -oE '^[0-9]+'` for task ids, and `grep -rnE 'framework:48|task 48'` for references to them.
Review: approved (5/5)
Review#3 of framework:32 at 9e20ae757feb6abb257dd150b2fe3497a0ce7 against 4e4c4c998b7a50cdf974e565487d2fe3497a0ce7. Approved. All three review#2 findings are fixed and pinned, and every earlier finding stays fixed.

Review#2 findings, all fixed
- coverage-scope: fixed. `<events>_subjects_coverage` now holds one row per (aggregate_type, fingerprint) with `swept_through` (privacy-pg/erasure.ts:105, privacy-sqlite/erasure.ts:110). `forget` and `verifyForgotten` refuse with "not known to cover the log for ..." for any declared source without a row under its current fingerprint (`uncoveredTypes`, src/privacy/erasure.ts:552). Install sweeps such a source whole, upcasting older-schema events through the source's upcasters and failing the install for one nothing brings up; already-covered sources get only the unindexed events past their position swept on every run. Pinned on PG by "refuses to forget over a source the index was not swept for, until it is", "sweeps a source again when its declarations change, reading old events through its upcasters" (includes the failed-upcaster install case and the hand-written v1 plaintext event named `readable`), and "indexes, when installed again, what a node still writing without the declarations left"; the first two also on sync bun:sqlite/node:sqlite, all three on async bun/node/D1/libSQL.
- partition-process-manager: fixed with review#2's first option. `EventFilter.markersInEveryPartition` (eventstore-pg/reader.ts:68) puts the marker in every partition only when true; only the projector sets it (utils-pg/projections.ts:226) and the flag travels with the stored checkpoint filter (checkpoints.ts:144-145). A process manager keeps the hash partition, so the marker falls in its subject's lane only. Pinned by "tells a partitioned process manager once, in the subject's own lane", which empties `effect_queue` between lanes exactly as the old probe did and asserts `reactions` equals the single hashed lane. Reversal in a scratch worktree: `markersInEveryPartition: false` fails "reaches the marker in every partition" on both drivers (2 fail).
- async-install-remedy: fixed as suggested. Every async install reads the position, sweeps, records, sweeps once more past it for unindexed rows, and records again (privacy-sqlite/erasure.ts:311ff). The doc comment, README ("run it at every deploy ... until then it is not found") and task 32's decision now name the remaining gap: a writer that commits after the second sweep is left for the next run. The old false sentence is gone.

Earlier findings: still fixed (spot-checked the mechanisms — version admission, transaction refusal, evict-not-destroy, reserved `$` stream, unprotected-source refusal, ledger date keeping — and the tests that pin them all pass in the runs below). The dead-letter retry is now its own parameterised test beside the parked-aggregate one.

Brief's required cases, each pinned
- Load erased / snapshot gone / append refused / other subject whole: PG, sync and async "erases the snapshot, refuses an append and leaves another subject whole".
- Paused projector, then rebuild: PG and async "leaves no value in a read model whose projector decoded the last event before the key went, and none after a rebuild"; sync "leaves no value in a read model behind a checkpoint, and none after a rebuild".
- Three nodes: PG and async "refuses an append on every node, whatever key each holds in memory" (sync stays single-node, as before).
- Forget twice, one marker: PG "appends one marker however often it runs, and the ledger keeps the first date"; async "appends one marker when two forgets race"; inside the sync erase test.
- Process manager answers once: PG "tells a process manager once, which answers with one command" plus the new partitioned one-lane test.
- verifyForgotten empty, names a put-back: PG "verifies nothing remains, and names a snapshot put back by hand" and the legacy-plaintext/readable-snapshot test; sync combined test; async "names a snapshot put back by hand, sealed or readable" incl. D1.
- Drivers: effect and bun PG drivers, sync bun:sqlite and node:sqlite, async bun/node/D1/libSQL — all in the runs below.

What to build: forget (done), no way back in (done for protected sources; unprotected declared sources refused at construction, the option review#1 offered), projections follow the log incl. inline/checkpoint/rebuild/versions/partitions/parked and dead-letter retries (done), process managers (done, one lane), ledger with ages and restore reapply (done), scrub (pushed back to filed task 48, which exists in todo/retention-and-privacy), verifyForgotten over stored values (done; queue rows belong to task 34), one transaction / one batch (done).

Comments: task 32's file has no Comments section (grep -c -i comment returns 0) — checked, not assumed. Task 34 holds one comment by @agent deferring queued-command `remaining`/deletion to task 34 once messages are indexed by subject; pushed back with reason (that task owns the subject index for the queue).

Implementer's gaps: dead-letter test added (closed); concurrent promotion pinned by versions tests (pushed back, reason stands); SQLite binding documented beside the events file (pushed back, reason stands); install cost figure attributed to 7be328b in the README (pushed back, no action asked); writes landing after the last install are documented as found by the next run with the run-at-every-deploy remedy (accepted limitation, named in README, code docs and task 32); `bun run check` discharged by the check stage (check.command `bun run check` passed at 7d5f614; check#4 passed).

Linter/commits/proof: `bun run lint` 0 warnings 0 errors (base 0); `git diff --check` clean. Seven commits, all project-style subjects, authored lemol, none with a `nzila: ` subject; base is in ancestry. Tests sit in the mirrored test/core, test/privacy-pg, test/privacy-sqlite paths.

Runs observed this round: test/core/forget.test.ts 7 pass; test/privacy-sqlite/erasure.test.ts 64 pass; test/privacy-pg/erasure.test.ts 50 pass; test/examples.test.ts -t pg-forget 2 pass; test/boundaries.test.ts 11 pass; `bun run lint` clean. Worktree clean, scratch removed.


Citations that do not open (the verdict stands; a finding may still be right):
- `privacy-pg/erasure.ts:105` path does not exist
- `privacy-sqlite/erasure.ts:110` path does not exist
- `eventstore-pg/reader.ts:68` path does not exist
- `utils-pg/projections.ts:226` path does not exist
- `privacy-sqlite/erasure.ts:311` path does not exist

run 01M9EQFZVD3F7KHMTGQZWXXGDC
