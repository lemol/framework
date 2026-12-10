---
title: Forgetting a subject is an event in the log, and every consumer follows it
depends_on: [30, 31]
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
- `scrub: true` waits for the rewrite of stored payloads; until that lands `forget` has no `scrub` option, and task 48 carries it.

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

