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

