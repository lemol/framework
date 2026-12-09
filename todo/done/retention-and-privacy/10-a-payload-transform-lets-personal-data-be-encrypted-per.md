---
title: A payload transform lets personal data be encrypted per subject and forgotten
group: Retention and privacy
completed_at: 2026-12-09T16:05:50Z
outcome: completed
---
**Why.** An event log is immutable, so personal data is erased by losing the key that reads it. Patchlevel and Rails Event Store do this at the serializer; Marten and EventSourcingDB leave key management to the application. Here a repository encodes through a `Schema.Codec` and decodes with `Schema.decodeUnknownResult` — synchronous and pure, so it cannot fetch a key.

This is the seam the protections filed after it plug into: field encryption under a subject's key, values kept apart from the log, the subject index. It is built for them as much as for an application's own transform, which is why it is given the event's id, may write beside the event, and decodes many events at once.

**What to build.**
- An optional payload transform on a repository's config, on a tagged event store's and on `EventSource`: `encode` after the codec, `decode` before the upcasters, each given the aggregate type, the aggregate id, the event type, the schema version and the event's id, each an `Effect`. The repository mints the id before it encodes, so a transform can bind what it writes to the event.
- `decode` may answer that the subject is forgotten. `load` then fails with a typed error; a projection skips the event. A transform that erases field by field never gives that answer: it hands back a payload with erased values in place, and nothing fails.
- **Writing beside the event.** `encode` may have rows of its own to store with the event — a key, a value kept apart, an index row. On Postgres it runs in the append's transaction and writes them itself. On an asynchronous SQLite there is no transaction to run in: there `encode` answers with the payload and the statements to add to the batch.
- **Many at once.** `decodeMany` is optional and is given every event of a load or of a reader's page, so a transform that looks something up does it with one query. Without it, `decode` runs per event.
- Snapshots go through the same transform. A snapshot holds decoded state, so without this a forgotten subject stays readable in the snapshots table.
- On synchronous SQLite a transaction cannot wait for an `Effect`: there the transform has to be synchronous, with keys read in the transaction. Say so in the types.

**Tests first.**
- With a key table in the same database: after the key's row is deleted, the subject's events and snapshot cannot be read, other aggregates are unaffected, and a rebuild leaves the subject out of the read model.
- Upcasters still run on a decrypted payload.
- A transform's own row commits with the event and is absent after a failed append, on Postgres, and in the same batch on D1.
- A load of five hundred events calls `decodeMany` once.
- On Postgres, SQLite and D1.

**Example.** The shape intended; names may change in the building.

```ts
const CustomerRepositoryLive = Layer.effect(
	CustomerRepository,
	makePgRepository({
		...customerSource,
		evolve,
		initial,
		payload: {
			// One key per customer, kept in a table of the application's.
			encode: (json, { aggregateId }) => encryptFor(aggregateId, json),
			// Resolves to `forgotten` when the key is gone.
			decode: (json, { aggregateId }) => decryptFor(aggregateId, json),
		},
	}),
);

// Forgetting a customer rewrites no event:
yield* sql`DELETE FROM subject_keys WHERE subject = ${customerId}`;
```

Ship it as `examples/pg-forget/main.ts`, on WebCrypto AES-GCM: two customers with snapshots and a read model, one forgotten by deleting its key, then a check that its events and snapshot can no longer be read, that a rebuild leaves it out, and that the other customer is untouched.

**Docs.** README; and what stays the application's job — read models and anything already sent elsewhere hold their own copies.

**Done when.** A subject can be forgotten by deleting one key, with no event rewritten, and `bun run check` passes.

**Out of scope.** Key management or a KMS client; choosing which fields are personal; rewriting stored events. Each has a task of its own after this one.

## Comments

### @agent at 2026-12-09 16:05:50 +00:00

Done in 4 slices (split by the splitter, split#1):
- pg       Payload transforms in the core and PostgreSQL stores          landed c94fc52
- sqlite   Payload transforms for synchronous SQLite                     landed 8ff1035
- d1       Payload transforms for asynchronous SQLite and D1             landed 94ad81c
- example  Demonstrate forgetting with PostgreSQL and document the seam  this change

run 01M9DKVW8VT4YSGA3V51FMD60W
