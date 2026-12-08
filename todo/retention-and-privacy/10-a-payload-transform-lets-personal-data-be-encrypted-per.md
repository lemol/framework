---
title: A payload transform lets personal data be encrypted per subject and forgotten
---
**Why.** An event log is immutable, so personal data is erased by losing the key that reads it. Patchlevel and Rails Event Store do this at the serializer; Marten and EventSourcingDB leave key management to the application. Here a repository encodes through a `Schema.Codec` and decodes with `Schema.decodeUnknownResult` — synchronous and pure, so it cannot fetch a key.

**What to build.**
- An optional payload transform on a repository's config and on `EventSource`: `encode` after the codec, `decode` before the upcasters, each given the aggregate type, the aggregate id and the event type, each an `Effect`.
- `decode` may answer that the subject is forgotten. `load` then fails with a typed error; a projection skips the event.
- Snapshots go through the same transform. A snapshot holds decoded state, so without this a forgotten subject stays readable in the snapshots table.
- On synchronous SQLite a transaction cannot wait for an `Effect`: there the transform has to be synchronous, with keys loaded before the transaction. Say so in the types.

**Tests first.**
- With a key table in the same database: after the key's row is deleted, the subject's events and snapshot cannot be read, other aggregates are unaffected, and a rebuild leaves the subject out of the read model.
- Upcasters still run on a decrypted payload.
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

**Out of scope.** Key management or a KMS client; choosing which fields are personal; rewriting stored events.
