---
title: "A test can show a subject is gone: nothing the framework stores still holds
  their values"
depends_on: [32]
---
**Why.** "The subject is forgotten" is a claim about every table at once, and the one that was missed is the one that matters: a snapshot, a parked aggregate's error, a failed command. An application should be able to state the claim in a test and have it checked against the database, not against what the code meant to do. The same check, run before erasure, shows that a declared field never reached the log in the clear.

**What to build.**
- **`findValues(needles)`,** for each store: looks for each string in everything the framework stores — event payloads and metadata, aggregate ids, tags, snapshots, the values table, queue elements and their failures, idempotency keys and results, dead letters, parked aggregates, checkpoints' last errors, the rewrite and access records — and in tables the caller adds, such as its read models. It answers with where each was found: table, column, row key.
- It looks through what would hide a value by accident: JSON escapes, and a value split across a JSON string's `\u` sequences.
- **A conformance suite,** as SQLite drivers have one: given a source with declared fields and its wiring, it appends, snapshots, projects, queues, fails a handler, then forgets, and asserts `findValues` is empty at the end and that no declared value was in the events table at any point. An application runs it over its own model.
- **In `@lemol/framework/testing`,** which imports nothing but `core`: subject keys held in memory with fixed bytes, so a spec over a protected model needs no store, and `specify` unchanged for a model with declarations.

**Decide first.**
- Where the scan lives. `testing` knows no store; the scan needs one per store, so it belongs with each store's privacy module, and the suite beside it.
- Whether the scan is also offered for production, over a sample, as a check an operator runs after an erasure. It reads every row it is pointed at.

Record the choices in this task before building.

**Tests first.**
- A value planted in each table in turn is found there, by name.
- A value stored only as ciphertext or as a reference is not found.
- The suite passes on the bank example with a declared holder name, and fails, naming the table, when the projection's `forget` is removed.
- On both Postgres drivers, on SQLite and on D1.

**Example.** The shape intended; names may change in the building.

```ts
test("a forgotten customer is gone", async () => {
	await run(register("cus-1", "Ada Lovelace", "ada@example.org"));
	await run(forget("cus-1", { reason: "test" }));

	const found = await run(
		findValues(["Ada Lovelace", "ada@example.org"], {
			alsoIn: ["customers", "mailing_list"],
		}),
	);

	expect(found).toEqual([]);
});

// When it fails:
// [{ value: "Ada Lovelace", table: "subscription_parked_aggregates",
//    column: "error", key: { subscription: "mailing_list", aggregateId: "cus-1" } }]
```

Use it in every example that forgets a subject, in place of checks written by hand.

**Docs.** README, under "Testing a domain": the scan, the suite, and that a scan proves the absence of the strings it was given, not of personal data.

**Done when.** An application can assert in one line that nothing the framework stores still holds a subject's values, and `bun run check` passes.

**Out of scope.** Detecting personal data nobody declared; scanning backups, logs or other systems.
