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

## Decisions (recorded 2026-12-10, before building)

- **The scan lives with each store's privacy module; the matching in
  `privacy`.** What a value looks like once stored (a JSON string's escapes,
  `\u` sequences, a JSON string holding JSON) knows no store, so the search
  of one cell, `FoundValue` and `findInText` go in `src/privacy/find-values.ts`.
  Reading the tables is per store: `findPgValues` in `privacy-pg`,
  `findSqliteValues` and `findSqliteAsyncValues` (D1, libSQL) in
  `privacy-sqlite`, after the `makeSqliteErasure` / `makeSqliteAsyncErasure`
  naming. The conformance suite imports `bun:test`, as
  `eventstore-sqlite/contract` does, so it is a subpath of its own beside
  each scan (`privacy-pg/forget-suite`, `privacy-sqlite/forget-suite`) and
  never loaded by the modules' main entry points.
- **The scan reads every table of the database, found in its catalog, not
  a list.** A list of the framework's tables would miss a table renamed in
  options, one added later, and the application's read models unless the
  caller remembers them; the catalog has them all. Postgres reads the
  tables of `current_schema()` (the schema the client is on), SQLite those
  of `main` but its own `sqlite_*` and D1's `_cf_*`. `tables` narrows it to
  some and `except` leaves some out; the example's `alsoIn` is not needed.
  Every column is read, as text: Postgres casts each to `text`, and a
  `bytea` or `BLOB` is read as UTF-8, so a value written in bytes in the
  clear is found and ciphertext is not.
- **A row is named by its primary key**, or by `ctid` on Postgres and
  `rowid` on SQLite when it has none.
- **A match is a substring, case and all, after decoding JSON escapes**
  (repeatedly, so a JSON string inside a JSON string is decoded too). A
  short value can turn up by chance in ciphertext; the README says so, and
  the examples look for whole names and addresses.
- **It is offered for production, exhaustive, never over a sample.** A
  sample cannot show that one subject's rows are clean: the row that still
  holds them is the one it skipped. So it is exported from the privacy
  modules, not from `testing`, reads every row of every table it is pointed
  at (Postgres in pages of 1000 by `ctid`, no lock and no snapshot across
  pages), and the README says an operator narrows it with `tables` and runs
  it off-peak.
- **The suite is an Effect check and a `bun:test` wrapper.**
  `checkForgotten` runs the steps the application gives (append, snapshot,
  project, queue, fail a handler: the suite cannot invent them for a model
  it does not know), scans the events table after each, forgets, scans
  everything, and returns what it found; `runPgForgetSuite` /
  `runSqliteForgetSuite` register the tests. The check is what a test of
  the suite itself calls, to see it fail.
- **`testing` gets `makeMemorySubjectKeys`**, built from core's types only:
  an object of `SubjectKeys`'s shape, with fixed key bytes, that a test
  provides with `Layer.succeed(SubjectKeys, makeMemorySubjectKeys())`.
  `testing` cannot name the `SubjectKeys` service, which lives in `privacy`,
  without breaking "testing imports nothing but core".

## Decisions revised after review#1 (2026-12-10)

- **Postgres reads in one read-only `REPEATABLE READ` transaction, a cursor
  per relation**, in place of pages by `ctid`, which re-sorted the heap for
  every page and had no snapshot across tables. Inside a caller's
  transaction it reads in that one. Relations are `r`, `m` and leaf
  partitions, read `FROM ONLY` by schema-qualified name; `tables` naming a
  parent (through `pg_inherits`) selects its partitions and children.
- **A selector that names no table fails the scan**, on both stores, so a
  misspelt `eventsTable` cannot read as clean.
- **SQLite reads `table_xinfo` of `main`**, generated columns included, and
  each number as SQLite's text, so D1 integers past 2^53 are exact. It
  leaves out D1's `_cf_KV` and `_cf_METADATA` only (D1 refuses to create any
  other `_cf_` table). SQLite keeps no snapshot across tables; the README
  says an absence there holds for a database nothing writes to meanwhile.
- **The suite asks for evidence, not plaintext.** The guard that failed a
  scenario writing no value in the clear is gone; `heldIn` names places
  that must hold one before the forget, and each step fails when it did not
  do its part. The log is scanned before the steps, after each, after
  `forget` and after `settle`; `eventsTable` may list several tables.
- **Memory keys follow the stored service** except where they hold no rows:
  unknown key ids and versions past the held one fail, expiry destroys,
  and an instance that has not seen a subject opens any version of its id.
  `testing` imports `storageError` from `core` for the unknown-key failure.
- **The D1 example scans from the test, not through a Worker route:** a
  scan of every table is for a test or an operator, never a request.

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
