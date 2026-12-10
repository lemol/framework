---
title: "A test can show a subject is gone: nothing the framework stores still holds
  their values"
depends_on: [32]
group: Retention and privacy
completed_at: 2026-12-10T15:17:13Z
outcome: completed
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

## Decisions revised after review#2 (2026-12-10)

- **Postgres reads a table's partitions and children wherever they are.**
  The catalog takes the relations of `current_schema()` and every
  descendant of one of them, in any schema; one elsewhere is named
  `schema.table`. Ancestors are matched by identity, so only ancestors in
  the schema select (a same-named parent elsewhere selects nothing here).
- **Postgres refuses a table row-level security filters.** A selected
  table for which `row_security_active` is true for the client's role
  fails the scan, naming it: those rows would read as clean. Observed on
  PostgreSQL 16.16 with `SET LOCAL ROLE pg_read_all_data` over a table
  with RLS enabled and no policy.
- **Inside a caller's transaction the scan sees what that transaction
  sees**: the README and the doc comment say that under `READ COMMITTED`
  each table is read as of its own moment.
- **SQLite reads its catalog from `pragma_table_list`**, which
  `pragma_table_xinfo` joins: tables and the shadow tables a virtual table
  keeps its rows in. A virtual table's name selects its shadow tables
  (`<name>_*` of type `shadow`). `pragma_table_list` was run on bun:sqlite,
  node:sqlite, D1 (Miniflare) and libSQL and lists an FTS5 table as
  `virtual` and its five tables as `shadow` on each.
- **Tables a platform reserves are the driver's to name.**
  `SqliteAsyncDatabase.reservedTables`, optional, is set by
  `makeD1Database` to `_cf_KV` and `_cf_METADATA`; on any other driver an
  application table of that name is read.
- **SQLite text and blobs come over as `hex()`, with `typeof()`,** and are
  decoded to bytes then read as UTF-8: libSQL's client cut text at a NUL,
  and a byte-order mark was decoded away. The decoder keeps a BOM
  (`ignoreBOM: true`) in `privacy` too.
- **Row keys are lossless.** A binary key is hex: `\x80` on Postgres,
  `x'80'` on SQLite. SQLite's rowid is read as `CAST(... AS TEXT)`, through
  the first of `rowid`, `_rowid_`, `oid` no column hides, compared without
  case, and the key is labelled with that name. A row whose primary key has
  a NULL in it is named by its rowid.
- **Escape decoding is bounded at 64 rounds.** JSON nested in JSON at least
  doubles its backslashes a level, so no real cell reaches it; a cell still
  unfolding after 64 rounds fails the scan with `EscapesTooDeep`, naming
  table, column and key, instead of costing a pass a level.
- **No spread over hits.** `findInRow` appends into the caller's array, and
  `appendAll` replaces every `push(...)` on the scan's and the suite's
  paths; 750,000 hits in one table are returned on both Postgres drivers.
- **The suite refuses a scenario that proves nothing** before any step
  runs: `eventsTable: []`, no `values`, or an empty value, with
  `InvalidForgetScenario`.
- **Memory keys match the stored service on the two cases found**: a key
  minted past its `expiresAt` is handed back and destroyed on next use, and
  after a destroy a version past the last one given is a `StorageError`,
  not `SubjectForgotten`. A test runs the same calls on the stored SQLite
  service and on the memory keys and compares.
- **pg-retention scans** every customer's whole name and email after
  registration, while the hold stands and after release. The source is
  `encrypted()`, so none is ever in the clear; the hold's reason, which is,
  is found each time as the positive control.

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

## Comments

### @agent at 2026-12-10 15:17:13 +00:00

Done: framework:40: findValues, the forget conformance suite, and memory subject keys.

Decisions are recorded in the task file (commit 97b6d36), before any code:
- Where it lives: the matching, which knows no store, is in `privacy` (`src/privacy/find-values.ts`, `forget-check.ts`). The scans are `findPgValues` in privacy-pg and `findSqliteValues` / `findSqliteAsyncValues` in privacy-sqlite. The bun:test suites are separate subpaths: `privacy-pg/forget-suite` and `privacy-sqlite/forget-suite`, built like `eventstore-sqlite/contract`.
- Which tables: every table the catalog lists (pg `current_schema()`; SQLite main, minus `sqlite_*` and D1's `_cf_*`), instead of a fixed list, so tables with renamed names and read models are covered. `tables` narrows the scan and `except` leaves tables out; `alsoIn` became unnecessary.
- Columns: every column is read as text, and bytea/BLOB as UTF-8. A row is named by its primary key, or by ctid/rowid when it has none.
- Matching: substring, case-sensitive, also after decoding JSON escapes repeatedly (`\"`, `\u` splits, surrogate pairs, JSON inside a JSON string).
- Production: offered, but never over a sample (a sample proves nothing about one subject's rows). It is exhaustive and paged by ctid on pg; the README says to narrow it with `tables`.
- testing: `makeMemorySubjectKeys` has the shape of `SubjectKeys` and is built from effect only. It cannot name privacy's service tag without breaking the "testing imports nothing but core" boundary, so the caller wraps it: `Layer.succeed(SubjectKeys, makeMemorySubjectKeys())`.

Built, test first (each test watched failing on a missing export first):
- test/privacy/find-values.test.ts: escapes, `\u` splits, surrogates, nested JSON, and the cell types drivers return. Bun's String.raw turns a literal emoji into `\u{...}` and the Write tool decoded my `\u` escapes, so the fixtures are built with explicit backslashes; I checked the bytes with od.
- test/privacy-pg/find-values.test.ts, run on both drivers (default effect, and FRAMEWORK_PG_DRIVER=bun):
  - Installs every pg schema (28 tables) and asserts the task's tables are present.
  - Plants a distinct value in each text, json, bytea and text[] column of every table, one new row each (some tables are append-only), and asserts it is found there and only there.
  - Also covers: key by primary key and by ctid, `except`, paging across 2500 rows, and ciphertext and references not found.
- test/privacy-sqlite/find-values.test.ts: the same planting over every SQLite schema on bun:sqlite, node:sqlite, Cloudflare D1 (Miniflare) and libSQL, the rowid key, and the synchronous scan on bun and node.
- Suite: `checkForgotten` (store-free, in privacy) runs the steps and scans the events table after each, then scans everything before forget, forgets, runs `settle`, and scans again.
  - `eventsProblems` / `remainingProblems` / `assertForgotten` (throws `SubjectNotForgotten`) report the problems; the suite also fails when the steps put the values in no table at all, since a clean scan would then prove nothing.
  - Wrappers: `runPgForgetSuite`, `runSqliteForgetSuite`, `runSqliteAsyncForgetSuite`, `checkPg/Sqlite/SqliteAsyncForgotten`.
- Bank tests:
  - test/privacy-pg/forget-suite.test.ts, on both drivers. The suite passes on the bank with the holder sealed (`encrypted()`) and failures kept `"safe"`. With the projection's forget removed, the report is exactly `[{account_balances, owner, {id: acc-1}}]` and `assertForgotten` throws naming it. With `failureText: "full"` the suite finds the holder in `subscription_parked_aggregates.error`, keyed by subscription, aggregate_type and aggregate_id: the task's motivating case.
  - test/privacy-sqlite/forget-suite.test.ts: the same pass/fail on bun, node, D1 and libSQL, plus the synchronous-scan suite on bun and node.
  - `examples/bank/balances-{pg,sqlite}.ts` gained `balancesOver(source)`; `balances` is unchanged. This was needed because a projection over the bank's unprotected source wrote the ciphertext token into the read model.
- test/testing/memory-subject-keys.test.ts:
  - A protected projection is applied with memory keys and no store; the stored payload holds no name.
  - Another instance opens what one sealed.
  - After destroy, values read erased and `keyFor` fails with SubjectForgotten.
  - Covers custom bytes and the 32-byte check.
  - `specify` works unchanged over the bank, whose owner field is declared.
- Examples now use the scan instead of hand-written substring checks:
  - pg-forget: events and snapshots hold nothing; after forget none of Alice's values are in any table, while Bob's are still seen (2 tables), so the check is not vacuous. The Dave address uses it too.
  - pg-kept-apart, pg-adopt (addresses and card number, rewrite records, Alice after forget), pg-distributed (Heidi's queued signup), and sqlite-forget (after the forget).
  - d1-worker: a `/find` endpoint runs `findSqliteAsyncValues` inside the Worker. Customers are renamed "Alice Liddell" / "Bob Marley" because the bank accounts hold Alice/Bob in the clear.
- README "Testing a domain": memory keys, the scan, the suite, and that a scan proves the absence of the strings given, not of personal data (plus the warning about short values and ciphertext). examples/README.md is updated.

Commands run (all green):
- `bun run lint` (exit 0), `bun run typecheck`.
- `bun test test/privacy test/privacy-pg/find-values.test.ts test/privacy-pg/forget-suite.test.ts test/privacy-sqlite/find-values.test.ts test/privacy-sqlite/forget-suite.test.ts test/testing test/boundaries.test.ts`: 793 pass, 0 fail.
- `FRAMEWORK_PG_DRIVER=bun bun test test/privacy-pg/find-values.test.ts test/privacy-pg/forget-suite.test.ts`: 18 pass.
- `bun test test/examples.test.ts`: 30 pass. It runs every example, including the bank users (pg-monolith, sqlite-monolith, libsql, specs, d1-worker, pg-distributed).
- Each edited example was also run directly.

Searches for tests that pin what changed:
- `grep -rln "bank/balances" test examples` found the bank users, all covered by examples.test.ts.
- `grep -rn "pkg.exports|.exports|privacy-pg/rewrite" test`: nothing pins the exports list. test/fixtures/git-consumer.test.ts has its own hard-coded subpath list without the privacy subpaths, so it is unaffected.
- The boundaries test passes (testing imports only effect; the suites import bun:test from src, as the contract suite does).
Done by do#2: Visit 2: I worked through every review#1 note. All nine findings are addressed; none were pushed back on. There are 5 new commits on top of efad9d3.

pg-relation-coverage, row-keys-binary, scan-scale-consistency (758fa2a, src/privacy-pg/find-values.ts):
- The scan reads in one read-only REPEATABLE READ transaction, unless the caller is already in a transaction. It reads each relation through a cursor and `FETCH 1000`, with no per-page `ORDER BY ctid` rescans. Each table gets its own cursor name, because the effect driver caches one FETCH's columns per statement text (I saw "DataRow has 5 values for 4 fields").
- Catalog: relkind r, m and p. Names are schema-qualified with single-identifier quoting, so temp tables can't shadow and dots stay in names. Tables are read `FROM ONLY`, so inherited rows appear once. Ancestors come through `pg_inherits`, so `tables` naming a parent selects its partitions and children.
- Key: the primary key's own columns only. `int2vector` is 0-based, so `pos < indnkeyatts`.
- Types are followed through domains down to bytea, read as `encode(...,'hex')`. Keys are built with `Object.fromEntries`, so `__proto__` survives.

sqlite-value-coverage (src/privacy-sqlite/find-values.ts):
- Reads `main.sqlite_master` and `pragma_table_xinfo(name,'main')` (hidden <> 1, no virtual tables), and selects from `main."t"`.
- Numbers come back as SQLite's own text, so D1's 9007199254740993 is exact.
- Leaves out only `_cf_KV` and `_cf_METADATA`. A local D1 shows `_cf_METADATA` and refuses to create any other `_cf_` table (SQLITE_AUTH, observed).
- A keyless row is named by rowid, `_rowid_` or oid, whichever no column hides. If all three are hidden, the scan fails with a clear error.

Both stores fail the scan when `tables` or `except` names no table.

json-depth: `findInText` decodes until a fixed point. Each round shortens the text, so it ends. New test at 12 levels; I confirmed the old function returns [] there.

suite-log-verification (3ce03d3, src/privacy/forget-check.ts):
- `eventsTable` takes a string or a list. The log is scanned before the steps, after each step, after forget and after settle. A missing log table fails the check.
- The "held nowhere" guard is gone. In its place, `heldIn: [{table, column?}]` names places that must hold a value before the forget, reported in `notHeld`.
- New test file test/privacy-sqlite/forget-check.test.ts covers a misspelt table, several log tables, a write during forget removed in settle, a fully sealed scenario passing, and heldIn missing or met. 4 of its 7 tests fail against the old check; the misspelt-table one already failed there because the scan now fails on it.

suite-fixture-coverage:
- Bank suites (PG and SQLite) now use heldIn on account_balances.owner and check that a snapshot row was written. SQLite's failing step now requires the "no address on file" failure.
- New customer scenario on both PG drivers: append, then a snapshot whose state holds the declared name and email, then a sealed command queued with `encrypted()` whose worker fails it (state 'failed'). It runs with `queues:{encrypted:true}`.
- A test with failureText "full" shows the name in `effect_queue.last_failure` before the forget, and nothing after.
- The same customer snapshot scenario runs on bun:sqlite, node:sqlite, D1 and libSQL.
- The ciphertext tests (PG and SQLite) now use real `encrypted()` and `keptApart()` repositories with snapshots. They check the rows exist and that the kept value is found only in personal_values, as a positive control.

memory-key-semantics (36c80b2):
- Key ids are hex of UTF-16 units, lossless (tested with FEFF, lone D800 and NUL).
- `open` and `subjectOf` reject an unknown id, a version below 1, and a version past the one held, with a core `storageError`; testing still imports only core and effect.
- expiresAt is stored, enforced on keyFor, open and rotate, and swept with a count; status reports it.
- The bytes are copied on input and output.

example-coverage (b8118f8):
- Customers now have whole names: Alice Ashworth…Judy Jameson in pg-adopt, Alice Liddell / Bob Marley elsewhere, Heidi Hargreaves / Ivan Ivanovich in pg-distributed. The scans cover every name and address.
- pg-forget scans Dave's address after his forget and before it is claimed again. sqlite-forget checks the scan still finds Bob, so it isn't vacuous.
- D1: the `/find` route is removed. main.ts scans the Miniflare D1 directly through `makeD1Database`. The `/customers-stored` positive checks are back: two events, two snapshots, a valid sealed name in each.
- test/examples.test.ts strings are updated for the new names.

Docs (37f7e64): README covers the transaction, cursor and vacuum cost; SQLite's lack of a snapshot; selectors and failure on unknown names; partitions; generated columns; whole values (likelihood, not "cannot"); "at that moment"; the suite's operation-boundary limit, step evidence, heldIn and queue step; and memory-key semantics. examples/README is updated, and the task file has a "Decisions revised after review#1" section.

Commands run (all green at the end):
- `bun run lint` (exit 0), `bun run typecheck`
- `bun test test/privacy test/privacy-pg/find-values.test.ts test/privacy-pg/forget-suite.test.ts test/privacy-sqlite/find-values.test.ts test/privacy-sqlite/forget-suite.test.ts test/privacy-sqlite/forget-check.test.ts test/testing test/boundaries.test.ts`: 861 pass, 0 fail
- `FRAMEWORK_PG_DRIVER=bun bun test test/privacy-pg/find-values.test.ts test/privacy-pg/forget-suite.test.ts`: 40 pass
- `bun test test/examples.test.ts`: 30 pass, 0 fail
- `bun examples/d1-worker/main.ts`, and pg-distributed run directly on both drivers

Red runs before the fixes:
- PG scan: 16 new tests failed on both drivers. Only the page-boundary test passed, because the old paging was correct, just slow.
- SQLite scan: 23 new tests failed on the old scan.
- Memory keys: 4 new tests failed.

Searches for tests pinning changed values:
- `grep -rn "scansTable|MAX_DEPTH|customers-stored|/find" src test examples`: only the restored d1 route and its caller remain.
- `grep -rn "ForgetReport|remainingProblems|heldIn|eventsTable"`: no other users of the suite types.
- test/examples.test.ts has the name strings, which I updated.
- The boundaries test passes.
Done by do#3: Diagnosis of check#2 (commit 37f7e64, bun run check): 6 failures, all one cause, in the planting fixture of the new find-values tests, not in the scan.

What failed (observed):
- "a value planted in each text column of each table is found there, by name", on PG (effect and bun) and on async SQLite (bun:sqlite, node:sqlite, D1, libSQL).
- Every miss was an INSERT refused into retention_holds by its CHECK retention_hold_target: (subject set, both aggregate columns null) or (subject null, aggregate_type and aggregate_id set). On PG this was aggregate_type, aggregate_id, reason and actor; on SQLite placed_at too. The effect driver logged it only as "PgConnection: Query failed"; the bun driver named the constraint.

Investigated:
- 37f7e64 is my branch rebased by nzila onto the new main, ba970ad = 0e63e15 "feat: hold data against erasure, expiry and tombstones until a hold is released", which adds retention_holds (src/privacy-pg/schema.ts:72-95, and the SQLite equivalent).
- The fixture fills the target column plus the required, non-defaulted ones. Planting in `subject` passed. Planting in any other column left either no target or half of the aggregate one, so the CHECK refused the row and the test reported it as a miss.
- Reproduced at the head before the fix: `bun test test/privacy-pg/find-values.test.ts test/privacy-sqlite/find-values.test.ts` showed the same retention_holds CHECK misses on bun:sqlite, node:sqlite, D1 and libSQL (output above).
- Merge-base ba970ad, same command in a detached probe worktree (since removed): the files do not exist there ("No such file or directory"). So the failure comes from this branch's fixture meeting main's new table, not from anything already broken on main.

Changed (1ca1be7, test only):
- Both find-values tests gain a `together` map: for retention_holds, planting in any column but `subject` also fills aggregate_type and aggregate_id with unique filler, so the row names an aggregate. Every retention_holds column is still planted and found, and the every-table assertion stays.

Verified after the fix:
- `bun test test/privacy-pg/find-values.test.ts test/privacy-sqlite/find-values.test.ts`: 65 pass, 0 fail. Both PG drivers are enumerated in the file.
- `bun run lint`: exit 0. `bun run typecheck`: exit 0.
Done by do#4: Visit 4: I worked through all nine review#2 notes and pushed back on none. That makes 4 commits on top of 1ca1be7 (a87e816, ae1ca1b, 1d34b91, b377c65). Each new test was run red first, and failed for the reason the review gave.

pg-relation-coverage (src/privacy-pg/find-values.ts)
- The catalog's scope is now the relations of current_schema() plus every descendant of one of them, found through pg_inherits, in any schema. A descendant in another schema is named `schema.table`.
- The ancestor names in selectedBy are only those of ancestors inside current_schema, matched by oid. A parent with the same name in another schema therefore selects nothing here.
- New tests (both drivers): "a partition in another schema is read, and its parent's name selects it" and "a parent of the same name in another schema selects nothing here".

pg-row-visibility
- The catalog now computes row_security_active(c.oid) for each table. If any selected table is filtered, the scan fails with "Row-level security hides rows of X from this role…".
- The test runs SET LOCAL ROLE pg_read_all_data inside a caller transaction, as the review did:
  - the RLS table fails;
  - the same role reading a table without RLS finds the row (positive control);
  - the owner finds the row.
- The local role is superuser with BYPASSRLS. I checked with `psql -Atc "select current_user, rolsuper, rolbypassrls from pg_roles where rolname=current_user"`, which printed `lemol|t|t`. That is why FORCE RLS would not have exercised this.

sqlite-value-coverage (src/privacy-sqlite/find-values.ts)
- Text and blob cells are selected as `typeof()` + `hex()` and decoded to bytes, then read as UTF-8 with the BOM kept. Numbers stay CAST AS TEXT.
- The catalog comes from pragma_table_list joined to pragma_table_xinfo.
  - Probe: on bun:sqlite, node:sqlite, D1 (Miniflare) and libSQL, an FTS5 table lists as `virtual`, its five tables as `shadow`, and hex(CAST(x'00416461' AS TEXT)) returns 00416461.
  - A virtual table's name selects its shadow tables (`<name>_` prefix, type shadow), so `{tables:["directory"]}` finds directory_content.
- _cf_KV and _cf_METADATA are left out only on D1:
  - New optional field SqliteAsyncDatabase.reservedTables; makeD1Database sets it.
  - On bun, node and libSQL, application tables with those names are read.
- Tests:
  - "text after an embedded NUL is read" (failed on libSQL only, as reviewed);
  - "tables of the application's named as D1's own are read off D1";
  - "a virtual table's name selects the shadow tables…".
- test/support/sqlite.ts: the D1 reset now uses DROP TABLE IF EXISTS. Dropping an FTS table drops its shadow tables first.

row-keys-binary
- PG: a bytea key is `\x80`.
- SQLite:
  - A blob key is `x'80'`.
  - The rowid is read with CAST(alias AS TEXT), through the first of rowid/_rowid_/oid that no column hides. Column names are compared case-insensitively, and the key is labelled with the alias it was read through.
  - A row whose PK contains a NULL is named by rowid.
- The existing "heap(rowid…)" test now expects `{_rowid_:"1"}`, because the label changed on purpose.
- Tests cover a shadowed ROWID with physical rowid 9007199254740993, exact on all four drivers including D1; nullable PK rows NULL, NULL, 'null' giving rowid 1, rowid 2, id "null"; and binary PKs on both stores.

scan-scale-consistency
- findInRow now appends into a caller array, and a new appendAll replaces every `push(...spread)` on the scan and suite paths.
- New PG test: 750,000 hits are returned on both drivers.
- README and doc comment now say a caller's READ COMMITTED transaction reads each table as of its own moment.

json-depth (src/privacy/find-values.ts)
- TextDecoder now uses ignoreBOM:true, with BOM tests in privacy and SQLite.
- Escape decoding is capped at MAX_ESCAPE_DEPTH = 64 rounds; past that it throws EscapesTooDeep.
  - findInRow rethrows it naming table.column and key, and the stores map it to a StorageError.
  - Real JSON-in-JSON at least doubles its backslashes per level, so no real cell reaches 64.
- Tests:
  - a 10-segment `\` chain is still found;
  - the reviewer's 150k-segment chain throws in under 2 s;
  - the old 12-level test still passes.

suite-log-verification (src/privacy/forget-check.ts)
- An InvalidForgetScenario failure is raised before any step for `eventsTable: []`, for no values, or for any empty value.
- The tests assert that no step ran: the tables stay empty.

memory-key-semantics
- A key minted past its expiresAt is now returned, and the next use destroys it.
- A destroy records the last version, so opening an unissued later version is a StorageError, not SubjectForgotten.
- New parity test: the same calls run on the stored SQLite service and on the memory keys. Both answer {Success, SubjectForgotten, SubjectForgotten, StorageError}. Before the fix the memory side differed in exactly the two reviewed cases.
- The old expiry test was updated for the new mint behaviour.
- README now lists the one remaining difference: an unseen instance opens any version.

example-coverage
- examples/pg-retention uses whole names and emails (Ada Achterberg, Bob Brannigan, Cy Coleridge).
- It scans every name, every email and the hold's reason after registration, while the hold stands, and after release.
- The source is encrypted(), so no subject value is ever in the clear. The hold reason, which is stored in the clear, is found each time as the positive control.
- test/examples.test.ts asserts all three scan lines and that none names a subject.

Docs
- The README "Testing a domain" section is updated for every point above.
- The task file has a new section, "Decisions revised after review#2".

Commands run (all green at the end):
- `bun run lint`: exit 0, no diagnostics.
- `bun run typecheck`: exit 0.
- `bun test test/privacy test/privacy-pg/find-values.test.ts test/privacy-pg/forget-suite.test.ts test/privacy-sqlite/find-values.test.ts test/privacy-sqlite/forget-suite.test.ts test/privacy-sqlite/forget-check.test.ts test/testing test/boundaries.test.ts`: 945 pass, 0 fail, 2 skip. The skips are the `_cf_` application-table tests on D1.
- `FRAMEWORK_PG_DRIVER=bun bun test test/privacy-pg/find-values.test.ts test/privacy-pg/forget-suite.test.ts`: 50 pass.
- `bun test test/eventstore-d1` (the D1 driver gained a field): 40 pass.
- `bun test test/examples.test.ts`: 32 pass.
- `bun examples/pg-retention/main.ts`: exit 0.

Search for tests pinning the changed values:
- `grep -rn "rowid: \|_rowid_\|findInRow\|EscapesTooDeep\|reservedTables\|InvalidForgetScenario\|eventsTable: \[\]\|keyFor(.*expiresAt" src test examples`. It found the one heap test I updated; test/support/subject-keys-suite.ts:344 is the stored suite, unaffected.
- `grep -rln "findPgValues|findSqlite|check*Forgotten|run*ForgetSuite|makeMemorySubjectKeys"`. Every hit is covered by the runs above, the examples among them.

No nzila-output parsing was involved.
Review: approved (5/5)
#### review#3: approved. All nine review#2 findings are fixed and verified.

Focused runs on HEAD (b377c65): test/privacy + forget-check + testing 934 pass / 2 skip (the two skips are the D1-only `_cf_` application-table cases, by design); PG+SQLite find-values 102 pass / 2 skip; PG forget-suite + boundaries 49 pass; `FRAMEWORK_PG_DRIVER=bun` PG suites 50 pass; test/examples.test.ts 32 pass. `bun run lint` exit 0, no diagnostics. HEAD equals check.passed (b377c65, command `bun run check`), so the gate half of Done when is discharged by that pass.

What was verified for each open finding (all on both PG drivers and all four SQLite adapters unless noted):

- pg-relation-coverage: done. Catalog is current_schema relations plus every descendant found through pg_inherits by relation identity, in any schema, named `schema.table`; ancestors in selectedBy are in-schema only, matched by oid. Pinned by "a partition in another schema is read, and its parent's name selects it" and "a parent of the same name in another schema selects nothing here".
- pg-row-visibility: done. Catalog computes row_security_active per table; any selected filtered table fails naming it. Pinned by the RLS test with SET LOCAL ROLE pg_read_all_data (fails), same role on an unprotected table (finds), owner (finds).
- sqlite-value-coverage: done. Cells selected as typeof()+hex(), decoded to bytes, UTF-8 with BOM kept; catalog from pragma_table_list joined to pragma_table_xinfo; reservedTables is an optional driver field set only by makeD1Database; a virtual table's name selects its `<name>_*` shadow tables. Pinned by "text after an embedded NUL is read", "tables of the application's named as D1's own are read off D1", "a virtual table's name selects the shadow tables".
- row-keys-binary: done. Bytea keys as `\x80` (PG) / `x'80'` (SQLite); rowid read as CAST(alias AS TEXT) through the first unhidden of rowid/_rowid_/oid compared case-insensitively and labelled by that alias; NULL-PK rows named by rowid. Pinned by the rowid-shadow exact test (incl. D1 9007199254743993), the NULL/NULL/'null' test, and binary-PK tests on both stores.
- scan-scale-consistency: done. findInRow appends into the caller array; appendAll replaced every push-spread on scan and suite paths (remaining `push(...` hits in retention.ts/encrypted.ts are pre-existing bounded per-batch pushes outside this diff). Pinned by the 750,000-hit test on both PG drivers. README and doc comments state REPEATABLE READ single moment on a standalone scan, per-table moments under caller READ COMMITTED, and the quiescent precondition for SQLite.
- json-depth: done (the "fail explicitly" horn). MAX_ESCAPE_DEPTH=64 throws EscapesTooDeep naming table.column and key, mapped to StorageError; decoder uses ignoreBOM:true. Pinned by the reviewer's exact 150k-segment chain asserting throw in under 2s, the 10-segment chain still found, and BOM tests in privacy and SQLite.
- suite-log-verification: done. InvalidForgetScenario for eventsTable:[], no values, or any empty value, raised before any step; tests assert the tables stay empty. Reversal check: with the guard disabled in a scratch copy at HEAD, "an empty list of log tables fails the check before anything runs" fails with Expected "Failure", Received "Success" — the test pins the guard. Scratch removed afterwards; worktree clean.
- memory-key-semantics: done. Mint-past-expiresAt handed back and destroyed on next use; post-destroy later version is StorageError; parity test runs the same calls on the stored SQLite service and memory keys with equal answers. README documents the one remaining difference (an unseen instance opens any version).
- example-coverage: done. pg-retention scans every whole name and email at registered/held/released plus the hold reason as positive control; test/examples.test.ts asserts all three scan lines and that no scan line names a subject; 32 pass.

Task walk: every What-to-build item is done where decided (scans per store, matching in privacy, suite beside each scan, memory keys in testing importing only core+effect, specify unchanged, exhaustive-not-sample production scan); Decisions recorded before building and revised after each review. Tests-first cases all pinned (planting by name both stores; ciphertext/reference with real encrypted()/keptApart() fixtures and positive controls; bank pass + missing-hook failure naming account_balances.owner; all drivers incl. D1). Docs: README "Testing a domain" covers scan, suite, RLS refusal, isolation moments, 64-round bound, and absence-of-strings-not-personal-data. Out of scope respected (no backup/log scanning, no undeclared-data detection).

Comments: the brief carries no "Pre-start task comments" section and the task file carries no Comments section; count is zero with no authors — a checked claim (grep for "Comments" in the task file returns nothing). Implementer gaps: whole-gate discharged by check#4 (`bun run check` passed at b377c65 = HEAD); Durable Objects closed — only makeD1Database sets reservedTables, DO sets none so the scan reads all DO tables, DO storage holds no _cf_ tables, and any platform read refusal maps to StorageError ("Could not read X"), i.e. loud, never clean, through the already-tested sync path. nzila commits: only the base "nzila: close framework:38" by nzila@localhost; no implementer commit uses an `nzila: ` subject. No stale quantities: PAGE=1000, 64 rounds, 750000, 32 bytes each match code; "pages of 1000 by ctid" survives only inside the dated pre-building decision section superseded by the cursor decision.

run 01M9FZ8M3YZHJJDS6MGWWGKHFM
