---
title: "A tag or an id can be a pseudonym: a keyed hash that still finds its events
  and goes with its subject"
depends_on: [29, 32]
group: Retention and privacy
completed_at: 2026-12-10T05:27:13Z
outcome: completed
---
**Why.** Encryption covers a payload's fields. It does not cover what has to stay findable: a tag such as `email:ada@example.org`, which a conditional append needs in order to keep an address unique; an aggregate's id that is a natural key; an idempotency key derived from a phone number. These sit in the clear in the log, in indexes and in every span. A keyed hash keeps them findable without storing them. It is still personal data for whoever holds the key — the EDPB says so of salted and keyed hashes (Guidelines 02/2025, para 52) — so the entries have to go when their subject does. PCI DSS allows a card number as a keyed hash with managed keys and not as a plain one (3.5.1.1).

**What to build.**
- **`pseudonym(namespace, value)`** answers with a short string, `email:p1.9f3kQ…`: HMAC-SHA-256 under a key that is not any subject's, over the normalized value, truncated. The same value gives the same string on every instance, so a tag made from it still matches.
- **Normalizing** is declared per namespace — trim, lower-case, digits only — so that two spellings of one address meet.
- **Its key** comes through `KeyWrap` or `Config.redacted`, one per namespace, with its version in the string.
- **A personal tag.** `personalTag(tag, subject)` marks a tag of an event as a subject's. `forget` deletes that subject's personal tags from the tags table, in its transaction. The address is then free to register again, and the hash is gone from the index. An event's payload is the log; its tags are an index beside it.
- **Guidance and a check for ids.** An aggregate's id and an `actor` are stored in the clear for good. A test helper asserts that a source's ids are not shaped like an email address or a phone number.

**Decide first.**
- The length it is truncated to: shorter leaks less and collides more, and a collision here is a false "already taken".
- What `SequencedEvent.tags` holds for an event after its subject's tags are deleted, and whether a query that named the tag before `forget` and one after can disagree about history.
- Rotating the hashing key means every tag made under the old one has to be written again. Say whether that is offered or a version is for good.
- Whether a random token with a lookup table is offered beside the keyed hash. HIPAA's Safe Harbor does not accept a code derived from the person's data (45 CFR 164.514(c)); a random one passes, and is what keeping values apart already does.

Record the choices in this task before building.

**Tests first.**
- Two registrations with the same address, differently spelt, on two nodes: one is refused by the conditional append, and no table holds the address.
- After `forget`, the address registers again, and the tags table holds no tag of the forgotten subject.
- The same value under another namespace, and under another key, gives another string.
- On both Postgres drivers; SQLite and D1 once they have tags.

**Example.** The shape intended; names may change in the building.

```ts
const emailTag = pseudonym("email", command.email);
// "email:p1.9f3kQ2vX0aLr"

yield* decide(
	store,
	{ query: { items: [{ tags: [emailTag] }] }, initial: false, evolve: () => true },
	(taken) =>
		taken
			? Effect.fail({ _tag: "EmailTaken" })
			: Effect.succeed([
					{
						event: { _tag: "CustomerRegistered", id, email: command.email },
						tags: [personalTag(emailTag, id)],
					},
				]),
);
```

Extend `examples/campus` or the example that forgets a customer: a unique address kept by a pseudonymous tag, a second registration refused, the first customer forgotten, and the address registered again.

**Docs.** README, under "Rules across entities" and in the personal data section: a pseudonym is not anonymous, who can reverse it, and what `forget` does to it.

**Done when.** A value can be kept unique and findable without being stored, and stops being findable when its subject is forgotten, and `bun run check` passes.

**Out of scope.** Searching by prefix, range or similarity; encrypting an aggregate's id; format-preserving encryption.

**Decisions.** Recorded before building.

- **Length: 128 bits, 22 base64url characters, fixed.** A false "already
  taken" for a new value comes with probability about n / 2^bits, n being the
  values already tagged: at 72 bits (the 12 characters of the sketch) a
  billion addresses give 2·10⁻¹³ per registration and a pair colliding
  somewhere about 10⁻⁴; at 128 bits both are past any scale. Truncating buys
  no privacy worth the collisions: the hash is kept secret by its key, and
  whoever holds the key confirms a guessed address at any length long enough
  to be usable. The string is `<namespace>:p<version>.<22 characters>`.
- **`SequencedEvent.tags` holds the tags the index holds now.** `forget`
  deletes a forgotten subject's personal tags from the tags table; a read
  after it neither finds the event by such a tag nor lists the tag on it. So a
  query naming the tag before `forget` and the same query after it disagree,
  on purpose: the tag is an index beside the log, not history, and the
  address being free again is the point. The event, its position and its
  other tags do not change, so a position read before `forget` stays valid as
  a condition's `after`; a projection folds events by aggregate type, not by
  tag, so a rebuild gives what it gave.
- **A key version is for good; rewriting old tags is not offered.** The store
  never held the value, so it has nothing to hash again. A namespace lists one
  or more key versions; `pseudonym` writes under the newest, and
  `pseudonymsOf` answers one string per listed version, so a query or
  condition names them all (its items are OR-ed) and a value tagged under an
  old key still counts. A version is dropped from the list only when no tag
  made under it needs finding any more.
- **No random token beside the keyed hash.** A random token is found again
  only through a table from value to token, which holds the value or its
  keyed hash: the problem back again. Keeping a value apart (framework:33)
  already gives a random reference where nothing has to be found by value.
  The README says that a keyed hash, being derived from the person's data, is
  not a Safe Harbor code (45 CFR 164.514(c)).
- **Where it lives.** `personalTag(tag, subject)` is in `core`: a tag of a
  `TaggedEvent` is a string or a `PersonalTag`. `Pseudonyms` is in `privacy`,
  HMAC-SHA-256 over `namespace NUL normalized value` (so one key reused across
  namespaces still gives another hash), with normalizers `trim`,
  `lower-case`, `digits-only`, `nfkc` or a function, applied in order. Its key
  is 32 bytes, from `Config.redacted` (base64) or unwrapped by `KeyWrap` under
  the key id `$pseudonym/<namespace>` and its version.
- **Which tags are personal is a table beside the tags table**,
  `<events>_personal_tags (global_seq, tag, subject)`, made by the tags-table
  makers (`makePgEventTagsTableSql`, `makeEventTagsTableSql`). A log whose
  tags table predates it still appends plain tags; an append with a personal
  tag is refused, naming the maker. `forget` deletes, in its transaction or
  batch, the subject's tag rows, their personal rows, and on Postgres a tag's
  lock row once no tag row is left (an append that finds its lock row gone
  makes it again). `Forgotten.tagsDeleted` counts the tag rows.
- **A personal tag of a forgotten subject is refused** with
  `SubjectForgotten`: on Postgres under a shared hold of the lock `forget`
  takes on the subject, so the two serialize; on SQLite in the write
  transaction; on D1 by a guard statement in the batch.
- **Ids.** `assertOpaqueIds(events)` in `testing` throws naming every
  aggregate id or `actor` shaped like an email address (something `@`
  something) or a phone number (7 to 15 digits, with `+`, spaces, dots,
  dashes and brackets allowed). A purely numeric id that long reads as a phone
  number too; prefix it.

## Comments

### @agent at 2026-12-10 05:27:13 +00:00

Done: framework:35: pseudonymous tags that go with their subject. One commit: 5dc5c50 "feat: keep a value findable as a pseudonymous tag that goes with its subject".

Decisions were recorded in the task file before building (todo/retention-and-privacy/35-…md, "Decisions"):
- 128-bit truncation (22 base64url characters), fixed.
- SequencedEvent.tags lists what the index holds now. A query naming a personal tag before forget and the same query after disagree, on purpose. Positions stay valid.
- A key version is kept for good; no rewrite is offered. Several versions can be listed; pseudonymsOf answers every one, for an OR-ed query.
- No random token is offered beside the hash.
- Personal tags live in a table beside the tags table. An append with a personal tag of a forgotten subject is refused.
- assertOpaqueIds goes in testing.
Evidence for the claim that projections never read tags (so a rebuild is unchanged): `grep -rn 'tags' src/core/projection.ts src/utils-pg src/utils-sqlite | wc -l` gives 0.

Built:
- src/privacy/pseudonym.ts:
  - makePseudonyms: HMAC-SHA-256 over `namespace NUL normalized`, truncated to 16 bytes, output `ns:pN.<22 chars>`. Normalizers: trim, lower-case, digits-only, nfkc, or a function. It refuses a bad namespace, a key that is not 32 bytes, a version listed twice, and an unknown namespace.
  - Pseudonyms service; layerPseudonyms reads each key from Config.redacted (base64) or unwraps it with KeyWrap under key id `$pseudonym/<ns>` and its version.
  - wrapPseudonymKey and PseudonymKeyError.
- src/core/boundary.ts: PersonalTag, EventTag, personalTag, tagValue, personalTagsOf. TaggedEvent.tags now takes string | PersonalTag.
- Schema: a new table `<events>_personal_tags (global_seq, tag, subject)` with an index on subject.
  - Postgres: added to makePgEventTagsTableSql, so installPgEventStore creates it.
  - SQLite/D1: added to makeEventTagsTableSql. New makeEventPersonalTagsTableSql and eventPersonalTagsTableName for migrating an existing log.
- Tagged stores:
  - Postgres: writes personal rows in the insert CTE. First it takes a shared advisory lock on each subject, using the same key forget locks exclusively, then refuses with SubjectForgotten if the subject's marker exists. lockTags now recreates a lock row that forget deleted between the insert and the lock.
  - Sync SQLite: the same checks inside the write transaction.
  - Async SQLite / D1 / libSQL: a pre-read, plus a NOT NULL guard statement per subject in the batch for a forget that lands in between; on refusal it re-reads to classify the error.
  - A log without the table still appends plain tags and refuses a personal one, naming the maker.
- forget on Postgres, sync SQLite and async/D1 deletes the subject's tag rows and personal rows in its transaction or batch. On Postgres it also deletes a tag's lock row once no event carries the tag, using FOR UPDATE SKIP LOCKED so it never waits on a writer. Forgotten gained tagsDeleted.
- src/testing/opaque-ids.ts: assertOpaqueIds(events) checks aggregate ids, actor and onBehalfOf for email or phone shapes.
- Example: examples/pg-forget step 8. cust-4 claims dave@example.org; "  Dave@Example.ORG " is refused with EmailTaken; no events, tags or locks row holds the address; forgetting cust-4 deletes 1 tag; cust-5 then claims the address. The new output lines are pinned in test/examples.test.ts.
- README:
  - New "Pseudonyms and opaque ids" section: what the hash is, the key, that it is not anonymous (EDPB 02/2025 para 52; not HIPAA Safe Harbor, 164.514(c)), what forget does to it, key rotation, tables, ids.
  - Bullets under both "Rules across entities" sections, the forget paragraph, and the opaque-id paragraph.

Tests (written first, then made to pass):
- test/privacy/pseudonym.test.ts: 10 tests.
- test/privacy-pg/pseudonym.test.ts: 4 scenarios on both drivers, 8 pass. Two nodes on separate pools register the address spelt two ways: one gets AppendConditionFailed, and no table holds the address. After forget the address registers again and no tag, personal row or lock row of the subject is left. A personal tag of a forgotten subject is refused. A log without the table is handled as described above.
- test/privacy-sqlite/pseudonym.test.ts: 28 pass. Same scenarios on bun:sqlite and node:sqlite (sync and async), D1 (Miniflare) and libSQL, plus a stale-read test that drives the async guard.
- test/testing/opaque-ids.test.ts: 4 tests.

Reversal checks, run by temporarily editing the code and then restoring it:
- Disabling the Postgres forget deletion and the fence: 4 of 8 tests failed.
- Disabling the SQLite deletion and the async guard statements: 16 of 28 failed, including the stale-read test on all 4 async drivers.

Commands run (all green):
- bun run lint (exit 0) and bun run typecheck (clean).
- bun test on the new files and on the touched suites: test/contracts/postgres, test/eventstore-d1/tagged, test/eventstore-pg/{reader,tagged,tagged-encrypted}, test/eventstore-sqlite/{async-tagged,payload,tagged-encrypted-async,tagged-encrypted,tagged,tags-schema,contract,index}, test/monolith-sqlite/{context,decision}, test/privacy-pg/erasure, test/privacy-sqlite/{access,erasure,restriction,subjects}, test/boundaries.
  - First run: 439 pass, 1 fail. The failure was reader.test's pinned table list, which now includes race_events_personal_tags; I updated the list and it passes (9/9).
- test/eventstore-do, eventstore-d1 and eventstore-libsql: 120 pass. The DO schema uses makeEventTagsTableSql.
- test/examples.test.ts -t pg-forget: 2 pass. -t "boundaries|worker|libsql": 7 pass.
- I ran the pg-forget example once by hand and dropped the schema it created (example_pg_forget_probe20833).

Search for pinned values: `grep -rln "makeEventTagsTableSql\|makePgEventTagsTableSql\|_tag_locks\|tagLocksTableName\|makePgEventStoreSchemaSql\|tagsDeleted\|snapshotsDeleted" test examples`. I ran every file it lists. The existing Forgotten assertions use toMatchObject, so the new field breaks none of them.

No review notes to weigh. No nzila output was parsed, so there was no corpus to sample.
Done by do#2: Review note F1 is fixed in commit 645f37d, "perf: find a forgotten subject's personal tags by index on SQLite and D1".

Change: in src/privacy-sqlite/erasure.ts, both deletePersonalTags statements now use `WHERE (global_seq, tag) IN (SELECT global_seq, tag FROM <events>_personal_tags WHERE subject = ?)` in place of the correlated `WHERE EXISTS (...)`. Rows deleted are the same; only the plan changes. Sync SQLite and the async/D1/libSQL batch share this code (makeStatements).

Test first: test/privacy-sqlite/pseudonym.test.ts, describe "forget's search for personal tags on SQLite", runs on bun:sqlite and node:sqlite. It wraps the SqliteDatabase to record every statement forget runs with its params, picks the two DELETEs on events_tags and events_personal_tags (and asserts there are exactly 2), then runs EXPLAIN QUERY PLAN on each. It asserts that no step starts with "SCAN" and that the plan names events_personal_tags_by_subject. Before the fix it failed on both drivers with "SCAN events_tags"; after it, both pass.

Commands (all green):
- bun test test/privacy-sqlite/pseudonym.test.ts: 30 pass, file run whole
- bun test test/privacy-sqlite test/eventstore-d1 test/eventstore-libsql test/eventstore-do: 299 pass, 0 fail
- bun run lint: exit 0
- bun run typecheck: clean
- bun fmt on both changed files

Search for pinned values: `grep -rln "WHERE EXISTS (SELECT 1 FROM\|deletePersonalTags\|personal_tags" src test examples`. No test pins the deleted SQL text. The SQLite and D1 users of these statements are covered by the suites above.

Review notes: I accepted F1 as stated, with no pushback. No nzila output was parsed.
Review: approved (5/5)
F1 fixed and verified. No new findings.

F1 (review#1, now fixed): src/privacy-sqlite/erasure.ts deletePersonalTags used correlated WHERE EXISTS and scanned both tags tables. Now at src/privacy-sqlite/erasure.ts:479-488 both DELETEs use WHERE (global_seq, tag) IN (SELECT global_seq, tag FROM personalTable WHERE subject = ?). Manual EXPLAIN (bun:sqlite, empty schema with both indexes): new plans are SEARCH events_tags USING COVERING INDEX sqlite_autoindex_events_tags_1 + LIST SUBQUERY + SEARCH events_personal_tags USING INDEX events_personal_tags_by_subject, and same for personal_tags with its PK; no SCAN. Old EXISTS shape plans SCAN events_tags / SCAN events_personal_tags + CORRELATED SCALAR SUBQUERY. Scratch reversal (HEAD with IN restored to EXISTS) fails the new test with SCAN events_tags, 2 fail. Plan test test/privacy-sqlite/pseudonym.test.ts:396-481 asserts no detail startsWith SCAN and plan contains events_personal_tags_by_subject on bun:sqlite and node:sqlite.

What to build (7): 1 pseudonym() HMAC-SHA-256 truncated to 128b done src/privacy/pseudonym.ts:143-201 (HASH_BYTES 16 at :72, format ns:pv.hash at :181). 2 normalizing per namespace done :26-95 normalizeWith trim/lower-case/digits-only/nfkc/fn. 3 key via KeyWrap or Config.redacted one per namespace version in string done :219-317 layerPseudonyms/wrapPseudonymKey/pseudonymKeyId. 4 personalTag+forget deletes in tx/batch done src/core/boundary.ts:111-153, src/eventstore-pg/schema.ts:175, src/eventstore-pg/tagged.ts, src/eventstore-sqlite/index.ts:2809-2844, src/privacy-pg/erasure.ts:446-486, src/privacy-sqlite/erasure.ts:479-488/934/1470. 5 guidance+assertOpaqueIds done src/testing/opaque-ids.ts:37-69 + README. 6 decisions recorded before building done todo/retention-and-privacy/35-...md:58-113; code matches (128b/22 chars, SequencedEvent.tags is index now, version for good with pseudonymsOf, no random token, personal table beside tags, SubjectForgotten fence). 7 example+docs done examples/pg-forget/main.ts step 8 (claimEmail/personalTag/EmailTaken/forget/reclaim, pinned test/examples.test.ts:234-255) and README Pseudonyms and opaque ids (:934-1018) plus both Rules across entities bullets (:1855-1859, :1980).

Tests first: 1 two registrations spelt two ways on two nodes one refused no table holds address pinned test/privacy-pg/pseudonym.test.ts:168 (effect+bun) and test/privacy-sqlite/pseudonym.test.ts:148 (sync) + async stale-read :498; fails if normalization diverges, conditional append allows both, or any row matches /ada@example/i. 2 after forget address registers again no tag left pinned pg :236 + sqlite :211 (expects tagsDeleted 2, personal rows of subject [], non-personal kept) + example step 8; fails if tagsDeleted!=2 or personal/lock row remains or re-register fails. 3 same value under another namespace/key gives another string pinned test/privacy/pseudonym.test.ts:75/83; fails if namespace not domain-separated (NUL input :175) or key ignored. 4 both PG drivers + SQLite/D1 pinned pgDrivers effect/bun, sqliteDrivers sync + asyncSqliteDrivers incl Miniflare D1/libSQL + plan test on bun:sqlite/node:sqlite. Single-expect reversals: none is a bare value-supplied literal; IN-vs-EXISTS reversal done above; hash/normalizer properties rule out classes (namespace reuse, key reuse, case/space/digits variants) and generator is fixed fixtures, not fuzz.

Done when: unique+findable without storing and stops being findable when forgotten shown by above + example; bun run check passes discharged by check stage (check.command bun run check, check.commit 645f37dc2d48dcec8e0bea37ee7145658a8559b2 == HEAD, check.passed same).

Task comments: read todo file 1-113 and brief; 0 comments, 0 authors (no Comments section, no Pre-start task comments in brief).

Implementer gaps: 1 did not run bun run check done by check#2 pass on current HEAD (bun run check). 2 plan test only on bun:sqlite/node:sqlite, D1/libSQL same SQL done: both sync (:934) and async batch (:1470) share makeStatements deletePersonalTags (:479); async forget tests pass (299 suite below); sync EXPLAIN proves the shared text. Never ask next attempt to run gate.

Commits: 5dc5c50 feat:..., 645f37d perf:...; match project style (feat:/perf:/fix: vs git log), no nzila: subject (grep ^nzila: empty), authored lemol. Branch contains base (merge-base ancestor yes), restack.target is base, no rewrite below base. nzila: close commits (b0d8da0 etc) are nzila's own on main, not this diff.

Decisions vs code: no contradiction; README quantities re-derived: 16B=128b=22 base64url (16*8/6), 12 chars=72b, n/2^bits at 1e9 gives 2e-13 per-reg and ~1e-4 pair, matches task lines 60-64 and src :69-72.

Class checks (mine): makePseudonyms ns-diff/key-diff/norm-meet/digits-meet/multi-len/nul-distinct all true; opaque-ids cus-123/uuid/prefixed-numeric pass, ada@example.org/+E164/7-digit/parens/actor-email/obo-phone throw as documented; NFKC Kelvin meets k, bad ns/no-key throw. Deliberately omitted Unicode homoglyphs/localized extensions (shape heuristic out of scope, as review#1).

Cost at scale: covered above; Postgres path unchanged (Index Scan per review#1). No migration: new tables via makePgEventTagsTableSql/makeEventTagsTableSql + makeEventPersonalTagsTableSql migration; old log appends plain and refuses personal naming maker (tested pg :362, sqlite :316).

Hygiene: projection-tags grep src/core/projection.ts+utils =0; stale Nothing checks this gone from tree (grep empty) but present at base README:282; search for AS p WHERE p.subject now empty (fixed shape gone); remaining WHERE EXISTS are keys/restrictions/tombstones, not personal tags. Tests colocated: src/privacy/pseudonym.ts with test/privacy/pseudonym.test.ts, src/testing/opaque-ids.ts with test/testing/opaque-ids.test.ts. New fields traced: layerPseudonyms used in examples/pg-forget/main.ts:267 (not test-only); personalTag/tagsDeleted produced in stores/erasure consumed in example+tests; assertOpaqueIds is test helper by design. Boundaries pass.

Ran: bun test test/privacy/pseudonym.test.ts+test/testing/opaque-ids.test.ts 14 pass; bun test test/privacy-sqlite/pseudonym.test.ts 30 pass; bun test test/privacy-pg/pseudonym.test.ts 8 pass; bun test test/examples.test.ts -t pg-forget 2 pass; FRAMEWORK_PG_DRIVER=bun reader 9 pass; test/boundaries 11 pass; privacy-sqlite+d1+libsql+do 299 pass; bun run lint exit 0 (fmt check + oxlint); oxlint alone exit 0 no output (0 warnings 0 errors; base scratch oxlint exit 0, 0/0). Did not run bun run check (check stage owns it).


Citations that do not open (the verdict stands; a finding may still be right):
- `todo/retention-and-privacy/35-...md:58-113` path does not exist

run 01M9F56BZHKKNTCN28E38A6N29
