---
title: Events are indexed by the subjects they hold, and what is held about one can
  be exported
depends_on: [30]
group: Retention and privacy
completed_at: 2026-12-10T00:59:07Z
outcome: completed
---
**Why.** A person may ask what is held about them and to have it in a form a machine can read (GDPR Art. 15 and 20; CCPA's right to know). In an event store the answer is scattered: an event of someone else's aggregate may name them, and nothing lists which. Of the frameworks surveyed only one commercial add-on advertises such a report, and Cratis Chronicle states that it cannot select events by subject. The same list is what erasure needs to find a subject's snapshots, and what a breach needs to say who was affected.

**What to build.**
- **A subject index.** Beside the events, one row per event and subject: which events hold declared data of which subject. Written with the event, in its transaction or batch, by the protection that already works out each field's subject. On Postgres, SQLite and D1.
- **`subjectEvents(subject)`** reads the subject's events in log order, decoded, each with its type, its instant, its metadata and the paths that are the subject's.
- **`exportSubject(subject)`** answers with one JSON document: for each event, the subject's own fields by default, or the whole event when asked; and what each read model holds, from `defineProjection({ export: (subject) => … })`. A read model over a source with declared fields and no `export` is listed in the document as not covered, by name.
- **`aggregatesOf(subject)`**, which erasure uses for snapshots.
- **`subjectsIn({ from, to })`**: the subjects with data in a range of the log, for the question a breach asks.
- Events whose `actor` is the subject are included when asked: what a person did is also data about them.

**Decide first.**
- A table of its own, or the tags the log already has, under a `subject:` prefix. Tags exist on Postgres only until task 7, and a tag takes part in the locking of conditional appends, which an index has no use for.
- What the export is when the subject is forgotten: empty, or the events with their erased values.
- Whether the export includes other people's fields of an event the subject shares. Art. 15(4) says the right must not harm others, so the default leaves them out.

Record the choices in this task before building.

**Decisions.**
- A table of its own: `${eventsTable}_subjects`, one row per event and subject (`event_id`, `subject`, `paths`), written with the event in its transaction or batch. Tags stay out: they exist on Postgres only until task 7, and tagging an event takes part in conditional-append locking, which an index has no use for.
- An export after `forget` still lists the subject's events, but every field of the subject reads as its declared erased value: what is still readable is handed over, and no live value of the subject leaves. The document is never empty for a forgotten subject that has events.
- The export holds the subject's own declared fields by default and leaves everyone else's out (Art. 15(4)); the whole decoded event only when asked (`{ full: true }`).
- Actor membership is read from metadata, not stored: `subjectEvents`, `aggregatesOf` and `exportSubject` take `{ actedAs: true }` to include events whose `actor` is the subject (with no declared paths); `subjectsIn({ from, to, actedAs })` unions the actors of the range.
- The index finds the events; each read computes the subject's paths from the current declarations over the decoded, upcast event, so a field an upcaster renamed still reads as the subject's. The stored paths stay in the row but no read uses them.
- `defineProjection` gains an optional `export: (subject) => …`; a read model over a source with declared fields and no `export` is listed in `notCovered` by name.
- Ranges for `subjectsIn` are `global_seq` intervals on every store, the one order SQLite, D1 and Postgres share.

**Tests first.**
- An event of one customer's aggregate that names a second customer is in both exports, each with its own fields only.
- The index row commits or rolls back with its event; a failed append leaves none.
- `aggregatesOf` names every aggregate with an event of the subject, once.
- An export after `forget` holds no value of the subject.
- On both Postgres drivers, on SQLite and on D1.

**Example.** The shape intended; names may change in the building.

```ts
const report = yield* exportSubject("cus-1", { actedAs: true });
// {
//   subject: "cus-1",
//   exportedAt: "2026-12-08T10:00:00.000Z",
//   events: [
//     { type: "CustomerRegistered", at: "…", aggregate: ["Customer", "cus-1"],
//       data: { name: "Ada Lovelace", email: "ada@example.org" } },
//     { type: "ReferralRecorded", at: "…", aggregate: ["Customer", "cus-2"],
//       data: { referrerNote: "met at the conference" } },
//   ],
//   readModels: { customers: [{ id: "cus-1", name: "Ada Lovelace" }] },
//   notCovered: ["mailing_list"],
// }
```

Extend the example that forgets a customer: export one customer before, check both aggregates are there with only that customer's fields, and export again after `forget`.

**Docs.** README: what the export covers, and that data the application keeps outside events and declared read models is its own to add.

**Done when.** Everything the log holds about one subject can be listed and handed over with one call, and `bun run check` passes.

**Out of scope.** Formats other than JSON; verifying who is asking; indexing a log written before the index, which the task on rewriting stored payloads does.

## Comments

### @agent at 2026-12-10 00:59:07 +00:00

Done: framework:31 subject index and export is implemented, tested, and committed as be53963 on nzila/01M9EHB25GEYPMHSP3FMJWJAPV ("feat: index events by subject and export one subject's data").

Decisions (recorded in todo/retention-and-privacy/31-*.md before building): own `${events}_subjects` table, one row per event and subject with the subject's paths — not tags, which exist on Postgres only until task 7 and take part in conditional-append locking. Export after forget still lists the events with erased values (no live data leaves). Default export holds only the subject's own fields (Art. 15(4)); `{ full: true }` hands over the whole decoded event. Actor membership is read from metadata, not stored (`{ actedAs: true }`). `subjectsIn` ranges are `global_seq` intervals on every store.

What was built:
- src/core/subjects.ts: subjectsOfEvent (declaration-driven, works with or without encryption) and selectSubjectPaths; defineProjection gains optional export.
- Writes: index rows commit with the event in its transaction or batch — sync/async SQLite repositories, sync/async tagged stores (D1 covered via the async path), PG repository and tagged store. Stores without the table still write; reads fail naming the DDL builder. Tombstones clear the index.
- Reads: makeSqliteSubjectIndex, makeSqliteAsyncSubjectIndex, makePgSubjectIndex with subjectEvents, aggregatesOf, subjectsIn (incl. actedAs), and exportSubject with per-subject field filtering, projection readModels, and notCovered.
- Tests: test/privacy-sqlite/subjects.test.ts (sync bun/node, async bun/node/D1/libSQL: two-customer field isolation, rollback, tombstone, missing-table, forget, actedAs, full, notCovered) and test/privacy-pg/subjects.test.ts (both PG drivers: isolation, rollback+tombstone, reader sanity). sqlite-forget example exports before/after forget; README documents coverage and the app-owns-the-rest boundary.

Verified: bun run lint clean, bun run typecheck clean, 22/22 new subject tests pass on every driver (incl. D1 and both PG drivers), sqlite-forget example passes on bun+node, regression slices green (boundaries, contracts, privacy, privacy-sqlite, privacy-pg, eventstore-sqlite incl. lifecycle, eventstore-pg on both drivers, core).

One finding for the reviewer: on the bun PG driver, selecting a jsonb column with `::text` came back double-encoded while raw jsonb came back fine, so the PG reader selects raw jsonb and normalizes in JS (string or already-parsed). Worth a second look if it looks like a driver quirk rather than a compiler artifact.
Done by do#2: All 10 review findings on be53963 are addressed, committed as c4312d6 ("fix: answer review on the subject index and export") on nzila/01M9EHB25GEYPMHSP3FMJWJAPV.

What changed:
- Finding 1 (read-time paths): readers compute each event's paths from the current declarations over the decoded, upcast event via new `subjectPaths` in core/subjects.ts, instead of the stored write-time paths. New V2 tests write EmailChanged at v1 and read through customerUpcastersV2, asserting paths ["contactEmail"] and data {contactEmail} on sync/async/PG.
- Finding 2 (JSON-safe export): export encodes the decoded event through its source's codec (`encodeExportEvent` in privacy/subjects.ts, DataError on failure) instead of JSON.parse(JSON.stringify()); `exportEventsOf` selects over that JSON. New BigInt tests pin it on sync/async/PG (old code dies in JSON.stringify).
- Finding 3 (rollback pins): trigger-on-`<events>_subjects` tests assert a failed index insert fails the whole save/append with zero event rows, for sync repo, sync tagged, async repo, async tagged (incl. D1 and libSQL), PG repo and PG tagged on both drivers.
- Finding 4 (once): aggregatesOf("cus-2") in the sync suite and aggregatesOf("cus-1") (two events in one aggregate) in async/PG suites, each named once.
- Finding 5 (cost): PG index writes are one INSERT..SELECT from jsonb_to_recordset per append; presence probes (`to_regclass`/`sqlite_master`) are cached once positive on every writer and reader, absence still probed so a late-created table is picked up.
- Finding 6 (PG order): single subject query in (transaction_id, global_seq) order; decode keeps row positions, no JS re-sort, actedAs folded into the same query.
- Finding 7 (example): sqlite-forget gains a Referral event on b's aggregate naming a (friendName subject friendId, note subject aggregate); a's export holds only {friendName}, aggregates include Customer/b, and after forget b's export still holds the note (per-subject erasure).
- Finding 8 (aggregatesOf): DISTINCT aggregate_type/aggregate_id query ordered by MIN(global_seq), no decoding, Forgotten-safe.
- Finding 9 (README): late-created table covers only later events with partial reads (backfill belongs to payload rewriting); "the task on forgetting as an event" replaced with "the forget"; task decision recorded.
- Finding 10 (rows.ts reuse): PG reader selects rows.ts EVENT_COLUMNS and maps with toPgStoredEvent/decodeRows (payload/metadata as ::text, parsed once); rows.ts is now exported from the eventstore-pg index. No more parallel jsonOf.

Verified: `bun run lint` (0 warnings/errors), `bun run typecheck` clean; 40/40 sqlite subjects (both sync drivers, async incl. D1/libSQL), 14/14 PG subjects on effect and bun drivers, 24/24 examples, plus regression slices all green: boundaries, privacy+privacy-sqlite+privacy-pg (192), eventstore-sqlite (292), eventstore-pg 126+126 both drivers, eventstore-d1/do/libsql+monolith-sqlite+utils-sqlite (211), monolith-pg+utils-pg+distributed-pg+integrity-pg 193+193 both drivers, core+contracts (135). The full `bun run check` was not run here per this step's brief; the check stage runs it on this commit.
Review: approved (5/5)
Review#2 of c4312d6 (whole diff from 8234ead: two commits — `be53963 feat: index events by subject and export one subject's data` and `c4312d6 fix: answer review on the subject index and export`, both authored `lemol <lemol-c@hotmail.com>`, matching the project's commit style with no `nzila: ` subject).

Check pass: `bun run check` (`check.command`) passed at `c4312d60765f29676320de99c5d7222ad0c6c566` (`check.passed` artifact). Done-when names the same command.
Linter warnings: `Found 0 warnings and 0 errors.` from `gate.output` (`/Users/lemol/.nzila/attempts/01M9EPAX0TA6YGTDKE9E3BSK3X/output.log`); 0 warnings, base had 0, no increase.
Task comments: Read the brief (no pre-start task comments section) and checked `todo/retention-and-privacy/31-*.md` (`grep -n -i comment todo/retention-and-privacy/31-*.md` → no match). 0 comments, no authors.
Implementer's stated gap: `do#2` noted it did not run the full `bun run check`; discharged by `check#2` passing `bun run check` at `c4312d6`.

Prior review#1 findings (all 10 fixed):
1. Read-time paths: fixed. `subjectPaths` (`src/core/subjects.ts:79`) computes paths from current declarations over the decoded, upcast event in all three readers (`src/privacy-sqlite/subjects.ts:208,645`, `src/privacy-pg/subjects.ts:253`). Pinned by "reads renamed fields through an upcaster on <driver>" on sync bun/node, async bun/node/D1/libSQL, and PG effect/bun.
2. JSON-safe export: fixed. `encodeExportEvent` (`src/privacy/subjects.ts:96`) encodes via `Schema.encodeSync(codec)` and maps failures to `serializationError` (`DataError`). Pinned by "exports a decoded value that is not JSON on <driver>" (BigInt) across all 8 drivers. Class check (`bun -e` over `encodeExportEvent`): `Schema.Date` + `Schema.Option(Schema.String)` encoded to `{"_tag":"E","id":"1","when":"2026-12-08T10:00:00.000Z","note":{"_tag":"Some","value":"hi"}}`, invalid value failed with `SerializationError`.
3. Rollback pins: fixed. Trigger-on-`events_subjects` tests ("fails the whole save when the index insert fails on <driver>" and "fails the whole tagged append when the index insert fails on <driver>") assert 0 rows in `events` and 0 rows in `events_subjects` on sync bun/node, async bun/node/D1/libSQL, and PG effect/bun.
4. `aggregatesOf` "once": fixed. Pinned on sync (`cus2Aggregates`), async and PG (`cus1Aggregates`). Reversal in a scratch worktree at `HEAD` replacing `GROUP BY aggregate_type, aggregate_id ORDER BY MIN(global_seq) ASC` with `ORDER BY global_seq ASC` in `src/privacy-sqlite/subjects.ts` and `src/privacy-pg/subjects.ts` failed all 8 driver suites (46 pass, 8 fail).
5. Per-append cost: fixed. PG repository (`src/eventstore-pg/repository.ts:724`) and tagged store (`src/eventstore-pg/tagged.ts:393`) batch all index rows into one `INSERT ... SELECT FROM jsonb_to_recordset`; all writers and readers cache positive presence probes while still probing on absence. Measured:
   - SQLite sync 3000 saves (`bun -e`): `without=26.9 µs/save, with=29.1 µs/save, diff=2.1 µs/save` (down from +8.2 µs/save in review#1).
   - PG bun 50 events x 2 subjects (100 index rows) in one save (`bun -e`): `9.97 ms`.
6. PG log order: fixed. `src/privacy-pg/subjects.ts:285-292` queries in `ORDER BY transaction_id, global_seq ASC` with `actedAs` folded into the same query, and `decodePage` preserves row positions without re-sorting.
7. Example: fixed. `examples/sqlite-forget/main.ts` adds `Referral` on `b`'s aggregate naming `a` (`friendName` subject `friendId`, `note` subject aggregate), checks `a`'s export holds `{ friendName: "Alice" }` only, `aggregatesOf("a")` includes `["Customer", "b"]`, and after `forget` `a`'s export has no `"Alice"` while `b`'s referral retains `{ note: "met at the conference" }`. Verified on both bun and node (`SQLITE_DRIVER=node`).
8. `aggregatesOf` without decoding: fixed. All three readers use `SELECT aggregate_type, aggregate_id ... GROUP BY aggregate_type, aggregate_id ORDER BY MIN(global_seq) ASC` (no decoding, no keys needed, Forgotten-safe).
9. README: fixed. `README.md` documents late-created table partial coverage and payload rewriting for backfill, and replaces "the task on forgetting as an event" with "the forget". Verified via `grep -rn "forgetting as an event" README.md src/ test/ examples/ todo/ .agents/ scripts/` (proven against `git show be53963:README.md` which matched line 613): 0 hits in `README.md` (3 internal test comments remain in `test/`).
10. PG `rows.ts` reuse: fixed. `src/privacy-pg/subjects.ts` imports `EVENT_COLUMNS`, `decodeRows`, `toPgStoredEvent`, `EventRow` from `@lemol/framework/eventstore-pg` (`src/eventstore-pg/index.ts`), removing `jsonOf`.

What to build & Decisions:
- Subject index (`makeEventSubjectsTableSql`, `makePgEventSubjectsTableSql`, sync/async SQLite repo & tagged, PG repo & tagged, tombstone cleanup): done.
- `subjectEvents`: done, with `type`, `at`, `metadata`, read-time `paths`, codec-encoded `event`, and `erased`.
- `exportSubject`: done, with per-subject field filtering (default), `{ full: true }`, `readModels` via `defineProjection({ export })`, and `notCovered`.
- `aggregatesOf`: done, SQL-only deduped in log order.
- `subjectsIn({ from, to })`: done, over `global_seq` intervals.
- `actedAs`: done across `subjectEvents`, `aggregatesOf`, `subjectsIn`, `exportSubject`.
- Recorded decisions in `todo/retention-and-privacy/31-*.md`: all match the implementation.

Required tests (54 pass / 0 fail across `test/privacy-sqlite/subjects.test.ts` and `test/privacy-pg/subjects.test.ts`):
- Two customers, each export holds its own fields only: pinned in `exports each customer's own fields on <driver>` on all 8 drivers.
- Index commits or rolls back with its event: pinned by `fails the whole save when the index insert fails on <driver>` and `fails the whole tagged append when the index insert fails on <driver>` on all 8 drivers.
- `aggregatesOf` names every aggregate once: pinned on all 8 drivers (verified by reversal above).
- Export after `forget` holds no value of the subject: pinned on all 8 drivers (`not.toContain("Ada Lovelace")`, erased values returned).
- Both PG drivers, SQLite (bun/node sync & async), D1, libSQL: all covered and passing.

Non-blocking observation: `src/privacy-sqlite/subjects.ts:595` calls `toStoredEvent(row)` outside `Effect.try` inside `makeSqliteAsyncSubjectIndex` (unlike `decodeSyncRow` at line 181 and PG `decodeRows`), which would only matter if a stored JSON column were corrupt.

run 01M9EHB25GEYPMHSP3FMJWJAPV
