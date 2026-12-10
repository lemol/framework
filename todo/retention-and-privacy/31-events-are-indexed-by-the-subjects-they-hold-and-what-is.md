---
title: Events are indexed by the subjects they hold, and what is held about one can
  be exported
depends_on: [30]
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
