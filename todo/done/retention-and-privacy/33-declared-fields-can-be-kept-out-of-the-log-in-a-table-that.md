---
title: Declared fields can be kept out of the log, in a table that is erased and
  corrected
depends_on: [10, 28, 32]
group: Retention and privacy
completed_at: 2026-12-10T12:33:30Z
outcome: completed
---
**Why.** Not everyone accepts a destroyed key as erasure. The EDPB's guidelines on append-only ledgers (02/2025) say that encrypted personal data is still personal data and that every cipher has a limited life; the CNIL says such techniques come close to erasure without having strictly the same effect. And under encryption a correction (GDPR Art. 16) is a rewrite of history. Verraes's "forgettable payload" answers both: the event holds a reference, the value lives in a table that can change, erasure is a `DELETE` and correction an `UPDATE`. The price is a log that no longer stands alone — a second read on every decode, and a backup of the events without that table is missing the values.

**What to build.**
- A second protection for declared fields, chosen per source or per field, with the same declarations and the same reading after erasure as encryption: the erased value.
- **Writing.** Each declared field's value goes to a row of a values table, keyed by subject and event, and the stored payload holds a reference in its place. The row commits with the event: in the append's transaction on Postgres and SQLite, in its batch on D1.
- **Reading.** References are resolved for a whole load or a whole page of a reader with one query, not one per event.
- **`forget`** deletes the subject's rows, in the same transaction as its marker.
- **`correct(subject, …)`** replaces a value in every event that holds it, or in one event, and appends a `SubjectCorrected` marker to the framework's stream so that read models and snapshots follow, as they follow `forget`.
- Snapshots and queued commands take the same protection as they do under encryption.
- The subject index and the export work unchanged.

**Decide first.**
- One row per field, or one row per event and subject holding that subject's fields as an object. The second is one insert and one lookup per event.
- What `correct` is addressed by: a category ("every `name` of this subject"), an event and a path, or both.
- Whether the values table may live in another database. It then cannot commit with the event, and a crash between the two leaves a reference to nothing, which has to read as erased.
- Whether a value may be both: kept in the table and encrypted there under the subject's key.

Record the choices in this task before building.

**Tests first.**
- The stored payload holds no declared value, on any store.
- After `forget` the rows are gone, `load` gives the erased values, and another subject is untouched.
- After `correct`, every load, a rebuild and a read model behind a checkpoint show the new value, and the old one is in no table.
- A failed append leaves no row; a row with no event is never left behind by a retry.
- A load of an aggregate with five hundred events runs a bounded number of queries.
- Upcasters still run on a payload with its values put back.
- On both Postgres drivers, on SQLite and on D1.

**Example.** The shape intended; names may change in the building.

```ts
const CustomerRepositoryLive = Layer.effect(
	CustomerRepository,
	makePgRepository({
		...customerSource,
		evolve,
		initial,
		// Declared fields go to `personal_values`; the log keeps references.
		protect: keptApart({ table: "personal_values" }),
	}),
);

// events.payload: { "_tag": "CustomerRegistered", "id": "cus-1", "name": "pv1:8f2c…", "email": "pv1:8f2c…" }

yield* correct("cus-1", { category: "name", value: "Ada King" });
yield* forget("cus-1", { reason: "erasure request" });
```

Ship it as `examples/pg-kept-apart/main.ts`: the customers of the forgetting example under this protection, one corrected and one forgotten, with checks that the events table never held a name and that the read model follows both.

**Docs.** README: the two protections side by side — what each costs on a read, what a backup of each holds, which survives a broken cipher, which allows correction — and how to choose.

**Done when.** Personal data can be kept out of the log altogether, erased by deleting it and corrected in place, with the same declarations as encryption, and `bun run check` passes.

**Out of scope.** Moving a source from one protection to the other, which is a rewrite of stored payloads; a values store outside the database, such as a token vault service.

**Decisions.** Recorded before building.

- **Per source.** `protect: keptApart()` is chosen per source, as `encrypted()` is, from the same declarations. A source is under one protection or the other; per field is not offered — a field that needs the other protection goes in a source of its own.
- **One row per event and subject.** The values table holds one row per (owner, subject): the owner is the event's id, or `snapshot:<aggregate type>:<aggregate id>` for a snapshot, and the row's `fields` is an object of that subject's declared values in the event, keyed by their place in the payload, each with its category, path and label. One insert per event, one lookup per load or page (`owner = ANY(...)`), and `forget` is `DELETE ... WHERE subject = $1`. The row also carries the aggregate's type and id, for the export and the evidence.
- **The reference carries what reading needs, never the value.** A declared value is replaced by `pv1.KEPT.<label>.<erased>` (base64url segments): the label and the erased value travel with the event, as they do under encryption, so a reference whose row or slot is gone reads as the erased value with its label reported, with no schema and whatever an upcaster later does. Where the reference sits is what it resolves by: a reference copied to another place or event finds no slot there and reads as erased. A string that already reads as a reference is refused on write.
- **`correct` is addressed by both**: `{ category, value }` replaces every value of that category the subject has, in every event; `{ eventId, path, value }` replaces the one at that declared path of that event. `value` is JSON as the field's codec writes it. A correction updates the rows, deletes the subject's snapshots (as `forget` does) and appends a `SubjectCorrected` marker — the subject, what was addressed, a reason and an actor, never the value — to the subject's stream in the framework's own `$corrected` aggregate type, not `$subject`, whose only event stays the forget marker. A projection follows it with `correct: (subject, correction) => …`, as it follows `forget`, reading the new value from where it reads anything (a load, the values).
- **The values table lives in the events' database**, reached through the same client, so the row commits with the event; another database is not offered (a values store outside the database is out of scope). A reference whose row is missing reads as erased all the same.
- **Not both.** A value kept apart is not also encrypted under the subject's key: correction and erasure are then plain statements, and the table's protection is the database's own — its access control and a backup retention no longer than the erasure deadline. A source that wants a cipher uses `encrypted()`.

## Comments

### @agent at 2026-12-10 12:33:30 +00:00

Done in 6 slices (split by the splitter, split#1):
- pg-write-read          Declared fields kept apart: the protection and its Postgres write and read           landed 6085b77
- pg-forget              forget erases a kept-apart subject on Postgres by deleting its rows                  landed 9587a7f
- pg-correct             correct replaces a kept value on Postgres, and read models and snapshots follow      landed c661325
- pg-example-docs        The kept-apart example on Postgres and the README comparison of the two protections  landed 7e04662
- sqlite-write-read      Kept-apart fields written and read on SQLite and D1                                  landed 733cf95
- sqlite-forget-correct  forget and correct for kept-apart fields on SQLite and D1                            this change

run 01M9F3KKNDGJSYBNCC9JCVQBTS
