---
title: "Reading a subject's protected data is recorded: who, when and why"
depends_on: [30, 41]
---
**Why.** A write is already on the record: it is an event, with its actor. A read leaves no trace. Rules for health data ask for one: HIPAA's audit controls (45 CFR 164.312(b)) require a means to record and examine activity in systems that hold protected health information, and a person may ask for an accounting of disclosures over six years, each with its date, its recipient, what was disclosed and why (164.528). PCI DSS asks for a log of every individual's access to cardholder data (10.2.1.1), kept twelve months (10.5.1). ISO/IEC 27001 asks for the same of access to sensitive data in general (A.8.15). Protected fields give the framework a place to notice a read: opening one.

**What to build.**
- **Who is reading.** `withAccess({ actor, purpose }, effect)` puts the reader in the context of everything `effect` does. The purpose is one of the application's own codes.
- **The record.** When declared fields are opened outside a dispatch — a `load` made by a query, `subjectEvents`, `exportSubject`, a read of the values table — one record is written per subject and per call, not per field: subject, actor, purpose, what was read (aggregate or export), when, and which instance. To `subject_access` by default, append-only; or to a sink the application provides.
- **What is not recorded, and why.** A dispatch: its events are its record. A projector or a process manager: it is the system, and it would write a record per event for ever. Each is said in the docs and can be turned on.
- **Without a reader.** `requireAccess: true` makes opening a declared field outside `withAccess` fail with a typed `AccessNotDeclared`. Off, such a read is recorded with no actor.
- **Emergencies.** A purpose marked as emergency access is always recorded, whatever else is turned off, and `accesses({ emergency: true })` lists them for review (164.312(a)(2)(ii)).
- **`accesses({ subject, actor, purpose, from, to })`** reads the record back, which is the raw material of an accounting of disclosures. HIPAA leaves treatment, payment and operations out of an accounting; filtering by purpose is how an application does.
- **`recordAccess(subject, { what })`,** for a read the framework cannot see: a query over a read model.
- The record holds ids and codes. `forget` leaves it: it is evidence, and it names the subject only by an id that no longer leads anywhere.

**Decide first.**
- Whether a record may be lost. Written in the reader's own transaction it cannot be, but a read then needs a write, and a read-only replica cannot serve it. Buffered and flushed, it can be lost in a crash. Health rules lean to the first; say which is the default.
- How long records are kept. HIPAA asks six years of documentation; nothing here prunes them unless told.
- Whether records are sealed by the tamper-evident log or have a chain of their own.

Record the choices in this task before building.

**Tests first.**
- A `load` inside `withAccess` writes one record with its actor and purpose; a second load in the same call writes no second.
- A dispatch and a projector write none by default.
- With `requireAccess`, a read outside `withAccess` fails and returns nothing.
- An emergency read is recorded with recording otherwise off.
- `accesses` for a subject lists reads of other people's aggregates that hold the subject's data.
- On both Postgres drivers and on SQLite.

**Example.** The shape intended; names may change in the building.

```ts
const chart = yield* withAccess(
	{ actor: "dr-7", purpose: "treatment" },
	patients.load("pat-1"),
);

yield* accesses({ subject: "pat-1", from: lastYear });
// [{ subject: "pat-1", actor: "dr-7", purpose: "treatment",
//    what: { aggregate: ["Patient", "pat-1"] }, at: "2026-12-08T10:00:00.000Z" }]
```

Ship it as `examples/pg-access/main.ts`: a patient's record read by a clinician, by a billing clerk and once in an emergency, a read model queried through `recordAccess`, then the accounting for that patient and the list of emergency reads.

**Docs.** README: what is recorded, what is not, and that reads of read models are recorded only where the application calls `recordAccess`.

**Done when.** Who read a subject's protected data, when and why can be answered from a table, and `bun run check` passes.

**Out of scope.** Deciding who may read (authorization); alerting on unusual access; recording reads made with SQL outside the framework.
