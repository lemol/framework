---
title: "Reading a subject's protected data is recorded: who, when and why"
depends_on: [30, 41]
group: Audit and integrity
completed_at: 2026-12-10T02:17:48Z
outcome: completed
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

**Decision.** A record cannot be lost by default. It is written before the read hands anything back: in the reader's own transaction where there is one (a synchronous SQLite load, a Postgres read inside `withTransaction`), and in a statement of its own otherwise. A read whose record cannot be written fails, so no protected value leaves the store unrecorded. The cost is the one the brief names: a read needs a write, and a read-only replica cannot serve it alone. An application that reads from a replica, or that would rather lose a record than a read, gives the access log a sink of its own (`AccessSink`): one over a client to the primary, or one that buffers and flushes, which it then owns the loss of. A record written in a transaction that rolls back goes with it, as anything else in it does; a sink over a client of its own writes outside it.

Records are kept for ever. Nothing here prunes them: six years is HIPAA's floor (164.316(b)(2)) and twelve months PCI DSS's (10.5.1), and only the application knows which rules it is under. The table refuses `UPDATE` and `DELETE` by trigger, so pruning is an operator's act: drop the guard, delete, restore it. A scheduled prune belongs with the retention rules (framework:38), not here.

Records are not sealed in this task, and have no chain of their own. A chain of their own would be a second sealer to verify beside the log's; the tamper-evident log (framework:42) already knows how to hash, sign and verify a table's rows in order. The access table is append-only by trigger now, and framework:48 extends the log's sealer to it.

How it is built, so the choices above hold on every store. The record is written where a declared field is opened: in `encrypted()`'s decode, where a key is found for a protected value. The subject comes from the key's own row, which every open already reads and caches, asked for after `open` (`SubjectKeys.subjectOf`) so a service that wraps `open` still sees every read (`git grep -n "const row = yield\* store.byKeyId" 4e4c4c9 -- src/privacy/keys.ts` prints `src/privacy/keys.ts:400`), not from the current declarations, so a field an upcaster since moved still names its subject. A synchronous SQLite decode runs its effect with `Effect.runSync` (`git grep -n "Effect.runSync" 4e4c4c9 -- src/privacy/encrypted.ts` prints `:429`), so it reads the reader and the scope off the fiber that called it (`Fiber.getCurrent()`), and its sink must complete synchronously, as the SQLite one does. What kind of read it is lives in core (`ReadScope`): the buses mark a dispatch, a projection source marks a projector unless something already marked the read, a process manager marks itself, and the subject index marks an export. One record per subject and per call: a call is a `withAccess`, a Postgres `load`, or a subject-index read, each of which carries its own set of what it recorded. `AccessNotDeclared` joins core's `DataError`, as `SubjectForgotten` did, so it reaches a caller typed on every store; the synchronous SQLite transaction passed only two tags through (`git grep -n 'err._tag === "SerializationError" || err._tag === "StorageError"' 4e4c4c9 -- src` prints `src/eventstore-sqlite/index.ts:283`) and now passes this one too. Without an `AccessLog` in context nothing is recorded and nothing is required: recording is turned on by providing one.

There is no values table yet (`git ls-tree -r --name-only 4e4c4c9 todo | grep "/33-"` prints the open `todo/retention-and-privacy/33-…`), so a read of it is not recorded here; that task records its reads through the same `AccessLog`.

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

## Comments

### @agent at 2026-12-10 02:17:48 +00:00

Done: Built framework:43: reads of a subject's protected data are now recorded with who read them, when and why. Decisions are in the task file (commit 81858c4):
- A record cannot be lost: it is written before the read hands anything back, in the reader's transaction where there is one, and a read whose record fails to write fails.
- Records are kept for ever: append-only by trigger, nothing prunes them, and pruning is left to framework:38.
- Records are not sealed yet and have no chain of their own; filed as framework:48 (todo/audit-and-integrity/48-…).

What changed
- core/access.ts (new):
  - `ReadScope`: what kind of read this is (query, dispatch, projector, process-manager), plus an optional `what`, which an export sets.
  - `readingAs(kind)` keeps an existing non-query mark, so an inline projection stays part of its dispatch.
  - `readingFor(what)`, `AccessCall` with `oneAccessCall` (the per-call dedupe set), `AccessWhat`, and `AccessNotDeclared`.
  - `AccessNotDeclared` is added to `DataError` and to `dataTags`, and `runSqliteTransaction` passes its tag through.
- privacy/access.ts (new):
  - `withAccess` provides a reader and a fresh call.
  - `AccessRecord` holds id, subject, actor (null without a reader), purpose, emergency, what, at, instance and kind.
  - `AccessSink`, `AccessLog`, `makeAccessLog` / `layerAccessLog` with options `requireAccess`, `emergencyPurposes`, `record{queries,dispatches,projectors,processManagers}` and `instance`.
  - `accesses(filter)`, `recordAccess`, and `layerMemoryAccessSink`.
- encrypted() decode:
  - After it opens keys and authenticates values, it records one entry per subject and aggregate through the `AccessLog` in context, falling back to the one present at bind time.
  - The subject comes from `SubjectKeys.subjectOf`, a new optional method that reads the key cache after `open`. `open` is still called, so a service that wraps `open` sees every read. Without `subjectOf`, it falls back to the current declarations.
  - The sync face runs its effect with the calling fiber's `ReadScope`, `AccessCall`, `CurrentReader` and `AccessLog` (`provideCallerAccess` via `Fiber.getCurrent`).
- Marks:
  - Every bus dispatch is marked `readingAs("dispatch")`: monolith-pg, sqlite sync, sqlite batch.
  - Projection-source decoders are marked "projector" (core/projection.ts), and the process manager is marked "process-manager".
  - Subject index `subjectEvents` and `exportSubject` (pg, sqlite, sqlite-async) are marked `{ export: subject }` as one call.
  - A pg `load` is one call, so its snapshot and tail make one record.
- privacy-pg/access.ts: the `subject_access` table. Its UPDATE/DELETE row trigger and TRUNCATE statement trigger are guarded by DO blocks, so install can be rerun. Also `installPgSubjectAccess` and the sink, which writes one statement through `jsonb_to_recordset($1::text::jsonb)` and reads back in seq order, plus `layerPgAccessLog`.
- privacy-sqlite/access.ts: the table with no-update/no-delete triggers, a sync sink, an async sink (D1 and libSQL), installs for both, and `layerSqliteAccessLog` / `layerSqliteAsyncAccessLog`.
- The sync SQLite subject index now lifts its decoder. Before, a DataError thrown by a sync decode was a defect there.
- examples/pg-access/main.ts as the brief asks, wired into test/examples.test.ts and examples/README.md.
- README section "Recording who read protected data": what is recorded and what is not; that reads of read models are recorded only where `recordAccess` is called; emergency access; `requireAccess`; loss, retention and sealing; and how sync SQLite reads the reader.

Tests, written first. The pg file first failed with "Export named 'accesses' not found".
- test/privacy-pg/access.test.ts covers both pg drivers, 22 pass. Cases:
  - once per call with actor and purpose;
  - no reader gives a null actor;
  - snapshot plus tail gives one record;
  - dispatch and projector write none, and both are recorded when turned on;
  - process manager writes none, and is recorded when turned on;
  - `requireAccess` refuses load, `subjectEvents` and `recordAccess` with AccessNotDeclared;
  - an emergency read is recorded with queries off and inside a dispatch;
  - another person's aggregate is listed under the subject;
  - export, `recordAccess` and the filters;
  - forget keeps the record, and UPDATE, DELETE and TRUNCATE are refused.
- test/privacy-sqlite/access.test.ts, 16 pass:
  - sync on bun:sqlite and node:sqlite: the same cases through the sync bus and projector, plus export and append-only;
  - async on bun, node, D1 and libSQL: load inside and outside `withAccess`, and a batch dispatch is neither recorded nor refused.
- test/privacy/access.test.ts, 3 pass: the subject comes from the key when an upcaster moved the referrer's field; a failing sink fails the read; an erased field records nothing.
- Reversals, each checked failing and then restored:
  - pg bus mark: 6 fail;
  - projector mark: 4 fail;
  - pg load `oneAccessCall`: 2 fail;
  - process-manager mark: 2 fail;
  - sqlite sync bus mark: 4 fail;
  - batch bus mark: 4 fail (bun, node, D1, libSQL);
  - `provideCallerAccess`: 12 fail;
  - `subjectOf` removed from `layerSubjectKeys`: 1 fail.

Review of my own path: the first design preferred an `openWithSubject` over `open`, which bypassed a wrapped `open`. test/privacy/encrypted.test.ts "opens each key a page names once" and encrypted-async "protects events, snapshots, dispatches and batch projections" caught it (5 fails). It was replaced by `subjectOf` (a0a4429), and both pass.

Commands run
- `bun run lint`: exit 0.
- `bun run typecheck`: clean.
- Focused set: `bun test test/privacy test/privacy-pg test/privacy-sqlite test/core test/contracts test/distributed-pg test/monolith-pg test/monolith-sqlite test/eventstore-pg/{repository,payload,encrypted}.test.ts test/eventstore-sqlite/{encrypted,encrypted-async,tagged-encrypted,tagged-encrypted-async,lifecycle,lifecycle-async,payload,payload-async,index}.test.ts test/utils-pg/projections.test.ts test/utils-sqlite test/testing test/boundaries.test.ts` gave 812 pass, 1 fail.
  - The failure was boundaries "privacy imports nothing but core": I had imported `node:os`.
  - Fixed in 6b7c56e. After that, `bun test test/boundaries.test.ts test/privacy` gave 243 pass.
- `bun test test/examples.test.ts` (whole file): 26 pass. pg-access passes on both drivers.
- `todo check --dir todo`: no problems.

Search for tests pinning the changed values: `grep -rlnE "LifecycleMigrationRequired|\"StorageError\" \|\||openWithSubject|SubjectKeys.of|SyncSubjectKeys|makeSqliteKeyAccess|Transaction failed and rolled back|projectionSourceSync|makeProcessManager|DataError\[" test`. It found contracts/postgres, core/observability, distributed-pg/{context,process}, eventstore-sqlite/{encrypted,lifecycle,lifecycle-async}, privacy-sqlite/append and privacy/encrypted. All are in the run above.

No nzila corpus was involved, and there were no review notes. I left the dev schema my manual example run created dropped. A home follow-up, framework:48, is in this commit; nothing was filed abroad.
Review: approved (5/5)
review#1 of framework:43 (reads of protected data recorded). Read the whole diff base 4e4c4c99...HEAD (32 files, +3061/-45). APPROVED.

What the task asked vs where it is:
- withAccess({actor,purpose},effect): done, src/privacy/access.ts:381 (+CurrentReader 149, AccessCall one-shot 384).
- The record (one per subject per call: subject/actor/purpose/what/at/instance; subject_access append-only or app sink): done. Decode-time write in src/privacy/encrypted.ts:933-939; pg table+sink src/privacy-pg/access.ts:53-108,146-226; sqlite sync+async src/privacy-sqlite/access.ts:45-61,197-261. Values-table reads: pushed back with reason (no values table exists; framework:33 open, decision recorded in task file lines 32 + 30).
- Not recorded by default (dispatch/projector/process-manager), each toggleable: done. Marks in src/monolith-pg/bus.ts, src/monolith-sqlite/bus.ts, src/core/projection.ts (readingAsProjector), src/distributed-pg/process-manager.ts; options record.{dispatches,projectors,processManagers} src/privacy/access.ts:204-218; docs README 665-685.
- requireAccess -> typed AccessNotDeclared, else null actor: done. src/core/access.ts:89-111, src/privacy/access.ts:241-245; DataError widened src/core/types.ts + dataTags src/core/payload.ts; sqlite txn passthrough src/eventstore-sqlite/index.ts:280-285.
- Emergencies always recorded + accesses({emergency:true}): done, src/privacy/access.ts:236-239,302-325.
- accesses({subject,actor,purpose,from,to}): done, pg 171-223 + sqlite 138-183, purpose string|list, from inclusive/to exclusive.
- recordAccess(subject,{what}): done, src/privacy/access.ts:297-302,403-407.
- Ids+codes, forget leaves the record: done, pg test pins; triggers refuse UPDATE/DELETE (+TRUNCATE on pg).
- Example examples/pg-access/main.ts: done (clinician, clerk+billing, emergency, recordAccess invoices, refusal, accounting, emergency list); wired test/examples.test.ts + examples/README.md; runs green on both pg drivers (2 pass).
- Docs: done, README 622-713 (what is/is-not recorded, read-model rule, emergency, requireAccess, loss/retention/sealing, sync-SQLite fiber note).

Tests-first cases, each pinned (pg suite runs both drivers; sqlite sync bun+node and async bun/node/D1/libSQL):
- load in withAccess once per call + actor/purpose: test/privacy-pg/access.test.ts "records a load inside withAccess once per call..." (22-file suite, 22 pass); test/privacy-sqlite/access.test.ts same name (16-file suite green).
- dispatch+projector none by default, recorded when on; process-manager none/by-default+on: pg "records nothing for a dispatch or a projector by default", "records a dispatch and a projector when turned on", "records nothing for a process manager..."; sqlite "records nothing for a dispatch or a projector by default, and both when turned on"; async batch dispatch neither recorded nor refused.
- requireAccess refusal + nothing handed back: pg "refuses a read outside withAccess..." (load, subjectEvents, recordAccess all AccessNotDeclared); sqlite same name; async "refuses one outside it when required".
- emergency with queries off (+inside dispatch): pg + sqlite "records an emergency read whatever else is turned off...".
- cross-aggregate subject listing: pg "lists for a subject the reads of other people's aggregates..."; sqlite "...other people's aggregates, and of their export".
- upcaster-moved field names key's subject: test/privacy/access.test.ts (3 pass); failing sink fails the read; erased field records nothing.

Task Comments: none is a checked claim. The task file (todo/.../43-....md, 61 lines) has no Comments section (grep for "comment" empty); the brief carries no "Pre-start task comments" and names no comment authors.

Implementer's stated gaps:
- Values-table reads: pushed back, valid (table does not exist; owned by framework:33; task file says that task records through the same AccessLog).
- `bun run check` not run by implementer: discharged by the check stage, not held open. check.command `bun run check` passed at check.commit 8eb40a1 (= check.passed); gate log shows 1408 pass + boundaries 11 pass.
- Sync SyncSubjectKeys.subjectOf lacks its own reversal pin: closed as not material here. Wiring is symmetric with the pinned effectful path (lifted encrypted.ts:452-457, provided append.ts:84, shared makeTransform selection logic pinned by test/privacy/access.test.ts upcaster test); remaining sync-specific code is a one-line indexed read in the same txn.
- Untested extras (pg read inside withTransaction joining the txn; tagged-query recording; recordAccess under record:{queries:false} following kind=query): closed. Sink-over-context-SqlClient joins the txn by construction; tagged queries share the decode path and README claims nothing about them; recordAccess-as-query is the consistent reading of the options (emergency still bypasses). Suggest (non-blocking) one doc line stating recordAccess follows the queries toggle.

Decisions vs code: agree on all three. No-loss: write-before-return (encrypted.ts:933), reader's txn where one exists, failing sink fails the read (pinned 8eb40a1). Keep-forever: append-only triggers, no prune path (prune deferred to framework:38). Unsealed: no chain; follow-up framework:48 filed.

Commits: all 10 branch commits are implementer's in project style (feat/fix/docs/test), none under `nzila: `; base's own `nzila: close` commits are below the base, untouched. Merge-base is the base itself: no rewrite below the slice. Home follow-up 48 (file + TODO.md line) landed together in c056015. No `nzila: ` subjects to rename; nothing to escalate.

Verification I ran (not the gate): `bun run lint` clean (fmt ok, oxlint no output); `bun test test/privacy/access.test.ts test/privacy-sqlite/access.test.ts test/boundaries.test.ts` 30 pass; `bun test test/privacy-pg/access.test.ts` 22 pass (pg reachable here); `bun test test/examples.test.ts -t pg-access` 2 pass.
Reversal in a detached scratch worktree of HEAD (removed afterwards): flipped `record?.dispatches ?? false` to true in src/privacy/access.ts -> sqlite suite went 16 pass to 10 pass / 6 fail (async batch dispatch then fails AccessNotDeclared under requireAccess; sync dispatch tests record instead of []). Tests pin the default-off behavior. Implementer's listed reversals (bus marks, projector mark, oneAccessCall, process-manager mark, provideCallerAccess, subjectOf) are consistent with the marks in the diff.
Predicates: exact-code matching for purposes/emergency (case-sensitive codes, correct); empty purpose list yields no rows on both stores (sqlite "0", pg empty IN set; pinned sqlite `purpose: []` -> []); from inclusive/to exclusive pinned by before/after windows.
Cost: one row per (subject, what) per call, one statement per read (pg single INSERT via jsonb_to_recordset); sqlite suite 16 tests in ~225ms, no perf test needed; nothing measures throughput and nothing needs to.
Linter: 0 warnings; base 0. No stale references: `openWithSubject` zero hits repo-wide; `subjectOf` only in the new key/encrypted/append paths above.

run 01M9EQFZY84VPV3VTFQEVKPQTT
