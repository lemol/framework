---
title: "A subject's processing can be restricted: the data stays and commands about
  them are refused"
depends_on: [32]
group: Retention and privacy
completed_at: 2026-12-10T04:58:26Z
outcome: completed
---
**Why.** Between "process as usual" and "forget" there is a third state a person can ask for: keep the data and stop using it, while a dispute over its accuracy or over the ground for processing is settled (GDPR Art. 18). The pieces exist once a subject has a state: a place every write passes through, and a log every consumer follows.

**What to build.**
- `restrict(subject, { reason, actor })` and `liftRestriction(subject, …)`. Each appends a marker — `SubjectRestricted`, `SubjectRestrictionLifted` — to the framework's stream, beside `SubjectForgotten`.
- While a subject is restricted, a dispatch that would append an event holding the subject's declared data fails with a typed `ProcessingRestricted`, on every instance. A command the application marks as allowed still runs: Art. 18(2) permits storage, legal claims and what the subject consents to.
- Projections and subscriptions go on: they follow the markers like any event, so a read model can flag or hide the subject's rows.
- `subjectStatus(subject)` answers `active`, `restricted` or `forgotten`, for a query path the framework does not see.
- `exportSubject` and `forget` work on a restricted subject.

**Decide first.**
- How a command is marked as allowed under restriction: by tag in the bus's config, or by a dispatch option with a reason that is stored.
- Whether queued commands of a restricted subject wait or are rejected.

Record the choices in this task before building.

**Decided.**
- Allowed commands under restriction are declared by tag in the bus's config (`allowWhenRestricted?: ReadonlyArray<Command["_tag"]>`). That keeps the GDPR Art. 18(2) exceptions static, compile-time checked against `Command["_tag"]`, centrally auditable beside `workflows`, safe across cascaded `nextCommands` (each command is checked individually so an allowed command cannot cascade into a disallowed one), and unchanged across `CommandQueue` without widening `DispatchOptions`. Callers that also want to record a specific consent or legal-claim reference already pass it in `DispatchOptions.context`, which lands in every event's metadata.
- Queued commands of a restricted subject are rejected, not held waiting. A restriction under Art. 18 lasts as long as a dispute (days or weeks, or until erasure); holding commands in `effect_queue` would either exhaust `maxAttempts` or deliver stale commands once lifted. `ProcessingRestricted` is not in `CommandQueue`'s `retryable` set (`StorageError` and `ConcurrencyConflict` only), so the worker treats it as a terminal rejection and passes it to `onRejected` (while a queued command whose tag is in `allowWhenRestricted` runs normally).

**Tests first.**
- A restricted subject's command fails with `ProcessingRestricted` on three nodes; an allowed one runs; another subject's runs.
- A read model flags the subject at the marker and clears it when the restriction is lifted, and a rebuild gives the same.
- Lifting restores dispatch; restricting twice appends one marker.
- On both Postgres drivers, on SQLite and on D1.

**Example.** The shape intended; names may change in the building.

```ts
yield* restrict("cus-1", { reason: "accuracy contested", actor: "dpo-2" });

yield* bus.dispatch({ _tag: "SendOffer", id: "cus-1" });
// fails: { _tag: "ProcessingRestricted", subject: "cus-1" }

yield* subjectStatus("cus-1");
// "restricted"

yield* liftRestriction("cus-1", { reason: "corrected", actor: "dpo-2" });
```

Extend the example that forgets a customer with a third customer who is restricted, refused an offer, and restored.

**Docs.** README: what restriction stops and what it leaves running, and that reads through a read model are the application's to gate.

**Done when.** A subject's data can be frozen and unfrozen without being erased, and `bun run check` passes.

**Out of scope.** Objection to one purpose among several (Art. 21); gating reads of read models.

## Comments

### @agent at 2026-12-10 04:58:26 +00:00

Done: Implemented GDPR Art. 18 processing restriction (`restrict`, `liftRestriction`, `subjectStatus`, `ProcessingRestricted`, and `allowWhenRestricted`) across Postgres (both drivers), synchronous SQLite (`bun:sqlite`, `node:sqlite`), and asynchronous SQLite (`bun:sqlite`, `node:sqlite`, Cloudflare D1, libSQL).

#### Decisions recorded in task 37
- Allowed commands under restriction are declared by tag in the command bus config (`allowWhenRestricted?: ReadonlyArray<Command["_tag"]>`), checked per command (including cascaded `nextCommands`), and propagated to `encrypted()` via `AllowRestricted` (`Context.Reference<boolean>`).
- Queued commands of a restricted subject are rejected rather than held waiting: `ProcessingRestricted` is not in `CommandQueue`'s `retryable` set (`StorageError` and `ConcurrencyConflict` only), so workers invoke `onRejected` (while queued commands in `allowWhenRestricted` succeed).

#### What was built
- **Core (`src/core/forget.ts`, `types.ts`, `payload.ts`, `projection.ts`)**: Added `SubjectRestrictedEvent`, `SubjectRestrictionLiftedEvent`, `SubjectEvent`, `subjectStream`, `subjectSource`, `SubjectStatus`, `ProcessingRestricted` (in `DataError` and `dataTags`), `AllowRestricted`, and `isRestrictedMarker`/`isRestrictionLiftedMarker`/`isSubjectMarker`; updated `isForgottenMarker` to accept any positive integer version on `$subject/<subject>`; added optional `restrict` and `liftRestriction` hooks to `defineProjection` and updated late-event marker replay in `src/utils-pg/projections.ts` to use `isSubjectMarker`.
- **Privacy & stores (`src/privacy/*`, `src/privacy-pg/*`, `src/privacy-sqlite/*`, `src/eventstore-sqlite/index.ts`)**:
  - Added `subject_restrictions` table DDL to `installPgSubjectKeys`/`installPgErasure` and `installSqliteSubjectKeys`/`installSqliteAsyncSubjectKeys`/`installSqliteErasure`/`installSqliteAsyncErasure`.
  - Enforced restriction in `encrypted()` (sync, effect, and D1/async batch paths, with a `NULL` PK guard statement in D1 batches and `FOR SHARE` + advisory xact lock on Postgres). Snapshots and reads (`decode`, `exportSubject`, projections, `forget`) remain permitted.
  - Added `restrict`, `liftRestriction`, and `subjectStatus` to `Erasure` (`makePgErasure`, `makeSqliteErasure`, `makeSqliteAsyncErasure`), updated `forget` to clear any active restriction and append `SubjectForgotten` at `maxVersion + 1`, and refused `restrict`/`liftRestriction` on forgotten subjects with `SubjectForgotten`.
- **Command buses (`src/monolith-pg/bus.ts`, `src/monolith-sqlite/bus.ts`)**: Added `allowWhenRestricted` to `PgCommandBusConfig`, `CommandBusConfig`, and `BatchCommandBusConfig`, providing `AllowRestricted` per command.
- **Example & docs**: Extended `examples/pg-forget/main.ts` with a third customer (`cust-3`) who is restricted, refused `SendOffer` with `ProcessingRestricted`, allowed `ChangeEmail`, flagged in both inline and checkpointed read models, and restored via `liftRestriction` + rebuild. Documented restriction in `README.md` under "Restricting processing".

#### Searches & verification
- Searched `src/` and `test/` for pinned lists/guards altered by this change: `rg -n "SubjectForgotten|forgottenStream|forgottenSource|isForgottenMarker" src/`, `rg -n "makePgSubjectKeysTableSql|makeSqliteSubjectKeysTableSql|makeSqliteSubjectKeysIndexSql" src/ test/`, `rg -n "SubjectKeyStore" src/ test/`, and `rg -n "AccessNotDeclared|isAccessNotDeclared" src/eventstore-sqlite/index.ts`.
- `bun run lint` — 0 warnings, 0 errors, formatting clean.
- `bun run typecheck` — 0 errors.
- `bun run test:boundaries` — 11 pass, 0 fail.
- `bun test test/core/forget.test.ts test/privacy/encrypted.test.ts test/privacy-pg/restriction.test.ts test/privacy-pg/erasure.test.ts test/privacy-sqlite/restriction.test.ts test/privacy-sqlite/erasure.test.ts test/privacy-sqlite/append.test.ts test/boundaries.test.ts` — 181 pass, 0 fail (covers both Postgres drivers, sync SQLite, async SQLite, Cloudflare D1, and libSQL).
- `bun test test/examples.test.ts -t pg-forget` — 2 pass, 0 fail (both Postgres drivers).
Done by resolve#1: Rebased `nzila/01M9F3KKQ4A3QVT4XFQDZ4CNA9` onto `6085b77a9acf55671ca6a33ea8e1ab033e79ca81` from fork `f1b08b1855090c996e749f6c34c57ef1ca4af09b` (resulting commit `f31adb5` (landed as `1b18fc2`)) and resolved the single conflict in `src/privacy/encrypted.ts`.

#### Resolution
- `src/privacy/encrypted.ts`: Base commit `93203bd` extracted plan walking (`planOf`, `isAggregateSubject`, etc.) into `src/privacy/plan.ts`, removing `isAggregateSubject` from `src/privacy/encrypted.ts`; commit `2b8ac5b` (landed as `1b18fc2`) added `processingRestricted` beside `isAggregateSubject`. Kept `processingRestricted` and dropped the now-unused `isAggregateSubject` import so both sides' intents survive.

#### Searches & verification
- Searched for the changed symbols in `src/` and `test/`: `rg -n "processingRestricted|isAggregateSubject" src/privacy/ test/privacy/ test/privacy-pg/ test/privacy-sqlite/`.
- `bun run lint` — 0 warnings, 0 errors, formatting clean.
- `bun run typecheck` — 0 errors.
- `bun test test/privacy/encrypted.test.ts test/privacy-pg/restriction.test.ts test/privacy-sqlite/restriction.test.ts` — 34 pass, 0 fail.
- `git status` — clean working tree, no rebase in progress.
Review: approved (5/5)
Restriction (framework:37) approved. A subject's processing freezes and unfreezes without erasure on every store, and the one commit matches the task and project rules.

What was asked, where it is pinned:
- restrict/liftRestriction append markers beside SubjectForgotten: SubjectRestricted and SubjectRestrictionLifted on the $subject stream, appended at maxVersion+1 (src/core/forget.ts, src/privacy-pg/erasure.ts, src/privacy-sqlite/erasure.ts). Pinned by PG marker-version assertion [[1, SubjectRestricted],[2, SubjectRestrictionLifted]] (test/privacy-pg/restriction.test.ts, three-node test) and by appended/restrictedAt assertions in both SQLite suites.
- Restricted dispatch fails with typed ProcessingRestricted on every instance: enforced in encrypted() via a per-write subject_restrictions point lookup (FOR SHARE on Postgres, PK lookup on SQLite/D1), checked before and after key minting, carried per command through AllowRestricted. Pinned on three bus instances on both Postgres drivers (test/privacy-pg/restriction.test.ts, three-node test), on three nodes for every async driver incl. D1 and libSQL (test/privacy-sqlite/restriction.test.ts, async suite), and single-node for sync SQLite (bun:sqlite, node:sqlite). Allowed-tag commands still run (CorrectEmail/ChangeEmail via allowWhenRestricted), another subject's commands run, and cascaded nextCommands are re-checked per command (run()/dispatch() recompute allowedWhenRestricted.has per command in src/monolith-pg/bus.ts and src/monolith-sqlite/bus.ts).
- Allowed commands declared by tag in bus config; queued commands rejected: matches both recorded Decisions exactly (no dispatch-option alternative, no waiting; ProcessingRestricted is outside CommandQueue's retryable set). Pinned by the PG queue test asserting onRejected gets {SendOffer, ProcessingRestricted} while CorrectEmail runs.
- Projections/subscriptions follow markers: defineProjection restrict/liftRestriction hooks ride on subjectSource; late-event replay uses isSubjectMarker (src/utils-pg/projections.ts). Pinned by flag-at-marker, clear-on-lift, and rebuild-gives-same assertions inline and checkpointed on PG and SQLite.
- subjectStatus answers active/restricted/forgotten (forgotten wins via destroyed key; restrict/lift on a forgotten subject fails SubjectForgotten). Pinned in all suites.
- exportSubject and forget work while restricted; forget clears the restriction row and appends SubjectForgotten; restricting twice appends one marker (ON CONFLICT DO NOTHING + restrictedAt of the first row, asserted equal). All pinned.
- Example: pg-forget extended with cust-3 (restrict, refused SendOffer, allowed ChangeEmail, flagged/cleared in both read models, lift, rebuild); passes on both PG drivers (test/examples.test.ts, pg-forget, 2 pass).
- Docs: README Restricting processing states what stops, what keeps running, and that read-model reads are the application's to gate.
- Done when: bun run check passed on this commit (check.command bun run check, check.passed 1b18fc2a25d00c68cbd87e7e0124b07dd4d58ed2).

Decisions vs code: no contradiction. allowWhenRestricted is produced by real composition (examples/pg-forget/main.ts:424) as well as tests, so the config field is not tests-only.

Comments: none to walk. I read the task file end to end; it carries no Comments section, and the brief lists no pre-start comments. Count 0, no authors.

Implementer's stated gap (full bun run check deferred to the check stage): discharged, not held open. The Done-when command is the project's configured gate and check.command is that same gate (bun run check); it passed on 1b18fc2, and the land runs it again.

Commits: one implementer commit, 1b18fc2 feat: restrict and lift subject processing across Postgres, SQLite and D1, subject in project style (feat:/fix:/docs:). No nzila:-subject implementer commits; the branch contains no other new commits.

Checks I ran (this turn, targeted only; the suite belongs to check/land): bun run lint 0 warnings 0 errors on 243 files/136 rules (base 0/0 on 241 files, so no increment); bun run typecheck clean; test/boundaries.test.ts 11 pass; test/privacy-sqlite/restriction.test.ts 6 pass (sync x2, async x4 incl. D1 and libSQL); test/privacy-pg/restriction.test.ts 6 pass (3 tests x effect+bun drivers); test/examples.test.ts -t pg-forget 2 pass; privacy-sqlite erasure+append 78 pass; boundaries included in the 41-pass core run.

Reversal: in a detached HEAD scratch copy I flipped line 325 of test/privacy-pg/restriction.test.ts from toBe("restricted") to toBe("active"); the three-node test failed on both drivers (2 fail, 4 pass) and the scratch was removed. The assertion is load-bearing.

Predicate class probe (bun -e, 13 inputs): isForgottenMarker accepts v1/v2 but refuses v0, fractional versions, wrong payload subject, wrong aggregateId, schemaVersion 2, wrong event type; isRestrictedMarker refuses payload-subject mismatch; isSubjectMarker refuses non-markers. Deliberately not tried: schemaVersion 0 markers and empty-string subjects, which the stores never write; the constructors always write schemaVersion 1 with the subject id.

Scale cost: the per-write check is a PK point lookup (EXPLAIN QUERY PLAN: SEARCH subject_restrictions USING COVERING INDEX), 20k in-memory lookups in 5ms; one extra SELECT per distinct subject per append plus one advisory xact lock per lifecycle transition. No test measures it, but the DDL (TEXT PRIMARY KEY) bounds it.

Notes, not findings: sync SQLite pins one bus instance rather than three, but its enforcement reads the same shared table per write with no per-instance cache, and three-instance behavior is pinned on PG x2 and async x4 drivers; lift-twice idempotency is pinned on PG, lift-once on SQLite. No open findings.

run 01M9F3KKQ4A3QVT4XFQDZ4CNA9
