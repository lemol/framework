---
title: "forget(subject, { scrub: true }) overwrites the subject's stored values
  through the rewrite of stored payloads"
depends_on: [32, 36]
group: Retention and privacy
completed_at: 2026-12-10T15:41:15Z
outcome: completed
---
**Why.** `forget` destroys the subject's keys and leaves the ciphertext in the events table: a database can delete, and no ciphertext should outlive its cipher. Task 32 left `scrub` out because the rewrite of stored payloads (task 36) did not exist yet.

**What to build.**
- `forget(subject, { scrub: true })` on `makePgErasure`, `makeSqliteErasure` and `makeSqliteAsyncErasure`: after the forgetting transaction, in batches, every event the subject index names has the subject's protected values replaced by their erased marker, through `rewriteEvents`, with its record.
- A source whose records must not be obscured while they are kept is left out by its retention rule.
- `verifyForgotten` names an event that still holds a value sealed under the subject's keys once a scrub was asked for.

**Tests first.**
- After `forget` with `scrub: true`, no stored payload holds a value sealed under the subject's keys; `load` and a rebuild give what they gave after a plain `forget`.
- Interrupted halfway and run again, it finishes.
- On both Postgres drivers, on SQLite and on D1.

## Comments

### @agent at 2026-12-10 15:41:15 +00:00

Done: framework:50 is done: `forget(subject, { scrub: true })` works on makePgErasure, makeSqliteErasure and makeSqliteAsyncErasure. Commit 058ea6b.

What it does
- `ForgetOptions.scrub`. After the forgetting transaction commits (and after onForgotten), `scrub` reads the event ids the subject index names. It runs `rewritePgEvents` / `rewriteSqliteEvents` / `rewriteSqliteAsyncEvents` with run name `scrubRunName(subject)`, the request's reason and actor, and batch size `ErasureOptions.scrubBatchSize`.
  - The transform is `scrubPayload` (privacy/erasure.ts). It walks the stored payload for every `pd1.A256GCM.` value whose key id is one of the subject's (from `SubjectKeyStore.versions`) and replaces it with the erased value that sealed value carries. That is exactly what decoding gives once the key is gone, so load and rebuild read the same. It needs no declarations and works at any schema version. Projections are not passed, so none goes stale.
- `Forgotten.scrubbed` is the number of events rewritten across every start.
- The ledger has a new `scrub` column. Postgres: `ADD COLUMN IF NOT EXISTS`. SQLite: `addScrub` in `makeSqliteErasureLedgerUpgrade`, guarded by `hasScrubColumn`. It is set by forget, defer and recordHeld (`scrub = l.scrub OR excluded.scrub` / `max`).
  - So rerunning `forget`, even without the option, resumes a stopped scrub, and the sweeper completing a deferred request scrubs.
  - `ErasureRequest.scrub?: true` and `ErasureLedgerEntry.scrub` (reapply).
- `installPgErasure` and the SQLite installs now also create the rewrite tables (`rewritesTable` option).
- Retention: `RetentionRule.scrub?: boolean` (validated, kept by `validateRetentionRule`). `keepsRecordsWhole` / `scrubCoverage`: a source with any declared field whose resolved rule has `scrub: false` is left out of the scrub and of the scrub check in verify.
- verifyForgotten:
  - `SubjectKeyEvidence.scrubbed`. Once the ledger says scrub and the source is covered, a value sealed under a destroyed subject key is `reason: "sealed"`.
  - `eventRemainder` now also counts a declared field's encoded erased value as gone, as `snapshotRemainder` already did. It is computed per event type from the source's declarations. Without this, scrubbed events reported "readable".
- README has a new "Scrubbing the ciphertext" paragraph, and the `Erasure.forget` doc mentions scrub.

Tests (PG written first; I saw them fail for the expected reasons: missing `scrubbed`, no `event_rewrites` table)
- test/privacy-pg/scrub.test.ts runs over both drivers (pgDrivers); test/privacy-sqlite/scrub.test.ts runs synchronous bun:sqlite and node:sqlite, and asynchronous bun:sqlite, node:sqlite, Cloudflare D1 (Miniflare) and libSQL. Each has 4 scenarios:
  1. After a plain forget, then forget with scrub: 4 payloads hold Ada's ciphertext before and 0 after (one is Bob's referral event naming her). Bob's 2 stay sealed. load(cus-1) and load(cus-2) equal those after the plain forget, and a projector rebuild gives the same rows. verify is empty and `request.scrub` is true. There are 4 rewrite records with the reason and actor.
  2. With a sealed payload put back by hand, verify names that event with `"sealed"`.
  3. A trigger refuses one event's update with batch size 1. The forget fails with 2 still sealed and verify names both. After dropping the trigger, forget without the option finishes: scrubbed 4, verify empty, 4 records.
  4. A source with retention `scrub: false`: scrubbed 0, ciphertext left, verify empty.
- test/core/retention.test.ts: `scrub` is kept, and a non-boolean is refused.

Commands run
- `bun run lint` (fmt check) + `bunx oxlint --disable-nested-config`: exit 0. `bunx tsc -p tsconfig.json --noEmit`: exit 0.
- `bun test test/privacy-pg/scrub.test.ts test/privacy-sqlite/scrub.test.ts`: 32 pass.
- Touched-value search: `grep -rln "makePgErasureLedgerSql|makeSqliteErasureLedgerSql|makeSqliteErasureLedgerUpgrade|deferred_until|eventRemainder|validateRetentionRule|installPgErasure|installSqliteErasure|installSqliteAsyncErasure|event_rewrites" test`. Those files ran with `bun test test/privacy-pg test/privacy-sqlite test/core/retention.test.ts test/integrity-pg test/integrity-sqlite test/eventstore-pg/rewrite.test.ts test/eventstore-sqlite/rewrite.test.ts test/distributed-pg/protected.test.ts`: 1245 pass, 2 skip, 0 fail.
- Examples that install the erasure (grep in examples/: pg-forget, pg-retention, pg-adopt, pg-distributed, pg-kept-apart): `bun test test/examples.test.ts test/boundaries.test.ts`: 43 pass.

Decisions for the reviewer
- The scrub writes the erased value each sealed value carries, not the declared erased value. A load is identical either way, and this also covers values an upcaster has since moved.
- The run name `{"scrub":"<subject>"}` puts the subject's id in the rewrite runs table, as the ledger and marker already do. The reason in each record is the request's reason, never the person.
- Exclusion by retention rule is source-level: any declared field whose resolved rule has `scrub: false` keeps the whole source out. An event is not partly kept.
Review: approved (5/5)
review#1: framework:50 scrub — approved.

What to build (each done):
1. forget(subject,{scrub:true}) on 3 makers, after txn, in batches, via rewriteEvents with record — done. src/privacy/erasure.ts ForgetOptions.scrub, Forgotten.scrubbed, ErasureRequest.scrub, ErasureLedgerEntry.scrub, ErasureOptions.scrubBatchSize/rewritesTable, scrubRunName/scrubPayload; src/privacy-pg/erasure.ts scrub() via rewritePgEvents (run scrubRunName(subject), reason/actor, batchSize, transform scrubs()?scrubPayload:undefined); src/privacy-sqlite/erasure.ts same via rewriteSqliteEvents/rewriteSqliteAsyncEvents; installs create rewrite tables (installPgErasure/installSqliteErasure/installSqliteAsyncErasure rewritesTable option).
2. Source left out by retention rule — done. src/core/retention.ts RetentionRule.scrub + validate; src/privacy/erasure.ts keepsRecordsWhole/scrubCoverage (any declared field with resolved scrub:false keeps whole source out); both erasures skip transform and verify check per scrubs(aggregateType).
3. verifyForgotten names sealed remainder once scrub asked — done. SubjectKeyEvidence.scrubbed, eventRemainder sealed branch + erased-value-as-gone, storedEventRemainder per-event erased map, verification passes scrubbed=ledger.scrub&&coverage in PG and SQLite.

Tests first (each pinned):
- No ciphertext after scrub; load+rebuild equal plain forget — pinned. test/privacy-pg/scrub.test.ts "overwrites every value..." (2 drivers x) and test/privacy-sqlite/scrub.test.ts same name on 6 targets (sync bun:sqlite/node:sqlite, async bun/node/D1/libSQL). Asserts sealedBefore 4, sealedAfter 0, bobSealed 2, scrubbedAda==plainAda, scrubbedBob==plainBob, rows equal, verify empty, request.scrub true, 4 records [reason,actor]. Re-derived: 5 events (3 cus-1 + Bob reg + referral); Ada in 3+referral=4, Bob in 2. Would fail if scrubPayload returned undefined (sealedAfter 4) or ledger dropped scrub. Reversal: in scratch copy swapped scrub reason to actor; 6 tests failed with Expected "erasure request 17" Received "dpo-2" at scrub.test.ts:418.
- Interrupted then rerun finishes — pinned. Both scrub suites "finishes when run again...": batchSize 1 + trigger on one update; forget fails, halfway 2 still sealed, verify names both sealed/sealed; after DROP TRIGGER forget without option finishes scrubbed 4, verify empty, 4 records. Pins ledger OR/max resume + rewrite run resume.
- Both PG drivers, SQLite, D1 — pinned. pgDrivers effect+bun (test/support/pg.ts:25): 8 pass. sqliteDrivers+asyncSqliteDrivers incl D1 Miniflare+libSQL (test/support/sqlite.ts:45,117): 24 pass. Ran: bun test scrub files 32 pass; rewrite+boundaries 73 pass; sqlite erasure 76 pass.
- Retention validation — pinned. test/core/retention.test.ts "keeps a rule's scrub..." 15 pass.

Task Comments: read task file todo/retention-and-privacy/50-forget-subject-scrub-true-overwrites-the-subject-s-stored.md (16 lines, no Comments section) and brief (no Pre-start task comments section): 0 comments, 0 authors.

Implementer gaps:
- SQLite tests written after code, only PG seen to fail — closed: tests pin behavior on all drivers (24 pass) and scratch reversal proves they fail; PG fail-first plus reversal discharges tests-first.
- No test for deferred/held scrub or reapply with scrub — pushed back: task names only direct forget + rerun; code path is same ledger OR (scrub=l.scrub OR excluded / max) plus same scrub(); sweeper completion preserves via OR (deferredForgetOptions carries no scrub but ledger does) and reapply passes entry.scrub; pinned resume test covers the OR mechanism. No task case missing.
- DO not in suite — pushed back: task names PG drivers, SQLite, D1; DO shares makeSqliteAsyncErasure, same code as async SQLite already covered on 4 async targets.

Commits: one implementer commit 058ea6b by lemol, subject feat:... matches project style; no nzila: subject. Base be37457 (nzila: close) below base, not in diff. Branch still contains base (git log shows be37457..HEAD only 058ea6b), no rewrite below.

Decisions: code matches all three (carried erased value; run {"scrub":subject} with request reason; source-level exclusion); no contradiction.

Check: check.command is "bun run check" (artifacts); discharged by check.passed 058ea6b and gate output. Lint: bun run lint (fmt check + oxlint --disable-nested-config) passes; oxlint alone 0 warnings, no increment. Did not run whole gate by hand.

Quantities/spec/cost: README 100 default verified against src/core/rewrite.ts DEFAULT_REWRITE_BATCH_SIZE=100; 4/4/0/2 re-derived from fixture above. Cost: bounded batches evidenced by batchSize-1 halfway test (2 committed before failure); default batch 100. Spec sentences match code (batching, ledger, reapply, installs, scrub:false, sealed+erased-gone). Reads-more-than-once: keyIds/named ids/rewrite place; subject forgotten so no new writes; ledger OR monotonic. Migration: scrub column default false/0 is the correct value for old rows (no scrub asked); hasScrubColumn class-checked (lowercase, quoted "scrub", double space match; scrubbed no false positive). Predicates class-checked: eventRemainder scrubbed true/false/undefined + erased-equal + key-alive covered by scrub/kept tests; keepsRecordsWhole via resolveRetentionRule precedence. No external events. No new module; tests colocated test/privacy-pg + test/privacy-sqlite.

No UI/proof to judge.

run 01M9G8KSEBMHV8GNA3XFWY022M
