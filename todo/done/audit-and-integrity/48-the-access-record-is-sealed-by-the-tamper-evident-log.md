---
title: The access record is sealed by the tamper-evident log
depends_on: [43]
group: Audit and integrity
completed_at: 2026-12-10T03:35:54Z
outcome: completed
---
**Why.** framework:43 records every read of a subject's protected data in `subject_access`, append-only by trigger. A trigger stops a mistake, not someone who can drop it: whoever holds the table owner's role can rewrite who read what and leave no sign. The record is evidence for an accounting of disclosures (HIPAA 164.528) and a review of emergency access (164.312(a)(2)(ii)), and evidence that can be changed unseen is weak evidence. framework:43 chose not to give the record a chain of its own: the tamper-evident log (framework:42) already hashes, signs and verifies a table's rows in order.

**What to build.**
- The log's sealer seals `subject_access` rows as it seals events, in `seq` order, on Postgres and on SQLite and D1, with the same signing and the same `onSeal`.
- `verifyLog` (or a sibling) reports an access record altered, missing or inserted out of order, the way it reports an event.
- On Postgres, the grant that takes `UPDATE` and `DELETE` on events away from a role takes them on the access table too.

**Decide first.** One chain for events and access records together, or a second chain under the same key: one chain orders reads against writes, two keep a busy read path from holding the event sealer back.

**Tests first.** A record changed by SQL is reported altered; one deleted is reported missing; on both Postgres drivers and on SQLite.

**Done when.** A changed access record is found by verification, and `bun run check` passes.

## Comments

### @agent at 2026-12-10 03:35:54 +00:00

Done: Implemented sealing and verification of `subject_access` rows in the tamper-evident log on Postgres (both Effect PG and Bun SQL drivers) and SQLite/D1/libSQL, plus revoking write grants on `subject_access` on Postgres.

#### Decision: One chain for events and access records
Recorded in `src/integrity/index.ts`: `subject_access` rows are hashed in `seq` order and committed as `access` entries (`SealedAccessEntry`) in the same seal chain as events, under the same signing key and `onSeal` callback.
- Orders reads against writes in one chain and avoids `sealSeq` collisions in `onSeal` and `externalSeals`.
- Each seal takes at most `every` events and at most `every` access records, so a busy read path never starves the event sealer.
- When `subject_access` does not exist, seals contain no access entries and their hashes and signatures are unchanged.

#### What changed
- `src/integrity/` (`types.ts`, `hash.ts`, `log.ts`, `index.ts`):
  - Added `DEFAULT_SUBJECT_ACCESS_TABLE`, `AccessRecordHashInput`, `hashAccessRecord` (RFC 8785 JCS + SHA-256 over all columns except `seq`), `SealedAccessEntry`, `PositionedAccessRecord`, `StoredAccessHash`, `UncoveredAccessRecord`.
  - Extended `prepareSeal` and `verifySealedLog` to seal and verify access records in `seq` order, reporting `altered`, `missing`, and `out_of_order` breaks with `accessId` and `accessSeq`, and `verifiedAccesses`, `unsealedAccesses`, and `accessSealedTo` on sound reports.
- `src/integrity-pg/` (`schema.ts`, `store.ts`, `sealer.ts`, `verifier.ts`):
  - Added `<eventsTable>_access_hashes` table and index to `makePgLogSealerSchemaSql`.
  - Updated `makePgRevokeEventsWriteSql` to also revoke `UPDATE, DELETE, TRUNCATE` on `subject_access` (when the table exists via `to_regclass`).
  - Extended `makeIntegrityStore`, `makePgLogSealer`, and `makePgLogVerifier` with `accessTable` option and snapshot-safe final reads of `subject_access` (`sa.xmin` vs `pg_snapshot_xmin(pg_current_snapshot())`).
- `src/integrity-sqlite/` (`schema.ts`, `store.ts`, `sealer.ts`, `verifier.ts`):
  - Added `<eventsTable>_access_hashes` table and index to `makeSqliteIntegritySchemaSql` (and `makeD1IntegritySchemaSql`).
  - Extended `makeIntegrityStore`, `makeSqliteLogSealer`, `makeSqliteBatchLogSealer`, `makeSqliteLogVerifier`, and `makeSqliteAsyncLogVerifier` with `accessTable` option and atomic batch writes.
- Tests added test-first in `test/integrity/integrity.test.ts`, `test/integrity-pg/integrity-pg.test.ts`, and `test/integrity-sqlite/integrity-sqlite.test.ts`.

#### Search for callers/values affected by changes
- `grep -rn "makePgRevokeEventsWriteSql\|makePgLogSealerSchemaSql\|makeSqliteIntegritySchemaSql\|makeD1IntegritySchemaSql\|VerifyLogReport\|VerifyLogSound\|VerifyLogBroken\|SealEntry" src/ test/ examples/`
- `grep -rn "LogIntegrityReads" src/ test/ examples/`

#### Verification
- `bun run lint`: 0 warnings, 0 errors (239 files formatted, 233 files linted)
- `bun run typecheck`: 0 errors
- `bun test test/boundaries.test.ts`: 11 pass, 0 fail
- `bun test test/integrity/integrity.test.ts`: 15 pass, 0 fail
- `bun test test/integrity-pg/integrity-pg.test.ts`: 34 pass, 0 fail (Effect PG)
- `FRAMEWORK_PG_DRIVER=bun bun test test/integrity-pg/integrity-pg.test.ts`: 34 pass, 0 fail (Bun SQL)
- `bun test test/integrity-sqlite/integrity-sqlite.test.ts`: 187 pass, 0 fail (bun:sqlite sync/async, node:sqlite sync/async, Cloudflare D1, libSQL)
- `bun test test/examples.test.ts -t "pg-tamper|pg-access"`: 4 pass, 0 fail
Done by do#2: Addressed all 11 findings from review#1, test-first, in commit 66c3c9f (`fix: address access-record sealing review findings across Postgres and SQLite`).

#### Findings addressed (none pushed back on)
1. **cross-stream-order** (`src/integrity/index.ts`, `README.md`): Revised the one-chain decision and docs to state the actual guarantee — shared signing key, shared `onSeal`/`externalSeals` without `sealSeq` collisions, and seal-boundary bounds across both streams, while events and access records are ordered independently by their own sequences within a single seal.
2. **pg-access-order** (`src/integrity-pg/store.ts`, `test/integrity-pg/integrity-pg.test.ts`): Replaced `sa.xmin < pg_snapshot_xmin(...)` in `readFinalAccesses` with a finalized `seq` prefix check (capture `cap = MAX(seq)`, check `pg_locks` for any other backend holding a write lock on the access table, then read `seq <= cap` in a fresh statement snapshot). Added tests for older-XID higher-`seq` commits racing with both committing and aborting lower-`seq` transactions.
3. **pg-access-catchup** (`src/integrity-pg/sealer.ts`, `test/integrity-pg/integrity-pg.test.ts`): Checked both `target` and `accessTarget` immediately after each sealed batch in `sealUpTo` so continuous access writes cannot keep `catchUp` running past its entry tip.
4. **access-field-coverage** (`src/integrity-pg/store.ts`, `src/integrity-sqlite/store.ts`, `src/integrity/log.ts`):
   - Postgres `accessAt` now preserves full microsecond precision (`regexp_replace(to_char(sa.at AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"'), '000Z$', 'Z')`), matching `Date.toISOString()` on millisecond timestamps while detecting 1 µs edits.
   - SQLite `accessesById` validates `typeof(emergency) === 'integer'` with `'0'|'1'`, `typeof(at) === 'integer'`, and JSON parsing of `what`; malformed rows return `malformed` on `PositionedAccessRecord` so `verifySealedLog` reports `status: "broken", kind: "altered"` at the record instead of failing with `StorageError`.
5. **access-seq-floor** (`src/integrity/log.ts`, `src/integrity-pg/store.ts`, `src/integrity-sqlite/store.ts`): Changed `afterSeq` / `accessSeqUpTo` / `latestAccessSeq` to `number | undefined` so `undefined` means no lower bound, catching forged rows inserted at `seq <= 0` in both `firstUncoveredAccess` and `countAccessesAfter`.
6. **access-range-resume** (`src/integrity/types.ts`, `src/integrity/log.ts`): Added `lastSealSeq` to `VerifyLogSound` and `afterSealSeq` to `VerifyLogOptions` so incremental verification resumes cleanly across consecutive access-only seals at the same event position.
7. **sqlite-access-race** (`src/integrity-sqlite/sealer.ts`, `test/integrity-sqlite/integrity-sqlite.test.ts`): Read `store.latestSeal` first in `advance` (before `checkpoint` and `latestAccessSeq`), and check `latestAccess !== fromAccess` alongside `latest !== (last?.sealSeq ?? 0)` in both sync commit and batch catch recovery so concurrent access-only seals return `"busy"` / `undefined` rather than `StorageError`.
8. **access-table-identifiers** (`src/integrity-sqlite/store.ts`, `src/integrity-pg/schema.ts`): Quoted SQLite `accessTable` (and `rewritesTable`) identifiers and matched `sqlite_master` with `COLLATE NOCASE`; generated a non-colliding dollar-quote tag in `makePgRevokeEventsWriteSql` and tested schema-qualified tables and roles containing `$$` / `$revoke$`.
9. **access-upgrade** (`src/integrity-pg/schema.ts`, `src/integrity-sqlite/schema.ts`, `README.md`, PG and SQLite/D1/libSQL tests): Documented that existing deployments re-run the idempotent installer to create `<eventsTable>_access_hashes`, and added upgrade regression tests on both Postgres drivers and all 6 SQLite/D1/libSQL drivers.
10. **access-anchor-cost** (`src/integrity-sqlite/store.ts`, `src/integrity-pg/store.ts`): Replaced `COALESCE(MAX(seq), 0)` in `accessSeqUpTo` and `latestAccessSeq` with `ORDER BY seal_seq DESC, seq DESC LIMIT 1` and `ORDER BY seq DESC LIMIT 1` using the `(seal_seq, seq)` and primary-key indexes.
11. **access-integrity-docs** (`README.md`, `src/integrity-pg/sealer.ts`, `src/integrity-pg/verifier.ts`, `src/integrity-sqlite/sealer.ts`, `src/integrity-sqlite/verifier.ts`): Updated operational docs and public JSDoc comments for independent event/access batching, report/break fields, `afterSealSeq`, revocation of `subject_access`, upgrade order, and seal guarantees.

#### Search for callers/values affected by changes
- `grep -rn "accessSeqUpTo\|firstUncoveredAccess\|countAccessesAfter\|VerifyLogSound\|VerifyLogOptions\|makePgRevokeEventsWriteSql\|PositionedAccessRecord\|LogIntegrityReads" src/ test/ examples/`

#### Verification
- `bun run lint`: 0 warnings, 0 errors (239 files formatted, 233 files linted)
- `bun run typecheck`: 0 errors
- `bun test test/boundaries.test.ts test/integrity/integrity.test.ts`: 26 pass, 0 fail
- `bun test test/integrity-pg/integrity-pg.test.ts`: 41 pass, 0 fail (Effect PG)
- `FRAMEWORK_PG_DRIVER=bun bun test test/integrity-pg/integrity-pg.test.ts`: 41 pass, 0 fail (Bun SQL)
- `bun test test/integrity-sqlite/integrity-sqlite.test.ts`: 218 pass, 0 fail (bun:sqlite sync/batch, node:sqlite sync/batch, Cloudflare D1, libSQL, plus concurrent batch race)
- `bun test test/examples.test.ts -t "pg-tamper|pg-access"`: 4 pass, 0 fail
Done by do#3: Addressed both open findings from review#2, test-first, in commit 0e2dda4 (`fix: fix access seq text ordering and use xid8 snapshot ordering on Postgres`).

#### Findings addressed (none pushed back on)
1. **access-seq-text-order** (`src/integrity-sqlite/store.ts`, `src/integrity-sqlite/sealer.ts`, `src/integrity-pg/store.ts`, `test/integrity-sqlite/integrity-sqlite.test.ts`, `test/integrity-pg/integrity-pg.test.ts`):
   - Qualified every `ORDER BY` on `seq` (and `seal_seq`) to the table/alias column (`${accessHashes}.seq`, `${quotedAccess}.seq`, `ah.transaction_id, ah.seq`, `sa.transaction_id, sa.seq`) so neither Postgres nor SQLite resolves a bare `ORDER BY seq` to the `AS seq` text alias. This restores numeric index scans and prevents sealing/verification from breaking at `seq >= 10`.
   - Added end-to-end tests sealing and verifying 14+ access records past `seq 10` through `step`, `catchUp`, `sealNow`, and anchored verification (`afterSealSeq` and `from` past 10) on all 8 drivers (Effect PG, Bun SQL, bun:sqlite sync/batch, node:sqlite sync/batch, Cloudflare D1, libSQL).
2. **pg-access-order** (`src/privacy-pg/access.ts`, `src/integrity/types.ts`, `src/integrity/log.ts`, `src/integrity-pg/schema.ts`, `src/integrity-pg/store.ts`, `src/integrity-pg/sealer.ts`, `src/integrity-sqlite/store.ts`, `README.md`):
   - Added `transaction_id xid8 NOT NULL DEFAULT pg_current_xact_id()` (with idempotent `ALTER TABLE ... ADD COLUMN IF NOT EXISTS` upgrade and `(transaction_id, seq)` index) to `subject_access` in `makePgSubjectAccessTableSql`, and `transaction_id XID8` + `(seal_seq, transaction_id, seq)` / `(transaction_id, seq)` indexes to `<eventsTable>_access_hashes` in `makePgLogSealerSchemaSql`.
   - Replaced the `pg_locks` check in `readFinalAccesses` with the same `pg_current_snapshot()` / `sa.transaction_id < snap.xmin` rule used by `PgEventStoreReader.readAll` over `(transaction_id, seq)` (`AccessPosition` / `compareAccessPositions`, with `transactionId` omitted on SQLite/D1/libSQL).
   - Bounded `sealUpTo` by `store.eventTip` and `store.accessTip` captured on entry, so open writers that start after committed rows never block `sealNow` or `catchUp`, and sustained concurrent writers never starve access sealing (and prepared 2PC transactions are accounted for automatically by `pg_snapshot_xmin`).
   - Added Postgres tests on both drivers for: an open writer starting after a committed access not blocking `sealNow`; sustained concurrent writers (4 workers) while sealing with `step`/`sealNow`; overlapping concurrent transactions across `(transaction_id, seq)`; and upgrading a pre-existing `subject_access` table lacking `transaction_id`.

#### Search for callers/values affected by changes
- `grep -rn "AS seq\|AS global_seq\|AS seal_seq" src/ test/`
- `grep -rn "accessSeqUpTo\|firstUncoveredAccess\|countAccessesAfter" src/ test/`
- `grep -rn "makePgSubjectAccessTableSql\|transaction_id\|seq" test/privacy-pg/`

#### Verification
- `bun run lint`: 0 warnings, 0 errors (246 files formatted, 240 files linted)
- `bun run typecheck`: 0 errors
- `bun test test/boundaries.test.ts test/integrity/integrity.test.ts test/privacy-pg/access.test.ts`: 48 pass, 0 fail
- `bun test test/integrity-pg/integrity-pg.test.ts`: 44 pass, 0 fail (Effect PG)
- `FRAMEWORK_PG_DRIVER=bun bun test test/integrity-pg/integrity-pg.test.ts test/privacy-pg/access.test.ts`: 66 pass, 0 fail (Bun SQL)
- `bun test test/integrity-sqlite/integrity-sqlite.test.ts`: 224 pass, 0 fail (bun:sqlite sync/batch, node:sqlite sync/batch, Cloudflare D1, libSQL)
- `bun test test/examples.test.ts -t "pg-tamper|pg-access"`: 4 pass, 0 fail
Done by do#4: Addressed all five open findings from review#3, test-first, in commit d3a2012 (`fix: restore monotone seq order on Postgres, harden access field verification, and bound sealer passes`).

#### Findings addressed (none pushed back on)
1. **pg-access-seq-contract** (`src/privacy-pg/access.ts`, `src/integrity/types.ts`, `src/integrity/log.ts`, `src/integrity-pg/schema.ts`, `src/integrity-pg/store.ts`, `src/integrity-pg/sealer.ts`, `src/integrity-sqlite/store.ts`, `test/integrity-pg/integrity-pg.test.ts`):
   - Restored strict monotone `seq` order for `subject_access` sealing and verification on Postgres (matching SQLite/D1/libSQL and the task contract).
   - Replaced `subject_access.transaction_id` with a finality barrier `safe_xid xid8` populated by a `BEFORE INSERT` trigger (`subject_access_safe_xid`) while `seq`'s `DEFAULT` assigns the transaction's XID (`pg_current_xact_id()`) before calling `nextval(...)`. Each row records the maximum 64-bit XID (wraparound-safe from `pg_locks`) among writers active on `subject_access` at insert time.
   - `readFinalAccesses` scans `ORDER BY sa.seq ASC` and takes the longest leading prefix with `sa.safe_xid < pg_snapshot_xmin(pg_current_snapshot())`, so an older-XID higher-`seq` commit is held back until any lower-`seq` in-flight transaction finishes, while later-open writers and sustained concurrent writers never stall sealing.
   - Removed `transaction_id` from `events_access_hashes` and `AccessPosition`; `firstUncoveredAccess` and `countAccessesAfter` operate directly on `sa.seq`, catching default-column SQL insertions at sealed `seq` gaps and `seq 0`.
   - Updated the Postgres overlap, gap, floor, and upgrade tests to assert strict `seq` order in `events_access_hashes` and `accessSealedTo`, and to insert gap/floor rows without backdating `transaction_id`.
2. **pg-access-position-signature** (`src/integrity/types.ts`, `src/integrity/log.ts`, `src/integrity-pg/schema.ts`, `test/integrity-pg/integrity-pg.test.ts`):
   - With `seq` as the sole ordering coordinate on every store, every access ordering coordinate is committed inside `SealedAccessEntry` and authenticated by `computeSealHash` and the seal signature.
   - Added a persisted-row regression test rewriting both `subject_access.seq` and `events_access_hashes.seq` together against signed external seals, confirming `verifyPgLog` reports `altered` at seal 1.
3. **access-field-coverage** (`src/integrity/jcs.ts`, `src/integrity-pg/store.ts`, `src/integrity-sqlite/store.ts`, `test/integrity/integrity.test.ts`, `test/integrity-pg/integrity-pg.test.ts`, `test/integrity-sqlite/integrity-sqlite.test.ts`):
   - Updated Postgres `exactIsoText` to preserve `BC` eras (`' BC'`) and emit distinct non-null `'infinity'` / `'-infinity'` strings alongside microsecond precision.
   - Added `parseCanonicalJson` in `src/integrity/jcs.ts` to reject invalid JSON, duplicate object keys, non-finite numbers (`1e400`, `-1e400`), and numbers whose exact decimal value is lost by IEEE 754 `number` (`1.00000000000000000001`, `9007199254740993`, `1e-400`), while accepting lossless representations (`1`, `1.0`, `0.1`, `1e21`, `1000000000000000000000`, `-0`).
   - Wired `toAccessForVerify` on both Postgres and SQLite/D1/libSQL through `parseCanonicalJson` so malformed, lossy, or overflowing JSON reports `status: "broken", kind: "altered"` with `accessId`, `accessSeq`, and `sealSeq` instead of returning `sound` or defecting.
   - Added unit tests and end-to-end PG (both drivers) and SQLite/D1/libSQL (all 6 drivers) tests for era, `infinity`/`-infinity`, high-precision JSON, overflow JSON, and duplicate keys.
4. **access-pass-tip** (`src/integrity-pg/sealer.ts`, `src/integrity-pg/store.ts`, `src/integrity-sqlite/sealer.ts`, `src/integrity-sqlite/store.ts`, `test/integrity-pg/integrity-pg.test.ts`, `test/integrity-sqlite/integrity-sqlite.test.ts`):
   - Threaded the entry-captured event and access tips (`PassBounds`) into batch selection for `catchUp` and `sealNow` on both Postgres and SQLite/D1/libSQL (preserving unbounded `step`), so rows written after entry (e.g., from `onSeal`) cannot fill another seal or be pulled into the current pass.
   - Added partial-page (`every = 2` with 3 initial rows and `onSeal` writing a 4th) tests for `catchUp` (access and events) and `sealNow` (access) on all 8 driver configurations.
5. **access-integrity-docs** (`src/integrity-pg/index.ts`, `src/integrity-sqlite/index.ts`, `src/integrity-pg/sealer.ts`, `src/integrity-sqlite/sealer.ts`, `src/integrity/log.ts`, `README.md`):
   - Updated the four public module/constructor docs (`integrity-pg/index.ts`, `integrity-sqlite/index.ts`, `integrity-pg/sealer.ts`, `integrity-sqlite/sealer.ts`) to describe sealing both events and `subject_access` records in `seq` order (mixed and access-only seals).
   - Updated the seal hash-mismatch detail in `src/integrity/log.ts` from `"events it covers"` to `"what it covers: its committed entries were changed"`, and updated `README.md` and `installPgLogSealer` JSDoc to reference `subject_access.safe_xid`.

#### Search for callers/values affected by changes
- `grep -rn "does not match the events it covers\|AccessPosition\|accessPositionUpTo\|compareAccessPositions" src/ test/ examples/`
- `grep -rn "seals the log every so many events\|writes a seal every \`every\`\|does not match the events it covers" src/ README.md`

#### Verification
- `bun run lint`: 0 warnings, 0 errors (246 files formatted, 240 files linted)
- `bun run typecheck`: 0 errors
- `bun test test/boundaries.test.ts test/integrity/integrity.test.ts test/privacy-pg/access.test.ts`: 49 pass, 0 fail
- `bun test test/integrity-pg/integrity-pg.test.ts`: 49 pass, 0 fail (Effect PG)
- `FRAMEWORK_PG_DRIVER=bun bun test test/integrity-pg/integrity-pg.test.ts test/privacy-pg/access.test.ts`: 71 pass, 0 fail (Bun SQL)
- `bun test test/integrity-sqlite/integrity-sqlite.test.ts`: 242 pass, 0 fail (bun:sqlite sync/batch, node:sqlite sync/batch, Cloudflare D1, libSQL)
- `bun test test/examples.test.ts -t "pg-tamper|pg-access"`: 4 pass, 0 fail
Done by do#5: Addressed the single open finding from review#4 (`access-record-docs-stale`) in commit 04170b1 (`docs: update README access-record sealing note`).

#### Finding addressed (none pushed back on)
- **access-record-docs-stale** (`README.md:706`): Replaced `"It is not sealed by the tamper-evident log yet."` with `"Records are sealed by the tamper-evident log; see [A tamper-evident log](#a-tamper-evident-log)."`

#### Searches run
- `rg -n -i "tamper-evident|subject_access|not sealed" README.md src/`: confirmed no other stale prose in `README.md` or `src/`.
- `rg -n --hidden -F "not sealed by the tamper-evident" . --glob '!.git' --glob '!node_modules'`: 0 matches after the edit.

#### Verification
- `bun run lint`: 0 warnings, 0 errors (246 files formatted, 240 files linted)
- `bun run typecheck`: 0 errors
- `git diff --check` and `git status -s`: clean
Review: approved (4/5)
#### review#5: approved

#### Scope
I read the whole diff, 1e789bf...04170b1: 20 files, +3760/−210. It has five implementer commits, all by lemol and all in project style: 09ebf52 feat, 66c3c9f/0e2dda4/d3a2012 fix, 04170b1 docs. None has a `nzila:` subject, and nzila authored no commit in the range.
- `git merge-base --is-ancestor 1e789bf HEAD` succeeds. main is still at 1e789bf.
- `git diff --check` is clean and the worktree is clean.
- The diff adds no new module or directory. The tests extend the existing suites in test/integrity, test/integrity-pg and test/integrity-sqlite. There is no UI and no proof.
- The only change since review#4 is 04170b1, which edits README.md alone (+2/−1).

#### Earlier findings
- access-record-docs-stale: fixed. README.md:706 now reads "Records are sealed by the tamper-evident log; see [A tamper-evident log](#a-tamper-evident-log)."
  - The anchor resolves: `rg -n '^#+ A tamper-evident log' README.md` → `946:## A tamper-evident log`.
  - Proven search: `rg -n --hidden -F "not sealed by the tamper-evident" . --glob '!.git' --glob '!node_modules'` returns 0 matches (rc=1). The same search over `git show 1e789bf:README.md` returns `706:anywhere. It is not sealed by the tamper-evident log yet.`, so the search works.
  - The remaining "not yet sealed" / "unsealed" hits are all live and correct:
    - README:974, 1018, 1024-1025 and 1104 describe the `unsealed` / `unsealedAccesses` counts.
    - examples/pg-tamper/main.ts:115 and 231 describe events past the last seal.
    - The rest are test assertions and the src/integrity counters.
- The new sentence states no quantity.
- Every finding from review#1 to review#3 was confirmed fixed in review#4. No new finding this round.

#### Comments
- I read the brief: it has no pre-start comments section.
- I read todo/audit-and-integrity/48-the-access-record-is-sealed-by-the-tamper-evident-log.md, all 16 lines (`wc -l`). `grep -ni comment` finds nothing (rc=1).
- `nzila inbox` → "No messages."
- Count 0, no authors.

#### What to build
1. Seal subject_access in seq order with the same signing and onSeal, on PG, SQLite and D1: **done**.
   - Where: prepareSeal (src/integrity/log.ts) and the PG, sync SQLite and batch SQLite commit paths.
   - PG keeps a monotone prefix:
     - The seq DEFAULT assigns the XID before `nextval`.
     - The BEFORE INSERT trigger `<table>_safe_xid` (src/privacy-pg/access.ts) records the highest XID among writers active on the table.
     - readFinalAccesses (src/integrity-pg/store.ts:552) takes the longest leading prefix with `safe_xid < pg_snapshot_xmin`.
   - Class re-check of this rule (by reasoning, not a probe): a lower-seq writer W takes its relation lock and XID before its `nextval`. So any higher seq row's trigger sees W, and that row's safe_xid ≥ xid(W). The row becomes final only once xmin passes xid(W), which means W has finished.
   - A writer that got its XID earlier (for example from an event write) only delays sealing until it finishes; it cannot reorder seqs. This is the same horizon rule the event reader uses.
2. verifyLog reports an access record altered, missing or out of order: **done**, in verifySealedLog.
3. The PG grant takes UPDATE/DELETE/TRUNCATE on the access table: **done**, in makePgRevokeEventsWriteSql. The revoke is conditional on the table existing and uses a non-colliding dollar tag.

Decision: one chain. src/integrity/index.ts records a shared chain, key and onSeal, independent ordering of each stream inside a seal, and a per-stream cap. The code matches it, so no decision is contradicted.

#### Tests and Done when
- "Altered by SQL":
  - Pinned in test/integrity-pg/integrity-pg.test.ts:1137 and test/integrity-sqlite/integrity-sqlite.test.ts:1119.
  - It fails on a sound report, a kind other than altered, or the wrong accessId, accessSeq or sealSeq. The target is rows[2] of seven, every=3, so it sits in seal 1.
- "Deleted by SQL as missing":
  - Pinned in integrity-pg:1223 and integrity-sqlite:1141.
  - The target is rows[4], so it sits in seal 2.
- Reversal: I ran it in a detached HEAD scratch copy built with the brief's mirroring recipe, then removed the copy (`git worktree list | grep -c scratch` → 0).
  - SQLite altered `kind: "altered"`→`"missing"`: failed in all six SQLite, D1 and libSQL configs, each with Expected "missing" / Received "altered".
  - PG altered `sealSeq: 1`→`2`: failed 0 pass / 1 fail on Effect PG and 0 / 1 on Bun SQL, with Expected 2 / Received 1.
- Focused suites run here:
  - `bun test` over test/integrity, integrity-pg, integrity-sqlite and privacy-pg/access: 329 pass / 0 fail.
  - `FRAMEWORK_PG_DRIVER=bun bun test` over integrity-pg and privacy-pg/access: 71 pass / 0 fail.
  - `bun test test/examples.test.ts -t 'pg-tamper|pg-access'`: 4 pass / 0 fail.
- Done when: check#5 passed `bun run check` (the check.command, the same as Done when) on 04170b12ea70bf3f35ffd5f2df6e14d7eeda0e4a. The gate log shows 1646 pass / 0 fail across 93 files, and the boundaries suite 11 pass / 0 fail. Land reruns the gate. I did not run the whole gate.
  - Correction: review#4 quoted 1657 passes for check#4. The check#4 log (01M9EZV0F2…) actually says "Ran 1646 tests across 93 files", the same as now, which fits a docs-only change.
- Lint: "Found 0 warnings and 0 errors." on 240 files (246 formatted). Base had 0.

#### Implementer gaps
do#5 states none. Its one finding is done.

#### Not tried
- 2PC: the server has max_prepared_transactions=0.
- XID wraparound.
- Remote D1 latency.
- The whole gate: land runs it.

#### Score
I scored 4 rather than 5 because it took five rounds to reach this. The final state is sound.

run 01M9EW042WCKREQWB91CZV2QYJ
