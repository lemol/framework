---
title: A projection version that is not a positive integer fails with a DataError,
  not a defect
group: Projections and consumers
completed_at: 2026-12-09T01:45:46Z
outcome: completed
---
**Why.** `projectionVersionName` throws a `RangeError` for a version such as 0, 1.5 or NaN. `defineProjection` validates, but a `Projection` built by hand, or spread with another `version`, reaches `makePgCommandBusLayer`, `makePgProjector` and `makeSqliteProjector` unchecked, and the throw kills layer construction as a defect instead of a typed error. `retire` already wraps it in `Effect.try`. Found in review.

**What to build.** Validate the version where each of these takes a projection, mapped to `storageError`, as `retire` does.

**Tests first.** Each of the three, given `{ ...projection, version: 0 }`, fails with a `DataError` naming the projection and the version.

**Done when.** No bad version escapes as a defect, and `bun run check` passes.

## Comments

### @agent at 2026-12-09 01:45:46 +00:00

Done: Validated projection versions in the Postgres command bus layer and Postgres and SQLite projectors, mapping failures to StorageError with the projection name and version. The bus layer now exposes DataError in its layer error type. Committed as 1370673.

Tests first: bun test test/monolith-pg/bus.test.ts test/utils-pg/projections.test.ts test/utils-sqlite/projections.test.ts failed all three new tests with the expected RangeError defect; after the fix all 29 passed. The same Postgres test files passed with FRAMEWORK_PG_DRIVER=bun (20 tests). bun test test/utils-pg/versions.test.ts test/utils-sqlite/versions.test.ts passed 37 tests. bun run typecheck passed. bun run lint initially reported two missing blank lines; after correction it passed. git diff --check passed, and the worktree is clean after commit.

Searched src/ and test/ with rg -n 'projectionVersionName|makePgCommandBusLayer|makePgProjector|makeSqliteProjector' and rg -n 'projectionVersionName|positive integer|version: (0|1\.5)|NaN' to locate callers and tests of the version guard.
Done by do#2: Addressed both review notes in 02ee6d2. The PostgreSQL command bus snapshots projection name and version once for validation, handover, and the StorageError diagnostic. Added a getter regression that returns 0 once and throws on a second read; tightened all three version-0 diagnostics to match the complete message. No review notes were rejected.

Tests first: bun test test/monolith-pg/bus.test.ts test/utils-pg/projections.test.ts test/utils-sqlite/projections.test.ts initially had 29 passes and the new getter test failed with the expected version-read-twice defect. After the fix all 30 passed. FRAMEWORK_PG_DRIVER=bun bun test test/monolith-pg/bus.test.ts test/utils-pg/projections.test.ts passed 21 tests. bun test test/utils-pg/versions.test.ts test/utils-sqlite/versions.test.ts passed 37 tests. bun run typecheck passed. bun run lint initially found formatting in two test files; after bun fmt on those files it passed. git diff --check passed and the worktree was clean after commit.

Searched src/ and test/ with rg -n 'projectionVersionName|Invalid version|handedOver|makePgCommandBusLayer|makePgProjector|makeSqliteProjector' to identify affected validation and handover tests. The previous commit passed bun run check; the new commit awaits the check stage.
Review: approved (5/5)
Reviewed the full diff from d71477de1d87f09778f4e65132c916084bcc24bd through 02ee6d2022e925e467beb0c79c16c89c9ea2d5e4. The base is still an ancestor (`git merge-base --is-ancestor`). Both commits in range are implementer-authored (`1370673e8e8e8a597a4cad52858dc241a4ccdb07` "fix: report invalid projection versions as data errors" and `02ee6d2022e925e467beb0c79c16c89c9ea2d5e4` "fix: capture projection version when building command bus"), matching the repository's `fix: ...` subject style with zero nzila-authored commits in range.

Comments. Read the task section of the nzila brief and the full live `todo/projections-and-consumers/23-a-projection-version-that-is-not-a-positive-integer-fails.md`. The brief carries no Pre-start task comments section and the task file has no Comments section. Comment count: 0, authors: none. The brief carries no Decisions or proof scenario. No UI surface, modules, or directories were added.

Prior review findings. Both findings from review#1 are fixed, with no new findings:
- `pg-bus-version-reread` (fixed): `src/monolith-pg/bus.ts:181-195` now captures `name` and `version` once before `Effect.try` and uses those captured values for `projectionVersionName`, `handedOver`, and the `storageError` diagnostic. Pinned by `"reads an invalid projection version only once"` in `test/monolith-pg/bus.test.ts:95-116`.
- `version-message-assertions` (fixed): all four assertions (`test/monolith-pg/bus.test.ts:90-92`, `test/monolith-pg/bus.test.ts:113-115`, `test/utils-pg/projections.test.ts:95-97`, `test/utils-sqlite/projections.test.ts:112`) now use `.toBe(...)` on the complete `"Invalid version 0 for projection <name>"` message.

What to build.
- `makePgCommandBusLayer`: done in `src/monolith-pg/bus.ts:162,178-197`. Exposes `DataError` on the layer error channel, snapshots `name` and `version` once, validates via `Effect.try` calling `projectionVersionName`, and maps failures with `storageError`.
- `makePgProjector`: done in `src/utils-pg/projections.ts:121-134`. Captures `version` once, validates `projectionVersionName(base, version)` inside `Effect.try`, maps failures with `storageError`, and reuses the validated `version` for `state`.
- `makeSqliteProjector`: done in `src/utils-sqlite/projections.ts:130-141`. Captures `version` once, validates `projectionVersionName(base, version)` inside `Effect.try`, and maps failures with `storageError`.

Tests first and Done when.
- `makePgCommandBusLayer` with `{ ...balancesProjection, version: 0 }`: pinned in `test/monolith-pg/bus.test.ts:79-93` (`"fails with a data error for an invalid projection version"`) and getter single-read pinned in `test/monolith-pg/bus.test.ts:95-116` (`"reads an invalid projection version only once"`).
- `makePgProjector` with `{ ...balancesProjection, version: 0 }`: pinned in `test/utils-pg/projections.test.ts:89-98` (`"fails with a data error for an invalid projection version"`).
- `makeSqliteProjector` with `{ ...totals, version: 0 }`: pinned in `test/utils-sqlite/projections.test.ts:106-113` (`"fails with a data error for an invalid projection version"`).
Each test would fail if construction succeeded or threw an uncaught defect (caught by `Effect.flip`), if the typed error tag were not `"StorageError"`, or if `error.message` differed from the exact `"Invalid version 0 for projection <name>"` string.

Scratch verification.
- Reversal: in a detached scratch copy of `HEAD` (`02ee6d2`), reversed `expect(error.message).toBe(` to `expect(error.message).not.toBe(` across all three test files and ran `bun test --test-name-pattern 'invalid projection version'` on all three files; observed 4 failures matching `"Invalid version 0 for projection account_balances"` (bus version-0, bus getter, Pg projector) and `"Invalid version 0 for projection totals"` (SQLite projector).
- Class check: in the same detached scratch copy, substituted `1.5`, `NaN`, `-1`, `Infinity`, `-Infinity`, and `-0` (expecting token `0` for `-0`) across all four tests and ran `bun test --test-name-pattern 'invalid projection version'`; observed 4 pass / 0 fail for every value. Also added a scratch test with both `name` and `version` getters throwing on second read for valid version `2` in `makePgCommandBusLayer`; observed 1 pass / 0 fail with `nameReads === 1` and `versionReads === 1`. Deliberately did not force non-number JavaScript values outside `Projection`'s `number | undefined` TypeScript type. The guard is in-process numeric validation with no external protocol or retry path.

Implementer's stated gaps.
- `bun run check` not run on `02ee6d2`: done. Discharged by `check#2`, which passed `check.command` (`bun run check`) on `02ee6d2022e925e467beb0c79c16c89c9ea2d5e4` (317 pass / 0 fail across 37 files plus 4 pass / 0 fail in `test/boundaries.test.ts`).

Targeted checks and linter.
- `bun test test/monolith-pg/bus.test.ts test/utils-pg/projections.test.ts test/utils-sqlite/projections.test.ts test/utils-pg/versions.test.ts test/utils-sqlite/versions.test.ts`: 67 pass, 0 fail.
- `FRAMEWORK_PG_DRIVER=bun bun test test/monolith-pg/bus.test.ts test/utils-pg/projections.test.ts`: 21 pass, 0 fail.
- `bun run typecheck`, `bun run lint`, and `git diff --check d71477de1d87f09778f4e65132c916084bcc24bd...HEAD` all passed.
- Linter warnings: 0 warnings, 0 errors (no warning classes); base `d71477d` also had 0 warnings and 0 errors from `bun x --no-install oxlint --disable-nested-config`.

Construction cost. Measured `makePgCommandBusLayer` construction in detached scratch via `bun test --test-name-pattern 'review probe measures' "$scratch/test/monolith-pg/bus.test.ts"` (21 builds per size, discarding warmup, taking median of 20) with `n = 100, 10000, 100000` projections:
- Base (`d71477d`): `n=100 median=0.053ms`, `n=10000 median=0.146ms`, `n=100000 median=0.719ms`.
- Patch (`02ee6d2`): `n=100 median=0.066ms`, `n=10000 median=0.828ms`, `n=100000 median=9.371ms`.
Linear one-time layer-construction cost; no performance finding. Worktree is clean.

run 01M9C74NC5N1X1GKM2VQP18MPN
