---
title: Erasure takes a source's protection from the preset in force
group: Retention and privacy
completed_at: 2026-12-12T00:12:37Z
outcome: completed
---
**Why.** Under `layerPrivacy(gdpr())` a repository that states no `protect`
is built with `encrypted()`, but `makePgErasure` and `makeSqliteErasure`
run `refuseUnprotectedSources` over the sources they are given and refuse
the same source: "Member declares personal fields and is not protected:
forget can neither erase nor hold off its data". So an application under a
preset still writes `protect: encrypted()` into the source it hands the
erasure (and the sweeper), a second line of privacy wiring the preset was
meant to remove. `examples/pg-gdpr`, `pg-hipaa` and `pg-own-preset` do
exactly that, with a comment, and `docs/presets/*.md` and
`docs/personal-data.md` say so.

Reproduce: remove `protect: encrypted()` from the erasure sources in
`examples/pg-gdpr/main.ts` and run it.

**What to build.** Under `PrivacySettings`, an erasure source that states
no `protect` takes the protection its repository took under the preset (or
the reader of every form the preset accepts, as consumers do through
`readerProtection`), on Postgres, SQLite, D1 and libSQL; with no preset,
the refusal stays. Then drop the stated protection from the examples and
the sentence from the docs.

**Done when.** Under `layerPrivacy(gdpr())` alone, `forget` on a source
with no `protect` erases and scrubs on every driver, and `bun run check`
passes.

## Comments

### @agent at 2026-12-12 00:12:37 +00:00

Done: Erasure resolves omitted source protection from the active PrivacySettings on Postgres, synchronous SQLite and asynchronous SQLite; it uses a registered repository's protection when available and the preset reader otherwise. Explicit protection and the no-preset refusal remain in place. Updated the GDPR, HIPAA and custom-preset examples and removed the obsolete documentation caveat.

Test-first: changed the three erasure access suites to omit protection; the first focused run produced the expected refusal in ten cases across both Postgres drivers, three synchronous SQLite drivers and five async drivers including D1 and libSQL (68 other tests passed). After the fix, all 78 passed; the async suite was rerun with the erasure constructed before the repository (30 passed). Existing erasure suites passed 167 tests including no-preset refusals. Their combined run initially also exposed one documentation capability-table failure for the new export; fixed and reran test/personal-guide.test.ts (13 passed). The first lint run reported a missing brace; fixed. Final bun run lint and bun run typecheck passed separately. The six targeted Postgres preset examples passed on both drivers via bun test test/examples.test.ts --test-name-pattern 'pg-gdpr|pg-hipaa|pg-own-preset'.

Searched src, test, docs and examples for refuseUnprotectedSources, erasureSourcesUnderPrivacy, the old 'does not yet take' and 'every part but the erasure' descriptions, and searched test for the example and preset-guide references. git diff --check passed. Commit c15ad3e.
Done by do#2: Addressed all four review notes: removed the two obsolete example comments, clarified the erasure source JSDoc, simplified the patient source references and rewrapped the example headers. Added regression tests for explicit erasure protection taking precedence, a registered kept-apart repository supplying its protection, and a source without personal declarations remaining unprotected. These tests exercise existing behavior and passed on their first run; no new behavior was introduced in this review fix.

Verification: bun test test/privacy/erasure-sources.test.ts (3 passed); bun test test/examples.test.ts --test-name-pattern 'pg-gdpr|pg-hipaa|pg-own-preset' (6 passed on both Postgres drivers); bun run typecheck passed; bun run lint initially found one missing blank line in the new test, corrected, then passed; git diff --check passed. Searched src, test, examples and docs for erasureSourcesUnderPrivacy, preset does not reach, Told the protection, and sources: [patientSource]. No review notes were rejected. The earlier check stage passed the full gate on c15ad3e. Review fix committed as a23ce48.
Review: approved (5/5)
review#2: approved. Whole diff from base 0849848...HEAD (c15ad3e + a23ce48) read.

What to build, walked:
- Erasure source with no `protect` takes the preset's protection on Postgres, SQLite, D1, libSQL: done. `erasureSourcesUnderPrivacy` (src/privacy/erasure.ts:380) is called from `makePgErasure` (src/privacy-pg/erasure.ts:462), `makeSqliteErasure` (src/privacy-sqlite/erasure.ts:1449) and `makeSqliteAsyncErasure` (src/privacy-sqlite/erasure.ts:2648). It prefers the registered repository's `protect`, else `readerProtection(source, face)`. Sweeper covered: `makeRetentionSweeper(options.sources, ...)` (src/privacy-pg/erasure.ts:2340) reads the resolved sources. `installPgErasure` needs nothing (declarations only).
- No preset keeps the refusal: done. `Option.isNone` returns sources unchanged, then `refuseUnprotectedSources` runs. Pinned by test/privacy-pg/erasure.test.ts:661 "refuses to be made over a source with declared fields and no protection" (expects /Customer declares personal fields and is not protected/).
- Drop stated protection from examples and sentence from docs: done. Examples pg-gdpr/pg-hipaa/pg-own-preset no longer pass `protect: encrypted()` to erasure sources (e.g. `sources: [patientSource]`, examples/pg-hipaa/main.ts:188,281); docs/presets/gdpr.md, hipaa.md, personal-data.md and examples/README.md caveats replaced.

Done when:
- Under `layerPrivacy(gdpr())` alone, `forget` on a source with no `protect` erases and scrubs on every driver: pinned. test/privacy-pg/erasure-access.test.ts:144 (`sources: [repositoryConfig]`), test/privacy-sqlite/erasure-access.test.ts:113, test/privacy-sqlite/erasure-access-async.test.ts:127-132 (erasure built before repository, covers `readerProtection` path; other two cover registered-source path). Reran at HEAD: 12 pass pg, 36 pass sync sqlite, 30 pass async (incl. D1/libSQL drivers), plus test/personal-guide.test.ts 13 pass, test/privacy/erasure-sources.test.ts 3 pass. `git diff --check` clean.
- `bun run check` passes: discharged by check stage. check.command `bun run lint && bun run typecheck && bun run test && bun run test:boundaries`, check.commit/check.passed = a23ce48. I ran only focused tests plus `bun run lint` (pass, 0 warnings); never ran the full gate by hand.

Task Comments: none to walk. The task file todo/retention-and-privacy/52-erasure-takes-a-source-s-protection-from-the-preset-in-force.md has no Comments section (only prose "with a comment" about examples), and the brief carries no pre-start comments. 0 comments, 0 authors.

Implementer's stated gaps: do#2 states one — full `bun run check` not run locally on the new commit. Done (discharged): check#2 passed the full gate on a23ce48. Gate divergence (@lemol/ui, @types/bun, pele, remix) concerns dependency resolution, not this diff; focused runs plus the check pass are trustworthy here.

Review#1 findings, all fixed:
1. Stale "preset does not reach / Told the protection" comments: fixed. `grep -rn "Told the protection|preset does not reach|does not yet take|second place|every part but" src test docs examples` exits 1 (no matches); positive control `git show HEAD:examples/pg-gdpr/main.ts | grep -n "takes its source"` matches line 10, so the search is not broken. Flattened `tr '\n' ' '` searches for the hard-wrapped shapes also empty.
2. `ErasureOptions.sources` JSDoc: fixed (src/privacy/erasure.ts:408-413 now "protected by its own setting or the preset in force").
3. `{ ...patientSource }` spreads and ragged headers: fixed. Erasure sources are now `[patientSource]` (hipaa) / `[{ ...chartSource, retention }]` where retention differs (own-preset); headers rewrapped (pg-gdpr:10, pg-hipaa:10-11, pg-own-preset:13-14). Remaining `protect: keptApart()` hits are intentional refusal fixtures (pg-hipaa/main.ts:205, pg-own-preset/main.ts:160), not erasure wiring.
4. Test gap: fixed by test/privacy/erasure-sources.test.ts (3 tests).

New tests pin and catch: reversal 1 (scratch at HEAD + `return sources` after the None guard) makes "omitted protection takes the registered kept-apart protection" fail with Expected kept-apart / Received undefined, 2 pass 1 fail. Reversal 2 (scratch with the `source.protect !== undefined` early-return deleted) makes "explicit erasure protection wins" fail with Expected kept-apart / Received encrypted, 2 pass 1 fail. So explicit-wins, registered-keptApart, and undeclared-stays-unprotected are each pinned against a distinct regression.

Commits: c15ad3e `feat: erasure takes source protection from the preset` and a23ce48 `test: pin erasure protection precedence` — neither starts with `nzila: `, both follow the project's `feat:`/`test:` style (cf. `git log` past 0849848: `docs:`, `feat:`). Branch still contains base 0849848 (no rebase below the slice). No `nzila:`-rule commits to check on this branch.

Lint: `bun run lint` passes (fmt check + oxlint, 0 warnings; base gate also green). No new config/edge/event surface. No proof/screenshots in scope.


Citations that do not open (the verdict stands; a finding may still be right):
- `pg-hipaa/main.ts:205` path does not exist
- `pg-own-preset/main.ts:160` path does not exist

run 01M9KP4JC14AD6ZMS9QVEMESB8
