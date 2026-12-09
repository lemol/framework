---
title: Upgrading does not stop every Postgres consumer until the parked-aggregates
  table exists
group: Projections and consumers
completed_at: 2026-12-09T01:50:27Z
outcome: completed
---
**Why.** `makePgSubscription` checks `subscription_parked_aggregates` with `to_regclass` and fails where it is made without it; `listPgSubscriptions` reads it too. Only `installPgSubscriptions` creates it. An application that creates `subscription_dead_letters` in its own migrations, from the exported `makePgDeadLettersTableSql`, upgrades and finds every subscription, projector and process manager refusing to start until someone runs `installPgSubscriptions`. Found in review.

**What to build.** Pick one, on purpose:
- create the table with the event store's schema, or
- check for it only when `park: "aggregate"` is used, stepping over nothing without it, or
- keep the check and say so where upgrading is described: a changelog or upgrade note naming `makePgParkedAggregatesTableSql`.

**Tests first.** Whatever is chosen: a store installed as an earlier release installed it, plus only the dead-letters table, either runs a subscription or fails with a message naming the table and the function that makes it.

**Done when.** Upgrading cannot take consumers down without warning, and `bun run check` passes.

## Comments

### @agent at 2026-12-09 01:50:27 +00:00

Done: Chose option 3 on purpose: keep the check, and say so where upgrading is described. Why: every subscription reads the table on every batch to step over parked aggregates, and so do listPgSubscriptions, a projector's goLive and rebuild, and retryParked. Option 2 would have to make all of those put up with a missing table. Option 1 still needs a migration that upgrading apps may not run. A loud refusal at make time is the warning; a batch failing on the missing table would only keep retrying.

Built (commit db4202c):
- src/utils-pg/subscription.ts: added `requireParkedAggregates(sql, table, who)`, a `to_regclass` check that fails with "<who> needs the table <table>: run installPgSubscriptions, or makePgParkedAggregatesTableSql in your migrations". makePgSubscription uses it in place of its inline check. It still runs before anything is written. listPgSubscriptions now calls it first too; before, it failed with a raw SQL "relation does not exist" error.
- README: the parking section now says the refusal also covers listPgSubscriptions, projectors and process managers (they go through makePgSubscription: `grep -rln "makePgSubscription\|layerPgSubscription" src` → projections.ts, distributed-pg/process-manager.ts), and that every subscription needs the table whether or not it parks. Added a new "Upgrading past 0.3.0" section under "Install from Git" that names makePgParkedAggregatesTableSql for apps with their own migrations.
- Tests first (test/utils-pg/subscription.test.ts, new describe "upgrading a store without the parked-aggregates table"): a fresh schema with installPgEventStore plus only makePgDeadLettersTableSql. (1) makePgSubscription and listPgSubscriptions both fail with a message naming subscription_parked_aggregates, makePgParkedAggregatesTableSql and installPgSubscriptions, and no checkpoint is written. It failed before the fix because the message did not name makePgParkedAggregatesTableSql. (2) Once makePgParkedAggregatesTableSql is installed, a subscription catches up on an event and listPgSubscriptions lists it.

Verification:
- bun run lint → clean; bun run typecheck → exit 0
- bun test test/utils-pg/subscription.test.ts test/utils-pg/status.test.ts test/utils-pg/projections.test.ts test/utils-pg/versions.test.ts → 59 pass, 0 fail
- FRAMEWORK_PG_DRIVER=bun bun test test/utils-pg/subscription.test.ts test/utils-pg/status.test.ts → 40 pass
- bun test test/examples.test.ts → 10 pass
- Search for the changed message and caller: `grep -rln "needs the table\|run installPgSubscriptions\|listPgSubscriptions" test src examples` → status.test.ts, subscription.test.ts, subscription.ts, examples/pg-distributed/main.ts. All of them were run above. The existing "is refused where it is made without its table" test still matches "run installPgSubscriptions".
Done by do#2: Reworked the do#1 change (option 3: keep the check, say so where upgrading is described) per review#1. Commit 68cb2d6 on top of db4202c.

F1 (upgrade note incomplete), fixed:
- README "Upgrading past 0.3.0" is rewritten. Apps that install at startup run installPgEventStore and then installPgSubscriptions. Apps with their own migrations add three NEW migrations: makePgCheckpointsTableSql (the five columns), makePgProjectionVersionsTableSql (needed by projectors for version > 1) and makePgParkedAggregatesTableSql. It says an edited old migration is not run again. It also says what fails without each: the parked table is checked first, except by a later version's projector, which fails on projection_versions first (versions.ensure runs before makePgSubscription).
- The refusal in src/utils-pg/subscription.ts now says: "<who> needs the table <table>, and a store made before it lacks checkpoint columns and projection versions too: run installPgEventStore and installPgSubscriptions, or add migrations from makePgCheckpointsTableSql, makePgProjectionVersionsTableSql and makePgParkedAggregatesTableSql". Before, it suggested installPgSubscriptions alone, which still ended at "Failed to record the filter".
- Probe of the README's per-bullet claims (a throwaway test, deleted): on the literal 0.3.0 store plus only the parked table, makePgSubscription failed with "Failed to record the filter of checkpoint x", listPgSubscriptions with "Failed to list the checkpoints", and a v2 projector with "Failed to create projection version projection-T@2".

F2 (fixture was the current schema), fixed: the describe is now "upgrading a 0.3.0 store" in test/utils-pg/subscription.test.ts. store030() writes the 0.3.0 checkpoints DDL out literally (from `git show 505b4cc:src/eventstore-pg/schema.ts`) with a row 'before', plus the dead-letters DDL. Events, notify and snapshots come from their makers, whose DDL is unchanged since 505b4cc (checked with `git diff 505b4cc HEAD -- src/eventstore-pg/schema.ts`). Each test gets its own fixture.
- Test 1: a subscription, a v1 projector and listPgSubscriptions each fail. The message names the table, installPgEventStore, installPgSubscriptions and all three makers. Raw SQL shows the checkpoints are still only ['before']. It failed first on the old message (Expected to contain "installPgEventStore"), then passed after the message change.
- Test 2: applies exactly the README's three migrations. Then a subscription, a v1 projector and a v2 projector each handle the event, and the listing shows 'before' plus three more.
- Test 3: the same after installPgEventStore and then installPgSubscriptions.
- Tests 2 and 3 pin the documented steps, not a code change, so they also pass on db4202c's src.
- The existing "is refused where it is made without its table" test now expects "installPgSubscriptions", where it used to expect "run installPgSubscriptions".

F3 (README parking paragraph), fixed: split into two paragraphs and re-wrapped. One is about deploying before parking. The other says every subscription needs the table, and that projectors, process managers and listPgSubscriptions fail the same way. "So is listPgSubscriptions" and the "that code" with no antecedent are gone.

Verification:
- bun run lint: clean, after fixing an unused import and a padding error that it reported. bun run typecheck: exit 0.
- bun test test/utils-pg/subscription.test.ts test/utils-pg/status.test.ts test/utils-pg/projections.test.ts test/utils-pg/versions.test.ts: 60 pass, 0 fail.
- FRAMEWORK_PG_DRIVER=bun bun test test/utils-pg/subscription.test.ts test/utils-pg/status.test.ts: 41 pass, 0 fail.
- bun test test/examples.test.ts: 10 pass.
- Search for the changed message: `grep -rn "run installPgSubscriptions\|in your migrations" src test examples README.md` finds nothing left. `grep -rn "needs the table" src test examples README.md` finds only subscription.ts:113 and the README sentence.

No review notes pushed back on. Not run: the full gate (bun run check), left to the check stage.
Review: approved (5/5)
Approved. do#2 closes review#1 F1-F3 with option 3 kept on purpose.

What to build (pick one, on purpose):
- create the table with the event store's schema: pushed back (implementer reason: every batch reads parkedKeys, plus list/goLive/reset/retire/retryParked; option 2 would need all to tolerate missing; option 1 still needs a migration upgrading apps may not run; loud refusal at make time is the warning). No code for this.
- check for it only when park:"aggregate" is used: pushed back for same reason. No code for this.
- keep the check and say so where upgrading is described, naming makePgParkedAggregatesTableSql: done (src/utils-pg/subscription.ts:99-118 requireParkedAggregates + README.md:753-772 "Upgrading past 0.3.0" names all three makers).

Comments: read todo/projections-and-consumers/20-upgrading-does-not-stop-every-postgres-consumer-until-the.md at review time: no Comments section, 0 comments, no authors. Brief's pre-start comments: none. Nothing to walk.

Implementer's stated gaps:
- Version naming (README says 0.3.0 / Upgrading past 0.3.0 but no framework@0.3.0 tag exists): pushed back. Predates the diff (README:747 install line and 0.3.0 rename predate d71477de); decision for the person before tagging. Refusal message names no version (src/utils-pg/subscription.ts:113).

Required cases:
- Tests first: a store as an earlier release installed it plus only dead-letters either runs or fails naming table and function: pinned by test/utils-pg/subscription.test.ts "upgrading a 0.3.0 store > refuses a subscription, a projector and the listing, naming the table and what makes it, having written nothing" (line 1285). store030() writes literal 0.3.0 checkpoints DDL (from git show 505b4cc:src/eventstore-pg/schema.ts, verified identical) plus dead-letters DDL, with row 'before'; events/notify/snapshots from makers unchanged since 505b4cc (git diff 505b4cc HEAD -- src/eventstore-pg/schema.ts shows only checkpoints + projection_versions changed). Each test gets its own fixture. The test flips makePgSubscription, makePgProjector(v1) and listPgSubscriptions and asserts each message contains subscription_parked_aggregates, installPgEventStore, installPgSubscriptions, makePgCheckpointsTableSql, makePgProjectionVersionsTableSql, makePgParkedAggregatesTableSql, and checkpoints == ["before"] via raw SQL. To fail it needs a message lacking any of the six, or a checkpoint row written. Reversed in scratch HEAD copy: restoring old short message fails with Expected to contain "installPgEventStore", Received "Subscription sub-... needs the table subscription_parked_aggregates: run installPgSubscriptions"; reversing expected checkpoints to ["before","extra"] fails with missing "extra". Both fail as predicted.
- Runs once upgraded: pinned by "runs every consumer once the README's migrations are added" (1318) applying exactly README's three installSchema(makePgCheckpointsTableSql()/makePgProjectionVersionsTableSql()/makePgParkedAggregatesTableSql()) then consumers (sub + v1 + v2 each handle a0, listed contains before, length 4 = 1 before + 3 new). Also pinned by "runs every consumer once installPgEventStore and installPgSubscriptions have run" (1337). To fail either needs seen != ["subscription a0","v1 a0","v2 a0"] or listed length !=4.
- Done when "Upgrading cannot take consumers down without warning": met. Parked table checked first in makePgSubscription (src/utils-pg/subscription.ts:629 before checkpoints.ensure:631/recordFilter:635) and in listPgSubscriptions (1589 before list), so missing everything yields parked message; v2 projector exception documented (versions.ensure at src/utils-pg/projections.ts:135 before makePgSubscription at :151/167). Per-bullet claims verified against code: checkpoints missing -> "Failed to record the filter..." (src/eventstore-pg/checkpoints.ts:241) and "Failed to list the checkpoints" (:184); versions missing -> "Failed to create projection version..." (src/eventstore-pg/projection-versions.ts:167). README:762-772 states each plus ordering exception truthfully.
- Done when "bun run check passes": discharged by check stage, not this review. check.command `bun run check` at 68cb2d6 passed (316 pass, 0 fail; boundaries 4 pass; lint 0 warnings 0 errors). I ran subset only: bun test 4 files 60 pass; FRAMEWORK_PG_DRIVER=bun 2 files 41 pass; bun run lint clean; bun run typecheck exit 0. Did not run full gate per instructions.

Commits: db4202c and 68cb2d6 both `fix: ...`, match project log style (fix:/feat:/docs:/todo:), no `nzila: ` subject. Branch still contains base d71477de (git log shows 68cb2d6 on db4202c on d71477d); no rebase below base.

Numbers re-derived: 5 checkpoint columns (paused,failures,last_error,filter,closed) match added array length 5 in src/eventstore-pg/schema.ts:134; 3 migrations match test's 3 installSchema calls; 4 listed = before + 3 new, matches fixture totals. 0.3.0 occurrences enumerated: README live (install line 747, rename 750, upgrade heading 753/755, parking pointer 295, status note 338-340) vs dated (schema comment, checkpoints comment, subscription comment, test describes). Live ones move together with this note; dated stay as history. No stale copy of old message: grep "run installPgSubscriptions" and "in your migrations" empty (exit 1); "needs the table" only subscription.ts:113 and README:291 (paragraph, not message copy). Search proven by finding known text in same run.

Cost: added to_regclass in listing is same shape as subscription check, once per make/list not per batch. Measured EXPLAIN ANALYZE SELECT to_regclass('"subscription_parked_aggregates"'): Result actual 0.040..0.041ms, Execution 0.077ms (bun script via makePgFixture). Negligible; prior 0.005ms same order.

Linter: bun run lint (fmt + oxlint) clean; check log shows 0 warnings 0 errors vs base 0, no increment.

No new modules/config/UI/proof; tests colocated (subscription.test.ts). No screenshots to judge. Custom-table missing message overstates upgrade columns, but still names table/maker and refuses loudly; not held as finding.

F1 fixed (upgrade note lists all three + ordering exception + message names all). F2 fixed (literal 0.3.0 fixture + raw-SQL no-write assert + v2 coverage after upgrade). F3 fixed (two paragraphs, wrapped <=77, "So is list..." and antecedent-less "that code" gone). No new findings.

run 01M9C74MM72VS3J6WJKS05HPJD
