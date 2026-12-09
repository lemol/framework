---
title: Events carry tags, and an append can be conditional on a query, on Postgres
group: Consistency boundaries
completed_at: 2026-12-09T02:50:07Z
outcome: completed
---
**Why.** The only consistency boundary today is one aggregate's version. A rule that spans entities — a unique username, a seat on a course against a student's own limit — needs a cascade or a reservation aggregate. The [Dynamic Consistency Boundary specification](https://dcb.events/specification/) answers it with tags on events and an append that fails if an event matching a query appeared after a known position. Axon Framework 5, Marten and Python's `eventsourcing` adopted it in 2025 and 2026; the TypeScript implementations listed at dcb.events are experimental.

**What to build.**
- Tags on an event, in a side table indexed by tag and position — not an array column with GIN. Events written through a repository keep working with no tags.
- A query as the specification defines it: items are OR-ed; within an item, any of its types and all of its tags. `reader.query(query, after?)` reads by it.
- `appendIf(events, { failIfEventsMatch, after })`, failing with a typed `AppendConditionFailed`.
- A decision helper in `core`: state folded from a query's events, with the append condition derived from the same query.

**How it has to serialize.** A competing writer that has not committed is invisible to the read, so the read cannot be what decides. [Marten's design](https://martendb.io/events/dcb.html) keeps a version row per tag value, bumps it on append and checks the version it captured; the row lock is the serialization point, at READ COMMITTED and with no advisory lock. It has to hold with this log's order by `(transaction_id, global_seq)`.

**Decide first.** A query item with types and no tags has no tag row to lock. Either require a tag in every item of a condition, or keep a version row per event type. Record the choice in this task.

**Decision.** Every item of a condition must name at least one tag; a
condition with an item that names none is refused before anything is
written. A version row per event type would make every writer of that type
pass through one row, the repository's untagged writes included, and the
common query — a type within a tag — would pay for the rare one. An untagged
event can then never match a condition, so the repository's appends take no
lock and do not change. A rule over a type alone, such as numbering
invoices, tags its events with a constant (`invoices`). Reads take any
query, types alone included.

How it serializes: a row per tag value. An append share-locks the row of
every tag it writes and locks the row of every tag in its condition for
update, in tag order, before it checks; the check is a statement of its own,
so under READ COMMITTED it sees whatever the writers it waited for committed.
A read returns every committed event that matches, and its position
carries the snapshot it read under: an event lies after it if it also was
not visible to that read. A transaction that took its id before the read and
commits a matching event after it files that event before some the read saw,
so a place in the log alone would step over it; the snapshot does not, and
it does not count an event the read saw either. Reading only final events,
as `readAll` does, would also hold, but while any transaction anywhere is
open a decision would miss what was just committed, and a refusal made on
that — "no such course" — is checked by no condition. A position without a
snapshot, such as an event's own, is a place in the log as before.

**Tests first.**
- The specification's scenarios, written as a suite that knows no store, so SQLite and D1 can run it later.
- Two concurrent appends whose conditions overlap: exactly one commits. Disjoint tags: both commit.
- On both Postgres drivers.

**Example.** The shape intended; names may change in the building.

```ts
// A username is unique across users: no aggregate owns that rule.
const taken = (name: string) => ({
	items: [{ types: ["UserRegistered"], tags: [`username:${name}`] }],
});

const register = Effect.fn("register")(function* (id: string, name: string) {
	const { events, position } = yield* reader.query(taken(name));

	if (events.length > 0) return yield* Effect.fail(usernameTaken(name));

	yield* store.appendIf(
		[
			{
				event: { _tag: "UserRegistered", id, name },
				tags: [`user:${id}`, `username:${name}`],
			},
		],
		{ failIfEventsMatch: taken(name), after: position },
	);
});
```

Ship it as `examples/pg-boundaries/main.ts`, with its domain in a file of its own so SQLite and D1 can run it later: usernames, and a course with a limited number of seats that a student may join only below a limit of their own — one decision over two tags. It registers the same username from two fibers at once and checks that exactly one wins and the other gets `AppendConditionFailed`.

**Docs.** README, with when to reach for this and when an aggregate is still the simpler tool.

**Done when.** The conformance suite passes on Postgres and `bun run check` passes.

**Out of scope.** Replacing aggregates; re-tagging stored events; SQLite and D1.

## Comments

### @agent at 2026-12-09 02:50:07 +00:00

Done: framework:06 — tags on events, a query and a conditional append on Postgres, and a decision helper in core.

Commits:
- ee3ff4b feat: events carry tags, and a Postgres append can be conditional on a query
- e459b84 feat: a tagged store refuses a log without its tables, and an example of rules across entities

What was built
- core (src/core/boundary.ts): EventQuery/QueryItem (the spec's semantics: items OR-ed; any type, all tags; empty or missing = no constraint), queryAll, matchesQuery, AppendCondition, TaggedEvent, SequencedEvent, AppendConditionFailed (typed), the store contract TaggedEventStore<Event, Position>, conditionTags, untaggedConditionItem, and `decide(store, { query, initial, evolve }, choose)`: it folds the state from the query and appends on the condition of the same query, after the read's position.
- Postgres: makePgEventTagsTableSql adds `<events>_tags` (PK (global_seq, tag), index (tag, transaction_id, global_seq)) and `<events>_tag_locks` (a row per tag value), both installed by installPgEventStore. `reader.query(query, after?)` reads every committed matching event with its tags. makePgTaggedEventStore({ aggregateType, events, schemaVersion, ... }) gives query (decoded) and appendIf. Tagged events are filed under the store's aggregate type, each as its own stream (aggregate_id = event_id, version 1). Repository writes are unchanged and untagged.
- Serialization: an append inserts any missing lock rows, takes FOR UPDATE on every tag of its condition and FOR SHARE on the other tags it writes (in tag order), then checks in a separate statement (READ COMMITTED, so it sees what the writers it waited for committed), then inserts the events and tags in one statement. There is no advisory lock. A deadlock or serialization error under a condition is reported as AppendConditionFailed.
- Decision recorded in the task file: every item of a condition must name a tag. An item with none is refused as a defect before anything is written. Reads take any query.
- Position: a query's position is a QueryPosition, which carries the read's pg_snapshot as text. An event counts as "after" it only if that snapshot could not see it. So a condition counts exactly the events the read did not see, including one that a transaction older than the read commits later (it files earlier in the (transaction_id, global_seq) order). Reading again from the position does not return events twice. A plain EventPosition (for example an event's own) still works positionally. I chose this over horizon-only reads: those would also be correct, but while any transaction is open a decision would miss committed events, and a refusal based on that ("no such course") is checked by no condition. The reasoning is in the task file.
- Example: examples/pg-boundaries/main.ts with its domain in examples/campus/domain.ts (core only): two fibers register "ana" behind a barrier (both read before either appends), so exactly one commits and the other gets AppendConditionFailed. Course seats plus a per-student limit is one decision over two tags. The example is added to test/examples.test.ts on both drivers.
- Docs: a README section, "Rules across entities: tags and a conditional append": when to reach for it, when an aggregate is still simpler, and its caveats (READ COMMITTED; a new tag value's first append serializes creating its row; a types-only item scans from `after`). The 0.3.0 upgrade note now names makePgEventTagsTableSql. examples/README is updated. makePgTaggedEventStore refuses a log without the tags tables and names installPgEventStore and makePgEventTagsTableSql.
- Follow-up filed in this repo (todo 27, depends on 6): run such decisions through the command bus, with retries, idempotency and inline projections.

Tests (written first; each watched fail before the code)
- test/support/tagged-store-suite.ts: the store-agnostic conformance suite. It covers the spec's reading and appending scenarios plus decide. It imports only core and is parameterized by a factory, so SQLite and D1 can run it (task 07).
- test/core/boundary.test.ts: matchesQuery and the condition rules, plus the suite on a reference in-memory store (test/support/memory-tagged-store.ts).
- test/eventstore-pg/tagged.test.ts: the suite on Postgres (one events table per test) plus Postgres-specific tests:
  - five racing appends: exactly one commits;
  - an overlapping append waits for an open one, then fails (on a new tag and on a tag whose row exists);
  - a disjoint append commits while another is open;
  - unconditional appends of one tag don't block each other;
  - an older transaction's later event is not stepped over;
  - exact counting while the horizon is held back;
  - rolling back with the caller's transaction;
  - repository events untagged and tagged ones filed as their own stream;
  - refusal when the tags tables are missing.
- Mutation checks (each run, then reverted):
  - Taking FOR SHARE instead of FOR UPDATE for the condition fails "waits for it, then fail, on a tag whose row exists".
  - Reading past the horizon with a last-seen position fails "does not step over an event ... older than the read".
  - Dropping the snapshot from the position fails "counts exactly what a read did not see".

Commands run (all green at the end)
- bun run lint; bun run typecheck
- FRAMEWORK_PG_DRIVER=effect and =bun: bun test test/eventstore-pg/tagged.test.ts test/core/boundary.test.ts test/eventstore-pg/reader.test.ts test/contracts/postgres.test.ts test/boundaries.test.ts → 75 pass each
- bun test test/examples.test.ts (whole) → 12 pass; bun test test/utils-pg/subscription.test.ts (whole; comment-only change) → 31 pass
- tagged.test.ts repeated 5× on effect and 2× on bun, all green. An earlier flaky hang came from my test selecting an uncast xid8 (AGENTS.md: Effect's driver cannot decode it); it now selects ::text.

Search for pinned values: `grep -rn "makePgEventsTableSql\|makePgEventStoreSchemaSql\|0\.3\.0\|table_name\|information_schema.tables" test src`. It found the table list in reader.test.ts "installs idempotently" (updated to include race_events_tags and race_events_tag_locks; it failed before the update, as expected). It also found the "three new migrations" comment in subscription.test.ts, which is about consumers only; I reworded it. contracts/postgres.test.ts only checks that the SQL contains "CREATE TABLE".

Claim about code outside the diff: pg_visible_in_snapshot and pg_snapshot behave as used. I checked with `psql postgres://localhost:5432/fw -Atc "select pg_visible_in_snapshot('5'::xid8,'10:20:'::pg_snapshot), pg_visible_in_snapshot('15'::xid8,'10:20:15'::pg_snapshot), pg_visible_in_snapshot('16'::xid8,'10:20:15'::pg_snapshot)"` → t|f|t, on PostgreSQL 16.16. The query takes pg_current_snapshot() in the same statement as its rows, the same one-statement rule readAll already relies on for its horizon.
Review: approved (5/5)
review#1 on framework:06 — approved. The diff does what the task says on Postgres, with the serialization, position exactness, and decision recorded as specified.

What the task asked to build (all done):
- Tags in a side table indexed by tag and position, not GIN: src/eventstore-pg/schema.ts:98-116 makePgEventTagsTableSql creates <events>_tags PK (global_seq, tag) plus index (tag, transaction_id, global_seq), and <events>_tag_locks (one row per tag value); both installed by installPgEventStore. Repository writes unchanged and untagged (pinned by test/eventstore-pg/tagged.test.ts:416 files a tagged event as a stream of its own, and a repository's events with no tags).
- Query per spec (OR of items; any type, all tags) and reader.query(query, after?): src/core/boundary.ts:23-33 matchesQuery, src/eventstore-pg/query.ts:43-112 matchingSequences, src/eventstore-pg/reader.ts:333-380 query (one statement, snapshot carried in position). Pinned by test/support/tagged-store-suite.ts:99-173 reading cases.
- appendIf with typed AppendConditionFailed: src/eventstore-pg/tagged.ts:148-304, src/core/boundary.ts:98-120. Serialization exactly as tasked: insert missing lock rows, FOR UPDATE on condition tags in order, FOR SHARE on written-only tags (tagged.ts:140-146 lockTags, 212-233), then a separate check statement under READ COMMITTED, then one-statement event+tag insert; no advisory lock; deadlock/serialization mapped to AppendConditionFailed via isWriteConflict. Pinned by tagged.test.ts:144,178,220,246.
- Decision helper in core: src/core/boundary.ts:163-192 decide folds state from query and appends on same query after read position. Pinned by tagged-store-suite.ts:282-344 deciding cases.

Decide-first recorded in task file: every condition item must name a tag; types-only rules tag a constant. Code agrees (src/core/boundary.ts:53-65 untaggedConditionItem; tagged.ts:156-160 Effect.die before writing; memory store same). Reads take any query. No contradiction, so no changes finding.

Task Tests / Done when, each pinned:
- Spec scenarios as store-agnostic suite: test/support/tagged-store-suite.ts:47-51 runTaggedStoreSuite imports only core plus effect/bun:test, parameterized by factory; runs on memory (test/core/boundary.test.ts:77) and Postgres (test/eventstore-pg/tagged.test.ts:68). To fail, any reading/appending/deciding case must mismatch (e.g. ORs-the-items must see exactly A1,B2,A4 and dedupe).
- Overlapping concurrent appends exactly one commits: tagged.test.ts:144 on a new tag and on a tag whose row exists. To fail: outcomes other than 1 committed + 4 AppendConditionFailed.
- Disjoint tags both commit: tagged.test.ts:220. To fail: second anything but committed.
- Both Postgres drivers: suites written against SqlClient only (test/support/pg.ts:22,28-35 FRAMEWORK_PG_DRIVER); I ran effect and bun: 75 pass each (tagged+boundary+reader+contracts+boundaries), plus pg-boundaries on both drivers via test/examples.test.ts:75 (filtered run: 2 pass).
- Example: examples/pg-boundaries/main.ts (two fibers register ana behind a barrier, exactly one wins with AppendConditionFailed) with domain in examples/campus/domain.ts (usernames; course seats + per-student limit as one two-tag decision). To fail: race other than sorted [AppendConditionFailed, ok], or bob other than [algebra, logic].
- Docs: README.md:498-570 when-to-reach-for vs aggregate-simpler plus caveats; examples/README updated; 0.3.0 note names makePgEventTagsTableSql.
- Done when: conformance passes on Postgres (observed above) and bun run check passes — discharged by check stage pass on this head: check.command `bun run check`, check.commit e459b845b8671625e74ad131d9a75d488c8bc440 (= HEAD); gate output shows 395 pass + boundaries 4 pass.
- Out of scope respected: diff touches no *-sqlite/D1 files (git diff --stat shows only core, eventstore-pg, tests, examples, README, todo).

Reversal (scratch worktree of HEAD, mutated only there, removed after): changed lockTags(exclusive, UPDATE) to SHARE and ran the deterministic test. Observed failure as predicted: tagged.test.ts:216 expected {waited:true, second:AppendConditionFailed}, received {waited:false, second:committed} — the second no longer waits and commits, proving the test pins the update lock. (Implementer's other mutations — horizon read, snapshot drop — not re-run; this one covers the serialization point.)

Task Comments: I read the task file (no Comments section) and nzila task show 06 --json (comments []). Count 0, authors none — so there is nothing to walk, and nothing the implementer failed to mention.

Implementer's stated gaps:
- Did not run bun run check — discharged by the check stage pass named above; never held open, next attempt runs nothing.
- Racing five-append test is a smoke test; deterministic open-transaction test catches a missing update lock — confirmed by my reversal above; no gap.

nzila commits: branch holds only ee3ff4b and e459b84, both `feat: ...` in project style, authored lemol, no `nzila: ` subject. Base 4c12c53 is an ancestor (merge-base check yes); branch not rewritten below it. Follow-up todo 27 lands with its TODO.md line in the same commit (HEAD shows both todo/TODO.md and the 27 file), as required.

Checks run by me (never the gate): bun run lint (pass, fmt clean, oxlint prints no warnings — 0 warnings observed; no separate base-lint baseline, check stage covers), bun run typecheck (pass), the 5-file sets on both drivers (75 pass each), pg-boundaries filter (2 pass). Linter class: none emitted.

Predicate class check (matchesQuery/untaggedConditionItem/conditionTags via bun -e): empty/missing constraint takes all; empty items takes none; case-sensitive types and tags; duplicate tags ok; extra tag fails; empty-types-with-tag ok; untagged messages name item 1/2 and no-item case; conditionTags dedupes+sorts. Deliberately did not try non-string tags or prototype keys — callers pass string tag templates, code does exact string compare, no coercion path.

Cost at scale (measured, not quoted): tag query uses the side-table index — EXPLAIN SELECT ... WHERE tag='username:ana' AND (tid,seq)>(0,0) → Bitmap Index Scan on events_tags_position_idx. Types-only item scans the log — EXPLAIN shows Seq Scan on events — which is why the docs say types-alone scans and conditions must carry tags. Postgres probed at 16.16 (select version()).

Stale-copy search with proof: grep -rn "three new migrations" over repo now returns nothing; the same grep against git show HEAD~1:test/utils-pg/subscription.test.ts finds line 1504, proving the search works. 0.3.0 occurrences enumerated: README live (install line, rename, upgrade heading, parking pointer, status note) vs dated (schema/checkpoints/subscription comments, test describes, done records) — upgrade note now correctly says four with four bullets.

Migration/backfill: no backfill — old rows stay untagged and can never match a condition by construction (condition requires a tag); refusal test tagged.test.ts:392 opens a log with only the events table and asserts the message names <table>_tags, installPgEventStore, makePgEventTagsTableSql. Nothing to derive for never-rewritten rows.

Modules/tests colocated: core/boundary.ts ↔ test/core/boundary.test.ts; eventstore-pg/query.ts+tagged.ts ↔ test/eventstore-pg/tagged.test.ts; campus/domain.ts exercised via examples/pg-boundaries run as test/examples.test.ts (the project's examples-are-tests pattern).

No screenshots/proof steps (backend task), no unreachable-state claim, no new config fields (only producers are tests — n/a).

run 01M9C8H9KF514JV5636VBK9QZ9
