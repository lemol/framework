---
title: Events carry tags, and an append can be conditional on a query, on Postgres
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

