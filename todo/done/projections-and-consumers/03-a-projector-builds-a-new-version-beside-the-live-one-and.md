---
title: A projector builds a new version beside the live one and switches when it has
  caught up
group: Projections and consumers
completed_at: 2026-12-08T15:23:59Z
outcome: completed
---
**Why.** `rebuild` empties the read model and replays the log in batches, so "readers see the model fill up again" (`src/utils-pg/projections.ts`). For a model of any size that is an outage. Marten and Emmett build the next version beside the live one and switch; Sequent documents the same thing as prepare, replay, catch up, go live.

**What to build.**
- A `version` on a projection. It is part of the checkpoint's name, the way a partition is, so two versions of one projection keep separate places in the log. The application owns the tables, so version 2 writes to tables of its own.
- The new version runs from the beginning behind a checkpoint while the old one keeps serving. An effect reports when it has reached the tip.
- `retire(version)` removes a version's checkpoints, partitions and dead letters.
- Process managers need nothing: a command's id derives from the event that caused it, so a replay cannot issue one twice.

**Decide first.** How an inline projection hands over. A new version cannot be inline while it is behind, and events arrive between "caught up" and the deploy that lists it inline. Emmett answers with a skip-or-fail policy for inline writes during a rebuild. Record the choice in this task before building.

**Decided: skip while building, then go live under a lock.**
- A version's state is a row beside the checkpoints, `projection_versions`: absent, building (its projector feeds it) or inline (the command bus feeds it). Version 1 is what every projection was before versions existed and takes no part: inline, it is always applied.
- A bus that lists version 2 or later inline skips it until its row says inline, so the projector, replaying from the beginning, applies every event exactly once. While the version is building a dispatch takes a shared advisory lock on it as its first statement, before it writes, and reads the state under it, so the decision holds for its whole transaction. Once a process has seen the version inline it stops asking: the state never goes back.
- `goLive` catches up, takes the same lock exclusively, catches up again inside that transaction, marks the row inline and commits. Every dispatch that skipped has committed before it holds the lock, and every later one finds the version inline. Each of the projector's batches takes the shared lock first and does nothing once the version is inline, so the projector stops by itself.
- Taken before the transaction writes, the shared lock never makes a waiter hold the log's horizon back, which the final catch-up would otherwise wait on forever. A dispatch that joins a caller's transaction that has already written cannot wait like that: while a version goes live it fails instead, for the caller's transaction to run again.
- Only an instance that lists the version takes the lock. `goLive` therefore runs once every instance that writes the projection's events runs code that lists it; until then the version stays with its projector, with no harm done.
- Refined after review: the version's state and lock are keyed on the projection's own name, whatever its checkpoint is called. `goLive` runs in a transaction of its own, at READ COMMITTED, and refuses a version with dead letters. A transaction stricter than READ COMMITTED reads the state `FOR SHARE`, so a version that went live since its snapshot fails it, and is refused a version with no row yet. A subscription retries a "going live" refusal without counting it toward parking an event.
- Rejected: failing every dispatch during the switch (an outage of writes in place of one of reads), and handing over at an agreed position in the log (positions interleave across concurrent transactions, so no position separates the events the projector owes from those the bus will apply).

**Tests first.**
- The old version answers reads throughout a rebuild of the new one, under concurrent writes.
- Once caught up, both versions hold the same rows.
- `retire` leaves nothing of the old version behind, with partitions.

**Example.** The shape intended; names may change in the building.

```ts
// Version 1 is live and keeps serving `account_balances`.
const balancesV2 = defineProjection({
	name: "account_balances",
	version: 2,
	on: [on(accountSource, handlersWritingTo("account_balances_v2"))],
	reset: truncate("account_balances_v2"),
});

const next = yield* makePgProjector(balancesV2);

yield* next.catchUp; // from the beginning, while version 1 answers reads

// The application now reads `account_balances_v2`. Then:
yield* next.retire(1);
```

Extend `examples/pg-monolith/main.ts`: it adds a column to the balances model by building version 2 while a second fiber keeps depositing and reading version 1, checks that no read ever saw an empty model, switches, and retires version 1.

**Docs.** README, replacing what it says of `rebuild` for a model that is being read.

**Done when.** A read model can change shape with no window in which it is empty, and `bun run check` passes.

**Out of scope.** Renaming or dropping the application's tables; SQLite and D1, which follow in a task of their own once this contract is settled.

