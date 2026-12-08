---
title: A projector builds a new version beside the live one and switches when it has
  caught up
---
**Why.** `rebuild` empties the read model and replays the log in batches, so "readers see the model fill up again" (`src/utils-pg/projections.ts`). For a model of any size that is an outage. Marten and Emmett build the next version beside the live one and switch; Sequent documents the same thing as prepare, replay, catch up, go live.

**What to build.**
- A `version` on a projection. It is part of the checkpoint's name, the way a partition is, so two versions of one projection keep separate places in the log. The application owns the tables, so version 2 writes to tables of its own.
- The new version runs from the beginning behind a checkpoint while the old one keeps serving. An effect reports when it has reached the tip.
- `retire(version)` removes a version's checkpoints, partitions and dead letters.
- Process managers need nothing: a command's id derives from the event that caused it, so a replay cannot issue one twice.

**Decide first.** How an inline projection hands over. A new version cannot be inline while it is behind, and events arrive between "caught up" and the deploy that lists it inline. Emmett answers with a skip-or-fail policy for inline writes during a rebuild. Record the choice in this task before building.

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

