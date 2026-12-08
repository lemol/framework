---
title: A failing event parks its aggregate, not only itself
group: Projections and consumers
completed_at: 2026-12-08T18:09:18Z
outcome: completed
---
**Why.** With `deadLetterAfter`, a failing event is parked and "later events of the same aggregate are then handled without it" (`src/utils-pg/subscription.ts`). That is why the README says to leave it off for read models — which leaves a read model one choice: retry for ever, and stall every other aggregate behind one bad event. Marten parks the failing identity and keeps the rest moving.

**What to build.**
- A choice of what to park: the event, as today, or its aggregate.
- Parking an aggregate records it with the subscription. Its later events are set aside in order instead of handled; every other aggregate carries on.
- `retryParked(aggregateType, aggregateId)` handles the set-aside events in version order, in one transaction, and unparks the aggregate. If one fails again, the aggregate stays parked and nothing is applied.
- `parked` lists the parked aggregates with the error and how many events wait.
- It works with partitions: an aggregate is parked in the lane that owns it.

**Tests first.**
- A poison event for aggregate A: B's events are handled, A's later events wait.
- After the handler is fixed, `retryParked` applies A's events once, in order.
- A retry that fails leaves the read model untouched and A parked.
- Two instances racing on `retryParked` apply the events once.

**Example.** The shape intended; names may change in the building.

```ts
yield* Effect.forkScoped(
	projector.run({ deadLetterAfter: 5, park: "aggregate" }),
);

yield* projector.parked;
// [{ aggregateType: "Account", aggregateId: "acc-7", waiting: 3,
//    error: "numeric field overflow" }]

// Once the handler is fixed and deployed:
yield* projector.retryParked("Account", "acc-7");
```

Ship it as `examples/pg-parking/main.ts`: a balances projector whose handler fails for one account, deposits to that account and to others, a check that the others are up to date while the one waits with its events in order, then a fixed handler, `retryParked`, and a check that its balance is right.

**Docs.** README: a read model can now set `deadLetterAfter` with aggregate parking, and what that does not cover — a projection that joins across aggregates is still wrong while one of them is parked.

**Done when.** A read model survives a poison event without skipping it and without stalling, and `bun run check` passes.

**Out of scope.** Retrying parked aggregates on a schedule; SQLite and D1.

