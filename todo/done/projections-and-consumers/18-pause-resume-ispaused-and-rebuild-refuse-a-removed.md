---
title: Pause, resume, isPaused and rebuild refuse a removed checkpoint with
  SubscriptionRemoved
group: Projections and consumers
completed_at: 2026-12-08T21:57:23Z
outcome: completed
---
**Why.** `pause` and `resume` on a subscription whose checkpoint is gone fail with a plain `StorageError` ("has no checkpoint to pause"), while `step`, `catchUp`, `status`, `lag`, `retryDeadLetter` and `retryParked` fail with the typed `SubscriptionRemoved`. A caller cannot rely on `isSubscriptionRemoved` across the whole API and has to match message text for these two. Found in review of task 16.

Worse, `isPaused` resolves to false without a checkpoint, so `refusePaused` lets a projector's `rebuild` through on a retired version: `reset` then calls `checkpoints.ensure`, which makes the checkpoint again at the start, and `catchUp` replays the whole log into the retired version's tables — the very replay `SubscriptionRemoved` exists to prevent. An old instance or an operator script still holding the retired projector is enough. Found in review of task 17.

**What to build.**
- `setPaused` fails with `subscriptionRemoved(name)` when there is no row.
- `pause` and `resume` carry `SubscriptionRemoved` in their types, on `PgSubscription` and on the partitioned projector, whose `everyLane` runs them in one transaction.
- `isPaused` fails with `SubscriptionRemoved` without a checkpoint, and `refusePaused` passes it on.
- A projector's `rebuild`, plain and partitioned, is refused with `SubscriptionRemoved` once its checkpoint is gone and makes nothing again. Decide whether a bare `reset` still makes a missing checkpoint (it is how a removed one is brought back on purpose) and say so in its doc.

**Tests first.**
- `pause` and `resume` on a removed checkpoint fail with `SubscriptionRemoved`, and neither re-creates the row.
- A partitioned projector's `pause` with one lane removed fails the same way and pauses no lane.
- After `retire`, the retired version's `rebuild` fails with `SubscriptionRemoved`, its checkpoint stays gone and nothing is written to its tables.

**Done when.** Every operation refused for a missing checkpoint says so with `SubscriptionRemoved`, no rebuild brings a retired version back, and `bun run check` passes.

