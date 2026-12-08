---
title: Pause and resume fail with SubscriptionRemoved when the checkpoint is gone
---
**Why.** `pause` and `resume` on a subscription whose checkpoint is gone fail with a plain `StorageError` ("has no checkpoint to pause"), while `step`, `catchUp`, `retryDeadLetter` and `retryParked` fail with the typed `SubscriptionRemoved`. A caller cannot rely on `isSubscriptionRemoved` across the whole API and has to match message text for these two. Found in review of task 16.

**What to build.**
- `setPaused` fails with `subscriptionRemoved(name)` when there is no row.
- `pause` and `resume` carry `SubscriptionRemoved` in their types, on `PgSubscription` and on the partitioned projector, whose `everyLane` runs them in one transaction.

**Tests first.**
- `pause` and `resume` on a removed checkpoint fail with `SubscriptionRemoved`, and neither re-creates the row.
- A partitioned projector's `pause` with one lane removed fails the same way and pauses no lane.

**Done when.** Every operation refused for a missing checkpoint says so with `SubscriptionRemoved`, and `bun run check` passes.
