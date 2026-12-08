---
title: A refusal while a projection version goes live counts as no failed batch
group: Projections and consumers
completed_at: 2026-12-08T21:31:53Z
outcome: completed
---
**Why.** `step`'s `tapCause` adds to `framework_subscription_batches_failed` for every failure but `SubscriptionRemoved`. During `goLive` a lane's gate fails with `ProjectionVersionBusy` every 10 ms until the handover commits; `run` treats that as a refusal that passes, not a failure, but each one still counts as a failed batch, so a dashboard shows a burst of failures where nothing failed. Found in review.

**What to build.** Leave `isProjectionVersionBusy` out of the count, as `SubscriptionRemoved` is.

**Tests first.** A step refused with `ProjectionVersionBusy` leaves `framework_subscription_batches_failed` unchanged; a handler failure still counts.

**Done when.** Only a batch that failed is counted, and `bun run check` passes.
