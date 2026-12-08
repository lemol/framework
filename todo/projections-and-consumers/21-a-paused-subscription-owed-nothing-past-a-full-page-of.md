---
title: A paused subscription owed nothing past a full page of parked events still
  catches up
---
**Why.** While paused, `advance` reads one page of `defaultBatchSize` events past the checkpoint to tell whether anything is owed. If the page is full and every event in it belongs to a parked aggregate, nothing is owed but `caughtUp` is false, so the step says `paused` with no final position and `catchUpTo` fails with `SubscriptionPaused` though there is nothing to handle. It also ignores `step`'s `batchSize`. Found in review.

**What to build.** Keep reading while every event read belongs to a parked aggregate, or report the last event read as the final position so a target within it is reached.

**Tests first.** A paused subscription with a parked aggregate that has more waiting events than one page, and nothing else past the checkpoint: `catchUp` returns instead of failing with `SubscriptionPaused`.

**Done when.** A paused subscription that owes nothing catches up however many parked events lie ahead, and `bun run check` passes.
