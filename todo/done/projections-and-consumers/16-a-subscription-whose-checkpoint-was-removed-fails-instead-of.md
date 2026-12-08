---
title: A subscription whose checkpoint was removed fails instead of spinning
group: Projections and consumers
completed_at: 2026-12-08T19:06:24Z
outcome: completed
---
**Why.** When a subscription's checkpoint row is deleted (by `retire` or `remove`) while a process still holds the subscription, `claim` finds no row and the step reports `busy`. `catchUp`, `catchUpTo` and `drain` then sleep and retry for ever, every few milliseconds, and `run` polls without end. Found in review of task 04; it predates it.

**What to build.**
- In `advance`, a failed claim with no row behind it is not `busy`: fail with a typed error naming the subscription, or re-create the row, and choose which on purpose (re-creating at the start replays the log, which is wrong after `retire`).
- `run` logs it once and waits, rather than spinning.

**Tests first.**
- Removing the checkpoint under a waiting `catchUp` makes it fail promptly with the typed error.
- A running subscription whose checkpoint is removed does not write a new one at the start of the log.

**Done when.** No loop over a missing checkpoint runs for ever, and `bun run check` passes.
