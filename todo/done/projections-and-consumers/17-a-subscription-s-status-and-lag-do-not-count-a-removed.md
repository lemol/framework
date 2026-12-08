---
title: A subscription's status and lag do not count a removed checkpoint as one at
  the start of the log
group: Projections and consumers
completed_at: 2026-12-08T19:32:20Z
outcome: completed
---
**Why.** With no checkpoint row, as after `retire` or `remove`, `status`, `lag`, `position` and `parked` fall back to the start of the log. `status` reports the subscription as behind by every event in the log and not paused, and `lag` sets `framework_subscription_lag_seconds` to the age of the whole log, so a retired version looks badly stalled on a dashboard and can set off lag alerts. `run` no longer samples without a checkpoint; these public views still do. Found in review of task 16; it predates it.

**What to build.**
- Decide, on purpose, what each view says without a checkpoint: fail with `SubscriptionRemoved`, or report a removed state (`status` could carry `removed: true` and `behind: 0`).
- `lag` never sets the gauge from the start of the log for a missing checkpoint.
- `listPgSubscriptions` lists rows only, so it is unaffected; say so in its doc if anything changes.

**Tests first.**
- After `retire`, the retired version's `status` neither counts the log as behind nor says it is merely running.
- After `remove`, `lag` does not set the gauge to the age of the log.

**Done when.** No view reports a removed checkpoint as one at the start of the log, and `bun run check` passes.
