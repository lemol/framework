---
title: A partitioned goLive refuses a lane whose checkpoint is gone instead of making
  it again
group: Projections and consumers
completed_at: 2026-12-09T00:29:19Z
outcome: completed
---
**Why.** A partitioned projector's `goLive` makes the checkpoints of lanes that are gone again, at the start of the log. `goLive` builds every lane but its own with `lane(...)`, which is `makePgSubscription`, and that calls `checkpoints.ensure`. With one lane's checkpoint removed, that lane replays its events and applies every aggregate in it twice. With the version retired, lanes 1 and up are made again before lane 0 fails with `SubscriptionRemoved`, leaving checkpoints that an old instance's `run` picks up and replays into retired tables. Found in review of task 18.

**What to build.**
- `goLive` builds no lane that makes a checkpoint: it refuses with `SubscriptionRemoved` before anything is made or caught up when any lane's checkpoint is gone (`refuseRemoved` takes the locks in partition order).
- Nothing else in `goLive` changes: the lock, the target and the handover stay as they are.

**Tests first.**
- With one lane's checkpoint removed, `goLive` fails with `SubscriptionRemoved`, no lane's checkpoint moves, the removed one stays gone and the version is not marked inline.
- After `retire`, the retired version's `goLive` makes no checkpoint of any lane.

**Done when.** `goLive` never makes a lane's checkpoint again, and `bun run check` passes.
