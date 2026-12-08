---
title: A subscription can be paused from any instance and reports its status
group: Projections and consumers
completed_at: 2026-12-08T17:03:04Z
outcome: completed
---
**Why.** A consumer is running in some process or it is not; nothing in the database says whether it is healthy, retrying or stopped on purpose. An operator cannot stop one projector across a fleet without a deploy. Patchlevel keeps a status per subscription for this.

**What to build.**
- `pause` and `resume` on `PgSubscription`, stored with the checkpoint and honoured by `step` on every instance: a paused subscription returns `{ status: "paused" }` and handles nothing.
- `catchUp` on a paused subscription fails with a typed error instead of waiting for ever.
- `status`: position, distance to the tip, consecutive failures, last error, dead letters, paused or not.
- `listSubscriptions`: the status of every checkpoint in the table, partitions included.
- The schema change is an idempotent `ALTER TABLE … ADD COLUMN IF NOT EXISTS` in `installPgEventStore`, safe from every instance at once.

**Tests first.**
- A pause made on one instance stops another instance's `run`; `resume` starts it again from the same position.
- `status` shows a failing handler's attempts and error, then clears when it succeeds.
- Installing over a schema created by 0.3.0 adds the column and keeps the checkpoints.

**Example.** The shape intended; names may change in the building.

```ts
yield* projector.pause;

yield* projector.status;
// { name: "account_balances", paused: true, behind: 12, failures: 0,
//   lastError: null, deadLetters: 0 }

yield* listSubscriptions();
// [{ name: "account_balances#0/8", … }, { name: "welcome", … }]

yield* projector.resume;
```

Extend `examples/pg-distributed/main.ts`: one node pauses the balances projector, the example checks that no node advances it while commands keep arriving, prints every subscription's status, resumes, and checks that the model catches up.

**Docs.** README, under subscriptions.

**Done when.** One consumer can be stopped and inspected from any instance, and `bun run check` passes.

**Out of scope.** A CLI or a UI over this; SQLite and D1.

