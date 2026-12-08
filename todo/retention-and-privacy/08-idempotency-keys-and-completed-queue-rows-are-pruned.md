---
title: Idempotency keys and completed queue rows are pruned
---
**Why.** The README ends its caveats with "`command_idempotency` and completed queue rows grow until pruned". Nothing prunes idempotency keys. Queue rows can be pruned with `layerCleanup` from `effect/persistence/PersistedQueue`, which the README mentions and no layer here wires.

**What to build.**
- `layerPgIdempotencyCleanup({ olderThan, every })`: deletes keys by `created_at` in bounded batches, with an index on that column. Safe to run on every instance at once.
- Queue cleanup as an option of `layerPgQueues`, over Effect's `layerCleanup`.
- Dead letters are kept: they are a record of something that went wrong, not a cache.

**Tests first.**
- Old keys are gone and recent ones remain.
- A repeated dispatch inside the retention still resolves to what the first one did.
- Three instances pruning at once neither fail nor block a dispatch.
- Installing over a schema created by 0.3.0 adds the index.

**Example.** The shape intended; names may change in the building.

```ts
const Housekeeping = Layer.mergeAll(
	layerPgIdempotencyCleanup({ olderThan: "7 days", every: "1 hour" }),
	layerPgQueues({ cleanup: { olderThan: "1 day" } }),
);
```

Extend `examples/pg-distributed/main.ts`: every node runs both layers with a retention of seconds, and the example checks that an old key is gone, that a recent one still answers a repeated dispatch with the first result, and that completed queue rows do not pile up.

**Docs.** README: the retention has to outlast the longest redelivery — a queue's `maxAttempts` across its retry schedule — because a pruned key lets its command run again.

**Done when.** Both tables stay bounded on a long-running deployment with defaults that are safe, and `bun run check` passes.

**Out of scope.** Pruning events, snapshots or dead letters.
