---
title: Every store has spans and metrics, and the reader says what holds its horizon
  back
group: Testing and observability
completed_at: 2026-12-08T15:00:36Z
outcome: completed
---
**Why.** Postgres has spans on `PgRepository.load`, `PgRepository.append`, the reader, `CommandBus.dispatch`, `PgSubscription.step` and `CommandQueue.work`. SQLite and D1 have none, and no module records a metric. The README's first caveat — a long transaction anywhere in the cluster holds every consumer back — is invisible when it happens: consumers only look idle.

**What to build.**
- Spans where they are missing: the SQLite and D1 buses and repositories, inline projection handlers, projector batches, the outbox relay. Same names and attributes across stores (aggregate type, aggregate id, event count, subscription name).
- Metrics through Effect's `Metric`: events appended by aggregate type, dispatch conflicts and retries, events handled and batches failed per subscription, dead letters per subscription, queue depth.
- Lag per subscription: how far the checkpoint is behind `reader.tip`, as the age of the oldest event it has not handled.
- The horizon: an effect on the reader that names what holds it back — the oldest open transaction that has written, with its pid, age, state and application name from `pg_stat_activity`, as far as the role may see them — and a gauge of that age. A subscription that stays unsettled past a threshold logs a warning that says so.

**Tests first.**
- A test holds a transaction open: the diagnostic names it and the gauge rises; once it ends, both return to nothing.
- Spans and metrics are asserted through a test tracer and a metric snapshot, on both Postgres drivers and on SQLite.

**Example.** The shape intended; names may change in the building.

```ts
const reader = yield* makePgEventStoreReader();

// Nothing in flight: none. Otherwise, who the log is waiting for.
const blocker = yield* reader.horizonBlocker;
// { pid: 4242, age: "42 seconds", state: "idle in transaction", application: "psql" }

const status = yield* projector.lag;
// { behind: "42 seconds", settled: false }
```

Extend `examples/pg-monolith/main.ts`: it opens a transaction, writes in it and leaves it open, dispatches a command, shows the projector waiting and the diagnostic naming that transaction, then ends it and shows the lag return to nothing. It prints the metrics it recorded along the way.

**Docs.** A README section that lists every span and metric name, and points at the horizon diagnostic from the long-transaction caveat.

**Done when.** A stalled consumer can be explained from the metrics alone, and `bun run check` passes.

**Out of scope.** Wiring an exporter, which is the application's layer; dashboards.

