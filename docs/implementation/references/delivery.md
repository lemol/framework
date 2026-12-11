# Delivery, replay and operations

## Build the query

Use `defineProjection({ name, on, reset })` and `on(source, handlers)` from core as in `examples/bank/balances-sqlite.ts` or `examples/bank/balances-pg.ts`. Name the view stably. Own its table, indexes and migrations. Handle every fact that affects the answer, including closure. Limit reset to this view. Include privacy hooks for every derived copy. Replay must work without network calls or external side effects.

- For read-your-writes use an inline projection in the dispatch transaction. A handler failure should roll back both facts and view. A post-commit callback can be lost. Reserve it for best-effort work.
- For acceptable lag use a checkpointed projector. Commit projection writes with its checkpoint. Give each logical consumer a distinct name and keep its filter stable. Share that identity only among replicas doing the same work. Avoid running two independent writers for the same rows. Expose freshness to the caller.
- On Postgres use `utils-pg`'s `makePgProjector` or a subscription for a custom handler. Run scoped workers for the process lifetime. `catchUp` is useful for finite work and tests. Wait for a known position or reader tip. A single read can be short. For batch SQLite, trigger catch-up from requests or scheduled work.

## Change without losing history

- Separate stream version (optimistic concurrency), event schema version (encoded shape), snapshot schema version (cached state) and projection version (derived view).
- When advancing an event source's `schemaVersion`, supply `upcasters[eventType][fromVersion]` on encoded JSON for **each** step through the current version, including identity steps for unchanged historical tags. Payload decoding precedes upcasting, then the event codec runs. Gaps and future versions fail. Coordinate reader upgrades before emitting new versions. Test all historical shapes through repository and projection, including protected fields.
- Add snapshots when replay cost warrants it. Configure table, codec, version and cadence. Compare full fold to snapshot plus tail. Invalidate or rebuild stale snapshots after fold or payload changes. Keep the log sufficient to recover state.
- For an offline view, stop competing writers and use the projector's rebuild. For a live change use a new version under the same name with separate tables and checkpoint. Let it catch up beside the current version and compare results at the same position. For inline handover register both versions on **all** writers before `goLive`. Resolve dead letters and parked work first. Switch reads after verification, keep rollback possible and retire the old version only once old instances stop. Table removal is separate. See both monolith examples.

## Durable work on Postgres

Follow `examples/pg-distributed/main.ts` and `orders.ts` with `distributed-pg`. Install `installPgQueues` and the event, bus, subscription and required privacy schemas before workers start.

- Publish with `makeOutbox` inside the deciding transaction. Use `deliverAt` for a scheduled publish. Run the relay with bounded retries, monitor failed messages and make receivers idempotent by stable message id. A crash after delivery and before acknowledgement can cause a repeat.
- Use `makeCommandQueue` and command workers for delayed or distributed dispatch. Distinguish accepted enqueue from completed work. The worker uses queue and message id for idempotency. Handle domain rejections via `onRejected`. Test exhausted transient failures separately.
- Use `makeProcessManager` for event-driven commands. Preserve event-derived identities across replay. For a timeout return `{ command, after, id }` from the reaction. The delay is relative to the event timestamp. Withdraw pending work with `queue.cancel(processCommandId(name, id))` and have the receiving aggregate recheck eligibility if cancellation races delivery. Test paid, unpaid, late and duplicate paths.
- Partition only when independently processed lanes preserve the rule and required ordering. Changing partition count changes checkpoint identity. Plan a new version or controlled rebuild.
- Set pruning windows longer than transport retry, delayed delivery, replay and recovery windows. Include idempotency records, completed queue rows and cancelled schedules. Pruning can allow old work to run again.

## Diagnose a stalled or incorrect view

Compare source events and filter with checkpoint, active version, paused state, lag, failures and oldest pending work. Inspect `listPgSubscriptions`. For cluster-wide delay check `reader.horizonBlocker` and `framework_horizon_age_seconds`. Long write transactions anywhere in the cluster can delay the gap-free reader. LISTEN needs a direct connection. Use polling behind a transaction pooler. Rehearse restores because logical copies can lose the transaction counter ordering that Postgres startup checks.

For a failing handler, reproduce on a disposable history, fix the cause and verify before retrying. Dead letters can leave holes in a view. Use aggregate parking when later events for the same stream must wait while unrelated streams progress (`examples/pg-parking`). Check cross-stream dependencies before doing so. Deploy parking support to all workers first. Use `retryDeadLetter` or `retryParked` as appropriate and compare the repaired result to replay. Avoid resetting a live checkpoint to hide lag.
