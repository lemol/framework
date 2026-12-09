---
title: A process manager can schedule a command for later and cancel it
group: Process managers
completed_at: 2026-12-09T05:10:33Z
outcome: completed
---
**Why.** `react` answers an event with commands that run now. A timeout — cancel the order if it is unpaid after thirty minutes — has nowhere to live: in `effect` 4.0.0 `PersistedQueue.offer` takes only an `id`, so a first delivery cannot be delayed. Wolverine has `ScheduleAsync`; Effect has `DurableClock` in `effect/workflow` and `DeliverAt` in `effect/cluster`, each with an engine of its own.

**What to build.**
- `enqueue(command, { deliverAt })` on `CommandQueue`, and a reaction that may answer with a command and a delay.
- The scheduled command is stored in the transaction that advances the checkpoint, like every other command a process manager issues.
- A relay on every instance moves due commands into the queue with `SKIP LOCKED`. The scheduled row's id is the command's id, so a move made twice changes nothing.
- `cancel(id)` removes a command that is not due yet and says whether it did.

**Decide first.** A table of our own, or Effect's workflow engine. A table is smaller and keeps `distributed-pg` free of the cluster modules; the engine brings durable sleeps and more. Record the choice in this task.

**Decided: a Postgres schedule table of our own.** A single table (`effect_queue_scheduled`, derived from the queue table name and installed under `installPgQueues`'s schema lock) keeps `distributed-pg` free of `effect/workflow` and `effect/cluster`, commits scheduled enqueues atomically with the caller's transaction on `SqlClient`, and moves due rows into `PersistedQueue` via `FOR UPDATE SKIP LOCKED` using the Effect `Clock`. Moved and cancelled rows keep their `(queue_name, id)` identity until pruned by `layerPgQueues`'s `cleanup` options (default 7 days when enabled, counted from when a row moved or was cancelled). Because a cancelled command never ran and has no idempotency key, re-issuing its id after pruning would schedule or run it again; callers that replay past the retention window keep `cleanup` off or choose a longer `olderThan`.

**Tests first.**
- With `TestClock`: a due command is dispatched once across three nodes; one not yet due is not dispatched.
- A cancelled command never runs.
- A rewound process manager does not schedule a command twice.
- A node that dies between moving a command and committing leaves it for another.

**Example.** The shape intended; names may change in the building.

```ts
layerProcessManager({
	name: "unpaid-orders",
	queue: makeCommandQueue(queueOptions),
	on: [
		react(orderSource, {
			// Its id derives from the event, like any command issued here.
			OrderPlaced: (event) => [
				{
					command: { _tag: "CancelOrder", id: event.id, reason: "unpaid" },
					after: "30 minutes",
				},
			],
		}),
	],
});

// Paid in time: the timeout is withdrawn.
yield* queue.cancel(`unpaid-orders:${orderPlacedEventId}`);
```

Extend `examples/pg-distributed/main.ts` with a timeout of a second or two: one order is paid and its timeout cancelled, another is left alone and the example checks it was cancelled once, by one node.

**Docs.** README, under process managers.

**Done when.** A process manager can time out, and `bun run check` passes.

**Out of scope.** Recurring schedules; process managers that keep state of their own.

## Comments

### @agent at 2026-12-09 05:10:33 +00:00

Done in 2 slices (split by the splitter, split#1):
- scheduled-queue   Persist and relay scheduled commands              landed 8912cea
- process-timeouts  Schedule commands from process manager reactions  this change

run 01M9CDWEGC70E6519EE5249KBV
