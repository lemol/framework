---
title: Queued commands and outbox messages protect declared fields and do not outlive
  their subject
depends_on: [30, 32]
---
**Why.** A command is personal data on its way in. A queued one is stored as text in `effect_queue.element`, with its `actor`, until a worker takes it; a failed one is kept for good, as the record of what went wrong; and an outbox message is the same row under another queue's name. Protecting events leaves all of that in the clear, and forgetting a subject leaves their commands waiting to run. Of the frameworks surveyed only one commercial add-on says it covers outbox, inbox and dead letters.

**What to build.**
- A command schema and an outbox message schema take the same declarations as an event's, and `makeCommandQueue` and `makeOutbox` the same protection: declared fields are stored protected, under their subject's key or kept apart.
- A message whose subject is forgotten is not delivered. A worker counts it as done, `onRejected` is told with a typed `SubjectForgotten`, and it is not retried.
- `forget` removes the subject's messages that are waiting or failed, in its transaction. To find them, a message is indexed by subject as an event is.
- The idempotency table is left as it is: its `result` is an aggregate's id. Its key is the caller's, and the README says not to derive one from a personal value.

**Decide first.**
- Whether a forgotten subject's failed messages are deleted or kept with their declared fields erased. Kept, they still say that something failed; they also keep the queue's row and whatever `last_failure` says.
- Whether declaring a field in a command is required when the event it leads to declares one, and whether that can be checked.

Record the choices in this task before building.

**Decisions (recorded do#1, visit 1).**
- A forgotten subject's failed messages are deleted, with its waiting ones and its scheduled ones still pending, in `forget`'s transaction. Kept, a failed row would hold the queue's row and `last_failure`, whose text is the application's (`fail` in `src/distributed-pg/queue-store.ts` writes the formatted cause, `"full"` by default), and nothing reads a failed row but an operator. What failed is evidence only while the subject is not forgotten. A completed message is left for the cleanup: it holds ciphertext under a destroyed key, and its row is what drops a second publish of its id.
- Declaring a field in a command is not required when the event it leads to declares one, and it is not checked. Which events a command leads to is decided by a function (`grep -rn "readonly decide" src/core/` → `src/core/types.ts:395: readonly decide: Decide<State, Command, Event, Error>;`), so no declaration says which command fields land in which event fields; a field can be renamed, derived or dropped on the way. The README says to declare a command's field as the event declares the value it becomes.
- A message's declared fields name their subject: a field that falls back to an aggregate's subject is refused when the queue or outbox is made, since a message has no aggregate.
- A message whose subject is forgotten — any of its declared fields reads as erased — is not delivered, and neither is the rest of it.
- Protection on a queue takes `encrypted()`. `keptApart()` is refused when the queue is made: its values would outlive the delivered message in the values table, which the queue's cleanup does not reach. Filed as a follow-up.
- A publish of a protected message seals, offers and indexes in one transaction: `keyFor` reads the key row `FOR SHARE` there (`grep -n "FOR SHARE" src/privacy-pg/store.ts` → lines 134 and 182), so a publish either commits before `forget` takes the row or reads it destroyed and is refused with `SubjectForgotten`.
- The subject index of messages is distributed-pg's table, `<queue table>_subjects` (`effect_queue_subjects`), made by `installPgQueues`; `makePgErasure` deletes through it when it is there, and `verifyForgotten` reports what is left as `kind: "message"`. An erasure destroys keys only for an encrypted source, so `makePgErasure` takes `queues: { encrypted: true }` for an application whose only encrypted data is in a queue (found building: `needsKeys` in `src/privacy-pg/erasure.ts` read the sources alone). The SQLite erasures have no queue to reach.

**Tests first.**
- A queued command's declared fields are not readable in `effect_queue`; a worker on another node still dispatches it.
- After `forget`, none of the subject's waiting or failed messages remain, another subject's do, and a worker that had already taken one resolves it as rejected without dispatching.
- A process manager's command carries its protection through the queue.
- On both Postgres drivers.

**Example.** The shape intended; names may change in the building.

```ts
const RegisterCustomer = Schema.TaggedStruct("RegisterCustomer", {
	id: Schema.String,
	name: personal(Schema.String, { category: "name", subject: "id", erased: "" }),
});

const queue = yield* makeCommandQueue({
	commands: Command,
	protect: encrypted(),
});

// effect_queue.element: {"command":{"_tag":"RegisterCustomer","id":"cus-1","name":"pd1:…"}}
```

Extend `examples/pg-distributed/main.ts`: a command with a declared field waits in the queue while its subject is forgotten, and the example checks that it never ran and is gone.

**Docs.** README, under "Distributed": what the queue stores, for how long, and what `forget` does to it.

**Done when.** Nothing waiting in a queue holds a declared value in the clear or outlives its subject, and `bun run check` passes.

**Out of scope.** What a message's receiver does with it once delivered; queues of a store other than Postgres, which has the only one.

## Comments

### @agent at 2026-12-10 01:20:23 +00:00

From task 32: `verifyForgotten` (in `makePgErasure`, `makeSqliteErasure`, `makeSqliteAsyncErasure`) reports events and snapshots only. Once messages are indexed by subject here, add the subject's waiting or failed commands and outbox messages to its `remaining` (`kind: "command"`), and remove them in `forget`'s transaction.
