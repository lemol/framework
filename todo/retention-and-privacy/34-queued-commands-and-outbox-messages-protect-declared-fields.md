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
