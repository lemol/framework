---
title: "A dispatch says why as well as who: its context is stored with every event"
---
**Why.** An audit asks of every change who made it, for whom and on what ground. `EventMetadata` is three fields — `correlationId`, `causationId`, `actor` — and `DispatchOptions` can set nothing else, so a purpose, a lawful basis, a consent record or a tenant has nowhere to go but the payload of every event. The queue's envelope and a process manager copy the same three by name (`src/distributed-pg/commands.ts`, `process-manager.ts`), so anything added by hand is lost at the first hop.

**What to build.**
- `DispatchOptions.context`: a flat record of JSON values the application chooses, stored with the three fields in every event the dispatch produces, on every store.
- Well-known keys, typed and documented, none required: `purpose`, `lawfulBasis`, `consent` (the id of a consent record, not its text), `onBehalfOf`, `tenant`.
- It travels as the three fields do: to every command a dispatch cascades into, through the command queue's envelope, and from an event to the commands a process manager answers it with. `appendIf` takes it as it takes metadata today.
- `EventMetadata` read from a stored event decodes rows written before this, which have no context.
- Metadata is never encrypted and never erased. Say so where the option is documented: what goes here is ids and codes, and an `actor` is an opaque id, not an email address.

**Decide first.**
- A nested `context` object in the metadata column, or the keys beside the three at the top level. Nested cannot collide with a field added later.
- Whether a cascaded command or a reaction may change the context, or only inherit it.

Record the choices in this task before building.

**Tests first.**
- A dispatch's context is in the metadata of every event it stores, the cascaded ones included.
- A command enqueued with a context is dispatched with it by a worker on another node; a process manager's command carries the context of the event it answers.
- Events stored by 0.3.0 still read, with an empty context.
- On both Postgres drivers, on SQLite and on D1.

**Example.** The shape intended; names may change in the building.

```ts
yield* bus.dispatch(
	{ _tag: "UpdateAddress", id: customerId, address },
	{
		actor: agentId,
		context: {
			purpose: "support-request",
			lawfulBasis: "contract",
			onBehalfOf: customerId,
		},
	},
);

// Stored with each event:
// { correlationId, causationId: "UpdateAddress", actor: "agent-7",
//   context: { purpose: "support-request", lawfulBasis: "contract", onBehalfOf: "cus-1" } }
```

Extend `examples/pg-distributed/main.ts`: one dispatch with a purpose whose command is answered by the process manager, and a check that the event at the end of the chain carries the same purpose.

**Docs.** README, with the dispatch options: the well-known keys, what each is for, and that metadata is stored in the clear for good.

**Done when.** Who, for whom and why can be read off any event without touching its payload, and `bun run check` passes.

**Out of scope.** Checking a purpose against a list of allowed ones; recording consent itself; encrypting metadata.
