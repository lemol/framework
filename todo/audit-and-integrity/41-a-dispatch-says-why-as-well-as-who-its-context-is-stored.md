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

**Decision.** The context is nested: `metadata.context` is an object beside `correlationId`, `causationId` and `actor`, so no key an application picks can collide with a field the framework adds later. Its values are flat JSON scalars — string, number, boolean or null — since what belongs there is ids and codes; a key whose value is `undefined` is dropped. It is written only when it holds a key, so a dispatch without one stores exactly the three fields it stored in 0.3.0 (and its integrity hash does not move); `eventMetadata(stored)` in core reads any row, old or new, and hands back `context: {}` when there is none. A cascaded command and a process manager's reaction only inherit the context: a `nextCommands` entry and a reaction's answer are bare commands with no options, and the context names the grounds of the request that started the chain, so a hop that could rewrite it could launder a purpose. A new ground is a new dispatch, with options of its own.

The context is read once, as a dispatch starts — once per run of the dispatch, outside the Postgres bus's conflict retries — and that copy is what every event of the dispatch stores, the cascaded ones and a retry's included: a caller changing the object it passed in reaches nothing already dispatched. A value that does not fit its key is dropped, written or read alike: a well-known key holds a string (`lawfulBasis` one of GDPR Article 6's six), any other key a string, a finite number, a boolean or `null`. `NaN` and the infinities are dropped rather than stored as the `null` JSON would turn them into. A process manager passes on the correlation id the event was stored with, an empty one included; only an event with no correlation id in its metadata starts a chain of its own, as before this task.

Evidence, recorded at the base this task was built on, so it reruns the same: every store writes the metadata object whole, so a nested key reaches every store with no store-specific change. `git grep -n "JSON.stringify(metadata)" a0e5c6d -- src` prints the writers `src/eventstore-pg/repository.ts:627`, `src/eventstore-pg/tagged.ts:302`, `src/eventstore-sqlite/index.ts:702,1194,2507,2887,2941` (D1, Durable Objects and libSQL reach these through `AsyncSQLiteRepository` and the SQLite tagged store), and two readback copies of what was written, `tagged.ts:347` and `index.ts:2553`. The hops copied the fields by name: `git grep -n causationId a0e5c6d -- src/distributed-pg/commands.ts src/distributed-pg/process-manager.ts` prints the envelope schema (`commands.ts:135`), the `Envelope` type (`:149`), `enqueue` (`:177`), the worker's dispatch (`:206`) and the reaction's options (`process-manager.ts:174`).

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
