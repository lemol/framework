---
title: A driver for the SQLite of a Durable Object
---
**Why.** D1 has no transaction to hold open, which is why that path works in batches and its projection handlers can write but not read. A SQLite-backed Durable Object has a synchronous `sql.exec` and `transactionSync` ([storage API](https://developers.cloudflare.com/durable-objects/api/sqlite-storage-api/)) — the shape of `SqliteDatabase`. The synchronous repository, the monolith bus and `makeSqliteProjector` should run there unchanged, and an object per tenant or per boundary is a natural way to split a log.

**What to build.**
- A driver module that offers a Durable Object's storage as `SqliteDatabase`: `all`, `get`, `run`, `transaction`, `exec`.
- `layerDurableObject(storage)`, after `layerD1`, and the schema statements for it.
- Integers: find out whether the storage API returns them as D1 does — every integer a float64, no `bigint` bound — and apply the same rule either way: exact, or refused, never rounded.
- No module but the driver's own imports anything of Cloudflare's.

**Not verified.** That `transactionSync` nests and rolls back the way `SqliteDatabase.transaction` expects. The contract suite settles it; if it does not hold, say so in this task before going further.

**Tests first.**
- `runEventStoreContractSuite` from `eventstore-sqlite/contract`, on a Durable Object in Miniflare.
- `test/eventstore-sqlite/driver.test.ts` runs it alongside the other drivers.
- `test/boundaries.test.ts` covers the new module.

**Example.** The shape intended; names may change in the building.

```ts
import { DurableObject } from "cloudflare:workers";

export class Bank extends DurableObject {
	// The synchronous bus and the projector that reads, as on a SQLite file.
	readonly app = makeCommandBusLayer({ workflows }).pipe(
		Layer.provideMerge(AccountRepositoryLive),
		Layer.provideMerge(layerDurableObject(this.ctx.storage)),
	);

	fetch(request: Request): Promise<Response> {
		return Effect.runPromise(handle(request).pipe(Effect.provide(this.app)));
	}
}
```

Ship it as `examples/do-worker/`, shaped like `examples/d1-worker/`: `worker.ts`, `wrangler.toml`, and a `main.ts` that bundles it and runs it on the Workers runtime through Miniflare. It serves the bank over HTTP with a transactional dispatch, an inline read model whose handler reads before it writes — what D1 cannot do — and one object per branch of the bank.

**Docs.** README: the driver table and a section beside D1's on when to choose which.

**Done when.** The bank example runs in a Durable Object with a transactional dispatch and a projection that reads, and `bun run check` passes.

**Out of scope.** Driving a projector from alarms; routing commands to objects.
