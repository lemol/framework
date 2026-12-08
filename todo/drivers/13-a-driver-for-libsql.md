---
title: A driver for libSQL
---
**Why.** libSQL — Turso's SQLite over the network — commits a batch of statements together, which is the unit of work `SqliteAsyncDatabase` asks for. D1 is the only driver of that contract today, so the contract has one implementation and one vendor.

**What to build.**
- A driver module that offers a libSQL client as `SqliteAsyncDatabase`: `all`, `get`, `batch`, `exec`.
- Its entry point and options after `layerD1`'s, and the schema statements for it.
- The client is an optional peer dependency, imported by this module alone, the way `@effect/sql-pg` is.
- Integers read exactly or refused, as on D1.

**Not verified.** That a libSQL batch in write mode is refused whole when one statement fails, and what it reports for affected rows — both are what `batch` promises. Check against the client's documentation and the contract suite before building further.

**Tests first.**
- `runEventStoreContractSuite` on a local libSQL file, with no network.
- `test/eventstore-sqlite/driver.test.ts` runs it alongside the other drivers; `test/boundaries.test.ts` covers the module.

**Example.** The shape intended; names may change in the building.

```ts
import { layerLibsql } from "@lemol/framework/eventstore-libsql";

const app = makeBatchCommandBusLayer({ workflows }).pipe(
	Layer.provideMerge(AccountRepositoryLive),
	Layer.provideMerge(layerLibsql({ url: "file:app.db" })),
);
```

Ship it as `examples/libsql/main.ts`: the bank on a local libSQL file, with the wiring `examples/d1-worker` uses and nothing else changed — a dispatch as one batch, and the batch projector catching up from concurrent callers.

**Docs.** README: the driver table.

**Done when.** The contract suite passes, the bank runs on libSQL with no change to its domain, and `bun run check` passes.

**Out of scope.** Embedded replicas and sync; Turso's concurrent writes, which are a preview.
