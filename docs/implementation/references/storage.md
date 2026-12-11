# Storage and concurrency

Choose the deployment boundary first. Keep domain types and rules in `core`-based code. Put driver imports, credentials, layers and SQL in application wiring. Names below are package subpaths or exports.

## One process or one Durable Object

Follow `examples/sqlite-monolith/main.ts` from Database through Repository, BusLive and App.

- Select `layerSqlite` from `eventstore-sqlite/bun-sqlite` or `eventstore-sqlite/node-sqlite`. Use a durable path for persistence. For a browser sandbox use `eventstore-sqlite/sql-js` in memory with its pinned peer and the browser crypto peers. See **In a browser** in the framework README for WASM setup.
- Supply schema statements from `utils-sqlite`'s `makeSqliteEventStoreSchemaSql` plus application tables. Include each snapshot table. For SQLite-backed Durable Objects use `eventstore-do`'s `layerDurableObject` and `installDurableObjectEventStore` as in `examples/do-worker/worker.ts`. Route all participants in a transaction to the same object.
- Bind `SQLiteRepository` with `makeSQLiteRepository` from `eventstore-sqlite` and `Layer.effect`. Use `monolith-sqlite`'s `makeCommandBusLayer`, `core`'s `CommandBus` and `makeSqliteProjector(projection).inline` as a transactional listener (obtain the projector effect's result first). Synchronous repository loads return Result. Keep transaction work synchronous, including listeners. Use `execute` and `query` from `utils-sqlite`.

## D1 and libSQL

Use `eventstore-d1` (`layerD1`, `installD1EventStore`, `examples/d1-worker/worker.ts`) or `eventstore-libsql` (`layerLibsql`, `installLibsqlEventStore`, `examples/libsql/main.ts`). Check Worker compatibility settings or the optional libSQL peer.

- Bind `makeAsyncSQLiteRepository` and use `makeBatchCommandBusLayer`. Reads and decisions precede the batch. Events, cascades and `statementHandlers` writes commit in one batch. On `ConcurrencyConflict` re-read and re-decide if safe.
- Use write-only handlers and `makeSqliteBatchProjector` for catch-up. Express updates as parameterized statements. The checkpoint moves by compare-and-swap in the same batch. A handler needing read-before-write may require a different boundary.
- The batch bus rejects decision workflows. Use `makeD1TaggedEventStore` or `makeLibsqlTaggedEventStore` directly for guarded tagged decisions. A searchable view built by catch-up commits separately from the tagged claim. If both must commit together and one stream can enforce the rule, model that stream explicitly and use the batch bus with core’s `statementEventHandler` in `statementHandlers`.

## Postgres

Follow `examples/pg-monolith/main.ts`. Replace its destructive example database setup with application migrations.

- Provide `layerPg` from `eventstore-pg/effect-pg` (exact `@effect/sql-pg` peer) or `eventstore-pg/bun-sql`. Share the same SqlClient across repositories, bus and handlers. Use `installPgEventStore`, `installPgCommandBus`, `installPgSubscriptions` as applicable, plus application, snapshot and optional subsystem tables.
- Bind `makePgRepository` from `eventstore-pg`, `makePgCommandBusLayer` and `PgCommandBus` from `monolith-pg`. Pass inline views in `projections`. Use a stable, scoped `idempotencyKey` per logical request across transport retries. Never reuse a key for different intent. Bound `conflictRetry` and re-evaluate the whole decision in a fresh transaction.
- A dispatch joins an existing transaction. Retry the outer unit on conflict. Even post-commit listeners can run before that outer commit. Use durable delivery for required effects.

Across stores, reuse one database layer per intended store, provide dependencies to the layers that consume them, and retain services needed by queries and inspection with `Layer.provideMerge`. Manage runtime and worker scopes through shutdown. Apply migrations before admitting traffic. For existing installations compare generated schema with deployed tables and follow the README upgrade notes, including SQLite archive columns and Postgres subscription tables. Add migrations without editing applied ones.

## Rules spanning streams

Read `examples/campus/domain.ts` and the matching `examples/pg-boundaries` or `examples/sqlite-boundaries`.

1. Give every fact relevant to a rule stable, tenant-scoped tags. Use an opaque, stable lookup token for sensitive values such as handles. For a seat, tag both course and student on enrollment and release. Ordinary repository events have no tags. Account for pre-existing facts before switching writers.
2. Use `core`'s `decide(store, decision, choose)` or `store.query` and `appendIf`. Fold the complete query and guard the append with that query and its returned position. Preserve the opaque position, including Postgres snapshot information. Include a tag in every condition item. A constant tag can cover a global rule.
3. Re-query and re-decide on `AppendConditionFailed` with bounded retries. Redesign an oversized condition on `ConditionTooLarge`. Postgres requires READ COMMITTED. For SQLite bus decisions use a root dispatch outside a transaction and keep choose synchronous. Test two overlapping claims and a disjoint pair.

## Custom drivers

For a new SQLite adapter implement `SqliteDatabase` (synchronous transactions) or `SqliteAsyncDatabase` (atomic batches) and run `runEventStoreContractSuite` from `eventstore-sqlite/contract`. For Postgres follow `PgDriver`, `layerPgDriver` and `test/eventstore-pg/driver.test.ts`. Verify bigint and timestamp decoding, SQLSTATE reporting, commit versus rollback and notification support.
