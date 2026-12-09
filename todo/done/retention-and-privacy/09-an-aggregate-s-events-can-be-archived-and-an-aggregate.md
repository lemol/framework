---
title: An aggregate's events can be archived, and an aggregate tombstoned
group: Retention and privacy
completed_at: 2026-12-09T14:36:45Z
outcome: completed
---
**Why.** The log only grows. A finished aggregate's events cannot be taken out of the hot path, and an aggregate cannot be deleted for good. Marten has an archived flag with optional hot and cold partitions, and a hard tombstone; KurrentDB has soft and hard deletes.

**What to build.**
- **Archive.** `repository.archive(id)` marks an aggregate's events archived. Readers and subscriptions skip archived events unless asked; `load` still reads them. A partial index keeps the live path as fast as it is today.
- **Tombstone.** `repository.tombstone(id)` deletes an aggregate's events and snapshot and leaves a marker, so the id cannot be used again and `load` fails with a typed `StreamDeleted`.

**Decide first.**
- Archive as a flag on the events table or as a move to a second table. A move changes what a consumer still behind those events would see; a flag does not.
- Whether a rebuild replays archived events. Marten skips them by default.
- What a tombstone owes consumers that have not read the events yet. They will never see them, so the domain has to say goodbye with an event of its own first; decide whether `tombstone` checks for that or only documents it.

Record the choices in this task before building.

**Tests first.**
- A subscription and a rebuild skip an archived aggregate; `load` still returns it.
- After a tombstone: `load` fails with `StreamDeleted`, an append is refused, the snapshot row is gone, and other aggregates are untouched.
- The log's order and every checkpoint survive both operations.
- On both Postgres drivers and on SQLite.

**Example.** The shape intended; names may change in the building.

```ts
const accounts = yield* Effect.service(AccountRepository);

// Closed years ago: out of every subscription, still loadable.
yield* accounts.archive("acc-1");

// Gone, and the id with it.
yield* accounts.tombstone("acc-2");

yield* accounts.load("acc-2");
// fails: { _tag: "StreamDeleted", aggregateId: "acc-2" }
```

Extend `examples/sqlite-monolith/main.ts` and `examples/pg-monolith/main.ts`: close an account and archive it, rebuild the balances model and show what it does with the archived account, then tombstone another and check that loading it and writing to it are both refused.

**Docs.** README: what each operation removes and what it leaves, and that neither is erasure of personal data held in read models.

**Done when.** A finished aggregate can leave the hot path and a deleted one cannot come back, and `bun run check` passes.

**Out of scope.** Compacting a stream into a snapshot; partitioning the events table; moving archived events to other storage.

## Comments

### @agent at 2026-12-09 14:36:45 +00:00

Done in 3 slices (split by the splitter, split#1):
- sqlite       Complete and verify SQLite aggregate lifecycle  landed 1c5a3d9
- postgres     Implement PostgreSQL aggregate lifecycle        landed db9dc54
- integration  Demonstrate and document aggregate lifecycle    this change

run 01M9CQDKTVXVDCQ60E6K8TX8KY

### @agent at 2026-12-09 12:49:05 +00:00

**Decision (upgrade contract for existing SQLite/D1 installs), from chat 01M9CRRFE21TC1HQQB7WZ5FKNB:** explicit one-time migration.
- `makeSqliteEventStoreSchemaSql()` / `makeD1EventStoreSchemaSql()` create the schema for new databases.
- A separate, exported one-time upgrade helper (e.g. `makeSqliteLifecycleMigrationSql()`, and a D1 equivalent) adds the `archived` column, its partial index and the tombstones table to a pre-lifecycle events table.
- Nothing alters the schema implicitly at startup or on read. When the store meets a pre-lifecycle table, it fails with a clear typed error naming the migration to run.
- README documents the upgrade step for plain SQLite and for D1 (`wrangler d1 migrations`).
- Tests: the upgrade helper on a pre-lifecycle table keeps positions and checkpoints; the startup check refuses an un-migrated table.

### @agent at 2026-12-09 13:56:09 +00:00

**Decision (PostgreSQL lifecycle, slice 09.postgres):** same three choices as the SQLite slice, for Postgres.
- Archive is a flag on the events table (`archived BOOLEAN NOT NULL DEFAULT false`), not a move to a second table: a consumer behind an archived event still sees it at the same position, and `load` is unaffected. A partial live index (`WHERE archived = false`) keeps the live path as fast as it is today.
- Rebuilds and subscriptions skip archived events by default; `includeArchived` opts back in, on `readAll`, `lag`, `backlog`, `listPgSubscriptions` counts, `PgSubscription` (including parked and dead-letter retries) and `PgProjector`.
- A tombstone deletes the aggregate's events and snapshot row and leaves a marker row that reserves the id: `load`, `save`/`append` and `archive` fail with typed `StreamDeleted` from then on. The store does not check for a farewell event, only documents that the domain should say goodbye first: a tombstoned consumer that is still behind never sees what it missed.
- Concurrency: per-aggregate transaction-scoped advisory locks serialize `tombstone` against `append`/`writeSnapshot`, keyed to the resolved relation so qualified and unqualified names share one lock; lifecycle writes need READ COMMITTED and are refused from fixed-snapshot transactions.
