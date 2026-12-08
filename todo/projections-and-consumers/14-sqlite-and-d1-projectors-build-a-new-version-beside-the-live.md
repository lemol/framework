---
title: SQLite and D1 projectors build a new version beside the live one
depends_on: [3]
---
**Why.** Task 03 gave Postgres projections a `version`, a new version built beside the live one, `goLive` for an inline version and `retire` for an old one. The SQLite and D1 projectors still name a checkpoint after the projection alone, so a version 2 given to them collides with version 1's place in the log, and their buses apply every version inline from the start.

**What to build.**
- `makeSqliteProjector` and the D1 projector keep a version's checkpoint under `projectionVersionName(name, version)`, as the Postgres one does, with `retire(version)`.
- The inline handover on the SQLite bus. A synchronous SQLite has one writer at a time, so a transaction that marks the version inline, after a final catch-up in the same transaction, needs no lock of its own: every dispatch before it skipped the version, every one after applies it.
- The same on D1, which has no transaction: what must be atomic goes in one `batch`, and the state moves by compare-and-swap, the way a checkpoint does (`guardStatement`). Decide first whether a dispatch's skip can be made safe there, or whether D1 supports versions built beside the live one without an inline handover; record the choice here.

**Tests first.** The Postgres version tests (`test/utils-pg/versions.test.ts`), on every SQLite driver and on D1: the old version answers reads throughout a rebuild of the new one; once caught up both hold the same rows; `goLive` loses and repeats nothing; `retire` leaves nothing behind.

**Done when.** A read model on SQLite or D1 can change shape with no window in which it is empty, and `bun run check` passes.
