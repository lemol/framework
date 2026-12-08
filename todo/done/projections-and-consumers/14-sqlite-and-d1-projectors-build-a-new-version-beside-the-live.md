---
title: SQLite and D1 projectors build a new version beside the live one
depends_on: [3]
group: Projections and consumers
completed_at: 2026-12-08T16:01:30Z
outcome: completed
---
**Why.** Task 03 gave Postgres projections a `version`, a new version built beside the live one, `goLive` for an inline version and `retire` for an old one. The SQLite and D1 projectors still name a checkpoint after the projection alone, so a version 2 given to them collides with version 1's place in the log, and their buses apply every version inline from the start.

**What to build.**
- `makeSqliteProjector` and the D1 projector keep a version's checkpoint under `projectionVersionName(name, version)`, as the Postgres one does, with `retire(version)`.
- The inline handover on the SQLite bus. A synchronous SQLite has one writer at a time, so a transaction that marks the version inline, after a final catch-up in the same transaction, needs no lock of its own: every dispatch before it skipped the version, every one after applies it.
- The same on D1, which has no transaction: what must be atomic goes in one `batch`, and the state moves by compare-and-swap, the way a checkpoint does (`guardStatement`). Decide first whether a dispatch's skip can be made safe there, or whether D1 supports versions built beside the live one without an inline handover; record the choice here.

**Decision (D1).** D1 builds a version beside the live one without an inline handover. Its batch bus keeps no projection inline: a read model kept in a dispatch's batch is a set of hand-written statement handlers, so no version can be handed to it. On D1 a projection is kept behind a checkpoint, by the batch projector. A version after the first keeps its checkpoint under `name@version`, and `catchUp` builds it while the old version serves reads. Once it has caught up, reads move to it, and `retire` removes the old checkpoint. If the batch bus ever applies projections, the skip can be made safe with two compare-and-swap guards. `goLive`'s batch would guard the log's tip as well as the checkpoint, and a dispatch that skipped the version would guard the version's state. Either batch, if built from a stale read, is then refused whole.

**Tests first.** The Postgres version tests (`test/utils-pg/versions.test.ts`), on every SQLite driver and on D1: the old version answers reads throughout a rebuild of the new one; once caught up both hold the same rows; `goLive` loses and repeats nothing; `retire` leaves nothing behind.

**Done when.** A read model on SQLite or D1 can change shape with no window in which it is empty, and `bun run check` passes.
