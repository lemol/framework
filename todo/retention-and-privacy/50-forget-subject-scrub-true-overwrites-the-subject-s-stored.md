---
title: "forget(subject, { scrub: true }) overwrites the subject's stored values
  through the rewrite of stored payloads"
depends_on: [32, 36]
---
**Why.** `forget` destroys the subject's keys and leaves the ciphertext in the events table: a database can delete, and no ciphertext should outlive its cipher. Task 32 left `scrub` out because the rewrite of stored payloads (task 36) did not exist yet.

**What to build.**
- `forget(subject, { scrub: true })` on `makePgErasure`, `makeSqliteErasure` and `makeSqliteAsyncErasure`: after the forgetting transaction, in batches, every event the subject index names has the subject's protected values replaced by their erased marker, through `rewriteEvents`, with its record.
- A source whose records must not be obscured while they are kept is left out by its retention rule.
- `verifyForgotten` names an event that still holds a value sealed under the subject's keys once a scrub was asked for.

**Tests first.**
- After `forget` with `scrub: true`, no stored payload holds a value sealed under the subject's keys; `load` and a rebuild give what they gave after a plain `forget`.
- Interrupted halfway and run again, it finishes.
- On both Postgres drivers, on SQLite and on D1.
