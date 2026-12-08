---
title: storedEvents takes a history of any length
group: Testing and observability
completed_at: 2026-12-08T21:03:59Z
outcome: completed
---
**Why.** `storedEvents` in `src/testing/stored-events.ts` computes its maxima with `Math.max(0, ...after.map(...))`, spreading the whole `after` array into call arguments, and the last version the same way. Past roughly 100k events that throws `RangeError: Maximum call stack size exceeded`, so a test of a large backfill cannot build its log. Found in review.

**What to build.** Compute both maxima with a loop or `reduce`.

**Tests first.** `storedEvents(..., { after })` with 200k events returns the next events with the right sequence and versions.

**Done when.** No length of history overflows, and `bun run check` passes.
