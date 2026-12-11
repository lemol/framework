---
title: A recording links each dispatch to its events whatever the two clocks say
tags: [flake]
---
Seen live: the land of framework:52 (run 01M9KP4JC14AD6ZMS9QVEMESB8, land attempt 01M9KQD1J6JPP2GGJYRFKSTY1H) was refused by the gate when `test/inspect/recording.test.ts:571` ("exportRecording on SQLite > holds the log, masked, with each dispatch and what it stored") read `{ status: "accepted", events: [] }` for the Transfer dispatch instead of `events: [4, 5]`. 52's diff touches nothing in `src/inspect`. The file passed 8 runs out of 8 on main (a23be56) alone, so it fails under the full suite's load.

Cause, from the code (not yet probed): `linkDispatch` in `src/inspect/recording.ts` keeps an event only when its `at` (a `Date`, in milliseconds) falls inside the dispatch span's window `[from, from + durationMs + 1]`. The span's times come from Effect's tracer clock (`src/inspect/spans.ts`), not from the clock that stamps the event. When the two clocks drift by more than a millisecond, or a fast dispatch ends inside the same millisecond, nothing matches and the dispatch shows no events.

Fix: link a dispatch to its events by something both of them carry (the span's command and correlation, or an id the bus writes on both) instead of by comparing wall-clock windows. Failing that, widen the window by a stated tolerance and keep the causation check. Pin it with a test that moves the span's clock against the events' by a few milliseconds and still gets `[4, 5]`.

Done when the recording test cannot depend on timing, and `bun run check` passes.

Caused by commit b8c9350, an interactive commit with no nzila run, so this file carries no `caused_by`.
