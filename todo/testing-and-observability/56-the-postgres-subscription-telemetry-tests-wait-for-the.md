---
title: The Postgres subscription telemetry tests wait for the events before they step
tags: [flake]
---
Seen live: the gate of framework:53 (check attempt 01M9YJM9YYJQJ6KHPYFP0SX1V3, commit 2352ef5) failed two tests in `test/monolith-pg/telemetry.test.ts`. The diff touches neither subscriptions nor their telemetry.

- "traces a subscription's batches, and counts what it handled, failed and parked" (line 234): the first `step` returned `{ status: "idle" }` where it expected `{ status: "processed", events: 2, caughtUp: true }`.
- "counts no events a step handled in a transaction that rolled back" (line 298): the committed `step` returned `events: 0` where it expected 2.

The same "traces a subscription's batches" test also failed in the gates of attempts 01M9CJSXWBR6RKVAFSGE38QJ8J and 01M9DN2HMXMTZC9FCEK945ZR60 on 2026-12-09.

Cause: each test appends two events and calls `step` once right away. A step reads only up to the reader's horizon, and any transaction open in the `fw` database holds that horizon back. During this gate, another run's review was holding transactions open in `fw`, one after another, each 2 to 3 seconds long, to probe framework:54. So one read saw nothing. AGENTS.md says a test waits for a position (`catchUp`, `reader.tip`) instead of asserting what one read returns.

Fix: before the step whose result is asserted, wait until the reader's tip reaches the appended events. Check the file's other single-step assertions for the same assumption.

Done when both tests pass with a transaction that has an xid held open elsewhere in `fw`, and `bun run check` passes.
