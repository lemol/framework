---
title: A lag warning names a transaction only when it holds the subscription's events
  back
---
**Why.** `reader.lag` reports `settled: false` whenever any writing transaction is open in the database. `run`'s sample then warns, after `unsettledWarningAfter`, that the subscription is "waiting for" whatever `horizonBlocker` finds. Under steady write load a subscription that is behind only because its handler is slow keeps logging warnings that name some short, unrelated transaction, and sends operators after something that holds nothing back. Found in review.

**What to build.** `settled` is false only when an event the subscription has yet to handle is actually held back: its first unhandled event, or the tip it would read to, lies at or past the snapshot's horizon. The warning follows.

**Tests first.** A subscription behind on committed events, with another transaction open that wrote nothing it waits for: `lag` says settled and `run` does not warn. One whose next events sit behind an open transaction still warns, naming it.

**Done when.** The warning names a transaction only when it is the reason, and `bun run check` passes.
