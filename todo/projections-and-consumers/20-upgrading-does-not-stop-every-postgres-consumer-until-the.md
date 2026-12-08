---
title: Upgrading does not stop every Postgres consumer until the parked-aggregates
  table exists
---
**Why.** `makePgSubscription` checks `subscription_parked_aggregates` with `to_regclass` and fails where it is made without it; `listPgSubscriptions` reads it too. Only `installPgSubscriptions` creates it. An application that creates `subscription_dead_letters` in its own migrations, from the exported `makePgDeadLettersTableSql`, upgrades and finds every subscription, projector and process manager refusing to start until someone runs `installPgSubscriptions`. Found in review.

**What to build.** Pick one, on purpose:
- create the table with the event store's schema, or
- check for it only when `park: "aggregate"` is used, stepping over nothing without it, or
- keep the check and say so where upgrading is described: a changelog or upgrade note naming `makePgParkedAggregatesTableSql`.

**Tests first.** Whatever is chosen: a store installed as an earlier release installed it, plus only the dead-letters table, either runs a subscription or fails with a message naming the table and the function that makes it.

**Done when.** Upgrading cannot take consumers down without warning, and `bun run check` passes.
