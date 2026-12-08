---
title: A testing subpath gives given/when/then for a model and stored events for a
  projection
group: Testing and observability
completed_at: 2026-12-08T14:30:22Z
outcome: completed
---
**Why.** The repository ships contract suites for drivers and nothing for a domain. `decide` and `evolve` are pure, so a spec needs no store, yet every consumer writes that harness by hand. Emmett, Axon and Rails Event Store each ship one.

**What to build.**
- A `@lemol/framework/testing` subpath that imports `core` only.
- `specify(model)`: `given(events).when(command).then(events)` and `.thenFails(error)`. It folds `given` with `evolve`, calls `decide`, and throws an error that shows expected against actual events. It depends on no test runner.
- `storedEvents(source, aggregateId, events)`: builds `StoredEvent`s with ids, versions and sequence numbers filled in, so a projection can be fed through `applyProjection` without a log. Setting up the database the handlers write to stays with the caller.

**Tests first.**
- Against `examples/bank/domain.ts`: a passing spec, a spec that expects the wrong events and fails with a readable message, a refusal matched by `thenFails`.
- `test/boundaries.test.ts`: `testing` imports nothing but `core`.

**Example.** The shape intended; names may change in the building.

```ts
import { specify, storedEvents } from "@lemol/framework/testing";

const account = specify(accountModel);

account
	.given([{ _tag: "AccountOpened", id: "acc-1" }])
	.when({ _tag: "Deposit", id: "acc-1", amount: 10n })
	.then([{ _tag: "Deposited", id: "acc-1", amount: 10n }]);

account
	.given([])
	.when({ _tag: "Deposit", id: "acc-1", amount: 10n })
	.thenFails({ _tag: "AccountNotOpen" });

// For a projection: the rows a log would have handed it.
const log = storedEvents(accountSource, "acc-1", [
	{ _tag: "AccountOpened", id: "acc-1" },
	{ _tag: "Deposited", id: "acc-1", amount: 10n },
]);
```

Ship it as `examples/specs/main.ts`: the bank's rules specified with the kit, and its balances projection fed from `storedEvents` into SQLite in memory. Like every example it checks its own outcome and `test/examples.test.ts` runs it.

**Docs.** A README section.

**Done when.** The bank example is specified with the kit and `bun run check` passes.

**Out of scope.** An in-memory event store; integration with a particular test runner.

