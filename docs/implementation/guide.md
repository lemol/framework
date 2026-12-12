# Implement with @lemol/framework

## Orient in the application

- Resolve the framework revision from the application's manifest and lockfile. Read the installed package's `exports`, exact peers and relevant exported types before coding. Import public subpaths such as `@lemol/framework/core`. Avoid root imports, internal paths and APIs from other Effect releases. For a new installation follow **Install from Git** in the matching framework README and pin a revision containing the needed exports. Install only the optional peers the runtime uses.
- Paths beginning with `examples/`, `src/`, `docs/` or `apps/` below are relative to that framework package or matching checkout. Use `examples/README.md` to find executable wiring. Respect the target project's instructions. In the framework checkout read `node_modules/effect/AGENTS.md` before writing Effect code.
- Trace a neighboring command from authenticated input to stored facts and reads. Locate migrations, runtime layers, consumers and tests. Preserve existing stream names, tags, versions, table names, checkpoints and public contracts. For a review, trace the affected paths and report concrete failure scenarios with file locations.
- For new work identify the invariant, who may issue the command, the facts needed to decide, competing writes, what must commit together, permissible read lag and the owner and lifetime of each personal value. Resolve consequential unknowns with the user. State reversible assumptions and proceed.

## Choose the consistency boundary

| What the request needs | Start with |
| --- | --- |
| One entity owns the rule | Aggregate with a versioned stream and `decideWorkflow` |
| Several known aggregates must succeed together in one store | Custom workflow returning `nextCommands` in the dispatch, as in `Transfer` in `examples/bank/domain.ts` |
| A predicate over changing sets of facts, e.g. seat capacity and a student's limit | Tagged store and conditional append, as in `examples/campus/domain.ts` |
| A reaction can wait, crosses stores, needs retries or a timeout | Durable process manager or outbox, with explicit recovery or compensation |

A stale projection cannot enforce a write invariant. For example, a uniqueness check needs to cover every event that can claim or release the name, including concurrent registrations. See [storage and concurrency](references/storage.md) for tagged decisions, driver selection, migrations and bus wiring.

## Build a complete slice

1. Start with an accepted command and a refusal. Define tagged command and past-tense event schemas with `Schema.TaggedStruct` and `Schema.Union`. Build their values with the schema's own constructor, `Deposited.make({ id, amount })`, in `decide`, in follow-up commands and in specs. It fills in `_tag`, checks the value and throws when the schema does not hold, so keep a business refusal a `Result.fail` decided before the event is built. A refusal declared as a plain type stays a literal. Decode untrusted input and validate ranges. Derive actor and tenant from trusted context and enforce authorization and tenant isolation in the application.
2. Keep `initial(id)`, `evolve(state, event)` and `decide(state, command)` deterministic. Return `Result.succeed(events)` or a typed domain refusal via `Result.fail`. Supply generated ids and time as stable inputs and record what replay needs. Keep I/O out of decisions and folds. Make retries safe.
3. Define one source with stable `aggregateType`, `events` via `Schema.toCodecJson`, and `schemaVersion`. Share it across repository config (add `initial` and `evolve`), projections and inspection. Before persistence, check [personal data and integrity](references/data.md) for field declarations, protection, retention and evidence. The bank example deliberately permits clear names.
4. For aggregates bind a typed repository service to `AggregateModel` with commands, event codec, evolve and decide. Build a `WorkflowRegistry` keyed by command tag. Use `decideWorkflow(model, singleCommandSchema, idSelector)` for each ordinary command. In a custom runner return the loaded aggregate, events and bounded follow-ups. Let the bus save them together. Check for cycles and failed child commands.
5. Wire the store and dispatch through its bus. Map business refusals, conflicts, decoding and infrastructure failures separately. Propagate opaque `actor`, `correlationId`, `causationId` and `context` as needed. Metadata persists in clear. Keep personal values and secrets out of identifiers, tags, metadata and diagnostics.
6. Implement the requested query and its consistency guarantee. Follow [delivery and evolution](references/delivery.md) for projections, subscriptions, distributed work, replay and operations. Use [inspection](references/inspect.md) for description, masked recordings, live HTTP, playgrounds and diagnostics. Reuse the wired definitions so inspection tracks the actual application.

## Verify the outcome

- Use `@lemol/framework/testing` as in `examples/specs/main.ts`. Exercise `specify({ ...repositoryConfig, decide }, id).given(history).when(command)` with `thenEmits` and `thenFails`, building the history, the command and the expected events with `make`. Feed `storedEvents` to projection tests. Assert the exact facts, ordering and refusal details.
- On a disposable instance of the target driver, dispatch through the real layers, reload state and query the view. Prove a refusal or failed listener leaves no partial transaction. Race competing commands and verify the invariant after retry. Test duplicate delivery where applicable.
- Rebuild from history and compare with the expected live view, accounting for archives and erasure. For changed schemas exercise old encoded fixtures. For workers test crash recovery. For personal data and inspection test the actual stored and returned values.
- Run the application's checks. In the framework checkout use `bun run check` and report skipped backend coverage. Examples can drop schemas or recreate files. Run only with disposable destinations and check environment overrides first.
- Report what changed, the transaction and lag guarantees, tests run, migrations and rollout order, and remaining operational or data risks. Distinguish verified behavior from assumptions. Keep destructive maintenance on real data separate from implementation and testing.
