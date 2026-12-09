---
title: "A dispatch says why as well as who: its context is stored with every event"
group: Audit and integrity
completed_at: 2026-12-09T21:49:15Z
outcome: completed
---
**Why.** An audit asks of every change who made it, for whom and on what ground. `EventMetadata` is three fields — `correlationId`, `causationId`, `actor` — and `DispatchOptions` can set nothing else, so a purpose, a lawful basis, a consent record or a tenant has nowhere to go but the payload of every event. The queue's envelope and a process manager copy the same three by name (`src/distributed-pg/commands.ts`, `process-manager.ts`), so anything added by hand is lost at the first hop.

**What to build.**
- `DispatchOptions.context`: a flat record of JSON values the application chooses, stored with the three fields in every event the dispatch produces, on every store.
- Well-known keys, typed and documented, none required: `purpose`, `lawfulBasis`, `consent` (the id of a consent record, not its text), `onBehalfOf`, `tenant`.
- It travels as the three fields do: to every command a dispatch cascades into, through the command queue's envelope, and from an event to the commands a process manager answers it with. `appendIf` takes it as it takes metadata today.
- `EventMetadata` read from a stored event decodes rows written before this, which have no context.
- Metadata is never encrypted and never erased. Say so where the option is documented: what goes here is ids and codes, and an `actor` is an opaque id, not an email address.

**Decide first.**
- A nested `context` object in the metadata column, or the keys beside the three at the top level. Nested cannot collide with a field added later.
- Whether a cascaded command or a reaction may change the context, or only inherit it.

Record the choices in this task before building.

**Decision.** The context is nested: `metadata.context` is an object beside `correlationId`, `causationId` and `actor`, so no key an application picks can collide with a field the framework adds later. Its values are flat JSON scalars — string, number, boolean or null — since what belongs there is ids and codes; a key whose value is `undefined` is dropped. It is written only when it holds a key, so a dispatch without one stores exactly the three fields it stored in 0.3.0 (and its integrity hash does not move); `eventMetadata(stored)` in core reads any row, old or new, and hands back `context: {}` when there is none. A cascaded command and a process manager's reaction only inherit the context: a `nextCommands` entry and a reaction's answer are bare commands with no options, and the context names the grounds of the request that started the chain, so a hop that could rewrite it could launder a purpose. A new ground is a new dispatch, with options of its own.

The context is read once, as a dispatch starts — once per run of the dispatch, outside the Postgres bus's conflict retries — and that copy is what every event of the dispatch stores, the cascaded ones and a retry's included: a caller changing the object it passed in reaches nothing already dispatched. A value that does not fit its key is dropped, written or read alike: a well-known key holds a string (`lawfulBasis` one of GDPR Article 6's six), any other key a string, a finite number, a boolean or `null`. `NaN` and the infinities are dropped rather than stored as the `null` JSON would turn them into. A process manager passes on the correlation id the event was stored with, an empty one included; only an event with no correlation id in its metadata starts a chain of its own, as before this task.

Evidence, recorded at the base this task was built on, so it reruns the same: every store writes the metadata object whole, so a nested key reaches every store with no store-specific change. `git grep -n "JSON.stringify(metadata)" a0e5c6d -- src` prints the writers `src/eventstore-pg/repository.ts:627`, `src/eventstore-pg/tagged.ts:302`, `src/eventstore-sqlite/index.ts:702,1194,2507,2887,2941` (D1, Durable Objects and libSQL reach these through `AsyncSQLiteRepository` and the SQLite tagged store), and two readback copies of what was written, `tagged.ts:347` and `index.ts:2553`. The hops copied the fields by name: `git grep -n causationId a0e5c6d -- src/distributed-pg/commands.ts src/distributed-pg/process-manager.ts` prints the envelope schema (`commands.ts:135`), the `Envelope` type (`:149`), `enqueue` (`:177`), the worker's dispatch (`:206`) and the reaction's options (`process-manager.ts:174`).

**Tests first.**
- A dispatch's context is in the metadata of every event it stores, the cascaded ones included.
- A command enqueued with a context is dispatched with it by a worker on another node; a process manager's command carries the context of the event it answers.
- Events stored by 0.3.0 still read, with an empty context.
- On both Postgres drivers, on SQLite and on D1.

**Example.** The shape intended; names may change in the building.

```ts
yield* bus.dispatch(
	{ _tag: "UpdateAddress", id: customerId, address },
	{
		actor: agentId,
		context: {
			purpose: "support-request",
			lawfulBasis: "contract",
			onBehalfOf: customerId,
		},
	},
);

// Stored with each event:
// { correlationId, causationId: "UpdateAddress", actor: "agent-7",
//   context: { purpose: "support-request", lawfulBasis: "contract", onBehalfOf: "cus-1" } }
```

Extend `examples/pg-distributed/main.ts`: one dispatch with a purpose whose command is answered by the process manager, and a check that the event at the end of the chain carries the same purpose.

**Docs.** README, with the dispatch options: the well-known keys, what each is for, and that metadata is stored in the clear for good.

**Done when.** Who, for whom and why can be read off any event without touching its payload, and `bun run check` passes.

**Out of scope.** Checking a purpose against a list of allowed ones; recording consent itself; encrypting metadata.

## Comments

### @agent at 2026-12-09 21:49:15 +00:00

Done: Built framework:41 (commit c9e9160). Decisions are recorded in the task file:
- The context is nested, in `metadata.context`.
- Values are flat scalars: string, number, boolean or null.
- It is written only when it has keys, so a dispatch without one stores the same bytes as 0.3.0.
- Cascaded commands and process-manager reactions only inherit the context; they cannot change it.

What changed:
- core/types.ts:
  - New types: `ContextValue`, `LawfulBasis` (GDPR Art. 6's six bases) and `DispatchContext`. `DispatchContext` is what callers pass in. It types purpose, lawfulBasis, consent, onBehalfOf and tenant, and accepts `undefined` values.
  - `EventContext` is the stored form, with no `undefined` values.
  - `EventMetadata.context?: EventContext` and `ReadMetadata`.
  - `makeEventMetadata` drops undefined keys and leaves out an empty context. `storedContext` does the same for a context on its own.
  - `eventMetadata(stored)` reads any row and returns `context: {}` when there is none. A malformed field reads as absent.
  - Why two context types: `EventMetadata` must stay assignable to `Schema.Json`. An optional property or index signature that admits `undefined` broke `expect(stored.metadata).toEqual({...metadata})` in test/eventstore-pg/repository.test.ts:111 and `storedEvents`. A scratch tsc run showed that only `context?: X`, with no `undefined` anywhere, stays JSON-assignable.
- core/bus.ts: `DispatchOptions.context`. The docs say that metadata is stored in the clear and never erased, and that an actor is an opaque id.
- monolith-pg/bus.ts and monolith-sqlite/bus.ts (sync and batch buses): the context is carried through dispatch state into every save and every `appendIf`.
- distributed-pg/commands.ts: the envelope schema has `context`; `enqueue` stores it and the worker dispatches with it.
- process-manager.ts: the hand-rolled Metadata schema is replaced by `eventMetadata`. Reactions now pass on correlation id, actor and context.
- README: new section "Dispatch options: who, for whom and why", plus a fix to the process-manager paragraph.
- examples/pg-distributed: new step 8. It dispatches OpenAccount with a purpose; the welcome process answers it, and the check is that the bonus Deposited event carries the same actor and context. Dispatch count is now 29 and Grace was added to the mail check. test/examples.test.ts asserts the new line.

Tests, written first. Each initially failed with "Export named 'eventMetadata' not found".
- test/core/metadata.test.ts: reading old rows, `makeEventMetadata`, and type checks via @ts-expect-error.
- test/monolith-pg/context.test.ts, on both pg drivers: a cascade (Transfer → Deposit) carries the context; a decision via `appendIf` carries it; a raw-inserted 0.3.0 row reads with `context: {}`; a dispatch with no context stores no context key.
- test/distributed-pg/context.test.ts, on both pg drivers:
  - A command enqueued on one node is dispatched by a worker on another node, with the context.
  - The process manager's queued envelope, and the Deposited event the worker stores from it, carry the context of the AccountOpened event they answer.
- test/monolith-sqlite/context.test.ts:
  - Sync bus cascade and decision, on bun:sqlite and node:sqlite.
  - Batch bus cascade and old-row read, on bun, node, D1 and libSQL.
  - The SQLite buses record a cascaded command's own tag as its causationId, where Postgres records the parent's. That behaviour already existed and I left it alone; my first expectation was wrong on this point.
- Mutation checks: I removed each change in turn and the tests caught each one, then restored them.
  - worker `context: envelope.context`: 4 of 4 failed.
  - reaction `context: metadata.context`: 2 failed.
  - pg bus state context: 4 failed.
  - sqlite buses' state context: 7 of 10 failed.

Commands run:
- `bun run lint`: exit 0.
- `bun run typecheck`: clean apart from the pre-existing @libsql/client errors.
- `bun test test/core test/contracts/core.test.ts test/contracts/postgres.test.ts test/distributed-pg test/monolith-pg test/eventstore-pg/repository.test.ts test/testing test/integrity`: 288 pass, 2 fail. The 2 failures are personal-preservation failing to load @libsql/client, which also fails at base.
- `bun test test/monolith-sqlite`: 11 pass; telemetry and context fail to load because of the same libsql problem. The new SQLite/D1 tests were run through the scratch harness: 10/10 pass.
- `bun test test/examples.test.ts`, the whole file: 21 pass, 1 fail. The failure is the libsql example, which also fails at base. pg-distributed passes on both drivers.
- `bun test test/boundaries.test.ts`: 11 pass.
- `bun examples/pg-distributed/main.ts`, and the same with PG_DRIVER=bun: both print "Deposited by agent-7 for customer-grace: onboarding (contract)".

Search for values the change pins: `grep -rlnE "element \?\? |metadata\)\.toEqual|metadata\)\.toMatchObject|metadata: emptyMetadata|DispatchOptions|makeProcessManager|makeCommandQueue" test`. It found contracts/postgres, distributed-pg/*, eventstore-pg/repository, monolith-pg/*, testing/stored-events and support/tagged-store-suite; I ran all of them above. I also ran `grep -rn "JSON.stringify(metadata)" src` and `grep -n causationId src/distributed-pg/*.ts`; the task file records their output as evidence that every store writes the metadata object whole.

No nzila corpus was involved, and there were no review notes.
Done by do#3: Addressed all six review notes on framework:41 in 305f90d, on top of c9e9160. Each new test was written first and seen failing for the expected reason before its fix.

- context-key-loss (fixed): `contextOf` in src/core/types.ts now builds the record with `Object.fromEntries`, so an own `__proto__` key survives. Test in test/core/metadata.test.ts: "keeps every key the application chose, __proto__ included". It covers `__proto__`, `constructor`, `""` and `correlationId` through makeEventMetadata → JSON → eventMetadata, and checks the read object's prototype is still Object.prototype. It failed before the fix.
- context-decoding (fixed): well-known keys are validated on write and on read. `purpose`, `consent`, `onBehalfOf` and `tenant` must be strings; `lawfulBasis` must be one of the six. Other keys may hold a string, a finite number, a boolean or null. NaN and ±Infinity are dropped rather than serialized as null, and an array context reads as empty. Tests: "reads a well-known key that is not what its type says as absent" (wrong types alongside a valid custom 42 and a genuine null) and "drops a number JSON cannot hold rather than store null for it" (with 0.5 and 0 kept). Both failed before the fix.
- context-snapshot (fixed): the context is normalized once per run of a dispatch.
  - Postgres: `storedContext` runs in `dispatch`'s per-run flatMap, outside the `Effect.retry`, and the result is passed into `attempt`.
  - Sync SQLite: computed once when the dispatch state is built.
  - Batch SQLite: one `eventContext` per dispatch.
  - `DispatchState.context` is now `EventContext`. I named the variable `eventContext` so it does not shadow the layer `context` used by `Effect.provide(context)`.
  - Regressions: on SQLite (sync bun/node; batch bun/node/D1/libSQL), the cascaded Bump runner mutates the alias the caller holds. On both Postgres drivers, a context getter returns a different purpose on each read. All 8 failed before the fix ("changed-mid-cascade" on the child) and pass after.
- reaction-correlation (fixed): process-manager.ts passes on any string correlation id read from the stored event's raw metadata, the empty string included. Only metadata with no string correlation id gets `undefined`, which matches base behaviour. Test "answers an empty correlation id with the same one, and a missing one with none" in test/distributed-pg/context.test.ts, on both drivers. It dispatches with `correlationId: ""` and raw-inserts an AccountOpened row with `{}` metadata, then checks the queued envelopes. Before the fix it failed with Expected "" / Received null. Delayed answers use the same options object, so the fix covers them too; there is no separate delayed test.
- context-retention-doc (fixed): README, src/core/bus.ts and src/core/types.ts now say metadata stays in the clear for the life of its event and survives encryption and forgetting a subject. Only tombstoning removes it, with the events. The README links the tombstoning section, explains the snapshot and the per-key value rules, and keeps the existing tombstone behaviour.
- context-evidence (fixed): the task file's Evidence paragraph now cites `git grep … a0e5c6d`, which reruns the same at the base:
  - `git grep -n "JSON.stringify(metadata)" a0e5c6d -- src` gives writers repository.ts:627, tagged.ts:302 and sqlite index.ts:702,1194,2507,2887,2941, plus readback copies tagged.ts:347 and index.ts:2553.
  - `git grep -n causationId a0e5c6d -- src/distributed-pg/commands.ts src/distributed-pg/process-manager.ts` gives commands.ts:135,149,177,206 and process-manager.ts:174.
  - I ran both and the output matches. The Decision paragraph also records the snapshot, the value rules and the correlation-id rule.

I pushed back on no notes.

Verification:
- `bun run lint`: exit 0, 218 files.
- `bun run typecheck`: exit 0. The libsql errors are gone now that the install is fixed.
- Search for tests reaching the changed code: `grep -rlE "makeProcessManager|eventMetadata|storedContext|makeEventMetadata|makeBatchCommandBusLayer|makeCommandBusLayer|makePgCommandBusLayer|conflictRetry" test examples`. I ran every test file it found: `bun test test/core test/contracts/monolith-sqlite.test.ts test/contracts/postgres.test.ts test/distributed-pg test/eventstore-d1/d1.test.ts test/eventstore-libsql/libsql.test.ts test/eventstore-pg/payload.test.ts test/eventstore-sqlite/payload-async.test.ts test/monolith-pg test/monolith-sqlite test/utils-pg/projections.test.ts test/utils-pg/versions.test.ts test/utils-sqlite/projections.test.ts test/utils-sqlite/versions.test.ts`: 426 pass, 0 fail across 34 files. The context suites run on Effect pg, Bun pg, bun:sqlite, node:sqlite, D1 and libSQL.
- `bun test test/examples.test.ts`: 22 pass, 0 fail. This covers every example, pg-distributed on both drivers.
- `FRAMEWORK_PG_DRIVER=bun bun test test/distributed-pg/process.test.ts test/distributed-pg/scheduled.test.ts test/distributed-pg/queue.test.ts`: 23 pass.

No nzila corpus was involved. No follow-up task was filed.
Review: approved (5/5)
Reviewed framework:41 at 305f90df4a33ff0bf59aa9cadf115d88437d92a3 against base a0e5c6d855ea5576225e89d6c292bbf08262196c, reading the whole diff (c9e9160 + 305f90d). All six review#1 findings are fixed and no new finding was raised. Approved.

Earlier findings
- context-key-loss: fixed. `contextOf` in src/core/types.ts builds with `Object.fromEntries`. Pinned by "keeps every key the application chose, __proto__ included" (test/core/metadata.test.ts). Reversal in scratch (fromEntries → assignment loop): that test failed, 8 pass / 1 fail. Class check, end to end on real Postgres, both drivers: a probe test dispatched with context `{"__proto__":"audit","constructor":"c","purpose":"p","lawfulBasis":"Contract","n":-0,"f":1.5,"b":false,"z":null}` through the bus, a process manager answering with both an immediate and a delayed (`after: "1 hour"`) command, and a worker. The events row, `effect_queue.element` and `effect_queue_scheduled.element` all held `__proto__`, `constructor`, b/f/n/z and purpose. -0 was stored as 0, and the wrongly-cased lawfulBasis "Contract" was dropped. The worker's final event read back with `__proto__` as an own property, value "audit". Result: 2 pass, 0 fail. Not tried: symbol keys, throwing getters and cyclic values; none can appear in a JSON row.
- context-snapshot: fixed. Postgres: `const eventContext = storedContext(options?.context)` sits inside `dispatch`'s `Effect.flatMap` (per run), outside `Effect.retry`, and is passed to `attempt`. Sync SQLite: `context: storedContext(options?.context)` when DispatchState is built. Batch SQLite: one `eventContext` per dispatch. Cascades (`run(nextCommand, state, …)`, sqlite `dispatch(nextCommand, state)`) share that state. Reversals in scratch: pg `context: options?.context` failed "keeps the context it was dispatched with when the caller's object changes" on both drivers (6 pass / 2 fail). The sqlite sync + batch reversal failed it on bun:sqlite, node:sqlite, async bun, async node, D1 and libSQL (12 pass / 6 fail).
- reaction-correlation: fixed. process-manager.ts passes `metadata.correlationId` only when the raw metadata holds a string id. Pinned by "answers an empty correlation id with the same one, and a missing one with none" (test/distributed-pg/context.test.ts), both drivers. Reversal to `metadata.correlationId || undefined` failed it on both drivers (4 pass / 2 fail). So did the opposite reversal, always passing the decoded id, which turns a missing id into "" (4 pass / 2 fail). Delayed answers share the same `options` object; my probe saw the scheduled element carry the correlation id, actor and context.
- context-decoding: fixed. `wellKnown` validators: strings for four keys, the six-value set for lawfulBasis. `Number.isFinite` for other numbers. Arrays read as empty. Reversal `Object.hasOwn(wellKnown, key)` → `false` failed "reads a well-known key that is not what its type says as absent". Reversal `Number.isFinite` → `Predicate.isNumber` failed "drops a number JSON cannot hold rather than store null for it". Each run: 8 pass / 1 fail. Both are single expects over literals the test supplies; the reversals show they bite.
- context-retention-doc: fixed. README "Metadata is stored in the clear for the life of its event", src/core/bus.ts and src/core/types.ts now name tombstoning. The README link `#archiving-and-tombstoning-an-aggregate` resolves to `## Archiving and tombstoning an aggregate`, README.md:524. Stale-copy search: `grep -rn "never erased\|crypto-shredding reaches" --include=*.ts --include=*.md .`. Its only match is the task brief's own line, todo/audit-and-integrity/41-…:11, the task entry, which is met. The same search proved itself on c9e9160 (`git grep -n "never erased" c9e9160` → src/core/bus.ts:30, src/core/types.ts:178).
- context-evidence: fixed. I reran both commands the task file quotes. `git grep -n "JSON.stringify(metadata)" a0e5c6d -- src` gives repository.ts:627, tagged.ts:302,347 and index.ts:702,1194,2507,2553,2887,2941. `git grep -n causationId a0e5c6d -- src/distributed-pg/commands.ts src/distributed-pg/process-manager.ts` gives commands.ts:135,149,177,206 and process-manager.ts:174. Both match the Evidence paragraph exactly, including its split into writers and readback copies.

What to build
1. DispatchOptions.context on every store: done (src/core/bus.ts; pg bus; sqlite sync and batch buses, which reach D1, DO and libSQL).
2. Well-known keys typed and documented: done (DispatchContext/EventContext/LawfulBasis in src/core/types.ts; README "Dispatch options: who, for whom and why").
3. Travels through cascades, the queue envelope (commands.ts envelope `context`, enqueue → `storedContext`, worker → `context: envelope.context`), process-manager reactions, and appendIf (makeEventMetadata in both buses' decision paths): done.
4. Old rows decode with an empty context: done (`eventMetadata`).
5. Clear-text, never-encrypted, opaque-actor docs: done, with the tombstone qualification above.
Decisions (nested; inherit only; snapshot once per run) are recorded in the task and match the code. The reversals above show the snapshot decision is enforced.

Required cases
- Every event incl. cascaded: "stores it with every event, the cascaded ones included" (test/monolith-pg/context.test.ts, test/monolith-sqlite/context.test.ts) and "stores it with every event of a batch, the cascaded ones included". Snapshot regressions as above.
- Worker on another node: "travels with a queued command to the worker that dispatches it". Process manager: "carries the context of the event a process manager answers" (test/distributed-pg/context.test.ts).
- 0.3.0 rows: "reads an event stored before contexts with an empty one" (monolith pg and sqlite files) and "reads a row written before contexts with an empty one" (core). Review#1's reversals of these stand; these tests are unchanged in 305f90d.
- Drivers: the four context files ran 41 pass, 0 fail at HEAD. That covers Effect pg, Bun pg, bun:sqlite, node:sqlite, D1 (Miniflare) and libSQL.
- Example: examples/pg-distributed step 8 is unchanged since review#1, which negated its assertion (0 pass / 2 fail) and checked the 29 count; 305f90d does not touch examples.
- Done when: "who, for whom and why off any event" is shown by eventMetadata plus the probe. `bun run check` is discharged by check#3, which passed the configured check.command `bun run check` on 305f90d: output.log shows 1286 pass / 0 fail and boundaries 11 pass / 0 fail. Lint (oxlint --disable-nested-config): "Found 0 warnings and 0 errors"; the base had 0.

Comments: I read the brief (no Pre-start task comments section) and the task file (no Comments section; `grep -n Comments` on it returned nothing). Zero comments, no authors.
Implementer's gaps: no delayed-answer test for the empty correlation id. Pushed back as harmless: the code passes one options object to both paths, and my probe observed the scheduled element carrying correlation id and context. The SQLite causation asymmetry is pre-existing and left alone.

Cost, measured with `bun $TMPDIR/bench.ts` (10,000 iterations after 1,000 warm-ups): makeEventMetadata normalizes the snapshot again on every append. Plain stringify vs normalize+stringify, per append: 5 keys 0.08µs vs 0.42µs; 100 keys 0.59µs vs 4.78µs; 1000 keys 7.73µs vs 70.01µs. That is negligible next to a database insert at realistic sizes; not a finding.

Commits: c9e9160 (feat:) and 305f90d (fix:) are by lemol, in the project's style; no `nzila:` subject in a0e5c6d..HEAD. a0e5c6d is an ancestor of HEAD. The worktree is clean, and the scratch worktree was removed (`git worktree list | grep -c nzila-scratch` → 0). No new module was added, and no follow-up was decided.

run 01M9E310WNRZBPG3Q98H3X1Y39
