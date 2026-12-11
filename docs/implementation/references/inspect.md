# Inspect a system

Choose the least access that answers the question. Check the installed revision for `inspect`, `inspect-sqlite` and `inspect-pg` exports. Keep inspection optional when implementing business behavior.

## What can happen?

Use `describeSystem` from `@lemol/framework/inspect` with the application's name, sources including snapshot codecs, workflow registry, projections and how they run, models, processes, retention, policy and its queue, access and erasure wiring. This needs no store. Check missing consumers, fields and privacy hooks. Render with `toMermaid` when useful.

Follow `examples/bank/inspect.ts` for a model keyed by aggregate type, a deterministic phase classifier and a state codec. Distinguish declared wiring from observed command-to-event edges. Use `specEvidence`, `exploreDecisions` with representative commands, or `recordingDecisions`. Missing evidence for a custom workflow does not establish impossibility.

## What happened?

- Use `exportRecording` from `inspect-pg` for Postgres or `inspect-sqlite` for synchronous `SqliteDatabase`. Pass the matching system name, sources, models and actual table overrides. For D1 or libSQL verify adapter support first. Without a compatible exporter, use the store-free `buildRecording` over application-supplied data or offer just the static description. Disclose incomplete coverage.
- Keep masked defaults. Omit the exporter’s `clear` reader option and avoid `values: "clear"` in manual recordings. Check field declarations on event and state codecs and check serialized output for distinctive test values. Review ids, metadata, failure text, free text and spans separately. Use `states: false` to omit folded states. Restrict capture with `scope: { last: 200 }` or `scope: { streams: [{ aggregateType, aggregateId }] }`. Some operational entries remain store-wide. Scope and masking cannot enforce tenant isolation.
- A refused dispatch writes no event. Capture dispatch spans with `makeSpanRecorder` for a bounded run. Supply fresh `recorder.dispatches()` when the recording runs, excluding the inspector's own reads. Bound retention in long-lived processes.
- Pair description and recording and validate with `decodeBundle`. From a framework checkout view a local bundle with `bun run inspect bundle.json`. Treat saved files as sensitive.

## Connect a running application

Mirror `examples/sqlite-live/main.ts`. Build the description once. Mount the fetch handler returned by `inspectHandler({ description, recording }, runtime, { basePath: "/_inspect" })` under the matching prefix. Pass a rerunnable recording Effect and the application's shared runtime. Dispose it on shutdown.

Authenticate and authorize before routing any inspector request. The handler has no authentication. Omit actions on real stores. Leave cross-origin access off unless an explicit trusted browser origin needs `allowOrigin`. Bound polling cost and open streams. For a local demo run these in separate terminals from the framework checkout.

```sh
INSPECT_SERVE=4700 bun examples/sqlite-live/main.ts
INSPECT_LIVE=http://localhost:4700/_inspect bun --cwd apps/inspector dev
```

Test through the actual mount with a synthetic accepted command and refusal.

| GET under the prefix | Check |
| --- | --- |
| `/description`, `/bundle` | Expected model, matching recording, successful decode, no leaked fixture values |
| `/recording`, `/recording?after=N` | Only event positions above N in the delta, plus current non-event entries. Refresh those entries instead of appending duplicates. Refetch fully after historical changes. |
| `/stream` | SSE revision triggers a refresh. Watch revision even if tip is unchanged. Close the stream on disconnect. |

Verify unauthorized access fails, POST is refused by the read-only handler and storage errors expose no detail.

## Disposable playground only

Follow `examples/sqlite-playground`, `examples/sqlite-campus` or `examples/pg-playground`. Every reachable action is callable. Register only intended effects through `defineAction` with input schemas or `dispatchAction` through the actual bus. Supply an independent, side-effect-free `tryCommand` for preview. Verify no writes on preview, invalid input or refusal. Check `GET /actions`, then JSON `POST /actions/<name>` with `{ input, dryRun }` and outcomes `done`, `invalid` or `refused`. Turn a reproducing path into a regression test with `toSpecText`, review its fixtures and run it.
