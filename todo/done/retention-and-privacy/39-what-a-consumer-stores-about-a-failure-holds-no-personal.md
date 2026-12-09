---
title: What a consumer stores about a failure holds no personal values
group: Retention and privacy
completed_at: 2026-12-09T17:09:34Z
outcome: completed
---
**Why.** A consumer that fails keeps the reason as text: `recordFailure` writes `Cause.pretty(cause)` to `subscription_checkpoints.last_error`, the same text goes to `subscription_dead_letters.error` and `subscription_parked_aggregates.error`, a queue keeps `last_failure`, and all of it is logged. Those rows are kept on purpose ("dead letters are kept") and no protection of payloads reaches them. A decode failure is harmless — on `effect` 4.0.0 it names a path, `Expected string at ["name"]`, not the value. A driver's error is not: Postgres puts the value in the message of a failed cast (`invalid input syntax for type uuid: "ada@example.org"`) and in the detail of a unique violation (`Key (email)=(ada@example.org) already exists.`, checked on the test database with Bun's client), and a handler's own error says whatever its author wrote. Spans carry `aggregate.id` on every load and append, which is personal data whenever an id is a natural key.

**What to build.**
- One function decides what is kept about a failure, used wherever a failure becomes stored text or a log line: checkpoints, dead letters, parked aggregates, the outbox's relay and the command worker's rejection.
- `failureText: "safe" | "full" | ((cause) => string)` on a subscription, a projector, a process manager and a queue. `safe` keeps what cannot hold a value: the error's tag, the framework's own messages, a SQL error's SQLSTATE and constraint name without its detail, and for anything else its class name. `full` is today's text.
- `aggregateId: "plain" | "hashed" | "omit"` for span attributes and log annotations, set once for a store. `hashed` is a keyed hash, so one aggregate can still be followed through a trace.
- The full cause still reaches the application: an `onFailure` hook is given it, to send where the application's own rules allow.

**Decide first.**
- Whether `safe` may keep a handler's own `message` when the error is a tagged one the application declared, on the ground that the application wrote it.

Record the choice in this task before building.

**Decided.**
- `full` stays the default, so nothing changes on upgrade; `safe` is asked for. A consumer of protected data that is left on `full` can still store a value from a driver's error, and the docs say so where the setting is described. A policy can require `safe`, which is where the omission is caught.
- `safe` does **not** keep a handler's own `message` on an application-declared tagged error: it keeps only the error's `_tag`. Application-declared tagged errors commonly interpolate event or row values into `message` (just like thrown `Error` instances do), so keeping `message` would break the guarantee that `safe` holds no personal values. Applications that want selected fields or messages stored can pass a custom `failureText: (cause) => string` function or inspect the full cause in `onFailure`.

**Tests first.**
- A projector whose handler breaks a unique constraint on a value: under `safe`, that value is in none of `last_error`, the dead letter, the parked aggregate and the captured log; the SQLSTATE and the constraint name are.
- Under `full` the text is what it is today.
- A handler's thrown `Error("no such customer ada@example.org")` is kept as its class name under `safe`.
- With `aggregateId: "hashed"`, no span attribute holds the id, and two spans of one aggregate carry the same hash.
- On both Postgres drivers and on SQLite.

**Example.** The shape intended; names may change in the building.

```ts
yield* Effect.forkScoped(
	projector.run({
		deadLetterAfter: 5,
		park: "aggregate",
		failureText: "safe",
		// The whole cause, for a sink the application trusts with it.
		onFailure: (cause, event) => reportToErrorTracker(cause, event.eventId),
	}),
);

yield* projector.parked;
// [{ aggregateId: "cus-7", error: "SqlError 23505 customers_email_key", … }]
```

Extend `examples/pg-monolith/main.ts`: a read model with a unique column, a second customer with the same email address, and a check that the parked aggregate's error names the constraint and not the address.

**Docs.** README, under "Subscriptions and dead letters" and "Observability": what each setting keeps, and that an exporter of spans or logs is one more place personal data is sent.

**Done when.** Nothing the framework stores or logs about a failure repeats a value from an event or a row unless the application asked for it, and `bun run check` passes.

**Out of scope.** Scrubbing what an application logs itself; redacting stored payloads; pruning dead letters.

## Comments

### @agent at 2026-12-09 17:09:34 +00:00

Done in 3 slices (split by the splitter, split#1):
- safe-formatter-heuristics           Safe failure formatter trusts only driver-verified and framework-owned diagnostics          landed 0ca9f37
- aggregate-id-policy-per-store       Aggregate-id policy is bound to its store and its hash key is immutable                     landed 9d798da
- pg-outbox-command-failure-boundary  Outbox storage and command rejection apply failureText and onFailure at the right boundary  this change

run 01M9DKVWBTQF05YXVJ7NT9D5V6
