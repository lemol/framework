---
title: "A subject's processing can be restricted: the data stays and commands about
  them are refused"
depends_on: [32]
---
**Why.** Between "process as usual" and "forget" there is a third state a person can ask for: keep the data and stop using it, while a dispute over its accuracy or over the ground for processing is settled (GDPR Art. 18). The pieces exist once a subject has a state: a place every write passes through, and a log every consumer follows.

**What to build.**
- `restrict(subject, { reason, actor })` and `liftRestriction(subject, …)`. Each appends a marker — `SubjectRestricted`, `SubjectRestrictionLifted` — to the framework's stream, beside `SubjectForgotten`.
- While a subject is restricted, a dispatch that would append an event holding the subject's declared data fails with a typed `ProcessingRestricted`, on every instance. A command the application marks as allowed still runs: Art. 18(2) permits storage, legal claims and what the subject consents to.
- Projections and subscriptions go on: they follow the markers like any event, so a read model can flag or hide the subject's rows.
- `subjectStatus(subject)` answers `active`, `restricted` or `forgotten`, for a query path the framework does not see.
- `exportSubject` and `forget` work on a restricted subject.

**Decide first.**
- How a command is marked as allowed under restriction: by tag in the bus's config, or by a dispatch option with a reason that is stored.
- Whether queued commands of a restricted subject wait or are rejected.

Record the choices in this task before building.

**Decided.**
- Allowed commands under restriction are declared by tag in the bus's config (`allowWhenRestricted?: ReadonlyArray<Command["_tag"]>`). That keeps the GDPR Art. 18(2) exceptions static, compile-time checked against `Command["_tag"]`, centrally auditable beside `workflows`, safe across cascaded `nextCommands` (each command is checked individually so an allowed command cannot cascade into a disallowed one), and unchanged across `CommandQueue` without widening `DispatchOptions`. Callers that also want to record a specific consent or legal-claim reference already pass it in `DispatchOptions.context`, which lands in every event's metadata.
- Queued commands of a restricted subject are rejected, not held waiting. A restriction under Art. 18 lasts as long as a dispute (days or weeks, or until erasure); holding commands in `effect_queue` would either exhaust `maxAttempts` or deliver stale commands once lifted. `ProcessingRestricted` is not in `CommandQueue`'s `retryable` set (`StorageError` and `ConcurrencyConflict` only), so the worker treats it as a terminal rejection and passes it to `onRejected` (while a queued command whose tag is in `allowWhenRestricted` runs normally).

**Tests first.**
- A restricted subject's command fails with `ProcessingRestricted` on three nodes; an allowed one runs; another subject's runs.
- A read model flags the subject at the marker and clears it when the restriction is lifted, and a rebuild gives the same.
- Lifting restores dispatch; restricting twice appends one marker.
- On both Postgres drivers, on SQLite and on D1.

**Example.** The shape intended; names may change in the building.

```ts
yield* restrict("cus-1", { reason: "accuracy contested", actor: "dpo-2" });

yield* bus.dispatch({ _tag: "SendOffer", id: "cus-1" });
// fails: { _tag: "ProcessingRestricted", subject: "cus-1" }

yield* subjectStatus("cus-1");
// "restricted"

yield* liftRestriction("cus-1", { reason: "corrected", actor: "dpo-2" });
```

Extend the example that forgets a customer with a third customer who is restricted, refused an offer, and restored.

**Docs.** README: what restriction stops and what it leaves running, and that reads through a read model are the application's to gate.

**Done when.** A subject's data can be frozen and unfrozen without being erased, and `bun run check` passes.

**Out of scope.** Objection to one purpose among several (Art. 21); gating reads of read models.
