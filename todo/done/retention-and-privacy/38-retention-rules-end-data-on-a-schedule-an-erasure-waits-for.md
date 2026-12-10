---
title: Retention rules end data on a schedule, an erasure waits for a duty to keep,
  and a hold stops both
depends_on: [9, 32, 37]
group: Retention and privacy
completed_at: 2026-12-10T13:09:56Z
outcome: completed
---
**Why.** Data kept "no longer than necessary" (GDPR Art. 5(1)(e)) needs something that ends it without a person asking; PCI DSS wants a retention and disposal policy that is carried out (3.2.1), and COPPA now a written schedule. Other rules pull the other way: tax and financial records are kept for years, HIPAA has no erasure at all, and 21 CFR Part 11 and SEC rule 17a-4 forbid obscuring a record while it must be kept. An erasure request that meets a duty to keep is lawful to defer (Art. 17(3)(b)), and one that meets a dispute is lawful to refuse for its duration (Art. 17(3)(e)). Today the framework can neither expire anything nor stop an erasure it should not make.

**What to build.**
- **A rule,** on a source or on a category of declared field: how long, counted from what — the event's instant, the aggregate's last event, or a closing event the source names — and then what: forget the subject, destroy the keys of that period, archive the aggregate or tombstone it (task 9).
- **A sweeper** on every instance, in bounded batches, as idempotency keys are pruned. `retentionDue({ at })` lists what a run would do without doing it.
- **A minimum.** A rule may say that data is kept at least so long. `forget` before then does not fail and does not erase: it restricts the subject, records the request as deferred with its date, and the sweeper completes it when the time comes.
- **A hold.** `placeHold({ subject | aggregate, reason, actor })` and `releaseHold`. While one stands, `forget`, the sweeper, `tombstone`, `redact` and a key's expiry all leave the data alone and say why, with a typed `OnHold`. Releasing it lets whatever was deferred run. Each is a marker in the framework's stream, so the record of holds is itself in the log.
- The ledger of erasure requests shows each as open, deferred until a date, held, or done.
- `describePersonalData` gains each field's rule.

**Decide first.**
- Whether expiring a period of a subject's data is in scope. It needs a key per subject and period, which the key store leaves open.
- What counts as an aggregate's end when it has no closing event: nothing, so the rule never fires, or its last event.
- Whether a rule may delete events, or only make them unreadable. Deleting leaves gaps a consumer behind them never sees; task 9 decides what a tombstone owes consumers.
- The default when a source has declared fields and no rule: nothing, a warning at start, or a refusal.

Record the choices in this task before building.

## Decisions (recorded 2026-12-10, before building)

- **Period expiry is out of scope.** The key store keys by `(keyId, version)`
  (`src/privacy/keys.ts`: `cacheKeyOf` is `` `${keyId}:v${version}` ``), and
  `src/privacy/index.ts` already documents one key per subject in versions,
  with period scoping as a later extension. So `then: "forget-subject"`
  destroys the subject's key (all periods unreadable at once); there is no
  `then` that destroys one period's keys.
- **An aggregate with no closing event ends at its last event.** The
  alternative — the rule never fires — would keep data forever whenever the
  source names no closing event, against the Art. 5(1)(e) purpose in Why.
  A `from: { event: "AccountClosed" }` rule with no such event yet falls back
  to the aggregate's last event.
- **A rule never deletes events, only makes them unreadable.** `forget-subject`
  destroys keys; events stay in place so a consumer behind them still sees
  them at the same position. `archive` (a flag, same guarantee per task 9's
  Postgres slice) is allowed as a `then`; `tombstone` stays manual — task 9
  records that a tombstoned consumer still behind never sees what it missed,
  so the sweeper must not tombstone on its own. The domain says goodbye first,
  then a person tombstones.
- **A source with declared fields and no rule warns once at start.**
  Refusing would break every existing declared source (the
  `refuseUnprotectedSources` precedent refuses only *unprotected* sources, not
  unretained ones); silence would miss COPPA's written-schedule duty.
  `Effect.logWarning` precedent: `src/eventstore-pg/notifications.ts`.

**Tests first.**
- With `TestClock`: data past its rule is erased by one of three nodes sweeping, once; data a day short of it is not.
- `forget` inside a minimum restricts and defers; at the date the sweeper completes it and the ledger says done.
- Under a hold, `forget`, the sweeper and `tombstone` change nothing and answer `OnHold`; after release the deferred erasure runs.
- `retentionDue` lists exactly what the next run then does.
- On both Postgres drivers and on SQLite.

**Example.** The shape intended; names may change in the building.

```ts
const customerSource = {
	aggregateType: "Customer",
	events: Schema.toCodecJson(CustomerEvent),
	schemaVersion: 1,
	retention: {
		// Invoices are kept seven years; then the customer is forgotten.
		keepAtLeast: "7 years",
		after: "7 years",
		from: { event: "AccountClosed" },
		then: "forget-subject",
	},
} as const;

yield* forget("cus-1", { reason: "erasure request" });
// { status: "deferred", until: "2033-03-01", restricted: true }

yield* placeHold({ subject: "cus-2", reason: "claim 2026-114", actor: "legal-1" });
yield* forget("cus-2", { reason: "erasure request" });
// fails: { _tag: "OnHold", subject: "cus-2", reason: "claim 2026-114" }
```

Ship it as `examples/pg-retention/main.ts`, on a test clock: three customers — one past the rule and swept, one who asks early and is deferred then erased, one held and then released.

**Docs.** README: the rules, what the sweeper does and does not reach, and that how long to keep anything is the application's decision.

**Done when.** Data ends by rule without anyone asking, an erasure waits for a duty to keep, and a hold stops both, and `bun run check` passes.

**Out of scope.** Deciding the periods; retention of backups; holds on read models.

## Comments

### @agent at 2026-12-10 13:09:55 +00:00

Done in 4 slices (split by the splitter, split#1):
- retention-rule     Retention rule types, evaluation and describePersonalData  landed 73f07e3
- retention-sweeper  Sweeper and retentionDue on every store                    landed a5b2d6b
- retention-minimum  Minimum keep: deferral and ledger states                   landed c3b8c38
- retention-holds    Holds, the pg-retention example and README                 this change

run 01M9FDDFV28C844XY00V113PG8
