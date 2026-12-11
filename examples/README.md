# Examples

One small bank, four ways to run it, and one way to test it. The domain — commands, events, rules — is
`bank/domain.ts`, and no example changes it: what differs is the wiring. One
more domain, `campus/domain.ts`, keeps rules that no aggregate owns, and
`pg-distributed/orders.ts` has orders to time out.

| Example | Store | What it shows |
| --- | --- | --- |
| [`sqlite-monolith`](sqlite-monolith/main.ts) | SQLite, in memory or a file | A dispatch as one transaction, an inline read model, a cascade over two aggregates, refusals, optimistic concurrency, snapshots, reading the log, a rebuild, and a read model that changes shape beside the live one, goes live inline and retires the old version, and a closed account archived out of a rebuild and another tombstoned, refused on load and on write. |
| [`pg-monolith`](pg-monolith/main.ts) | Postgres | The same, plus idempotent dispatch, retries on concurrent writes, a read model behind a checkpoint woken by `LISTEN`/`NOTIFY`, and a read model that changes shape beside the live one, goes live inline and retires the old version, and a closed account archived out of a rebuild and another tombstoned, refused on load and on write. |
| [`pg-distributed`](pg-distributed/main.ts) | Postgres, three nodes | A durable command queue worked by any node, a process manager, another that cancels an unpaid order after two seconds unless a payment withdraws the timeout, an outbox, a read model in partitions, and a signup holding a name, sealed with `protect: encrypted()` while it waits, whose customer is forgotten before it is due: it never runs, and `findPgValues` finds the name in no table. |
| [`pg-parking`](pg-parking/main.ts) | Postgres | A read model whose handler fails for one account: the account is parked, its events wait in order while the others stay up to date, and once the handler is fixed `retryParked` applies them. It runs under `layerPrivacy(gdpr())`: the projector's full failure text and the store's plain account ids in spans are weaker than the preset, each wired with its reason (`failureTextReason`, `aggregateIdReason`), and `describePrivacy` lists both. |
| [`pg-forget`](pg-forget/main.ts) | Postgres | Declared fields stored encrypted under each customer's key with `protect: encrypted()`, backed by `SubjectKeys` and `layerPgSubjectKeys`; the events and snapshots tables never hold a name or an email. Rotates the master key halfway through with `rewrapSubjectKeys`, then forgets one customer with `makePgErasure`: a request is opened, the last email change lands while the mailing list is paused, and `forget` appends the `SubjectForgotten` marker — the inline directory loses the row in the forgetting transaction, the mailing list at the marker, the snapshot goes, the load reads erased values, new writes are refused with `SubjectForgotten`, the request is met, `verifyForgotten` finds nothing and `findPgValues` finds none of their values in any table, while the other customer is whole. |
| [`pg-kept-apart`](pg-kept-apart/main.ts) | Postgres | The customers of `pg-forget` with their declared fields kept out of the log by `protect: keptApart()`, in the `personal_values` table, and no key: the events table holds references, never a name or an email. One customer's name is corrected with `correct`, which updates the rows and appends a `SubjectCorrected` marker holding no value — the inline directory follows in the correcting transaction, the mailing list at the marker — and `findPgValues` finds the old name in no table. The other is forgotten: `forget` deletes their rows with the marker, the load reads erased values, a new write is refused, and a rebuild keeps the correction and leaves them out. |
| [`pg-adopt`](pg-adopt/main.ts) | Postgres | A customer log written in the clear before protection, with clear snapshots and a read model. Protection (`protect: encrypted()`) is wired on writers and `adoptPgProtection` seals the older events in bounded batches while a writer keeps dispatching: no dispatch fails, the clear snapshots go, each rewrite is recorded in `event_rewrites` with payload hashes (never the payload), the events table holds no names or emails afterwards, and rebuilding the read model from the rewritten log matches what it held before. Then `redactPgEvent` clears a card number pasted into a free-text note without moving its position or version, and `forget` erases a customer whose events predated protection, `findPgValues` finding their name and addresses in no table. |
| [`sqlite-forget`](sqlite-forget/main.ts) | SQLite | Uses `protect: encrypted()` with per-subject keys for events and snapshots, destroys one customer’s key, and rebuilds a read model while another customer remains readable, `findSqliteValues` finding the forgotten name in no table; also wires a protected tagged store, and exports one customer before the forget (both aggregates, only their fields) and again after (erased). |
| [`pg-access`](pg-access/main.ts) | Postgres | Who read a patient's record, when and why: a clinician, a billing clerk and an emergency read inside `withAccess`, each recorded once per call in `subject_access`; a read of an invoices read model stated with `recordAccess`; a load with no reader refused with `AccessNotDeclared`; then the accounting for the patient, the disclosures outside treatment, payment and operations, and the emergency reads for review. |
| [`pg-gdpr`](pg-gdpr/main.ts) | Postgres | One `layerPrivacy(gdpr({ retention }))` call, which reaches every part but the erasure: the erasure is installed with the retention and made with the protection and retention, since it does not yet take them from the preset. A club's members stored encrypted with no `protect` of their own, a second source that turns protection off refused at start naming GDPR Art. 32(1)(a), a forgotten member dropped from the roster and scrubbed from the events table, and `describePrivacy` listing what is in force. See [the page for `gdpr()`](../docs/presets/gdpr.md). |
| [`pg-hipaa`](pg-hipaa/main.ts) | Postgres | `layerPrivacy(hipaa({ keepAtLeast: "6 years" }))`: a source keeping health data apart refused at start, a dispatch with no actor refused, a load outside `withAccess` refused and one inside recorded, an emergency read recorded as one, and erasure within the six years deferred. The erasure is still told the protection where it is made: it does not yet take it from the preset. See [the page for `hipaa()`](../docs/presets/hipaa.md). |
| [`pg-pci`](pg-pci/main.ts) | Postgres | `layerPrivacy(pciDss())`: a payment schema holding a security code refused at start naming 3.3.1.2, the card number readable in no row of the events table, and a read of it recorded. See [the page for `pciDss()`](../docs/presets/pci-dss.md). |
| [`pg-own-preset`](pg-own-preset/main.ts) | Postgres | A regime the framework does not know, written in the example with `definePreset`: its own categories, clauses and a rule of its own. `combine` with `gdpr()` refuses to choose on erasure until the application decides; the preset's rule refuses a billing source that copies a diagnosis at start; `describePrivacy` lists each setting under its preset's name. The erasure is still told the protection where it is made: it does not yet take it from the preset. |
| [`pg-tamper`](pg-tamper/main.ts) | Postgres | A tamper-evident log: a sealer hashes each event and seals the log every four events, signed with Ed25519 or HMAC and kept outside the database through `onSeal`. A deposit changed by SQL loads without complaint, and `verifyLog` reports it `altered`; an event past the last seal, changed the same way, goes unseen. In a second run a deposit deleted by SQL is reported `missing`. |
| [`pg-boundaries`](pg-boundaries/main.ts) | Postgres | Rules across entities with tags and a conditional append: a unique username, and a seat on a course within the student's own limit. Two registrations of one name race and exactly one commits. |
| [`sqlite-boundaries`](sqlite-boundaries/main.ts) | SQLite, in memory or a file | The same rules as `pg-boundaries`, on either SQLite driver: one transaction checks the condition and inserts, so the same race commits exactly one. |
| [`d1-worker`](d1-worker/worker.ts) | Cloudflare D1 | A Worker over HTTP: events and an inline read model in one D1 batch, a read model caught up exactly once by concurrent requests, a cron trigger, and asynchronous subject-key protection for events and snapshots: each customer event and snapshot holds a sealed name, `findSqliteAsyncValues`, run from the test over the local D1, finds no name at rest, and none of a forgotten customer's in any table. |
| [`libsql`](libsql/main.ts) | libSQL, a local file | The bank with the D1 worker's wiring: a dispatch as one batch, a read model caught up exactly once by concurrent callers, and a rebuild. |
| [`do-worker`](do-worker/worker.ts) | Cloudflare Durable Objects | One Durable Object per branch of the bank: synchronous transactional dispatch, an inline read model whose handler reads before it writes, rollback on failed transfers, and rebuild. |
| [`sqlite-tracing`](sqlite-tracing/main.ts) | SQLite, in memory | Accounts keyed by an email address, traced without it: one store hashes `aggregate.id` on its spans and another omits it, side by side in one runtime. |
| [`sqlite-live`](sqlite-live/main.ts) | SQLite, in memory | A running bank read while it runs: `inspectHandler` beside the application's routes, the description and the masked recording over HTTP, only the rest of the log for a reader who holds some, a stream that says when it moved, a refusal told from its span. With `INSPECT_SERVE=4700` it stays up for the inspector to follow. |
| [`sqlite-playground`](sqlite-playground/main.ts) | SQLite, in memory | A system an inspector may act on: `inspectHandler` given actions — dispatch a command or ask what it would decide, catch a lagging read model up, archive and tombstone, seal the log, change an event behind it and have the verifier find it, export an account's path as a given/when/then spec, restrict, hold and forget a customer whose name is sealed, correct an address that is kept apart, send the clock ahead until the retention sweep finds one due, step a read model one event at a time, and fork the store, whole or cut at a position, to take another path beside it. Every action is the application's own effect. With `INSPECT_SERVE=4701` it stays up for the inspector. |
| [`sqlite-campus`](sqlite-campus/main.ts) | SQLite, in memory | A second playground, over rules no aggregate owns: a username held by one user, a seat on a course while there is one. Each action is the rule itself over a tagged event store, so what an inspector is refused is what the application would be. With `INSPECT_SERVE=4702` it stays up for the inspector. |
| [`pg-playground`](pg-playground/main.ts) | Postgres | A playground over a process manager: orders, and the timeout that cancels an unpaid one. An action steps the process manager one event at a time, so what it scheduled can be read in the queue before a worker takes it; paying withdraws the timeout; pausing stops it on every node. With `INSPECT_SERVE=4703` it stays up for the inspector. |
| [`specs`](specs/main.ts) | None; SQLite in memory for the read model | The bank's rules as given/when/then specs, the message a broken spec gives, and a read model fed stored events with no log. |

Each one prints what it does, checks its own outcome, and exits non-zero if it
is not what it promises. `bun test test/examples.test.ts` runs them all.

```sh
bun examples/sqlite-monolith/main.ts
bun examples/sqlite-tracing/main.ts
bun examples/sqlite-live/main.ts
bun examples/sqlite-playground/main.ts
bun examples/sqlite-campus/main.ts
bun examples/pg-playground/main.ts
bun examples/pg-monolith/main.ts
bun examples/pg-distributed/main.ts
bun examples/pg-parking/main.ts
bun examples/pg-forget/main.ts
bun examples/pg-kept-apart/main.ts
bun examples/pg-adopt/main.ts
bun examples/pg-access/main.ts
bun examples/pg-gdpr/main.ts
bun examples/pg-hipaa/main.ts
bun examples/pg-pci/main.ts
bun examples/pg-own-preset/main.ts
bun examples/pg-tamper/main.ts
bun examples/pg-boundaries/main.ts
bun examples/d1-worker/main.ts
bun examples/libsql/main.ts
bun examples/do-worker/main.ts
bun examples/specs/main.ts
```

## Drivers

Changing drivers is changing which module one function is imported from. The
examples choose by environment variable, to show both:

```sh
SQLITE_DRIVER=node bun examples/sqlite-monolith/main.ts   # node:sqlite instead of bun:sqlite
PG_DRIVER=bun bun examples/pg-monolith/main.ts            # Bun's built-in client instead of @effect/sql-pg
```

## Postgres

The Postgres examples use `postgres://localhost:5432/fw`, or `DATABASE_URL`.
Each works in a schema of its own (`example_pg_monolith`,
`example_pg_distributed`, `example_pg_parking`, `example_pg_forget`,
`example_pg_kept_apart`, `example_pg_adopt`, `example_pg_tamper`, `example_pg_boundaries`,
`example_pg_gdpr`, `example_pg_hipaa`, `example_pg_pci`, `example_pg_own_preset`),
which it drops and creates again when it starts. With `EXAMPLE_SCHEMA_SUFFIX`
set, the name takes `_` and the suffix: `test/examples.test.ts` sets one per
run, so two checkouts on one database never drop each other's schema.

## D1

`d1-worker/main.ts` bundles `worker.ts` and runs it on the Workers runtime
with a local D1, through Miniflare — what `wrangler dev` does. To deploy it,
create a database with `wrangler d1 create bank`, put its id in
`d1-worker/wrangler.toml`, and run `wrangler deploy` there.

## libSQL

`libsql/main.ts` runs the bank on a local libSQL file, with no network. It
starts from an empty file (`LIBSQL_PATH`, or a temporary file), so every run
checks the same outcome.

## Durable Objects

`do-worker/main.ts` bundles `worker.ts` and runs it on the Workers runtime
with SQLite-backed Durable Objects through Miniflare. `do-worker/wrangler.toml`
declares the `Bank` SQLite Durable Object migration for `wrangler deploy`.

## Layout

- `bank/domain.ts` — the domain, with no store in it.
- `bank/balances-sqlite.ts` — a read model for SQLite and D1.
- `bank/balances-pg.ts` — the same read model for Postgres.
- `bank/pg.ts` — how the Postgres examples connect.
- `bank/playground-sqlite.ts` — the bank to play with: its actions behind
  `inspectHandler`, and its fork, over whichever SQLite driver opens the
  stores.
- `campus/domain.ts` — usernames and course seats as decisions over tagged
  events, with no store in it.
- `campus/playground.ts` — those rules as actions behind `inspectHandler`,
  over whichever SQLite driver opens the store.
