# @lemol/framework

Domain-free building blocks for DDD, event sourcing and CQRS in TypeScript on
Bun, built on [Effect](https://effect.website). The same domain code runs on a
single SQLite file, on Cloudflare D1 or Durable Objects, and on a fleet of processes sharing
Postgres: what changes is the wiring. [`examples/`](examples/README.md) has
one small bank running each way.

## Public subpaths

| Subpath | What it holds |
| --- | --- |
| `@lemol/framework/core` | Aggregates, workflows, events, the `CommandBus` contract, projection definitions, queries over tagged events and `decide`. No store. |
| `@lemol/framework/eventstore-sqlite` | Event store, snapshots, reader and checkpoints on SQLite. |
| `@lemol/framework/eventstore-sqlite/bun-sqlite` | Driver: `bun:sqlite`. |
| `@lemol/framework/eventstore-sqlite/node-sqlite` | Driver: `node:sqlite`, which Node and Bun both ship. |
| `@lemol/framework/eventstore-sqlite/rewrite` | Rewriting stored payloads in place on SQLite and D1, with `event_rewrites` records. |
| `@lemol/framework/eventstore-sqlite/contract` | A test suite any SQLite driver has to pass. |
| `@lemol/framework/eventstore-d1` | Driver and schema for Cloudflare D1. |
| `@lemol/framework/eventstore-do` | Driver and schema for SQLite-backed Cloudflare Durable Objects. |
| `@lemol/framework/eventstore-libsql` | Driver and schema for libSQL: a local file or Turso. |
| `@lemol/framework/monolith-sqlite` | Command bus: one dispatch, one SQLite transaction — or one batch, on D1. |
| `@lemol/framework/utils-sqlite` | Projectors, statement helpers and schema for SQLite and D1. |
| `@lemol/framework/eventstore-pg` | Event store, snapshots, gap-free reader and checkpoints on Postgres, tagged events with a conditional append, and the driver interface. |
| `@lemol/framework/eventstore-pg/effect-pg` | Driver: `@effect/sql-pg`. The only module that needs it. |
| `@lemol/framework/eventstore-pg/bun-sql` | Driver: Bun's built-in Postgres client. Nothing to install. |
| `@lemol/framework/eventstore-pg/rewrite` | Rewriting stored payloads in place on Postgres, with `event_rewrites` records. |
| `@lemol/framework/monolith-pg` | Command bus: one dispatch, one Postgres transaction, with idempotency keys. |
| `@lemol/framework/utils-pg` | Subscriptions, projectors and dead letters for Postgres. |
| `@lemol/framework/distributed-pg` | Outbox, durable command queue, process managers, partitioned projectors. |
| `@lemol/framework/testing` | Given/when/then for a model's rules, and stored events to feed a projection. No store. |
| `@lemol/framework/privacy` | Wrapped per-subject keys (`SubjectKeys`), `KeyWrap`, master-key rotation, expiry and an in-memory store; the access log (`withAccess`, `accesses`, `recordAccess`). Imports only `core`. |
| `@lemol/framework/privacy-pg` | Postgres wrapped-key table, store and `LISTEN`/`NOTIFY` destroy invalidation; the `subject_access` table. |
| `@lemol/framework/privacy-pg/rewrite` | Adopting protection (`adoptPgProtection`) and redacting one event (`redactPgEvent`) on Postgres. |
| `@lemol/framework/privacy-sqlite` | SQLite and D1 wrapped-key table, stores and append-path key helpers; the `subject_access` table. |
| `@lemol/framework/privacy-sqlite/rewrite` | Adopting protection (`adoptSqliteProtection`, `adoptSqliteAsyncProtection`) and redacting one event (`redactSqliteEvent`, `redactSqliteAsyncEvent`) on SQLite and D1. |
| `@lemol/framework/integrity` | Tamper evidence with no store: canonical JSON (RFC 8785), event and seal hashes, HMAC and Ed25519 seal signing, and the verification every store shares. |
| `@lemol/framework/integrity-pg` | The log sealer and `verifyLog` on Postgres, and the grant that takes `UPDATE` and `DELETE` on events away from a role. |
| `@lemol/framework/integrity-sqlite` | The log sealer and `verifyLog` on SQLite and D1. |

## From basic to scale

Each step keeps the code of the one before it.

1. **One process, one file.** `eventstore-sqlite` + `monolith-sqlite`. Read
   models are updated in the command's transaction. On Cloudflare, use D1 with
   batches (`eventstore-d1`), or one SQLite-backed Durable Object per boundary
   with synchronous transactions (`eventstore-do`).
2. **One process, Postgres.** `eventstore-pg` + `monolith-pg`. Same shape, with
   inline projections, optimistic concurrency retries and idempotent dispatch.
3. **Several processes.** Run the same layers on every instance. Add
   `utils-pg` projectors for read models that may lag: instances compete for
   each checkpoint, so every event is applied once, by whichever instance is up.
4. **Work that outlives a request.** `distributed-pg`: commands queued in the
   transaction that decided them, process managers that answer events with
   commands, and read models split into partitions that advance in parallel.

## The domain, written once

```ts
import {
	type AggregateModel,
	type WorkflowRegistry,
	decideWorkflow,
	defineProjection,
	on,
} from "@lemol/framework/core";
import { Context, Effect, Result, Schema } from "effect";
import { SqlClient } from "effect/sql/SqlClient";

const OpenAccount = Schema.TaggedStruct("OpenAccount", { id: Schema.String });
const Deposit = Schema.TaggedStruct("Deposit", {
	id: Schema.String,
	amount: Schema.BigInt,
});
const AccountCommand = Schema.Union([OpenAccount, Deposit]);
type AccountCommand = Schema.Schema.Type<typeof AccountCommand>;

const AccountEvent = Schema.Union([
	Schema.TaggedStruct("AccountOpened", { id: Schema.String }),
	Schema.TaggedStruct("Deposited", { id: Schema.String, amount: Schema.BigInt }),
]);
type AccountEvent = Schema.Schema.Type<typeof AccountEvent>;

// How to read these events back out of any log.
const accountSource = {
	aggregateType: "Account",
	events: Schema.toCodecJson(AccountEvent),
	schemaVersion: 1,
} as const;

// A read model: the same definition runs inline, behind a checkpoint, or
// through a rebuild.
const balances = defineProjection({
	name: "account_balances",
	on: [
		on(accountSource, {
			AccountOpened: (event) =>
				Effect.flatMap(
					Effect.service(SqlClient),
					(sql) => sql`INSERT INTO account_balances (id, balance) VALUES (${event.id}, 0)`,
				),
			Deposited: (event) =>
				Effect.flatMap(
					Effect.service(SqlClient),
					(sql) =>
						sql`UPDATE account_balances SET balance = balance + ${event.amount} WHERE id = ${event.id}`,
				),
		}),
	],
	reset: Effect.flatMap(Effect.service(SqlClient), (sql) => sql`TRUNCATE account_balances`),
});
```

`decideWorkflow(model, commandSchema, (command) => aggregateId)` turns an
`AggregateModel` — `decide`, `evolve`, schemas and a repository tag — into the
workflow a command bus runs. It works with a synchronous repository and with an
Effect one, so the model does not change between SQLite and Postgres.

## Testing a domain

`decide` and `evolve` are pure, so a domain's rules need no store to be
tested. `@lemol/framework/testing` imports nothing but `core`, and depends on
no test runner: a spec that does not hold throws, and any runner reports it.

```ts
import { specify, storedEvents } from "@lemol/framework/testing";

// `initial` and `evolve` come with a repository's config; add `decide`.
const account = specify({ ...accountRepositoryConfig, decide }, "acc-1");

account
	.given([{ _tag: "AccountOpened", id: "acc-1" }])
	.when({ _tag: "Deposit", id: "acc-1", amount: 10n })
	.thenEmits([{ _tag: "Deposited", id: "acc-1", amount: 10n }]);

account
	.given([])
	.when({ _tag: "Deposit", id: "acc-1", amount: 10n })
	.thenFails({ _tag: "AccountNotOpen", id: "acc-1" });
```

`given` is folded with `evolve` from `initial(id)`, then `decide` answers the
command; leave the id out when `initial` takes none. `thenEmits` and `thenFails`
compare structurally, and a mismatch throws a `SpecificationError` whose
message lists expected against actual, one event a line, with `>` on the ones
that differ:

```text
Given 1 event, when Deposit, decide produced other events than expected.
  Expected 1 event:
  > 0 {"_tag":"Deposited","id":"acc-1","amount":20n}
  Actual 1 event:
  > 0 {"_tag":"Deposited","id":"acc-1","amount":10n}
```

A projection reads `StoredEvent`s, not events. `storedEvents(source,
aggregateId, events)` builds the rows a log would have handed it — encoded
with the source's codec, with ids, versions and sequence numbers filled in —
so it can be fed through `applyProjection` with no log:

```ts
const log = storedEvents(accountSource, "acc-1", [
	{ _tag: "AccountOpened", id: "acc-1" },
	{ _tag: "Deposited", id: "acc-1", amount: 10n },
]);

yield* Effect.forEach(log, (stored) => applyProjection(balances, stored));
```

`{ after: log }` goes on from another log, for a second aggregate in the same
stream; `metadata` and `occurredAt` set what the store would. The database the
handlers write to is the caller's to set up.
[`examples/specs`](examples/specs/main.ts) specifies the bank this way and
feeds its balances into SQLite in memory.

A model with [declared fields](#personal-data) is specified the same way:
`specify` folds and decides values, and a declared field is a value like any
other. A projection over a source that is `encrypted()` needs `SubjectKeys`;
`makeMemorySubjectKeys()` is one in memory, with fixed bytes, so the spec
still needs no store. It has the shape of `privacy`'s service, built from
`core` and `effect` alone:

```ts
import { SubjectKeys } from "@lemol/framework/privacy";
import { makeMemorySubjectKeys } from "@lemol/framework/testing";

const keys = makeMemorySubjectKeys();

yield* Effect.forEach(log, (stored) => applyProjection(holders, stored)).pipe(
	Effect.provide(Layer.succeed(SubjectKeys, keys)),
);

yield* keys.destroy("acc-1"); // the subject's fields now read erased
```

Every subject's key is the same 32 bytes (`{ key }` gives others), and its
id is made from the subject, whatever its characters, so another instance
opens what one sealed. As the stored service does, it fails a destroyed or
expired subject with `SubjectForgotten`, hands back a key minted already
past its `expiresAt` and destroys it on the next use or in
`sweepExpired`, and refuses with a `StorageError` a key id it never gave
or a version past the last it gave, before a destroy or after it. Where it
differs: an instance that has not seen the subject opens any version of its
id, which is how one instance opens what another sealed. The bytes are
known: it is for tests only.

### A subject is gone: looking for their values in every table

"The subject is forgotten" is a claim about every table at once: the events,
the snapshots, the read models, a parked aggregate's error, a failed command,
a dead letter. `findPgValues`, in `privacy-pg`, and `findSqliteValues` and
`findSqliteAsyncValues` (D1, libSQL), in `privacy-sqlite`, check it against
the database instead of against what the code meant to do:

```ts
import { findPgValues } from "@lemol/framework/privacy-pg";

yield* bus.dispatch({ _tag: "RegisterCustomer", id: "cus-1", name: "Ada Lovelace", email: "ada@example.org" });
yield* erasure.forget("cus-1", { reason: "test", actor: "dpo" });

const found = yield* findPgValues(["Ada Lovelace", "ada@example.org"]);

expect(found).toEqual([]);

// When it is not:
// [{ value: "Ada Lovelace", table: "subscription_parked_aggregates",
//    column: "error",
//    key: { subscription: "mailing_list", aggregate_type: "Customer", aggregate_id: "cus-1" } }]
```

It reads every relation the database's catalog lists — for Postgres the
tables, partitions and materialized views of the schema the client is on,
each partition or inheriting table once, as itself, and the partitions and
children of those tables in any other schema, named `schema.table`; for
SQLite the main database's tables and the shadow tables a virtual table
keeps its rows in, all but SQLite's own and, on D1 only, D1's `_cf_KV` and
`_cf_METADATA` — so the framework's tables are covered whatever their names,
and so are the application's read models, with no list to keep. `{ tables }`
narrows it to some (a partitioned or parent table's name selects its
partitions and children, a virtual table's its shadow tables), `{ except }`
leaves some out, and a name in either that is no table fails the scan rather
than read as clean. A virtual table that keeps its rows outside the database
has no shadow table, and is not read. Every column is read, generated ones
too: as text, a number as the database writes it, and bytes (`bytea` or a
domain over it, `BLOB`) as UTF-8, so a value written in bytes in the clear is
found and ciphertext is not; SQLite text is read from its bytes, so a NUL or
a byte-order mark in it hides nothing. A match is the value as given, case
and all, also behind a JSON string's escapes: `\"`, a value split across `\u`
sequences, and JSON held in a JSON string, at any depth JSON can reach. A
cell whose escapes are still unfolding after 64 rounds of decoding — deeper
than JSON nested in JSON could be, so written to be — fails the scan, naming
it, rather than cost a pass over the cell per level. A row is named by its
primary key's own columns, a binary one in hex (`\x80` on Postgres, `x'80'`
on SQLite); by `ctid` (Postgres) when it has none; and on SQLite by its rowid,
under whichever of `rowid`, `_rowid_` or `oid` no column hides, when it has
no key or a NULL in it.

Run before an erasure, the same scan over the events table shows that no
declared field was in the log in the clear at that moment:
`findPgValues(values, { tables: ["events", "snapshots"] })`.

**A scan proves that the strings it was given are absent, not that no
personal data is.** A value nobody named, a value stored in another form —
hashed, base64, upper-cased, split across rows — and anything outside the
database (backups, logs, other systems) is not looked for. And give it whole
values: a value as short as `"Bob"` can turn up in random ciphertext or
random bytes by chance; the longer the value, the less likely that is.

It is not only for tests. An operator can run it after an erasure, but it
reads every row of every table it is pointed at: narrow it with `tables`,
and keep it out of any route a request reaches. On Postgres it reads in one
read-only `REPEATABLE READ` transaction, through a cursor per table, 1000
rows a fetch: every table as of one moment, so a value a writer moves from
one table to another mid-scan is not missed — and that transaction holds
back vacuum for as long as it runs. Inside a transaction of the caller's it
reads in that one, as that one sees: under `READ COMMITTED` each table is
read as of its own moment, so there too an absence holds only for a database
nothing writes to while it runs. It reads as the role the client is: a table
whose rows row-level security filters for that role fails the scan, since
the rows it cannot see would read as clean — run it as the owner, or a role
with `BYPASSRLS`. SQLite reads a table a query with no transaction around
them: there an absence holds only for a database nothing writes to while it
runs. It is never run over a sample: the row a sample skips is the one that
still holds the subject.

#### A conformance suite for a forget

The suite runs a forget over the application's own model and wiring, as
SQLite drivers run theirs: it does what the application does with a subject —
the steps it is given: append, snapshot, project, queue, fail a handler —
and scans the log (`eventsTable`: `events`, or every table the log is in)
before the steps and after each; then it forgets, brings read models behind
a checkpoint up to the marker (`settle`), scanning the log after each of
those too, and scans everything. It holds that no declared value was in the
log at any of those moments, and that no table still holds one. A scan sees
the database between two operations: a value written and removed within one
step is not seen. A log table that does not exist fails the check, and so,
before any step runs, does a scenario with no log table to scan
(`eventsTable: []`) or no value to look for (no `values`, or an empty one):
each would read as clean whatever the steps wrote.

A clean scan after the forget proves something only of what the steps did.
Each step should fail when it did not do its part — no event, no snapshot
written, a handler that failed some other way — and `heldIn` names the
places that must hold a value in the clear before the forget, a read model
say, so a projection that wrote nothing is not taken for one that forgot. A
model that seals everything has nowhere to name, and passes without.

```ts
import { runPgForgetSuite } from "@lemol/framework/privacy-pg/forget-suite";

runPgForgetSuite("customers", {
	layer: () => AppLayer, // on a database of its own
	values: ["Ada Lovelace", "ada@example.org"],
	steps: [
		{ name: "register", run: bus.dispatch(register("cus-1", "Ada Lovelace", "ada@example.org")) },
		{ name: "snapshot", run: customers.load("cus-1") },
		{ name: "queue", run: enqueueWelcome("cus-1") },
		{ name: "fail a handler", run: parkOne },
	],
	heldIn: [{ table: "customer_directory", column: "name" }],
	forget: forget("cus-1", { reason: "test", actor: "dpo" }),
	settle: mailing.catchUp,
});
```

`runSqliteForgetSuite` and `runSqliteAsyncForgetSuite` are SQLite's and D1's,
from `@lemol/framework/privacy-sqlite/forget-suite`. Each registers its tests
with `bun:test`; `checkPgForgotten`, `checkSqliteForgotten` and
`checkSqliteAsyncForgotten` run the same check as an `Effect` and return what
it found, and `assertForgotten(report)` throws a `SubjectNotForgotten` naming
every table, column and row. A failure kept in full (`failureText: "full"`,
the default) holds what the handler's error said: with a value in it, the
suite finds it in `subscription_parked_aggregates` or a checkpoint's
`last_error` — keep failures `"safe"` ([Keeping personal values out of stored
failures](#keeping-personal-values-out-of-stored-failures)).

## Dispatch options: who, for whom and why

Every bus takes the same options beside a command, and every event the
dispatch stores carries them in its metadata: the events of the commands it
cascades into, of a queued command wherever a worker runs it, and of the
commands a process manager answers those events with.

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

- `actor`: who dispatches, as an opaque id.
- `correlationId`: joins the dispatch to a chain already started; a new one
  is generated otherwise.
- `causationId`: what caused the command; its own tag by default.
- `context`: why, and for whom. A flat record of strings, numbers, booleans
  and nulls, with these keys known and typed, none required:
  - `purpose`: what the change is for, a code such as `"support-request"`.
  - `lawfulBasis`: the ground it is made on, one of GDPR Article 6's six —
    `consent`, `contract`, `legal-obligation`, `vital-interests`,
    `public-task`, `legitimate-interests`.
  - `consent`: the id of the consent record relied on — never its text.
  - `onBehalfOf`: the opaque id of the person the actor acts for.
  - `tenant`: the tenant the change belongs to.

  Any other key is the application's own. A key set to `undefined` is left
  out, and a context with no keys is not stored at all.

`eventMetadata(stored)` reads the four back off any stored event, whichever
version wrote it: one stored before contexts reads with an empty one.

```ts
import { eventMetadata } from "@lemol/framework/core";

const { actor, context } = eventMetadata(stored);
// context.purpose, context.onBehalfOf, …
```

A command a dispatch cascades into, and the command a process manager answers
an event with, inherit the context unchanged: it names the grounds of the
request that started the chain, and a hop that could rewrite it could launder
a purpose. A new ground is a new dispatch, with options of its own. The
context is read once, as the dispatch starts: changing the object passed in
afterwards changes nothing the dispatch stores, a retry included.

**Metadata is stored in the clear for the life of its event.** It is never
encrypted, and forgetting a subject does not erase it; it goes only when the
event itself goes, with an aggregate that is
[tombstoned](#archiving-and-tombstoning-an-aggregate). What goes in `actor`
and `context` is ids and codes. An `actor` is an opaque id, not an email
address, and an `onBehalfOf` is a subject's id, never their name.

A value that does not fit its key is left out rather than stored: a
well-known key holds a string (`lawfulBasis` one of its six values), any
other key a string, a finite number, a boolean or `null`. A field read back
that does not fit reads as absent the same way.

## Personal data

A field of an event is declared personal data in the schema that defines it,
with whose it is and what kind:

```ts
import { personal } from "@lemol/framework/core";
import { Schema } from "effect";

const AccountOpened = Schema.TaggedStruct("AccountOpened", {
	id: Schema.String,
	// The account holder's name: what kind, and what it reads as once forgotten.
	owner: personal(Schema.String, { category: "name", erased: "" }),
});

// Whose a declared field is, unless the field says otherwise.
const accountSource = {
	aggregateType: "Account",
	events: Schema.toCodecJson(AccountEvent),
	schemaVersion: 1,
	subject: "id",
} as const;
```

`category` says what kind of data it is: `name`, `contact`, `address`,
`identifier`, `financial`, `health`, `biometric`, `location`, `free-text`,
`card-number`, or a custom `{ name, special }` pair that says explicitly
whether it is special (GDPR Art. 9). `health` and `biometric` are special; a
custom category with a built-in name is refused. `subject` says whose it is:
the name of a field of the same event holding the subject's id, or the
aggregate itself where the id is the key. A source states it once, for all of
its declared fields; a field states its own only when it is about someone
else, such as a referrer's note about the customer who made the referral.
`erased` is what the field reads as once its subject is forgotten, and it has
to type-check against the field. `label` names the field for what binds a
stored value to its place, and defaults to the field's name.

A subject's id is opaque: it ends up in the clear in indexes, markers and
ledgers, so it is a generated id, never an email address. The schema does not
check this; a test can, with `assertOpaqueIds` (see [Pseudonyms and opaque
ids](#pseudonyms-and-opaque-ids)).

`describePersonalData` lists the whole of what a system's sources hold — the
raw material of a record of processing (GDPR Art. 30) — as JSON:

```ts
import { describePersonalData } from "@lemol/framework/core";

describePersonalData([accountSource]);
// [{ source: "Account", event: "AccountOpened", path: "owner",
//    category: "name", special: false, subject: "id" }]
```

A declaration by itself protects nothing: a declared source with no protection
configured stores byte for byte what it stored before. Encrypting a field,
keeping it out of the log, exporting a subject's data and forgetting it are
separate tasks that read these declarations.

### Encrypt declared fields

Add `protect: encrypted()` from `@lemol/framework/privacy` to a repository,
tagged event store, or projection source and provide its subject-key service.
This works on Postgres, synchronous and asynchronous SQLite, D1, and libSQL.
The source's `subject` identifies the default subject; individual declarations
can name another. The declared values in event payloads and snapshot state are
encrypted separately with AES-256-GCM. Undeclared fields, an aggregate's id,
an event's type, metadata, and tags remain in the clear. Keep personal data out
of those places.

Each protected value is a string of the form
`pd1.A256GCM.<key id>.<key version>.<label>.<erased>.<nonce>.<ciphertext>`.
The label and encoded erased fallback are in cleartext, not encrypted; do not
put personal data in either. The fallback travels with the value so old events
keep their original fallback. When a key is destroyed, reads replace its fields with those
fallbacks and list their labels in `stored.erased`; tagged queries return the
stored row alongside the decoded event. Authentication failures are errors.
Projections apply erased events by default. Pass `{ erased: "skip" }` to
`onSync` or `projectionSourceSync` for synchronous SQLite projectors, or to
`on` or `projectionSource` for effectful projectors, to skip them instead.

Tagged stores take the same source config, including a stable payload subject:

```ts
const source = { aggregateType: "Customer", events: CustomerEvents,
  schemaVersion: 1, subject: "id", protect: encrypted() } as const;
const tagged = yield* makeSqliteTaggedEventStore(source);
```

Provide the matching subject-key layer and its key-wrap service when constructing
the store, as in `examples/sqlite-forget`. Use `makePgTaggedEventStore` with
`layerPgSubjectKeys` for Postgres, `makeSqliteTaggedEventStore` with
`layerSqliteSubjectKeys` for synchronous SQLite, and
`makeSqliteAsyncTaggedEventStore`, `makeD1TaggedEventStore`, or
`makeLibsqlTaggedEventStore` with `layerSqliteAsyncSubjectKeys` for asynchronous
SQLite, D1, or libSQL respectively. Install the corresponding key tables first.
The subject field must identify the same person on every event whose fields
should share a key; tags and generated tagged-event IDs do not supply it.

Destroying a key makes the protected values unintelligible, a strong measure
but not by itself anonymisation: clear identifiers and other copies can still
identify a person. The EDPB discusses these limits for immutable records in
[Guidelines 02/2025](https://www.edpb.europa.eu/documents/guideline/guidelines-022025-on-processing-of-personal-data-through-blockchain_en).

### Keep declared fields out of the log

`protect: keptApart()` from `@lemol/framework/privacy` keeps the same
declarations out of the log altogether, as Verraes's "forgettable payload"
does: the event holds a reference, and the value lives in a row of a values
table beside the events, which can be deleted and updated. On Postgres the
table is `personal_values`, created by `installPgKeptValues()` and reached
through `layerPgKeptValues()`, on the client the events are written through:

```ts
import { keptApart } from "@lemol/framework/privacy";
import {
	installPgKeptValues,
	layerPgKeptValues,
} from "@lemol/framework/privacy-pg";

// The same source as under encryption; only `protect` changes.
const customerSource = {
	aggregateType: "Customer",
	events: CustomerEvents,
	schemaVersion: 1,
	subject: "id",
	protect: keptApart(),
} as const;

yield* installPgKeptValues();

const CustomerRepositoryLive = Layer.effect(
	CustomerRepository,
	makePgRepository({ ...customerSource, evolve, initial }),
).pipe(Layer.provide(layerPgKeptValues()));

// events.payload: {"_tag": "CustomerRegistered", "id": "cus-1",
//   "name": "pv1.KEPT.bmFtZQ.IiI", "email": "pv1.KEPT.ZW1haWw.ImVyYXNlZEBpbnZhbGlkLmV4YW1wbGUi"}
```

- **Writing.** After the event's codec, each declared value is taken out of
  the payload and a reference, `pv1.KEPT.<label>.<erased>` in base64url, put in
  its place. The values go to one row per event and subject, keyed by their
  place in the payload, and the row is inserted in the append's transaction:
  a failed append leaves no row, and a retry leaves no row without its event.
  A snapshot's values go to the rows of its aggregate, which each snapshot
  replaces. A string a caller wrote that reads as a reference is refused.
- **Reading.** Before the upcasters, every reference is resolved, with one
  query on the values table for a whole load or reader page, so upcasters see
  the payload with its values put back. A reference resolves only at the place
  and in the event it was written in; one whose row is gone reads as its
  erased value, and its label is listed in `stored.erased`, as under
  encryption.
- **What the log keeps.** Each declared field's label and erased value, and
  everything that is not declared: the aggregate's id, the event's type, its
  metadata and tags, every undeclared field. No key is made, and no
  `SubjectKeys` is needed.
- **What the table is.** The values are in the clear, in the events'
  database: the table's protection is the database's own — its access control
  and a backup retention no longer than the erasure deadline. A source that
  wants a cipher uses `encrypted()`; a value is not both.
- **Forgetting** deletes the subject's rows, in the transaction that appends
  the marker (see [Forgetting a subject](#forgetting-a-subject)), and
  **correcting** updates them (see [Correcting a subject](#correcting-a-subject)).
  The subject index and the export work unchanged.

Kept-apart fields are written and read on Postgres, on both drivers.

[`examples/pg-kept-apart`](examples/pg-kept-apart/main.ts) runs the customers
of `examples/pg-forget` under this protection: the events table never holds a
name or an email, one customer's name is corrected and the read models follow,
and the other is forgotten.

### Choosing a protection

A source is under one protection or the other, chosen per source from the
same declarations; a field that needs the other goes in a source of its own.
Both read a forgotten subject's fields as their erased values, and both keep
the subject's id, the labels and the erased values in the clear.

| | `encrypted()` | `keptApart()` |
| --- | --- | --- |
| **A read** | One lookup of the subjects' keys per load or page, cached for `cacheFor`, and a decryption per value. | One query on the values table per load or page, never cached: it reads the values as they are now. |
| **A backup of the events** | Ciphertext: readable with a backup of the keys table taken before the key was destroyed and the master key. | References only: no values at all. Without a backup of the values table taken with it, every declared field restores as erased. |
| **A backup of the second table** | Wrapped keys: of no use without the master key. | The values, in the clear, until the backup ages out. |
| **A broken cipher or a leaked key** | Every copy of the log — backups, replicas, exports of the events — becomes readable, a forgotten subject's included: erasure lasts as long as the cipher does. | Nothing in the log to break: an erased value is gone from the database once its rows are deleted, and from backups once they age out. |
| **Erasure** | `forget` destroys the key; the events are not touched. | `forget` deletes the rows: a `DELETE`. |
| **Correction (GDPR Art. 16)** | Only by appending a new event; the old value stays in the history, sealed. | `correct` replaces the value in place, in every event that holds it or in one. |
| **The log alone** | Stands alone: with its keys, it reads whole. | Does not: replaying, exporting or copying the events needs the values table too. |
| **Stores** | Postgres, SQLite, D1, Durable Objects, libSQL. | Postgres. |

How to choose:

- **Choose `encrypted()`** when the log must stand alone — copied, archived or
  shipped elsewhere and read there — when a read must cost no more than a
  cached key lookup, and when a destroyed key is accepted as erasure where you
  operate.
- **Choose `keptApart()`** when a destroyed key is not accepted as erasure —
  the EDPB's Guidelines 02/2025 hold that encrypted personal data is still
  personal data, and that every cipher has a limited life — or when data must
  be corrected rather than superseded. Then keep the values table with the
  events, in every backup, and age those backups out within the erasure
  deadline.
- Moving a source from one protection to the other rewrites its stored
  payloads, and is not offered.

### Payload transforms

An event log is immutable, so personal data is erased by losing the key that
reads it, or by keeping sensitive values in a separate table. A repository, a
tagged event store and an `EventSource` all take an optional `payload`
transform:

```ts
import { forgotten } from "@lemol/framework/core";
import { makePgRepository } from "@lemol/framework/eventstore-pg";

const CustomerRepositoryLive = Layer.effect(
	CustomerRepository,
	makePgRepository({
		...customerSource,
		evolve,
		initial,
		payload: {
			// One key per customer, managed by SubjectKeys.
			encode: (json, context) => encryptFor(context, json),
			// Answers `forgotten` when the key is destroyed.
			decode: (json, context) => decryptFor(context, json),
			// Optional: decrypts a whole load or projector page in one lookup.
			decodeMany: (entries) => decryptMany(entries),
		},
	}),
);

// Forgetting a customer destroys the key (leaving an erasure fence) and rewrites no event:
yield* keys.destroy(customerId);
```

- **Where it runs.** `encode` runs after the event's codec and `decode` runs
  before its upcasters, so upcasters always see the payload at the event's own
  schema version. Each call receives a `PayloadContext` with `aggregateType`,
  `aggregateId`, `schemaVersion`, and for events `eventType` and the minted
  `eventId` — so a transform can bind auxiliary rows or authenticated
  encryption data to the event before it is inserted.
- **Snapshots go through the same transform.** A snapshot holds decoded state,
  so without this a forgotten subject would stay readable in the snapshots
  table. A snapshot's `encode` receives `kind: "snapshot"` and `version`;
  key stores fence destroyed subjects so a new key cannot resurrect them.
- **Answering `forgotten`.** When a subject's key is destroyed (see
  [Per-subject keys](#per-subject-keys)), `decode` answers the
  `forgotten` sentinel from `@lemol/framework/core`. `load` then fails with
  `SubjectForgotten` (`eventId` set for an event, `undefined` for a snapshot);
  projections and tagged queries skip the event, so `rebuild` omits the
  forgotten subject while leaving every other aggregate intact. A transform
  that erases field by field never answers `forgotten`: it hands back a payload
  with erased values in place, and nothing fails.
- **Many at once.** `decodeMany` is optional and receives every event of a
  `load` or of a reader/projector page in one call, so key lookups take one
  query instead of one per event. Without it, `decode` runs per event.
  Snapshots always go through `decode`.
- **Writing beside the event, by store.**
  - **Postgres (`PayloadTransform`).** `encode` is an `Effect` that runs inside
    the append's transaction: a key row, index row or kept-apart value written
    through `SqlClient` commits with the event or rolls back with it.
  - **Synchronous SQLite (`SyncPayloadTransform` / `SqlitePayloadTransform`).**
    A SQLite transaction cannot wait for an `Effect`, so `encode`, `decode` and
    `decodeMany` are synchronous and read or write keys inside the open
    transaction.
  - **Asynchronous SQLite and D1 (`SqliteBatchPayloadTransform`).** There is no
    transaction to hold open, so `encode` answers `{ payload, statements }`,
    and the store runs those statements in the same `batch` as the event's
    insert or snapshot write. `EventSource` needs only the decoding half
    (`PayloadDecoder` / `SyncPayloadDecoder`), so a repository's config still
    serves as a projection's source.
- **What stays the application's job.** Destroying a key makes the event log and
  snapshots unreadable and keeps future rebuilds clean, but it does not erase
  copies that already exist outside them:
  - Read models already projected still hold the forgotten subject's rows until
    the application deletes them or runs `rebuild` (or builds a new projection
    version and retires the old one).
  - Anything already sent elsewhere — mail, webhooks, queues, outbox rows, dead
    letters, application logs, analytics, or backups that retain the key table
    — holds its own copy and must be cleared or expired separately.
  - Key backups, replica/WAL retention, and KMS integration remain the
    application's responsibility; see [Per-subject keys](#per-subject-keys).

[`examples/pg-forget`](examples/pg-forget/main.ts) stores two customers'
declared fields encrypted under their keys from `SubjectKeys` with one line,
`protect: encrypted()`, and checks that the events and snapshots tables never
hold a name or an email. It rotates the master key halfway through with
`rewrapSubjectKeys`, then forgets one customer with `forget` (see
[Forgetting a subject](#forgetting-a-subject)): an inline read model loses
the customer's row in the forgetting transaction, one behind a checkpoint
paused across the `forget` loses it at the marker, the snapshot is gone, the
load reads the erased values, a new write is refused with `SubjectForgotten`,
and the other customer is whole.

### Per-subject keys

`@lemol/framework/privacy` manages per-subject encryption keys — wrapped under a
master key, cached safely, rotated, expired and destroyed for good — without
every application hand-rolling the key table, races and invalidation:

```ts
import {
	SubjectKeys,
	layerLocalKeyWrap,
	rewrapSubjectKeys,
} from "@lemol/framework/privacy";
import {
	installPgSubjectKeys,
	layerPgSubjectKeys,
} from "@lemol/framework/privacy-pg";
import { Config, Layer } from "effect";

const Keys = layerPgSubjectKeys({ cacheFor: "30 seconds" }).pipe(
	Layer.provide(
		layerLocalKeyWrap(Config.redacted("PERSONAL_DATA_MASTER_KEY"), "master-1"),
	),
);

yield* installPgSubjectKeys();

const keys = yield* SubjectKeys;

// Finds or mints the subject's current key (inside an append's transaction on Postgres).
const { keyId, version, key } = yield* keys.keyFor("cust-1");

// Opens the key named by a stored payload; fails with `SubjectForgotten` once destroyed or expired.
const raw = yield* keys.open(keyId, version);

// Destroys the wrapped bytes at once and keeps a fence row; no undo.
yield* keys.destroy("cust-1");
yield* keys.status("cust-1");
// { state: "destroyed", destroyedAt: … }

// Rotates the master key in batches without touching any event.
yield* rewrapSubjectKeys({ from: currentWrap, to: nextWrap });
// { rewrapped: 18230 }
```

The same `SubjectKeys` contract runs on Postgres (`privacy-pg`), synchronous
SQLite (`layerSqliteSubjectKeys` + `makeSqliteKeyAccess` in `privacy-sqlite`),
asynchronous SQLite and Cloudflare D1 (`layerSqliteAsyncSubjectKeys` +
`prepareSqliteBatchKey`), and in memory for tests
(`layerMemorySubjectKeyStore`).

- **Destroyed is a state, not an absence.** `destroy(subject)` removes the
  wrapped bytes and keeps the row marked (`destroyed_at` set, `wrapped_key`
  null) immediately, in the transaction that asks, with no undo. Even a subject
  never seen before gets a fence row. `keyFor` and `open` then fail with
  `SubjectForgotten` instead of minting a new key.
- **Caching and cross-instance invalidation.** Unwrapped keys are held in memory
  for `cacheFor` (five minutes by default). On Postgres, `destroy` notifies
  every instance via `LISTEN`/`NOTIFY` so each drops the subject's cached key at
  once (`notifications: false` turns this off and leaves `cacheFor` as the whole
  delay). On SQLite and D1, `cacheFor` is the whole delay for reads. An append
  always checks the key row in its own transaction or batch (`FOR SHARE` on
  Postgres, synchronous lookup in `makeSqliteKeyAccess`, guard statement in
  `prepareSqliteBatchKey`), so a stale cache can read for at most `cacheFor` but
  never write.
- **Rotation and expiry.** `rewrapSubjectKeys({ from, to })` rewraps every live
  row under a new master key in batches and touches no event, so the
  cryptoperiod turns over without re-encrypting the log. `rotateSubject(subject)`
  mints a new version while older payloads keep naming the version that wrote
  them. A key created with `expiresAt` reads as erased once past its end, and
  `sweepExpired()` destroys expired keys once across concurrent sweepers.

#### Where the keys live and who can read them

- **Beside the events by default.** On Postgres, SQLite and D1, `subject_keys`
  lives in the same database as the event store. On Postgres, `keyFor` called
  from a `PayloadTransform.encode` joins the append's transaction, so a new
  subject's key commits with its first event or rolls back with it;
  `makeSqliteKeyAccess` and `prepareSqliteBatchKey` do the same inside a SQLite
  transaction or D1 batch.
- **Separate key database on Postgres.** `layerPgSubjectKeys` uses whichever
  `SqlClient` is provided to it. Providing a dedicated `SqlClient` pointed at a
  separate database keeps `subject_keys` out of event-log backups and lets the
  key database carry a backup retention as short as the erasure deadline. In
  that topology a new key is committed on the key database before the event
  append commits, so a rolled-back append can leave an unused key row behind.
- **Who can read them.** Anyone who can read the database or SQLite file can
  read the `subject_keys` rows, but those rows hold wrapped key bytes only —
  useless without the master key behind `KeyWrap`. Anyone who holds **both** a
  copy of `subject_keys` (live or historical) and the master key (or permission
  to call the KMS behind `KeyWrap`) can unwrap the subject keys and decrypt the
  corresponding events and snapshots. Keep the master key or KMS credentials
  separate from database credentials and backups.

#### Backups, replicas, WAL and D1 Time Travel

Destroying a key removes its wrapped bytes from the live `subject_keys` table
and makes the live event log and snapshots unreadable at once. It does not erase
historical copies of the wrapped key that already exist elsewhere — **an erasure
is complete only when the last copy of the key has aged out**:

- **Backups and snapshots.** With the default placement (keys beside events),
  every backup of the event store is also a backup of `subject_keys`: restoring
  a backup brings a forgotten subject's key back until erasures are applied
  again (for example from an erasure ledger). Even with a separate key database,
  copies survive until that database's backups expire.
- **Replicas.** Read replicas (including delayed replicas) hold the wrapped key
  until the destroy replicates onto them.
- **Write-ahead logs (WAL), PITR archives and freed storage.** Postgres WAL
  archives and SQLite WAL files retain pre-destroy key pages until archived
  segments expire or checkpoints reclaim them. On disk, Postgres keeps the old
  tuple holding `wrapped_key` until `VACUUM` reclaims it, and SQLite keeps freed
  pages until overwritten unless `PRAGMA secure_delete = ON` is enabled.
- **Cloudflare D1 Time Travel.** D1 Time Travel retains up to 30 days of
  database history and is always on. A destroyed key remains recoverable from
  Time Travel for up to 30 days, so on D1 an erasure is not complete until that
  window has passed.

#### Cryptographic modules and `KeyWrap`

The shipped `layerLocalKeyWrap` wraps keys with AES-256-GCM via `node:crypto`
under a 32-byte key from `Config.redacted`, binding each wrapped key to its
`(keyId, version)` as associated data so a row cannot be transplanted onto
another subject. Neither `node:crypto` nor WebCrypto is a validated
cryptographic module (such as FIPS 140-2/140-3).

`KeyWrap` is the seam where a validated module, HSM or managed KMS (AWS KMS,
Google Cloud KMS, Vault Transit) goes — `@lemol/framework` ships no cloud SDK
dependencies. A network-backed `KeyWrap` implements only the asynchronous `wrap`
and `unwrap` methods, which work with Postgres and asynchronous SQLite/D1;
synchronous SQLite's `makeSqliteKeyAccess` unwraps inside an open synchronous
transaction and therefore requires `wrapSync` and `unwrapSync`, refusing a
network-only `KeyWrap` when created.

### Exporting and finding one subject's data

A person may ask what is held about them and to have it in a form a machine
can read (GDPR Art. 15 and 20; CCPA's right to know). In an event store the
answer is scattered: an event of someone else's aggregate may name them, and
nothing lists which. Every repository and tagged event store therefore keeps
a subject index beside the events — one row per event and subject, with the
paths that are the subject's — written with the event in its transaction or
batch. The index finds the events; the export computes each event's paths
from the current declarations over the decoded event, so a field an upcaster
renamed still reads as the subject's. An event of one customer's aggregate
that names a second customer is in both exports, each with its own fields
only. Create the table with
`makeEventSubjectsTableSql()` on SQLite (D1 included) or
`makePgEventSubjectsTableSql()` on Postgres; a store without it still writes
its events, and reads fail naming the builder. A table created after events
were already written covers only the events written after it: earlier events
were never indexed, so reads succeed with partial data. Indexing those older
events belongs to [rewriting stored payloads](#rewriting-stored-payloads) — adopting protection writes each
rewritten event's index row. An export after `forget` still
lists the subject's events, but every field of the subject reads as its
declared erased value: what is still readable is handed over, and no live
value of the subject leaves.

```ts
import { makeSqliteSubjectIndex } from "@lemol/framework/privacy-sqlite";

const index = yield* makeSqliteSubjectIndex({ sources: [customerSource] });

yield* index.subjectEvents("cus-1"); // the events, in log order, decoded
yield* index.aggregatesOf("cus-1"); // every aggregate with an event of theirs
yield* index.subjectsIn({ from: 1, to: 4095 }); // who has data in a range
yield* index.exportSubject("cus-1", { actedAs: true }); // one JSON document
// { subject, exportedAt,
//   events: [{ type, at, aggregate, data }],
//   readModels: { customers: […] },
//   notCovered: ["mailing_list"] }
```

`subjectEvents`, `aggregatesOf` and `exportSubject` take `{ actedAs: true }`
to include events whose `actor` is the subject: what a person did is also
data about them. `exportSubject` hands over the subject's own declared fields
by default and leaves everyone else's out (GDPR Art. 15(4)); pass
`{ full: true }` for the whole decoded event. What each read model holds comes
from `defineProjection({ export: (subject) => … })`; a read model over a
source with declared fields and no `export` is listed in `notCovered` by
name, so the document says plainly what it does not cover.

Data the application keeps outside events and declared read models — a
hand-rolled table, a search index, a log file — is its own to add: the export
covers the log and the read models that state an `export`, nothing else. The
same holds after `forget`: erasing a read model follows the forget, so plan
the read-model side the same way.

### Recording who read protected data

A write is on the record already: it is an event, with its actor. A read
leaves no trace unless one is written, and rules for sensitive data ask for
one: HIPAA's audit controls (45 CFR 164.312(b)) and its accounting of
disclosures (164.528), PCI DSS 10.2.1.1, ISO/IEC 27001 A.8.15. Opening a
declared field is where the framework sees a read, so that is where it
records one: `withAccess` names who is reading and why, and the access log
writes one row per subject and per call — not per field — to
`subject_access`.

```ts
import { accesses, recordAccess, withAccess } from "@lemol/framework/privacy";
import {
	installPgSubjectAccess,
	layerPgAccessLog,
} from "@lemol/framework/privacy-pg";

yield* installPgSubjectAccess();
// provide layerPgAccessLog({ emergencyPurposes: ["emergency"] }) beside the keys

const chart = yield* withAccess(
	{ actor: "dr-7", purpose: "treatment" },
	patients.load("pat-1"),
);

yield* accesses({ subject: "pat-1", from: lastYear });
// [{ id, subject: "pat-1", actor: "dr-7", purpose: "treatment",
//    emergency: false, what: { aggregate: ["Patient", "pat-1"] },
//    at: "2026-12-08T10:00:00.000Z", instance: "host:1234", kind: "query" }]
```

What is recorded: a declared field opened outside a dispatch — a `load` made
by a query, `subjectEvents` and `exportSubject` (recorded as
`{ export: subject }`). A record names whose data was opened, by the subject
whose key opened it, so reading one customer's aggregate that holds a second
customer's field records a read of each; `accesses({ subject })` lists both.
Two loads of the same aggregate in one `withAccess` write one record. The
purpose is one of the application's own codes; the actor an opaque id.
`instance` says which instance read: `HOSTNAME` and the process id where
both exist, else a random id made once per log, so name it
(`layerPgAccessLog({ instance })`) where a record must lead back to a host.

What is not, by default, and why:

- **A dispatch.** Its events are its record, with their actor and context.
- **A projector, and a process manager.** They are the system reading for
  itself, and would write a record per event for ever.
- **A read model.** The framework cannot see a query over a table it does not
  own. Call `recordAccess(subject, { what: { readModel: "invoices" } })`
  where the application reads one: reads of read models are recorded only
  there.
- **A field whose key is gone.** It reads as its erased value: nothing was
  opened.

`layerPgAccessLog({ record: { dispatches, projectors, processManagers } })`
turns each of the first two on, and `record: { queries: false }` turns
queries off. A purpose listed in `emergencyPurposes` is break-glass access:
it is recorded whatever else is off, and `accesses({ emergency: true })`
lists those reads for review (164.312(a)(2)(ii)). With `requireAccess: true`
a read that would be recorded and is made outside `withAccess` fails with
`AccessNotDeclared`, a `DataError`, and hands nothing back; off, such a read
is recorded with a null actor. Without an access log in context nothing is
recorded and nothing is required.

`accesses({ subject, actor, purpose, from, to, emergency })` reads the
record back in the order it was written: `from` is inclusive, `to`
exclusive, and `purpose` takes one code or a list. It is the raw material
of an accounting of disclosures; HIPAA leaves treatment, payment and
operations out of one, and filtering by purpose is how an application does.

A record cannot be lost: it is written before the read hands anything back,
in the reader's own transaction where there is one (a synchronous SQLite
load, a Postgres read inside `withTransaction`), and a read whose record
cannot be written fails. A read-only replica therefore cannot serve a
recorded read alone. Provide the log's `AccessSink` over a client to the
primary, or one of your own that buffers, which then owns its loss.
Records are kept for ever: the table refuses `UPDATE`, `DELETE` and, on
Postgres, `TRUNCATE` by trigger, and nothing prunes it; HIPAA asks six
years, PCI DSS twelve months, and only the application knows which it is
under. The record holds ids and codes, and `forget` leaves it: it is
evidence, and it names the subject only by an id that no longer leads
anywhere. Records are sealed by the tamper-evident log; see
[A tamper-evident log](#a-tamper-evident-log).

On SQLite, `layerSqliteAccessLog()` writes synchronously inside a
synchronous load's transaction, and `layerSqliteAsyncAccessLog()` writes a
batch of its own on D1 and libSQL; install with `installSqliteSubjectAccess()`
or `installSqliteAsyncSubjectAccess()`. A synchronous repository's `load`
reads its reader off the fiber that calls it, so call it inside the effect
`withAccess` wraps — `Effect.suspend(() => Effect.fromResult(repo.load(id)))`
— not while building it. Out of scope: deciding who may read, alerting on
unusual access, and reads made with SQL outside the framework.

### Forgetting a subject

Destroying a subject's key protects the log and nothing else: a snapshot
holds decoded state, a read model holds rows, and other systems hold what
was sent to them. And done beside the log, an erasure races with its
consumers — a projector that decoded an event a moment before the key went
writes the name back after the rows were deleted. So forgetting is an event
in the log: `forget` appends `SubjectForgotten` to the subject's stream of the
framework's own aggregate type, `$subject`, and every consumer reaches it in
log order. Everything before the marker is handled before it, and everything
read after it decodes as erased.

```ts
import { defineProjection, on } from "@lemol/framework/core";
import { installPgErasure, makePgErasure } from "@lemol/framework/privacy-pg";

const customers = defineProjection({
	name: "customers",
	on: [on(customerSource, { CustomerRegistered: insertCustomer })],
	// Reached in log order, like any event; the id finds the rows, no key needed.
	forget: (subject) =>
		Effect.flatMap(
			Effect.service(SqlClient),
			(sql) => sql`DELETE FROM customers WHERE id = ${subject}`,
		),
	reset,
});

// Every source that writes to the log, with its snapshots' codec.
const sources = [{ ...customerSource, snapshots: { codec: CustomerState } }];

// Indexes what the index does not hold, then records each source covered
// under its declarations. Run it at every deploy.
yield* installPgErasure({ sources });

const erasure = yield* makePgErasure({
	sources,
	// The projections the bus runs inline: they forget in the same transaction.
	projections: [customers],
	// Kept where a restore of this database does not reach.
	onForgotten: (request) => keepOutsideTheDatabase(request),
});

yield* erasure.requestErasure("cus-1", { receivedAt });
yield* erasure.forget("cus-1", { reason: "erasure request 118", actor: "dpo-2" });

yield* erasure.erasureRequests({ status: "open" }); // []
yield* erasure.verifyForgotten("cus-1");
// { subject: "cus-1", remaining: [], request: { requestedAt, forgottenAt, age } }
```

`forget` is one transaction on Postgres and SQLite, and one batch on D1,
Durable Objects and libSQL (`makePgErasure`, `makeSqliteErasure`,
`makeSqliteAsyncErasure`). In it, it destroys the subject's keys — or, for a
[kept-apart](#keep-declared-fields-out-of-the-log) source, deletes the
subject's rows of the values table — appends the marker, runs the inline
projections' `forget`, deletes the snapshot of every aggregate the subject
index names, deletes the subject's personal tags (`tagsDeleted`; see
[Pseudonyms and opaque ids](#pseudonyms-and-opaque-ids)), on Postgres deletes
the subject's queued messages not yet delivered (see [Personal data in the
queues](#personal-data-in-the-queues)), and closes the request in the
ledger. On
Postgres it takes the subject's key row before it writes anything: an append
of an encrypted source reads that row in its own transaction, so it either
commits before the marker or fails with `SubjectForgotten`, on every instance,
whatever key an instance still holds in memory. For a kept-apart source there
is no key row: `forget` takes the subject's lock exclusively, and an append
holds the same lock shared and reads the marker in its own transaction, with
the same outcome. On SQLite the transaction holds the write lock, and on D1 an
append's batch checks the key row. Run again, `forget` appends no second
marker and changes nothing. A subject never seen is recorded all the same: the
marker is appended and, under encryption, a fence keeps a key from ever being
made for them; under kept-apart the marker itself refuses the write. Either
way an erasure asked before any data arrives keeps it from arriving.

What it asks of the application, and refuses otherwise:

- **Every source with declared fields is protected.** An erasure made over
  one with neither `protect: encrypted()` nor `protect: keptApart()` is
  refused: its events would stay readable and nothing would hold off a write
  of them after the marker.
- **The index covers the log, source by source.** `installPgErasure({ sources })`
  (and the SQLite ones) indexes every event of each declared source by what
  it declares now, and records the source covered under a fingerprint of its
  declarations and schema version. `forget` and `verifyForgotten` fail, naming
  the aggregate types, for a declared source in the erasure's `sources` that
  is not covered under the declarations it has now — one left out of the
  install, or one that declared a field or moved to a new schema version
  since — rather than miss what the index does not know. Run the install
  again then: it sweeps such a source whole, reading an event written at an
  older schema version through the source's upcasters (and failing for one
  none brings up). For a source already covered it indexes only what was
  written since its last sweep and left unindexed, so run it at every deploy,
  once every node writes with the current declarations: what a node still
  running without them wrote in between is indexed then, and until then it
  is not found. On Postgres each run holds writers off the events table while
  it reads — a first sweep of 200,000 events of one source took about 3 s on
  a laptop, measured at commit 77cdba3. On D1, Durable Objects and libSQL
  nothing holds writers off: an append that looked for the index before it
  existed and commits after the sweep is left for the next run.
- **The marker's stream is the framework's.** No repository or tagged store
  writes an aggregate type that starts with `$`, and `forget` takes only a
  version-1 `SubjectForgotten` naming the subject for an earlier marker: any
  other event in that stream is refused, not taken for one.
- **On Postgres, a transaction of its own.** `forget` inside a caller's
  transaction fails before it writes, since that transaction could roll the
  erasure back after `onForgotten` was told; and the keys must be stored
  through the erasure's own `SqlClient`, or the erasure is refused, since the
  key could not go in the marker's transaction.

- **Read models follow the marker.** `defineProjection({ forget })` runs when
  the projection reaches the marker: in the forgetting transaction when it is
  inline, at the marker when it is behind a checkpoint, and at the same place
  in a rebuild. A projection over a source with declared fields that has
  neither `forget` nor `forget: "nothing to do"` is refused where it is
  defined. An inline version still building is fed by its projector, as the
  bus feeds it, and `forget` reaches it inline once it has gone live. Every
  partition of a partitioned projector reaches the marker, after its own
  events before it — so a hook runs once per partition, and must be safe to
  run again (the projector asks for it with the filter's
  `markersInEveryPartition`). A parked aggregate's retry, or a dead letter's, runs the hook
  again for every subject it names whose marker the projector has passed. On
  synchronous SQLite an inline hook must run synchronously: one that suspends
  is stopped, and the erasure rolled back.
- **Everyone else follows it too.** `forgottenSource` is the marker's stream as
  a source, so a process manager answers it with commands — which is how a
  system the subject's data was sent to is told (GDPR Art. 19):
  `react(forgottenSource, { SubjectForgotten: (event) => [notifyPartner(event.subject)] })`.
  A partitioned process manager answers a marker once, in the lane its
  subject's id hashes to, like any event of that stream.
- **The ledger.** `requestErasure` records when a request came in; `forget`
  records when it was met. `erasureRequests({ status: "open" })` lists what is
  open with its `age`, so a deadline of a month can be watched. Each entry's
  `status` is `open`, `deferred` (until its `deferredUntil`: a retention rule's
  `keepAtLeast` holds the data, so `forget` restricted the subject and the
  sweeper erases on that date), `held` (a hold stands over the subject:
  `heldReason` says which, and the request runs once it is released) or
  `done`. The ledger holds a subject's id and dates, nothing else.
- **The evidence.** `verifyForgotten` answers with what of the subject the
  framework's own tables still hold, by the subject index, read off the stored
  values themselves: an event whose value at one of the subject's paths is in
  the clear — one written before its source was protected — or sealed under a
  key still alive; and a snapshot of one of the subject's aggregates holding
  ciphertext under the subject's keys, or at a declared field anything but its
  erased value. Each entry says why (`reason`). A snapshot is read through its
  codec, so give the source its `snapshots: { codec }`; without it, a snapshot
  found is reported as `unverifiable`. Its answer, with the ledger's entry,
  shows the erasure was done.
- **The id stays.** The marker, the index and the ledger hold the subject's id
  in the clear for good, and the marker its `reason`: an id is opaque, and a
  reason names the request, never the person.

What `forget` cannot reach:

- **Events written in the clear** before their source was protected stay
  readable until protection is adopted on them (see [Rewriting stored
  payloads](#rewriting-stored-payloads)); `verifyForgotten` names every one
  the index holds, which is every one once the install has run since they were
  written.
- **Backups, replicas, WAL and D1 Time Travel** hold the key until they age
  out (see [Backups, replicas, WAL and D1 Time
  Travel](#backups-replicas-wal-and-d1-time-travel)).
- **Logs the application wrote, and anything exported or sent** — mail,
  webhooks, the outbox's deliveries, analytics. A process manager on the
  marker tells the systems it can; the rest is the application's.
- **Queued commands** are not indexed by subject yet, and are not cleared or
  reported here.

**After a restore** from a backup older than a `forget`, the subject's key is
back, and so is the database's ledger as it was: nothing in the restored
database knows what came since. `onForgotten` is told the ledger's entry once
the forgetting transaction has committed; keep those entries where the
restore does not reach — a separate store, an append-only file — and after the
restore run `erasure.reapplyErasures(entries)`, which forgets each subject
again and puts the entry's own dates back in the ledger: when the request came
in and when it was first met, not when it was replayed. Then `verifyForgotten`
for each is the evidence that the restore did not bring them back.

`onForgotten` is told on every `forget`, a rerun's included, and the entry is
the same each time, since the ledger keeps its first dates: keep it keyed by
subject, so a second telling changes nothing. A process that stops between
the commit and the telling misses one; reconcile the copy against
`erasureRequests({ status: "met" })` from time to time.

**Scrubbing the ciphertext.** A destroyed key leaves the subject's values
sealed in the events table, unreadable but there. Where a database can
delete, no ciphertext needs to outlive its key:

```ts
yield* erasure.forget("cus-1", { reason: "erasure request 118", actor: "dpo-2", scrub: true });
// { status: "forgotten", …, scrubbed: 4 }
```

Once the forgetting transaction has committed, every event the subject index
names has each value sealed under one of the subject's keys replaced by the
erased value the sealed value carries — what reading it gave once the key was
gone — through [`rewriteEvents`](#rewriting-stored-payloads), in batches
(`scrubBatchSize` on the erasure, 100 by default), each change on the record
in the rewrites table under the request's `reason` and `actor`. A load, a
rebuild and a projector read what they read after a plain `forget`; no
projection goes stale. The ledger keeps the ask (`request.scrub: true`), so a
scrub stopped halfway goes on where it stopped the next time `forget` runs
for the subject, with or without the option, and a `forget` deferred by a
minimum or a hold scrubs when the sweeper completes it. `reapplyErasures`
scrubs an entry whose `scrub` is set. `installPgErasure` and the SQLite ones
create the rewrite tables. A source whose records must stay whole while they
are kept — a ledger whose hashes are evidence — is left out by its retention
rule: `scrub: false` on a rule that covers any of its declared fields. Once a
scrub was asked, `verifyForgotten` names an event still holding a value
sealed under the subject's keys with `reason: "sealed"`, except in a source
left out; at a declared field, its erased value counts as gone.

### Correcting a subject

A subject whose data is wrong can ask for it to be corrected (GDPR Art. 16).
Under `encrypted()` that is a new event, and the old value stays in the
history; under `keptApart()` it is `correct`, which replaces the value where
it is kept:

```ts
const directory = defineProjection({
	name: "customer_directory",
	on: [on(customerSource, { CustomerRegistered: insertCustomer })],
	// The marker holds no value: load the subject again and write what it reads.
	correct: (subject, correction) =>
		Effect.gen(function* () {
			const loaded = yield* (yield* CustomerRepository).load(subject);
			const sql = yield* SqlClient;

			yield* sql`UPDATE customer_directory SET name = ${loaded.state.name} WHERE id = ${subject}`;
		}),
	forget: deleteCustomer,
	reset,
});

const erasure = yield* makePgErasure({ sources, projections: [directory] });

// Every `name` the subject has, in every event.
yield* erasure.correct("cus-1", {
	category: "name",
	value: "Ada King",
	reason: "rectification request 204",
	actor: "dpo-2",
});

// Or the value at one declared path of one event.
yield* erasure.correct("cus-1", { eventId, path: "email", value: "ada@example.com" });
// { subject, target, correctedAt, fieldsUpdated, rowsUpdated, snapshotsDeleted }
```

- **What it does, in one transaction.** It updates the subject's rows of the
  values table — by category, every value of that category in every event; by
  event and path, the one value there — deletes the subject's snapshots, so
  the next load rebuilds them from the corrected events, appends a
  `SubjectCorrected` marker, and runs the inline projections' `correct`.
  `value` is JSON as the field's codec writes it. The old value is left in no
  table the framework writes.
- **The marker holds no value.** `SubjectCorrected` names the subject, what
  was addressed (`{ category }` or `{ eventId, path }`), a reason and an
  actor, and goes to the subject's stream in the framework's own `$corrected`
  aggregate type: the log still holds no personal data.
- **Read models follow the marker.** `defineProjection({ correct })` runs in
  the correcting transaction when the projection is inline, at the marker when
  it is behind a checkpoint, and at the same place in a rebuild — where the
  events before it already decode to the corrected value. A projection with
  no `correct` keeps working, and keeps what it wrote until it is rebuilt. `correctedSource` is the
  marker's stream as a source, so a process manager tells the systems the
  value was sent to (GDPR Art. 19):
  `react(correctedSource, { SubjectCorrected: (event) => [notifyPartner(event.subject)] })`.
- **What it refuses.** A forgotten subject fails with `SubjectForgotten`; an
  encrypted source — one the category or event belongs to — cannot be
  corrected in place and is refused; a value that reads as a kept value's
  reference is refused.

`correct` is on Postgres (`makePgErasure`), on both drivers.

### Restricting processing

Between normal processing and erasure, a subject can ask for their data to be
kept while its use is paused (GDPR Art. 18 — for example while accuracy or the
ground for processing is disputed):

```ts
yield* erasure.restrict("cus-1", {
  reason: "accuracy contested",
  actor: "dpo-2",
});

yield* bus.dispatch({ _tag: "SendOffer", id: "cus-1", offer: "SPRING20" });
// fails: { _tag: "ProcessingRestricted", subject: "cus-1" }

yield* erasure.subjectStatus("cus-1"); // "restricted"

yield* erasure.liftRestriction("cus-1", {
  reason: "corrected",
  actor: "dpo-2",
});
```

- **What restriction stops.** Any dispatch that would append an event holding
  the subject's declared personal fields fails with `ProcessingRestricted` on
  every instance (on both Postgres drivers, on SQLite, and on D1), unless the
  command's tag is listed in the bus's `allowWhenRestricted` config (for Art.
  18(2) exceptions such as storage, correction, legal claims, or consented
  actions). Queued commands for a restricted subject are rejected rather than
  held waiting (`onRejected` is called), unless their tag is in
  `allowWhenRestricted`. Restricting twice appends one `SubjectRestricted`
  marker; lifting appends `SubjectRestrictionLifted` and restores dispatch.
- **What restriction leaves running.** The subject's key and stored data stay
  intact. Projections and subscriptions keep running and follow
  `SubjectRestricted` and `SubjectRestrictionLifted` on `$subject` in log order
  — via `defineProjection({ restrict, liftRestriction })` or `on(subjectSource,
  …)` — so a read model can flag or hide the subject's rows and rebuild to the
  same state. `exportSubject` and `forget` both work on a restricted subject,
  and `subjectStatus(subject)` answers `"active"`, `"restricted"` or
  `"forgotten"`.
- **Reads of read models are the application's to gate.** The framework does
  not intercept queries against application read-model tables; use the
  projection's `restrict`/`liftRestriction` hooks to flag or hide rows, or
  check `subjectStatus(subject)` on query paths the framework does not see.

### Ending data on a schedule

Data kept "no longer than necessary" (GDPR Art. 5(1)(e)) needs something that
ends it without anyone asking, and some data must be kept a while first. A
source states how long, counted from what, and then what:

```ts
const customerSource = {
  aggregateType: "Customer",
  events: Schema.toCodecJson(CustomerEvent),
  schemaVersion: 1,
  subject: "id",
  protect: encrypted(),
  retention: {
    // Invoices are kept seven years; then the customer is forgotten.
    keepAtLeast: "7 years",
    after: "7 years",
    from: { event: "AccountClosed" },
    then: "forget-subject",
  },
} as const;

const erasure = yield* makePgErasure({ sources: [customerSource] });

yield* erasure.retentionDue(); // what a sweep would do now, doing none of it
yield* erasure.sweepRetention(); // does it, and answers what it changed

yield* erasure.forget("cus-1", { reason: "erasure request", actor: "dpo-1" });
// { status: "deferred", until: "2033-03-01T00:00:00.000Z", restricted: true, … }

yield* erasure.placeHold({ subject: "cus-2" }, { reason: "claim 2026-114", actor: "legal-1" });
yield* erasure.forget("cus-2", { reason: "erasure request", actor: "dpo-1" });
// fails: { _tag: "OnHold", subject: "cus-2", reason: "claim 2026-114" }
```

- **The rule.** `after` is how long, in calendar units (`"30 days"`, `"6
  months"`, `"7 years"`), from `from`: the event's own instant (`"event"`),
  the aggregate's last event (`"last-event"`), or a closing event the source
  names (`{ event: "AccountClosed" }`) — which, while the aggregate has none,
  falls back to its last event, so a rule always ends somewhere. `then` is
  `"forget-subject"` (the subject's key is destroyed, as `forget` does) or
  `"archive"` (the aggregate leaves the hot path). A rule never deletes an
  event: a consumer behind it still finds it at its position. Tombstoning stays
  a person's act, after the domain says goodbye. A source may instead carry
  `{ default, byCategory }`, and the erasure a `retention` by category across
  every source; `describePersonalData` lists each field's rule. A source with
  declared fields and no rule logs a warning when the erasure starts.
- **The sweeper.** `sweepRetention({ batchSize })` reads the aggregates in
  pages (100 by default) and acts on each page before reading the next. Run
  it from every instance on a schedule of your own, as you prune idempotency
  keys: two nodes sweeping at once forget a subject once, and each change is
  answered by the run that made it. `retentionDue({ at })` lists what a run at
  `at` would do. Both are on every store: Postgres on both drivers, SQLite,
  D1 and the other asynchronous SQLite stores.
- **What it does not reach.** The sweeper ends what the framework stores: the
  events' readable values, by destroying keys, and the archived flag.
  A forgotten subject's snapshots and personal tags go too, as with
  `forget`. Read models, mail already sent, exports, a partner's copy, logs
  and backups are the application's: a projection follows the
  `SubjectForgotten` marker like any other; a backup ages out on its own
  retention, which should be no longer than the erasure deadline.
- **A minimum.** `keepAtLeast` keeps the data that long, whatever is asked.
  `forget` inside it does not fail and does not erase: it restricts the
  subject (see [Restricting processing](#restricting-processing)), records
  the request in the ledger as deferred until the minimum ends, and answers
  `{ status: "deferred", until, restricted: true }`. The sweeper completes
  it on that date, and moves the date if a later minimum now holds the
  subject.
- **A hold.** `placeHold({ subject } | { aggregate: [type, id] }, { reason,
  actor })` and `releaseHold` each append a marker to the framework's
  `$subject` stream (`SubjectHoldPlaced`, `SubjectHoldReleased`), so the
  record of holds is in the log. While one stands, `forget`, the sweeper,
  `tombstone`, `redactPgEvent`/`redactSqliteEvent` and a key's expiry leave
  the data alone: each fails with `OnHold`, naming the subject or aggregate
  and the reason, except the sweeper, which skips it, and a key past its end,
  which stays readable and is not destroyed. A `forget` refused by a hold is
  recorded deferred, and the ledger shows it `held`; on release the first
  sweep erases it, or on its minimum's date when that is later. A hold and a
  racing erasure are serialised: on Postgres by the subject's lock, which
  both take before they read; on SQLite by the transaction, or on an
  asynchronous store by a guard in the erasure's batch. A reason names the
  dispute, never the person.
- **How long is the application's decision.** The framework carries out the
  periods it is given; it does not know what a tax law, a contract or a
  regulator asks of a given business, and it offers no defaults. Choosing the
  periods, and who may place a hold, is the controller's.

[`examples/pg-retention`](examples/pg-retention/main.ts) runs three
customers on a test clock: one past the rule and swept, one who asks early
and is deferred then erased, and one held, refused, and erased once the hold
is released.

### Pseudonyms and opaque ids

Encryption covers a payload's fields. It does not cover what has to stay
findable: a tag such as an email address that a [conditional
append](#rules-across-entities-tags-and-a-conditional-append) keeps unique,
or an idempotency key made from a phone number. Those sit in the clear in the
tags table and its indexes. A pseudonym keeps the value findable without
storing it: a keyed hash, the same on every instance that has the key.

```ts
import { decide, personalTag } from "@lemol/framework/core";
import { Pseudonyms, layerPseudonyms } from "@lemol/framework/privacy";

// One key per namespace, no subject's; its version goes in the string.
const PseudonymsLive = layerPseudonyms({
	email: {
		normalize: ["trim", "lower-case"],
		keys: [{ version: 1, key: Config.redacted("EMAIL_PSEUDONYM_KEY") }],
	},
});

const pseudonyms = yield* Pseudonyms;
const emailTag = pseudonyms.pseudonym("email", command.email);
// "email:p1.Nq0x3c2cF4wV1yZQm8Tq6A"

yield* decide(
	store,
	{ query: { items: [{ tags: [emailTag] }] }, initial: false, evolve: () => true },
	(taken) =>
		taken
			? Effect.fail({ _tag: "EmailTaken" })
			: Effect.succeed([
					{
						event: { _tag: "CustomerRegistered", id, email: command.email },
						// The customer's: it goes when they are forgotten.
						tags: [personalTag(emailTag, id)],
					},
				]),
);
```

- **What it is.** HMAC-SHA-256 under the namespace's key, over the namespace
  and the normalized value, cut to 128 bits: `<namespace>:p<version>.<22
  characters>`. At that length a false "already taken" is out of reach at any
  scale; shorter would leak no less to whoever holds the key, and collide
  more. `normalize` brings two spellings of one value together — `trim`,
  `lower-case`, `digits-only`, `nfkc`, or a function — in the order given.
- **Its key.** 32 bytes per namespace, from `Config.redacted` (base64), or
  wrapped by the [`KeyWrap`](#cryptographic-modules-and-keywrap) in context
  (`{ version, wrapped }`, made by `wrapPseudonymKey`), read once when the
  layer is built. `makePseudonyms` takes the bytes themselves, for tests.
- **It is not anonymous.** Whoever holds the key — the application, and
  anyone who reads its configuration — reverses a pseudonym by hashing a guess
  and comparing, and an address is easy to guess. A keyed hash is personal
  data for them (EDPB Guidelines 02/2025 on pseudonymisation, para 52).
  Without the key it reveals nothing but equality. Derived from the person's
  data, it is not a code HIPAA's Safe Harbor accepts (45 CFR 164.514(c)); a
  random reference is, such as the one a value kept out of the log
  (`KeptValues`) is stored under — but nothing finds a value by it.
- **What `forget` does to it.** `personalTag(tag, subject)` marks a tag of an
  event as a subject's. `forget` deletes the subject's personal tags from the
  tags table in its transaction or batch, and on Postgres the tag's lock row
  once no event carries the tag. The address is then free, and its hash is in
  no table. The event stays in the log with its other tags: a tag is an index
  beside the log, not history, so a query naming the tag finds the event
  before `forget` and not after, and `SequencedEvent.tags` lists what the index
  holds now. A position read before `forget` stays a valid `after`. An append
  with a personal tag of a forgotten subject fails with `SubjectForgotten`, on
  every instance: on Postgres it waits for a `forget` running at the time.
- **Changing the key.** A version is for good: the store never held the
  value, so nothing can hash it again. List the new key beside the old one; the
  newest writes, and `pseudonymsOf(namespace, value)` answers the value under
  every version, newest first, for a query to name them all as items (which
  are OR-ed). Drop a version once no tag made under it needs finding.
- **Tables.** The personal tags are recorded in `<events>_personal_tags`, made
  by `makePgEventTagsTableSql` (and `installPgEventStore`) and by
  `makeEventTagsTableSql` on SQLite and D1. A log whose tags tables predate it
  appends plain tags still and refuses a personal one, naming the maker; on
  SQLite and D1, `makeEventPersonalTagsTableSql` is that table alone.

An aggregate's id, an `actor` and an `onBehalfOf` are stored in the clear for
good: no key covers them and `forget` leaves them. Keep them generated ids,
and a natural key that has to be found in a tag, as a pseudonym.
`assertOpaqueIds(events)` from `testing` throws naming every one shaped like
an email address or a phone number; a purely numeric id of 7 digits or more
reads as a phone number, so give such an id a prefix.

[`examples/pg-forget`](examples/pg-forget/main.ts) keeps an address unique
this way, refuses a second claim spelt another way, forgets the first
claimant, and lets the address be claimed again.

### Rewriting stored payloads

An immutable log is a discipline, not a law, and two cases have no other
answer: a log written before protection holds its personal data in the clear
(declaring a field changes only what is written from then on), and personal
data occasionally lands where no declaration covers it, such as a card number
pasted into a free-text note. Rewriting is rare, explicit, and kept on the
record:

```ts
import { installPgEventRewrites } from "@lemol/framework/eventstore-pg/rewrite";
import {
	adoptPgProtection,
	redactPgEvent,
} from "@lemol/framework/privacy-pg/rewrite";

yield* installPgEventRewrites();

// 1. Adopt protection over a log written in the clear (wire `protect` on writers first).
const adopted = yield* adoptPgProtection(customerSource, {
	reason: "adopt field encryption",
	actor: "ops-1",
	batchSize: 500,
	projections: [customers, mailingList],
	snapshots: { Customer: "snapshots" },
});
// { rewritten: 18230, stale: ["customers", "mailing_list"], left: [] }

// 2. Clear a card number someone pasted into an undeclared free-text note.
yield* redactPgEvent(eventId, ["note"], {
	sources: [customerSource],
	reason: "card number in free text",
	actor: "dpo-2",
	projections: [customers],
	snapshots: { Customer: "snapshots" },
});
```

Both are built on `rewritePgEvents` (`@lemol/framework/eventstore-pg/rewrite`),
which selects events by aggregate, event id list, event type, or whole source,
and runs on both Postgres drivers. The same primitives exist for synchronous
and asynchronous SQLite and D1: `rewriteSqliteEvents` /
`rewriteSqliteAsyncEvents` in `@lemol/framework/eventstore-sqlite/rewrite`, and
`adoptSqliteProtection` / `adoptSqliteAsyncProtection` and
`redactSqliteEvent` / `redactSqliteAsyncEvent` in
`@lemol/framework/privacy-sqlite/rewrite` (installed with
`installSqliteEventRewrites` or `installSqliteAsyncEventRewrites`).

- **Payload only, in bounded batches.** A rewrite changes `payload` and
  nothing else — never `global_seq`, `version`, `event_type`, `schema_version`,
  ids, metadata, or `occurred_at`. Each batch commits in its own transaction
  (or guarded batch on SQLite and D1) while dispatches keep running, and
  records its place in `event_rewrites_runs`: stopped halfway and started again
  under the same `run`, or the same selection and `reason`, it resumes where it
  left off and rewrites no event twice.
- **On the record.** Every changed event writes a row to `event_rewrites` with
  `event_id`, `rewritten_at`, `reason`, `actor`, `payload_hash_before`, and
  `payload_hash_after` — never the payload. In a [tamper-evident
  log](#a-tamper-evident-log), `verifyLog` joins `event_rewrites` and reports a
  recorded chain of rewrites as `rewritten` rather than `altered`.
- **Adopting protection in place.** `adoptProtection` seals declared fields
  without upcasting (each event keeps its `schema_version`), writes the event's
  rows in the subject index, writes erased values for subjects already
  forgotten, and skips fields already protected — so a newly declared field can
  be sealed on an already-protected source. An event whose stored shape holds
  no locatable declared field (or a partly sealed array) is left untouched and
  named in `left`. Deploy the protection on writers before starting the run so
  new events arrive already sealed.
- **Redacting one event.** `redact` replaces each named path with its declared
  erased value, or `null` where the event's source declares nothing there.

#### When a rewrite is the right tool — and when it is not

- **Use a rewrite** to adopt `encrypted()` or `keptApart()` on an existing log
  written in the clear, to seal a field newly declared on an already-protected
  source, or to redact sensitive data that was accidentally written into an
  undeclared field.
- **Do not use a rewrite** for routine erasure — use
  [`forget`](#forgetting-a-subject), which destroys the subject's key or
  deletes their kept-apart rows and appends a marker without mutating events.
- **Do not use a rewrite** for routine corrections of domain facts or personal
  data — append a new event, or use [`correct`](#correcting-a-subject) under
  `keptApart()`.
- **Do not use a rewrite** for schema migrations, renaming event types,
  reordering streams, or copying a log into a new one — use upcasters on read;
  a rewrite never changes `schema_version`, `event_type`, or positions.

#### What a rewrite leaves stale

- **Read models and checkpoints.** No checkpoint moves, and a rewrite is never
  refused because a subscription is behind: a consumer already past the
  rewritten events keeps whatever it derived from the old payloads, while a
  lagging consumer will see the new ones. `stale` lists every projection passed
  in `projections` that reads the touched event types — each read model that
  already projected a redacted value stays stale until it is rebuilt (or
  updated).
- **Snapshots.** Snapshots of touched aggregates are deleted when their table
  is named in `snapshots`. Because a concurrent `load` that read the old events
  before a batch committed can still write a snapshot from the old payloads
  afterwards, follow a redaction that must leave no copy by deleting that
  aggregate's snapshot again (or superseding it).
- **Copies outside the log.** Outbox deliveries, webhooks, mail, search
  indexes, analytics, and application logs already written before the rewrite
  are untouched and remain the application's to clear.

#### Backups taken before a rewrite

Rewriting an event updates the live row in place; it cannot reach historical
copies. **Backups, database snapshots, delayed replicas, WAL/PITR archives, and
D1 Time Travel taken before the rewrite still hold the old payloads** until
they age out. On disk, old tuples or pages remain until Postgres `VACUUM`
reclaims them or SQLite overwrites them (`PRAGMA secure_delete = ON`).
Rewriting backups is out of scope.

[`examples/pg-adopt`](examples/pg-adopt/main.ts) writes a customer log and
snapshots in the clear, adopts `encrypted()` in bounded batches while a writer
keeps dispatching, checks that the events table held names before and holds
none after and that the read model rebuilt from the rewritten log matches what
it held before, redacts a card number pasted into a free-text note, and forgets
a customer whose events predated protection.

## Archiving and tombstoning an aggregate

The log only grows. A finished aggregate can leave the hot path, and one that
must not exist any more can be deleted for good, on Postgres (both drivers),
SQLite, D1 and Durable Objects alike:

```ts
const accounts = yield* Effect.service(AccountRepository);

// Closed years ago: out of every subscription, still loadable.
yield* accounts.archive("acc-1");

// Gone, and the id with it.
yield* accounts.tombstone("acc-2");

yield* accounts.load("acc-2");
// fails: { _tag: "StreamDeleted", aggregateId: "acc-2", message: … }
```

**`archive(id)`** sets a flag on each of the aggregate's events. It removes
them from the hot path: `readAll`, subscriptions, and projectors' `catchUp`,
`run` and `rebuild` skip them, as do Postgres's `lag` and
`backlog` counts, and a partial index over the live events keeps that path as
fast as before. `includeArchived` on a reader, subscription or projector reads
them again. It keeps everything else: the events stay in the log at their
positions, `load` (and Postgres's `readStream`) still reads them, the
snapshot stays, no checkpoint moves, and events appended later are live. A rebuild
therefore leaves an archived aggregate out of its read model. Archiving a
tombstoned id fails with `StreamDeleted`; archiving an unknown id does
nothing.

**`tombstone(id)`** removes the aggregate's events and its snapshot row, in
one transaction, and leaves a marker row (`events_tombstones` for the default
table) holding the aggregate type, the id and when. From then on `load`,
`save`/`append` and `archive` fail with `StreamDeleted`, so the id cannot be
used again, even to start over. On D1 the marker and the deletions go in one
batch instead. Every other aggregate, the log's order and
every checkpoint are untouched; the deleted positions are simply gone.
Tombstoning twice is a no-op. While a retention hold stands over the
aggregate, its id or anyone its events name (see [Ending data on a
schedule](#ending-data-on-a-schedule)), `tombstone` changes nothing and fails
with `OnHold`.

**Say goodbye first.** A consumer that has not yet read a tombstoned
aggregate's events never will, and one behind an archived aggregate's events
skips them by default. So the domain closes the aggregate with an event of its
own — `AccountClosed` in the examples — and archives or tombstones it once
every consumer has read that event. The store does not check for it: it cannot
know what a domain's goodbye looks like.

**Neither is erasure of personal data.** Read models, mail already sent, a
queue's or a dead letter's copy, a backup: whatever a consumer derived from
the events is the application's, and both operations leave it as it was. The
balances model in the examples still holds a tombstoned account's owner's name
until the application deletes the row or rebuilds the model. Forgetting a
subject is a separate task, built on the declarations above; the tombstone's
marker keeps the id in the clear, which is one more reason an id is opaque.

[`examples/sqlite-monolith`](examples/sqlite-monolith/main.ts) and
[`examples/pg-monolith`](examples/pg-monolith/main.ts) close an account and
archive it, rebuild the balances model without it, and tombstone another,
whose load and next write are both refused.

## A tamper-evident log

An event log is an audit trail only if a row changed behind the application's
back can be found. Whoever may `UPDATE events` can rewrite history, and the
application, which trusts what it loads, will not notice. The log sealer and
`verifyLog` make such a change visible, and say which event it touched.

```ts
import { Config, Effect } from "effect";
import { hmacSeal, serializeSeal } from "@lemol/framework/integrity";
import {
	installPgLogSealer,
	layerPgLogSealer,
	verifyPgLog,
} from "@lemol/framework/integrity-pg";

yield* installPgLogSealer();

// Added like a projector: a consumer behind a checkpoint. `putObjectLocked`
// is yours: somewhere the database cannot write.
const Sealing = layerPgLogSealer({
	every: 1000,
	sign: hmacSeal(Config.redacted("LOG_SEAL_KEY")),
	onSeal: (seal) =>
		putObjectLocked(`seals/${seal.sealSeq}.json`, serializeSeal(seal)),
});

const report = yield* verifyPgLog({ verifier: hmacSeal(Config.redacted("LOG_SEAL_KEY")) });
// { status: "sound", sealedTo, lastSealSeq, sealCount, verifiedEvents, unsealed: 12, verifiedAccesses, unsealedAccesses, accessSealedTo, … }
// { status: "broken", kind: "altered", at, eventId, accessId, accessSeq, sealSeq, detail, … }
```

### How sealing works

**Each event — and each access record — is hashed as the sealer reads it.**
SHA-256 over a canonical form of what is stored: for events, ids, stream,
version, type, schema version, payload, metadata and when it happened; for
`subject_access` rows (when the access table exists), every column except
`seq` (which the seal pins separately). Both use RFC 8785 (JCS) JSON computed
in the application, so Postgres's `jsonb`, SQLite's text and every driver give
the same bytes. The payload is hashed as stored, after any protection:
destroying a subject's key changes no hash. The hashes go in tables of the
sealer's own (`events_hashes` and `events_access_hashes` beside the default
`events`); the events and access tables and their appends are as they were,
and an application that adds no sealer pays nothing. Existing deployments upgrading to access-record sealing re-run
`installPgSubjectAccess` (on Postgres, when `subject_access` is in use) and
`installPgLogSealer` (or `installSqliteLogSealer` / `installSqliteAsyncLogSealer`),
which are idempotent, before starting the sealer or verifier so
`subject_access.safe_xid` and `events_access_hashes` are in place.

**A seal whenever `every` events or `every` access records are ready.** The
sealer is a consumer behind a checkpoint, like a projector. It walks the whole
event log in its final order, archived events included, and the access table in
`seq` order, taking at most `every` events and at most `every` access records
per seal so a busy read path never starves event sealing. Each seal holds the
event position it reached, how many events it covers, and a hash chained from
the previous seal's over every event hash and access hash since, plus any new
tombstones and recorded rewrites. A seal commits to both streams in one chain
under the same signing key and `onSeal`, so an event or access record altered,
removed, inserted into a sealed range, or moved anywhere breaks it. Writers
take no new lock; sealers on several nodes take turns through the checkpoint,
and one chain results however many run.

**`verifyLog({ from, to, afterSealSeq })`** recomputes every seal in the range
from the events and access records as they are stored now, and answers with the
first break and its kind, or with what it verified up to (`sealedTo`,
`lastSealSeq`, `accessSealedTo`). Pass `afterSealSeq: report.lastSealSeq` to
resume verification across consecutive access-only seals that share an event
position:

| `kind` | What it found |
| --- | --- |
| `altered` | An event's or access record's hashed fields differ from what was sealed, a stored SQLite access row is malformed, an unsealed row sits inside a sealed range, or a seal's own hash does not match what it covers. |
| `missing` | A sealed event (with no tombstone) or a sealed access record is no longer in its table. |
| `out_of_order` | A sealed event or access record now sits at another position or `seq`. |
| `broken_chain` | A seal is missing, does not chain from the one before, or differs from the copy passed in `externalSeals`. |
| `invalid_signature` | With a `verifier`, a seal is unsigned or its signature does not verify. |

Events and access records after the last seal are counted as `unsealed` and
`unsealedAccesses`, not called sound. Broken reports identify an event with
`eventId` or an access record with `accessId` and `accessSeq`.
Changes that are meant are reported as what they are, not as tampering: a
tombstoned aggregate's sealed events are listed in `tombstoned`, and a payload
changed through a chain of recorded rewrites in `rewritten`, each with whether
a seal has committed to the record of it yet. An archived event is sealed like
any other and archiving it breaks nothing.

On SQLite the same is `layerSqliteLogSealer` and `verifySqliteLog`; on D1 and
any asynchronous SQLite, `layerSqliteBatchLogSealer` and `verifySqliteAsyncLog`, where a
seal, its hashes and the checkpoint commit in one batch behind the
checkpoint's compare-and-swap (`installSqliteLogSealer`,
`installSqliteAsyncLogSealer` create the tables).

### Signing seals

A seal kept in the database can be recomputed by whoever changed the events:
sign it with a key the database does not hold. Both signers are in
`@lemol/framework/integrity`:

- **`hmacSeal(Config.redacted("LOG_SEAL_KEY"))`** — HMAC-SHA256 under one
  secret. Simple, but whoever verifies holds the secret that signs.
- **`ed25519Seal(privateKey)`** with **`ed25519SealVerifier(publicKey)`** —
  the sealer holds the private key, and an auditor verifies with the public
  key alone, holding nothing that could sign. `generateEd25519SealKeyPair()`
  makes a PEM pair.

Pass the signer as `sign` to the sealer and a verifier as `verifier` to
`verifyLog`. A `keyId` on either is recorded on each signature and checked on
verification, for rotation. Without a `verifier`, signatures are not checked.

### Keeping seals out of the database

`onSeal` is given each seal, to keep where the database's administrators
cannot write: object storage with a retention lock, a timestamping service,
another account. `serializeSeal` turns a seal into plain JSON and
`deserializeSeal` reads it back; pass the copies kept outside to
`verifyLog({ externalSeals })`, and a seal deleted or rewritten in the
database, or a newer one that never reached it, is reported as
`broken_chain`.

On Postgres `onSeal` runs inside the seal's transaction, before it commits: if
it fails no seal is written and the next pass seals again, and a commit that
fails after it succeeded offers the same `sealSeq` again with another
`sealedAt`, so keep the last one offered per `sealSeq`. On SQLite and D1 it is
given a seal once it has committed, and again on the next pass if it failed;
the same seal may be offered twice, so keep one per `sealSeq`.

### Refusing the write on Postgres

A hash finds a change; a grant prevents one.
`makePgRevokeEventsWriteSql(role, eventsTable?, accessTable?)` returns the
statements that take `UPDATE`, `DELETE` and `TRUNCATE` away from the role the
application connects as — on the events table and, when it exists, on
`subject_access`:

```ts
import { makePgRevokeEventsWriteSql } from "@lemol/framework/integrity-pg";
import { installSchema } from "@lemol/framework/eventstore-pg";

// As the table's owner, once the application's other grants are in place.
yield* installSchema(makePgRevokeEventsWriteSql("app"));
```

It is an option, not a default. A role without `UPDATE` and `DELETE` cannot
`archive` or `tombstone` either: run those, and the erasures that need them,
as another role. The table's owner and a superuser keep every right. SQLite
has no grants: whoever can open the file can change it.

### What a seal proves, and what it does not

A seal proves that the events and access records it covers are the ones the
sealer read, with the same content and each in its own sequence order, and that
the seals before it were not changed since. Within a single seal, events and
access records are ordered independently by their own sequences rather than
interleaved by wall clock; the shared chain bounds reads and writes relative to
seal boundaries.

- **Nothing about events or access records newer than the last seal.** They are
  reported as `unsealed` and `unsealedAccesses`; one changed or deleted before
  the next seal is sealed as it is then, and never found. The sealer has to be
  running, and the smaller `every`, the shorter that window.
- **Nothing at all unless seals are kept where the database's administrators
  cannot reach.** Whoever can rewrite the events and the sealer's tables can
  recompute every hash and every seal after the change. A signature under a key
  the database does not hold stops them forging seals; a copy kept outside,
  through `onSeal` and checked with `externalSeals`, stops them deleting or
  replacing the newest ones. With neither, a clean report proves only that
  nobody bothered.
- **Not who made a change, or what the event said before.** It finds and
  locates a change; the original content is not kept.
- **Not a change prevented.** A superuser can still change anything; the grant
  above stops only the roles it names. Write-once storage, and proofs for a
  single event without the rest of the log, are out of its scope.

[`examples/pg-tamper`](examples/pg-tamper/main.ts) opens a few accounts, seals
the log with Ed25519 and keeps the seals outside the database, then changes
a balance by SQL — the application loads it and believes it — and `verifyLog`
names that deposit as `altered`; an event past the last seal, changed the same
way, goes unseen. A second run deletes a deposit, and `verifyLog` reports it
`missing`.

## Postgres

```ts
import { installPgEventStore, makePgRepository } from "@lemol/framework/eventstore-pg";
import { layerPg } from "@lemol/framework/eventstore-pg/effect-pg";
import {
	PgCommandBus,
	installPgCommandBus,
	makePgCommandBusLayer,
} from "@lemol/framework/monolith-pg";
import { installPgSubscriptions, layerPgProjector } from "@lemol/framework/utils-pg";
import { Effect, Layer, Schedule } from "effect";

const AccountRepositoryLive = Layer.effect(
	AccountRepository,
	makePgRepository({
		...accountSource,
		evolve,
		initial: (id) => ({ id, open: false, balance: 0n }),
		snapshots: { codec: AccountSnapshot, schemaVersion: 1, every: 100 },
	}),
);

const Bus = PgCommandBus<AccountCommand, AccountError>();

const App = makePgCommandBusLayer({
	workflows,
	// Inline: consistent with the write, in its transaction.
	projections: [balances],
	conflictRetry: Schedule.recurs(5),
}).pipe(
	// Or behind a checkpoint, on every instance, when a read model may lag:
	// Layer.merge(layerPgProjector(balances)),
	Layer.provideMerge(AccountRepositoryLive),
	// The connection pool, and LISTEN/NOTIFY wake-ups for consumers.
	Layer.provideMerge(layerPg({ url: databaseUrl })),
);

const program = Effect.gen(function* () {
	// Idempotent, safe on every start and from every instance at once.
	yield* installPgEventStore();
	yield* installPgCommandBus();
	yield* installPgSubscriptions();

	const bus = yield* Effect.service(Bus);

	yield* bus.dispatch(
		{ _tag: "Deposit", id: "acc-1", amount: 10n },
		{ idempotencyKey: requestId, actor: userId },
	);
});
```

What the Postgres modules guarantee:

- **A dispatch is one transaction.** Events, inline projections,
  transactional listeners, cascaded commands and the idempotency key commit
  together or not at all.
- **Optimistic concurrency.** A stale write fails with `ConcurrencyConflict`;
  `conflictRetry` re-runs the decision against the new state.
- **A total order with no gaps.** Sequence numbers alone are not safe to
  follow: a transaction that started earlier can commit later. Readers order
  by `(transaction_id, global_seq)` and stop at the oldest transaction still
  open, so a consumer never steps over an event that is about to appear.
- **Exactly-once for what a handler writes to the same database.** A
  subscription's handler runs in the transaction that advances its
  checkpoint. Anything it does elsewhere happens at least once.
- **No leader.** Instances compete for a checkpoint row with `SKIP LOCKED`;
  one that dies releases it with its connection.
- **Read your writes.** `projector.catchUp` returns once everything committed
  before the call has been applied, by this instance or another.
- **Repository writes need `READ COMMITTED`.** `save`, `archive` and
  `tombstone` fail in a stricter transaction, like the tagged appends and
  the projection versions below: the checks after the locks have to see
  what the writers they waited for committed, and a tombstone that lands
  after a fixed snapshot stays invisible to it. A `load` under a fixed
  snapshot keeps working; it only skips its snapshot write.

### Subscriptions and dead letters

`makePgSubscription({ name, handle, filter })` is the engine under projectors
and process managers. `run` follows the log, retries a failing batch with
backoff, narrows down to the one event that fails, and — only if
`deadLetterAfter` is set — parks it in `subscription_dead_letters` and moves
on. Later events of the same aggregate are then handled without it, so do not
use event parking for a read model: a model that skips an event is wrong.

A read model parks the aggregate instead, so one bad event neither gets
skipped nor holds up every other aggregate:

```ts
yield* Effect.forkScoped(
	projector.run({ deadLetterAfter: 5, park: "aggregate" }),
);

yield* projector.parked;
// [{ aggregateType: "Account", aggregateId: "acc-7", version: 12, waiting: 3,
//    error: "…numeric field overflow…", attempts: 5, eventId, parkedAt, subscription }]

// Once the handler is fixed and deployed:
yield* projector.retryParked("Account", "acc-7");
```

- **Parked.** The aggregate is recorded with the subscription, in
  `subscription_parked_aggregates`, from the version that failed. Its events
  stay in the log: every batch steps over them, in every instance, while
  every other aggregate goes on. `parked` lists each one with its error and
  how many of its events wait; `status` counts them as `parkedAggregates`.
- **Retried.** `retryParked` takes the checkpoint's lock, handles the
  waiting events in version order in one transaction, and unparks the
  aggregate; later events then come through the subscription as usual. If one
  fails again, nothing is applied and the aggregate stays parked. Two
  instances that retry at once apply the events once: the second finds it
  unparked and resolves to false. Like `retryDeadLetter`, it is refused while
  the subscription is paused.
- **Partitions.** An aggregate is parked in the lane that owns it.
  `retryParked` on a lane that does not own it resolves to false; a
  partitioned projector's `parked` lists every lane's, and its `retryParked`
  retries in the lane that parked it, whatever the others are doing.
- **Reset, retire, go live.** `reset` and `rebuild` forget what was parked,
  `retire` removes another version's, and `goLive` refuses a version with a
  parked aggregate, since the bus would never apply its waiting events.
- **What it does not cover.** Each aggregate's own rows stay right, but a
  projection that joins across aggregates — totals per owner, a row that
  reads another account's — is wrong for as long as one of them is parked.
  Nothing retries a parked aggregate on a schedule; an operator does, once
  the cause is fixed.

`installPgSubscriptions` creates the table; run it before deploying code that
parks. Turn `park: "aggregate"` on only once every instance runs that code.
An instance from before does not know what is parked: it would handle a
parked aggregate's later events, and the retry would apply them again.

Every subscription needs the table, whether or not it parks aggregates: it
steps over what is parked. Without it a subscription is refused where it is
made, having written nothing, and so are a projector and a process manager,
which are subscriptions; `listPgSubscriptions` fails the same way. The
message names the table and what makes it (see "Upgrading past 0.3.0").

A subscription is stopped and inspected from any instance, through what it
keeps with its checkpoint, with no deploy and no word to the instances that
run it:

```ts
yield* projector.pause;

yield* projector.status;
// { name: "account_balances", position, paused: true, closed: false,
//   behind: 12, failures: 0, lastError: undefined, deadLetters: 0,
//   parkedAggregates: 0, updatedAt }

yield* listPgSubscriptions();
// [{ name: "account_balances#0/8", … }, { name: "welcome", … }]

yield* projector.resume;
```

- **`pause`** waits for a batch in flight; once it returns, no instance
  handles anything more. `step` then says `{ status: "paused" }`, `drain`
  returns, `run` waits, and `retryDeadLetter` and `retryParked` are refused.
  `catchUp` still returns when nothing it takes is left but the events of
  parked aggregates, or its gate is shut, and otherwise fails with
  `SubscriptionPaused` rather than wait for ever; `rebuild` fails the same way
  before it empties anything. **`resume`** goes on from the same position; a
  running consumer notices at the next event or within its `pollInterval`.
  Neither brings back a checkpoint that was retired: both fail with
  `SubscriptionRemoved`, as does `isPaused`.
- **`status`** counts the events it is behind, by its filter, and reports the
  batches that failed on any instance since one last got through, with the
  last error. One whose gate a consumer found shut, such as a projection
  version gone live inline, is `closed`: fed elsewhere, and not behind.
- **`listPgSubscriptions`** gives the status of every checkpoint in the
  table, each partition's on its own. A subscription keeps its filter with its
  checkpoint, so the counts are exact without knowing it — as of the last
  instance to make it, which during a deploy that changes the filter may be
  an old one. A partitioned projector's `pause` and `resume` act on every lane
  in one transaction, so with one lane's checkpoint gone they change none,
  and its `status` lists them.

Counting what is behind scans the log past the position: these are for an
operator to look, not for every batch. `installPgEventStore` adds the columns
they need to a checkpoints table from 0.3.0, keeping its rows. Run it before
the code that reads them, and expect instances still on 0.3.0 to ignore a
pause.

#### Keeping personal values out of stored failures

Every consumer that keeps or logs a failure — Postgres subscriptions,
projectors, process managers, outbox relays, command workers and SQLite
projectors — takes `failureText` and `onFailure`:

```ts
yield* Effect.forkScoped(
	projector.run({
		deadLetterAfter: 5,
		park: "aggregate",
		failureText: "safe",
		// The full cause, for a sink the application's own rules allow.
		onFailure: (cause, event) => reportToErrorTracker(cause, event?.eventId),
	}),
);
```

- **`"full"`** (the default) stores and logs `Cause.pretty(cause)`. Nothing
  changes on upgrade, but a consumer of protected data left on `"full"` can
  still store values from a driver's error (Postgres puts the offending value
  in a failed cast and in a unique violation's detail) or from a handler's own
  error message in `subscription_checkpoints.last_error`,
  `subscription_dead_letters.error`, `subscription_parked_aggregates.error`,
  `effect_queue.last_failure` and the logs.
- **`"safe"`** keeps only what cannot hold a value: the error's `_tag` (not
  the `message` of an application-declared tagged error), static framework state diagnostics, a SQL
  error's SQLSTATE or SQLite code, and a constraint name only for a
  driver-verified unique or primary-key violation, without its detail (for
  example `SqlError 23505 customers_email_key` or
  `ConstraintViolation 23505 customers_email_key`), and for anything else its
  class name (`Error`, `TypeError`).
- **`(cause) => string`** formats the failure however the application chooses.
- **`onFailure`** still receives the full `cause` (and the failed event,
  message or command), so error tracking gets full detail while stored rows
  and logs stay `"safe"`.

### Changing a read model's shape

`projector.rebuild` empties the model and replays the log into it in
batches, so whoever reads it meanwhile sees it fill up again. That suits a
model nobody is reading. To change one that is being read, build a new version
beside it:

```ts
// Version 1 is live and keeps serving `account_balances`.
const balancesV2 = defineProjection({
	name: "account_balances",
	version: 2,
	on: [on(accountSource, handlersWritingTo("account_balances_v2"))],
	reset: Effect.flatMap(Effect.service(SqlClient), (sql) => sql`TRUNCATE account_balances_v2`),
});

const next = yield* makePgProjector(balancesV2);

yield* next.catchUp; // from the beginning, while version 1 answers reads

// The application now reads `account_balances_v2`. Then, once no instance
// runs version 1:
yield* next.retire(1);
```

- **A place of its own.** Version 2 keeps its checkpoint under
  `account_balances@2`, partitions under `account_balances@2#index/count`, so
  it replays the log from the beginning without touching version 1's.
  Version 1 is the projection's own name: giving an existing projection a
  version changes nothing. Its tables are the application's, and so are
  their names.
- **Caught up.** `catchUp` returns once the version has applied everything
  committed before the call; `lag` says how far behind it is meanwhile. Once
  the version has gone live inline, a step reports `closed`.
- **Retired.** `retire(version)` removes another version's checkpoints,
  every partition's, its dead letters and its state. Dropping its tables is
  the application's. Retire a version once no instance runs it: one made
  afresh, as on a restart, makes its checkpoint again at the start and
  replays the log. One already running is not put back there: `step`,
  `drain`, `catchUp`, `retryDeadLetter` and `retryParked` fail with
  `SubscriptionRemoved`, and `run` says so once and waits; so do `pause`,
  `resume`, `rebuild` and `goLive`, which make nothing again. A bare `reset`
  does make the checkpoint again, at the start: that is how a removed
  subscription is brought back on purpose. A partitioned `rebuild` or
  `goLive` started together with `retire` may instead fail with a Postgres
  deadlock, as a `DataError`. Nor is it reported from there: `status`, `position`, `lag` and `parked` fail the same
  way, so a retired version never looks behind by the whole log, and `lag`
  leaves its gauge alone. `listPgSubscriptions` simply no longer lists it.
- **Inline, handed over.** A version that must be consistent with the write
  is listed on the bus from the start: `projections: [balances, balancesV2]`.
  The bus skips a version after the first until it goes live, so its
  projector builds it from the log; `next.goLive` then hands it over. While a
  version is building, each dispatch takes its lock shared before writing;
  `goLive` takes it exclusively, catches up the rest and marks the version
  inline in `projection_versions`. Every dispatch that skipped the version has
  committed by then, and every later one applies it; the projector stops by
  itself. Run `goLive` once every instance that writes the projection's events
  lists the version: an instance that does not list it neither applies it nor
  waits. It runs in a transaction of its own, and refuses a version with dead
  letters, since the bus would never apply those events.
- **What may be turned away during the switch.** A dispatch that joins a
  transaction that has already written fails rather than wait, for that
  transaction to run again; a subscription whose handler dispatches through
  the bus is one, and it retries without counting the refusal toward
  `deadLetterAfter`. The protocol reads the version's state afresh once it
  holds the lock, which READ COMMITTED does; a dispatch in a stricter
  transaction is turned away when its snapshot cannot be trusted. Both
  refusals are `StorageError`s that `isProjectionVersionBusy` recognises.
- **On SQLite.** `makeSqliteProjector` keeps a version's checkpoint under
  `name@version` too, and has `retire`. A version kept inline is listed on
  the bus from the start, as its projector's `inline`, which does nothing
  until the version goes live. `goLive` catches up, then in one transaction
  catches up the rest and marks the version inline in `projection_versions`.
  SQLite lets one writer in at a time, so no lock is needed: every dispatch
  that skipped the version committed before that transaction, and every
  later one applies it. Each of its transactions holds the write lock from
  its start, so other connections' writes make it wait rather than fail, and
  it is refused inside another transaction. The projector on the bus and the
  one that goes live must keep the same checkpoint, so give them the same
  `name`. An instance that does not list the version leaves it behind until
  the next dispatch of one that does, which catches it up.
- **The table, on SQLite.** `makeSqliteEventStoreSchemaSql` creates
  `projection_versions`; a database whose schema predates it needs
  `makeProjectionVersionsTableSql` run once. A projector for a later version
  is refused where it is made if the table is missing.
- **Retiring, on SQLite.** Retire a version once no instance runs it or lists
  it inline: a projector made afresh makes its checkpoint again at the start,
  and a bus that still lists it fails its next dispatch. Once a version's
  checkpoint is gone, a projector already holding it refuses `catchUp`,
  `rebuild`, `position` and `goLive` with `SubscriptionRemoved` without
  writing anything, and `run` says so once and waits until the checkpoint is
  made again — with `SQLiteProjectionCheckpoints.ensure` or `write`, or a
  fresh projector.
- **On D1.** `makeSqliteBatchProjector` builds a version beside the live one
  and retires the old one the same way: `catchUp`, `rebuild` and `position`
  fail with `SubscriptionRemoved` once its checkpoint is gone, and `run` says
  so once and waits. It has no `goLive`: the batch bus keeps no projection
  inline. Once the new version has caught up, reads move to it.
- **Process managers need nothing.** A command's id derives from the event
  that caused it, so a replay cannot issue one twice.

### Distributed

```ts
import {
	layerCommandWorkers,
	layerPartitionedProjector,
	layerPgQueues,
	layerProcessManager,
	makeCommandQueue,
	react,
} from "@lemol/framework/distributed-pg";

const queueOptions = { commands: AccountCommand };

const Workers = Layer.mergeAll(
	// Dispatch queued commands; the command's id is its idempotency key.
	layerCommandWorkers(queueOptions, Bus, { concurrency: 4 }),
	// A saga: answer events with commands, enqueued with the checkpoint.
	layerProcessManager({
		name: "welcome",
		queue: makeCommandQueue(queueOptions),
		on: [
			react(accountSource, {
				AccountOpened: (event) => [{ _tag: "Deposit", id: event.id, amount: 10n }],
			}),
		],
	}),
	// One read model, eight lanes; events of one aggregate stay in order.
	layerPartitionedProjector(balances, { partitions: 8 }),
).pipe(Layer.provideMerge(layerPgQueues()));
```

- **Outbox.** `makeOutbox(...).publish` inside a transaction enqueues only if
  that transaction commits; `publish(message, { deliverAt })` holds it in
  `effect_queue_scheduled` until due, `cancel(id)` withdraws one that is not
  yet due and reports whether it did, and `relay` moves due rows with
  `SKIP LOCKED` and delivers at least once, with retries and a failed state
  after `maxAttempts`. `installPgQueues` (and `layerPgQueues`) creates both
  `effect_queue` and `effect_queue_scheduled`; `makePgScheduledTableSql` gives
  the schedule table's DDL for migrations run out of band.
- **Command queue.** `enqueue` is the outbox for commands, with the same
  `deliverAt` and `cancel(id)`. A worker dispatches with `<queue>:<message id>`
  as idempotency key, so a redelivery after a crash changes nothing. A command
  the domain refuses is handed to `onRejected` and not retried; so is one that
  fails on its last attempt, which the queue then keeps as failed. `queue.bus`
  is the queue behind the `CommandBus` contract.
- **Process managers.** Command ids derive from the event that caused them,
  so even a rewound process cannot issue one twice. A reaction may also
  answer with a command for later; see below.
- **Partitions.** A subscription, projector or process manager given a
  `partition` keeps its checkpoint under `name#index/count`. The count is
  part of the name: changing it means building a new version, or `rebuild`
  for a model nobody reads meanwhile.

The queues are Effect's `PersistedQueue` on its SQL store. For work that
must run on exactly one instance, Effect's cluster `Singleton` is the tool —
nothing here needs it.

#### Personal data in the queues

A queued message is stored as JSON text in `effect_queue.element`, or in
`effect_queue_scheduled.element` until it is due. A command waits there with
its envelope — `actor`, `correlationId`, `causationId` and `context` — until
a worker takes it. Once done it stays as a completed row until the cleanup
prunes it (seven days with `cleanup: true`, for good without it). A
message that failed its last attempt stays, with `last_failure`, until it is
deleted by hand. Unprotected, all of that is in the clear.

A command schema and an outbox schema take the same declarations as an
event's, and `protect: encrypted()` seals each declared field under its
subject's key before the message is stored:

```ts
const RegisterCustomer = Schema.TaggedStruct("RegisterCustomer", {
	id: Schema.String,
	name: personal(Schema.String, { category: "name", subject: "id", erased: "" }),
});

const queue = yield* makeCommandQueue({
	commands: RegisterCustomer,
	protect: encrypted(),
});

// effect_queue.element:
// {"command":{"_tag":"RegisterCustomer","id":"cus-1","name":"pd1.A256GCM.…"},"actor":"clerk-1",…}

// The outbox takes the same option.
const welcomes = yield* makeOutbox({ name: "welcomes", schema: Welcome, protect: encrypted() });
```

- **Every declared field names its subject.** A message has no aggregate to
  fall back on: a field without `subject`, or with `aggregateSubject`, is
  refused when the queue is made. The subject's id is in the clear, as an
  event's is.
- **Only the command is sealed.** The envelope stays as it is: keep the
  `actor` and `context` opaque ids, as the metadata of an event.
- **Indexed by subject.** Publishing writes the message, its seal and a row
  per subject in `effect_queue_subjects`, in one transaction. `installPgQueues`
  makes the table.
- **`forget` deletes what has not been delivered.** In its transaction, it
  deletes the subject's waiting, failed and scheduled messages and its index
  rows. A failed message goes too: its `last_failure` may name what the
  command held, and a failure of a forgotten subject is not worth the risk.
  A completed message stays for the cleanup, holding ciphertext under a key
  that is gone. `verifyForgotten` reports a message still there as
  `kind: "message"`. When no event source is encrypted, tell the erasure
  the queues are: `makePgErasure({ sources, queues: { encrypted: true } })`.
- **A message whose subject is forgotten is not delivered.** A worker that
  took it before `forget` deleted it opens it after: the key is gone, so it
  is not dispatched, `onRejected` is told with `SubjectForgotten` (the
  erased values in place of the declared ones), and the message is done, not
  retried. A relay says so to `onForgotten`. Publishing one is refused with
  `SubjectForgotten`.
- **Declare a command's field as its event declares the value.** Nothing
  checks that a command declares what the events it leads to declare: a
  `decide` function maps one to the other, so no declaration can say which
  command field becomes which event field.
- **`keptApart()` is refused for a queue.** Its values would outlive the
  delivered message in the values table, which the queue's cleanup does not
  reach.
- **The idempotency table is not protected.** `command_idempotency` holds a
  key and an aggregate's id. A queued command's key is `<queue>:<message
  id>`; a caller's key is the caller's. Never derive either from a personal
  value — an email, a phone number — or it sits there in the clear.

#### Process managers: timeouts

A reaction answers with a command, which is enqueued now, or with
`{ command, after, id? }`, which is scheduled for later: due `after` the
event's `occurredAt`, so a replay lands on the same moment, and an event
that occurred long ago may be due at once. Either is written in the
transaction that advances the checkpoint, with the event's correlation id,
actor and context, and the event as its cause: a batch that fails schedules
nothing, and a rewound process schedules nothing twice.

```ts
import { processCommandId } from "@lemol/framework/distributed-pg";

layerProcessManager({
	name: "unpaid-orders",
	queue: makeCommandQueue(queueOptions),
	on: [
		react(orderSource, {
			OrderPlaced: (event) => [
				{
					command: { _tag: "CancelOrder", id: event.id, reason: "unpaid" },
					after: "30 minutes",
					// Names the timeout by the order, so a payment can find it.
					id: `unpaid:${event.id}`,
				},
			],
		}),
	],
});

// Paid in time: the timeout is withdrawn. `true` if it was still pending.
const withdrawn = yield* queue.cancel(
	processCommandId("unpaid-orders", `unpaid:${orderId}`),
);
```

- **Naming what to cancel.** A delayed command with an `id` gets
  `processCommandId(name, id)`, which is `<name>:<id>`, as its queue id;
  derive the `id` from the event, as above, and a replay names the same
  command. Without one it gets the id every command a process issues gets,
  `<name>:<eventId>:<reaction>.<position>` — the reaction's index in `on`,
  and the answer's within the handler's array — which a caller can only
  rebuild knowing the event id. A second command with a name already used
  is dropped, whether pending, moved or cancelled, until cleanup prunes it.
- **Cancelling.** `cancel` withdraws a command that is not due yet and says
  whether it did; once due and moved into the queue, it runs. It is a plain
  write: inside a transaction, it commits with it — a payment and the
  withdrawal of its timeout together.
- **Telling the two apart.** An answer without a `_tag` that has `command`
  and `after` is a delayed command; every command is tagged.
- **A delay that is not a finite duration** fails the event's batch with a
  `StorageError`, like any failing handler: `run` retries it and, with
  `deadLetterAfter`, sets the event aside.

#### Housekeeping

Idempotency keys and completed queue messages are kept until pruned. Both
prunes are safe on every instance at once, so every node may run them:

```ts
import { layerPgIdempotencyCleanup } from "@lemol/framework/monolith-pg";

const Housekeeping = Layer.mergeAll(
	// Keys older than 30 days, in batches of 1000, every hour.
	layerPgIdempotencyCleanup({ olderThan: "30 days", every: "1 hour" }),
	// Completed messages and moved or cancelled scheduled rows older than 7
	// days, every hour.
	layerPgQueues({ cleanup: { olderThan: "7 days", every: "1 hour" } }),
);
```

- **The retention has to outlast the longest redelivery.** A pruned key lets
  its command run again. The two retentions run on different clocks: a key
  ages from the start of the transaction that claimed it, a queue message
  from when it was completed, failed or last retried. So a key's retention
  has to cover everything between that start and the last time the command
  can arrive again: the handler's own time and the commit, the
  acknowledgement, the queue's `maxAttempts` across its `retrySchedule`, a
  worker's `lockExpiration` after each crash, and how long a node may be down
  with a message claimed. With the defaults, the retries alone wait 511
  seconds — nine waits doubling from one second, about eight and a half
  minutes — and each crash adds up to two minutes before the message is
  claimed again; an outage has no bound of its own. A key guarding an HTTP
  request has to outlast the client's retries. The default, 30 days, is far
  beyond the retries; choose it from the longest outage you would recover
  from by redelivery.
- **A completed message stops deduplicating once pruned.** Publishing its id
  again then enqueues it again, and its command runs again unless its key is
  still there. Keys age from an earlier moment than completed messages do,
  and the defaults — 30 days for keys, a week for messages — leave a key
  well past its message; a key retention shorter than a message's leaves a
  republished command nothing to stop it. Moved and cancelled scheduled rows
  age from when they moved or were cancelled: a cancelled command never ran
  and has no idempotency key, so re-issuing its id after pruning schedules or
  runs it again.
- **Dead letters and pending schedules are kept.** A message that failed its
  last attempt is a record of something that went wrong, not a cache; neither
  prune touches it, nor pending scheduled rows, events, snapshots or a
  subscription's dead letters. `forget` deletes a forgotten subject's: see
  [Personal data in the queues](#personal-data-in-the-queues).
- **Install first.** Both prunes start as their layer is built. Build them
  after the schema is installed, as `examples/pg-distributed` does; a round
  that finds no table logs a warning, and the next one tries again.
- `prunePgIdempotencyKeys` prunes once and resolves to how many keys went,
  for a scheduler of your own. Run it outside a transaction: each batch is
  then a statement of its own, which skips keys another pruner holds, so a
  dispatch waits on one batch at most. Inside a caller's transaction every
  batch joins it and holds its keys until it commits. An infinite
  `olderThan` keeps every key; a negative `olderThan`, a `batchSize` that
  is not a positive whole number, or an `every` that is not a finite,
  positive interval is refused with a `RangeError`.

### Rules across entities: tags and a conditional append

An aggregate's version is a consistency boundary around one entity. Some
rules have no entity to own them: a username unique across every user, a
seat on a course that a student may take only while below a limit of their
own. The [Dynamic Consistency Boundary
specification](https://dcb.events/specification/) keeps them with tags on
events and an append that fails if an event matching a query appeared after
the read the decision was made on.

```ts
import { decide } from "@lemol/framework/core";
import { makePgTaggedEventStore } from "@lemol/framework/eventstore-pg";

// Items are OR-ed; an item takes any of its types and all of its tags.
const taken = (name: string) => ({
	items: [{ types: ["UserRegistered"], tags: [`username:${name}`] }],
});

const store = yield* makePgTaggedEventStore({
	aggregateType: "Campus",
	events: CampusEventCodec,
	schemaVersion: 1,
});

const { events, position } = yield* store.query(taken(name));

if (events.length > 0) return yield* Effect.fail(usernameTaken(name));

yield* store.appendIf(
	[{ event: { _tag: "UserRegistered", id, name }, tags: [`user:${id}`, `username:${name}`] }],
	{ failIfEventsMatch: taken(name), after: position },
);
```

`decide(store, { query, initial, evolve }, choose)` from `core` does the
same in one call: it folds a state from the query's events, asks `choose`
what to append, and appends on the condition of the same query.
[`examples/pg-boundaries`](examples/pg-boundaries/main.ts) has usernames and
course seats, with their domain in
[`campus/domain.ts`](examples/campus/domain.ts).

- **A lost race fails with `AppendConditionFailed`.** The decision was made
  on a state that is gone: read again and decide again. Two appends whose
  conditions overlap serialize on a row per tag value, at READ COMMITTED and
  with no advisory lock; appends with disjoint tags do not wait for each
  other, nor do appends of the same tag with no condition on it.
- **Every item of a condition names a tag.** An item with no tag has no row
  to lock, so it is refused as a defect before anything is written. A rule
  over a type alone, such as numbering invoices, tags its events with a
  constant (`invoices`). Reads take any query; an item with types alone
  scans the log from `after`, while one with a tag starts from the tag's
  index.
- **A read's position is exact.** `store.query` and `reader.query` read
  every committed event that matches, final or not, and the position carries
  the snapshot they read under: a condition after it counts exactly the
  events the read did not see, including one that a transaction older than
  those it saw commits later.
- **Tagged events are filed under the store's `aggregateType`**, each as a
  stream of its own, so a projection reads them by it like any other. Events
  a repository writes carry no tags and can never match a condition.
- **It relies on READ COMMITTED,** Postgres's default: the check after the
  locks has to see what the writers it waited for committed.
- **The first append of a tag value creates its row,** and another append of
  the same new value waits for it to commit.

A decision can also go through the command bus, like an aggregate's:

```ts
import { decideTaggedWorkflow } from "@lemol/framework/core";

const workflows = {
	Register: decideTaggedWorkflow(
		CampusStore,
		Register,
		(command) => registration(command.id, command.username).decision,
		(taken, command) => registration(command.id, command.username).choose(taken),
	),
};
```

The bus queries the store, folds the matching events, asks `choose` what to
append, and appends it on the condition of the same query — in the
dispatch's transaction, as an aggregate append is.

- **The bus re-runs a lost race.** `conflictRetry` retries
  `AppendConditionFailed` like `ConcurrencyConflict`: each attempt reads the
  query afresh in a new transaction. Without it, a lost race fails the
  dispatch.
- **One Postgres transaction.** Build the tagged store and bus with the same
  `SqlClient` service instance. A store bound to another client, or one without
  a transaction binding, is refused before the decision is read. The tagged events, inline projections,
  transactional listeners and the idempotency key commit together. The dispatch resolves
  to the first stored event's id — an empty string when the decision
  appends nothing — and a repeated key answers with it without writing
  again.

- **A value that is personal data goes in as a pseudonym.** A tag is
  stored in the clear, in the tags table and its indexes. Tag an address
  with `pseudonyms.pseudonym("email", address)` rather than the address, and
  mark it `personalTag(tag, subject)`, so that `forget` deletes it: see
  [Pseudonyms and opaque ids](#pseudonyms-and-opaque-ids).

Reach for this when the rule's boundary is a question — "has anyone taken
this name", "how many seats does this course have left, and how many
courses does this student have" — rather than an entity. When the rule
belongs to one entity, with a lifecycle and invariants of its own, an
aggregate is still the simpler tool: it loads by id and snapshots. Either
can go through the Postgres bus, with retries, idempotency and inline
projections. The two live in one log.

## SQLite

```ts
import { makeSQLiteRepository } from "@lemol/framework/eventstore-sqlite";
import { layerSqlite } from "@lemol/framework/eventstore-sqlite/bun-sqlite";
import { makeCommandBusLayer } from "@lemol/framework/monolith-sqlite";
import {
	execute,
	makeSqliteEventStoreSchemaSql,
	makeSqliteProjector,
} from "@lemol/framework/utils-sqlite";

const Database = layerSqlite({
	dbPath: "app.db",
	schemaStatements: makeSqliteEventStoreSchemaSql(),
});
```

For an existing SQLite event store created before lifecycle support, apply
`makeSqliteLifecycleMigrationSql(eventsTable)` once, in order, as a migration
before opening the store. For D1, put the statements from
`makeD1LifecycleMigrationSql(eventsTable)` in a `wrangler d1 migrations`
file and apply it before deploying. For a Durable Object SQLite store, run
`makeSqliteLifecycleMigrationSql(eventsTable)` once against each existing
object before installing the new schema. These one-time statements add the archive
flag, live index and tombstones table; they retain event positions and
projection checkpoints. The schema helpers above are for new stores, not an
upgrade. An unupgraded store reports `LifecycleMigrationRequired` with the
migration helper to run. Do not run the upgrade twice.

`makeSqliteProjector(projection)` gives `catchUp`, `rebuild`, a polling `run`
and `inline` — a transactional listener for the command bus, so the read model
commits with the events. SQLite holds a transaction open only for a synchronous
call, so handlers there must not suspend: write through `execute` and `query`.

### Rules across entities: tags and a conditional append

```ts
import { decide } from "@lemol/framework/core";
import { makeSqliteTaggedEventStore } from "@lemol/framework/eventstore-sqlite";

const store = yield* makeSqliteTaggedEventStore({
	aggregateType: "Campus",
	events: CampusEventCodec,
	schemaVersion: 1,
});

yield* decide(store, registration(id, name).decision, (taken) =>
	taken
		? Effect.fail(usernameTaken(name))
		: Effect.succeed([
				{
					event: { _tag: "UserRegistered", id, username: name },
					tags: [`user:${id}`, `username:${name}`],
				},
			]),
);
```

The contract is the one Postgres keeps: `query` reads by
[query](https://dcb.events/specification/), `appendIf` appends only if nothing
it matches appeared after the read's position, and `decide` does both in one
call. [`examples/sqlite-boundaries`](examples/sqlite-boundaries/main.ts) wires
the campus domain that way, on either SQLite driver. The same contract runs
on `SqliteAsyncDatabase` — and on D1 — through
`makeSqliteAsyncTaggedEventStore` and `makeD1TaggedEventStore`; see below.
`makeEventTagsTableSql` creates the tags table beside the events table,
named `<events>_tags` by default so two logs in one database never share
one; `matchingGlobalSeqsSql` and `taggedConditionSql` build the query.

- **One transaction.** Synchronous SQLite has one writer: the condition's
  check and the insert commit together, so an append fails with
  `AppendConditionFailed` when an event matching its condition committed
  after its read. When each of two racing appends writes an event the
  other's condition matches, as in the username example, exactly one of
  them commits. A writer that acquires the lock within the busy timeout
  checks fresh state and fails with `AppendConditionFailed` when a matching
  event committed first. When the busy timeout expires first, it fails with
  `StorageError` (`SQLITE_BUSY`) and can retry. Inside a deferred caller
  transaction that already read an older WAL snapshot, a competing commit
  fails the write upgrade with `StorageError` (`SQLITE_BUSY_SNAPSHOT`):
  roll back the outer transaction and retry from the read position.
  Inside a caller's transaction the append otherwise runs as a savepoint
  of it, atomic with whatever else the caller does.
- **A position is the log's `global_seq`.** A query reads its position first
  and matches only up to it, so what it returns covers every event committed
  at its position, and a condition after it counts exactly the ones it did
  not see — even when another connection commits between the query's
  statements.
- **Every item of a condition names a tag**, refused as a defect before
  anything is written, as on Postgres. A query item with a tag starts from
  the tags table's `(tag, global_seq)` index instead of scanning the log;
  an item with types alone scans from `after`.
- **A log without the tags table is refused where the store is made**,
  naming `makeEventTagsTableSql`. Tagged events are filed under the store's
  `aggregateType`, each as a stream of its own; events a repository writes
  carry no tags and can never match a condition.
- **A decision goes through the bus the same way.** `decideTaggedWorkflow`
  on `makeCommandBusLayer` queries, folds, appends, projects and notifies in
  the dispatch's transaction, under the write lock the bus holds from its
  start — so no concurrent dispatch commits between the query and the
  append, and no retry schedule is needed. `choose` runs inside `runSync`,
  as any other workflow there does, so it must not suspend. A decision dispatch
  cannot start inside an existing SQLite transaction: the outer transaction
  would need to acquire the write lock before the query. Provide the same
  `SqliteDatabase` service instance to the bus and the tagged store; a missing
  or different binding is refused before the decision is read. A SQLite decision
  must be the root dispatch; it cannot be cascaded from another workflow.
- **A personal tag goes with its subject** on SQLite and D1 as on Postgres:
  `forget` deletes it in its transaction or batch, and an append of one whose
  subject is forgotten fails with `SubjectForgotten` — on D1 by a guard in the
  append's batch. See [Pseudonyms and opaque ids](#pseudonyms-and-opaque-ids).

## Cloudflare D1

```ts
import { installD1EventStore, layerD1 } from "@lemol/framework/eventstore-d1";
import { makeAsyncSQLiteRepository } from "@lemol/framework/eventstore-sqlite";
import { makeBatchCommandBusLayer } from "@lemol/framework/monolith-sqlite";
import { makeSqliteBatchProjector } from "@lemol/framework/utils-sqlite";

const app = (env: { DB: D1Database }) =>
	makeBatchCommandBusLayer({ workflows }).pipe(
		Layer.provideMerge(AccountRepositoryLive),
		Layer.provideMerge(layerD1(env.DB)),
	);
```

D1 is SQLite with no transaction to hold open; its unit of work is a batch of
statements that commit together. `layerD1` offers a binding as
`SqliteAsyncDatabase`, and everything written against that runs on it:

- **A dispatch is one batch.** `makeBatchCommandBusLayer` reads, decides, and
  commits the events of the command and of every command it cascades into,
  with the statements of its `statementHandlers`, together or not at all. Two
  writers of the same version cannot both commit: one gets
  `ConcurrencyConflict`.
- **No decision dispatch.** A decision reads before it writes, which a
  batch cannot hold atomically: `makeBatchCommandBusLayer` refuses a
  decision workflow where it is dispatched. Dispatch decisions through
  `makeCommandBusLayer` or `makePgCommandBusLayer` instead.
- **A read model behind a checkpoint, applied exactly once.**
  `makeSqliteBatchProjector(projection)` runs the same projection the SQLite
  projector does: what its handlers `execute` is collected and committed in
  one batch with the checkpoint. A batch built from a checkpoint that has
  since moved is refused whole, so concurrent requests and a cron trigger can
  all catch up at once. Handlers there can write but not read.
- **Conditional appends on tags, atomic in one batch.**
  `makeD1TaggedEventStore` keeps the contract the SQLite stores keep:
  `query` reads by [query](https://dcb.events/specification/), `appendIf`
  appends only if nothing it matches appeared after the read's position, and
  `decide` does both in one call. A read cannot be part of a batch, so the
  condition travels as guard statements first in the batch, the way a
  checkpoint moves by compare-and-swap: each inserts nothing when no event
  matches, and breaks a `NOT NULL` constraint when one does, so the batch
  is refused whole. A refused batch fails as `AppendConditionFailed` and
  writes neither events nor tags, and of concurrent batches with overlapping
  conditions exactly one commits. `examples/d1-worker` registers a username
  that way: two concurrent requests for one name commit exactly one batch.
- **A condition fits in one statement.** D1 binds at most 100 parameters to
  a statement. The guards run in bounded groups of the condition's items,
  and an item that still needs more than 100 — one item cannot be split —
  is refused as `ConditionTooLarge` before anything is written, never
  truncated. Prefer one constant tag per rule, the way the campus example's
  `username:ana` is one parameter, over a wide list of values.
- **Schema.** `installD1EventStore` creates the tables, tags beside events
  (`<events>_tags`, as `makeEventTagsTableSql` names it);
  `makeD1EventStoreSchemaSql` gives the statements for a
  `wrangler d1 migrations` file.

D1 returns every integer as a float64 and binds no `bigint`. The stores read
their own columns exactly, as text. For yours: an integer that fits is bound as
a number, and one that does not is refused instead of rounded — keep those in
a `TEXT` column.

## Cloudflare Durable Objects

```ts
import { DurableObject } from "cloudflare:workers";
import {
	installDurableObjectEventStore,
	layerDurableObject,
} from "@lemol/framework/eventstore-do";
import { makeSQLiteRepository } from "@lemol/framework/eventstore-sqlite";
import { makeCommandBusLayer } from "@lemol/framework/monolith-sqlite";
import { makeSqliteProjector } from "@lemol/framework/utils-sqlite";

export class Bank extends DurableObject {
	readonly app = BusLive.pipe(
		Layer.provideMerge(AccountRepositoryLive),
		Layer.provideMerge(Layer.effectDiscard(installDurableObjectEventStore())),
		Layer.provideMerge(layerDurableObject(this.ctx.storage)),
	);

	fetch(request: Request): Promise<Response> {
		return Effect.runPromise(handle(request).pipe(Effect.provide(this.app)));
	}
}
```

A SQLite-backed Durable Object exposes synchronous `sql.exec` and
`transactionSync`, which fits `SqliteDatabase` directly. `layerDurableObject`
provides both `SqliteDatabase` and `SqliteAsyncDatabase`, so the synchronous
repository, `makeCommandBusLayer`, `makeSqliteProjector`, and
`makeSqliteTaggedEventStore` all run inside a Durable Object unchanged:

- **One dispatch, one transaction.** `transactionSync` nests as savepoints and
  rolls back on failure, so multi-aggregate cascades, decision dispatches, and
  inline read models commit or roll back together. Open transaction state is
  shared per `storage` across all framework wrappers; open transactions through
  `SqliteDatabase.transaction` / `runSqliteTransaction` rather than nesting
  framework immediate transactions inside a raw `storage.transactionSync` or
  `storage.transaction` call (which `DurableObjectStorage` does not expose to
  the driver).
- **Projections that read before they write.** Because the transaction stays
  open, inline projection handlers can `query` current state before `execute` —
  what D1's batch-only projector cannot do. [`examples/do-worker`](examples/do-worker/worker.ts)
  shows a bank with one object per branch and an inline read-before-write
  summary projection.
- **Schema.** `installDurableObjectEventStore` creates the tables (including
  `projection_versions` for `goLive`) inside one `transactionSync`;
  `makeDurableObjectEventStoreSchemaSql` returns the schema DDL entries
  (tables, the tags table with its `CREATE INDEX IF NOT EXISTS` in one entry,
  any snapshot tables, and caller-supplied `statements`).
- **Integers.** Like D1, Durable Object SQLite returns integers as float64 and
  binds no `bigint`. The stores read their own columns as text; both inputs
  (`bigint` or integer-valued `number`) and read results outside
  `±Number.MAX_SAFE_INTEGER` are refused with `RangeError` rather than silently
  rounded (conservatively on read, since Durable Object SQLite returns both
  `INTEGER` and `REAL` as float64). Keep large integers in `TEXT` columns or
  `CAST(... AS TEXT)` when querying them.

### Choosing between D1 and Durable Objects

- **Choose a Durable Object (`eventstore-do`)** when the log naturally splits
  per tenant, room, branch, or boundary, or when you need synchronous
  transactions: inline read models that read before they write, decision
  workflows on the command bus, or versioned projections with `goLive`.
- **Choose D1 (`eventstore-d1`)** when you want one shared SQL database across
  the whole Worker with SQL queries that span everything, and batch-only
  writes (write-only projection handlers, compare-and-swap checkpoints,
  guarded tagged appends) fit the domain.

## Drivers

No module but a driver's own knows which client talks to the database, and the
drivers of one store export the same function with the same options. Changing
drivers is changing an import:

```ts
// Postgres: Effect's client, or the one built into Bun.
import { layerPg } from "@lemol/framework/eventstore-pg/effect-pg";
import { layerPg } from "@lemol/framework/eventstore-pg/bun-sql";

layerPg({ url, schema: "app", maxConnections: 10 });

// SQLite: Bun's, or the one Node and Bun both ship.
import { layerSqlite } from "@lemol/framework/eventstore-sqlite/bun-sqlite";
import { layerSqlite } from "@lemol/framework/eventstore-sqlite/node-sqlite";

layerSqlite({ dbPath: "app.db", schemaStatements });
```

| Driver | Needs | Notes |
| --- | --- | --- |
| `eventstore-pg/effect-pg` | `@effect/sql-pg` | Effect's own client; also gives the rest of an Effect application its `PgClient`. |
| `eventstore-pg/bun-sql` | nothing | Bun's built-in client. |
| `eventstore-sqlite/bun-sqlite` | nothing | Bun only. |
| `eventstore-sqlite/node-sqlite` | nothing | The module Node ships too; tested here on Bun. |
| `eventstore-d1` | a D1 binding | Asynchronous only: batches instead of transactions. |
| `eventstore-do` | `ctx.storage` | Synchronous (`SqliteDatabase`) and asynchronous (`SqliteAsyncDatabase`) on a SQLite-backed Durable Object. |
| `eventstore-libsql` | `@libsql/client` (optional peer) | Asynchronous only: a write-mode batch is the unit of work; a local `file:` URL or Turso. |

The Postgres modules are written against Effect's `SqlClient`, so any layer
that provides one works. To bring another client — `pg`, `postgres` — without
writing a `SqlClient`, implement `PgDriver`: `query`, `reserve` and, optionally,
`listen`. `layerPgDriver(driver)` builds the rest: statements, transactions,
savepoints, typed errors, notifications.

```ts
import { type PgDriver, layerPgDriver } from "@lemol/framework/eventstore-pg";

// A sketch over a pool shaped like node-postgres's.
const rows = (result) => Object.assign(result.rows, { command: result.command });

const driver: PgDriver = {
	query: (sql, params) => pool.query(sql, params).then(rows),
	reserve: async () => {
		const client = await pool.connect();

		return {
			query: (sql, params) => client.query(sql, params).then(rows),
			release: () => client.release(),
		};
	},
};

const Database = layerPgDriver(Effect.succeed(driver));
```

A driver returns `int8` as `bigint`, `timestamptz` as `Date` and `jsonb` parsed,
and the command tag of a statement if it knows it, which is how a `COMMIT`
that Postgres turned into a `ROLLBACK` is noticed. Its errors are read by
SQLSTATE, from `code` or `errno`, unless it says otherwise with
`describeError`. `test/eventstore-pg/driver.test.ts` is the suite the two
bundled drivers and a handwritten one pass. A SQLite driver implements `SqliteDatabase`
(synchronous, with transactions) or `SqliteAsyncDatabase` (asynchronous, with
batches), and proves itself with `runEventStoreContractSuite` from
`eventstore-sqlite/contract`.

## Observability

Every store records the same spans and metrics, through Effect's tracer and
`Metric`. Exporting them is the application's part: provide a tracer and a
metrics exporter — `effect/observability`'s `Otlp` or `PrometheusMetrics`, or
`@effect/opentelemetry` — and they flow; with none, they cost next to
nothing. The names are exported from `@lemol/framework/core` as `Spans`,
`SpanAttributes`, `Metrics` and `MetricAttributes`.

| Span | Attributes | Recorded by |
| --- | --- | --- |
| `CommandBus.dispatch` | `command` | every bus, around the whole dispatch and its retries |
| `CommandBus.commit` | `statement.count` | the batch bus, committing on D1 or another asynchronous SQLite |
| `Repository.load` | `aggregate.type`, `aggregate.id` | every repository |
| `Repository.append` | `aggregate.type`, `aggregate.id`, `aggregate.version`, `event.count` | every repository; `aggregate.version` is the expected one |
| `EventHandler.handle` | `event.type` | every bus, around each of its event handlers |
| `Projection.apply` | `projection`, and `event.type` or `event.count` | an inline projection: per event for Postgres's `projections` (`event.type`), per catch-up for SQLite's `projector.inline` (`event.count`) |
| `Subscription.step` | `subscription`, `event.count`, `outcome` | each batch of a subscription, projector or process manager, on every store |
| `Subscription.lag` | `subscription` | measuring a Postgres subscription's lag |
| `EventStoreReader.readAll`, `.readStream`, `.lag`, `.horizonBlocker` | `event.count` on `readAll` | the Postgres reader |
| `Outbox.deliver` | `queue`, `message.id`, `message.attempts` | each delivery from an outbox; the command queue's `CommandQueue.work` sits inside it |

| Metric | Kind | Split by | What it says |
| --- | --- | --- | --- |
| `framework_events_appended` | counter | `aggregate_type` | Events committed by a bus, counted once the dispatch commits. A dispatch that joins a caller's transaction is not counted: whether it commits is the caller's. |
| `framework_dispatch_conflicts` | counter | `command` | Dispatch attempts that lost a race for an aggregate's next version. |
| `framework_dispatch_retries` | counter | `command` | Attempts run again after a conflict (`conflictRetry`, Postgres). |
| `framework_subscription_events_handled` | counter | `subscription` | Events a consumer behind a checkpoint handled and committed. An inline projector's are not counted: they commit with the dispatch. |
| `framework_subscription_batches_failed` | counter | `subscription` | Batches that failed; nothing a failed batch did is kept. |
| `framework_subscription_dead_letters` | counter | `subscription` | Events a Postgres subscription parked. |
| `framework_subscription_parked_aggregates` | counter | `subscription` | Aggregates a Postgres subscription parked. |
| `framework_subscription_lag_seconds` | gauge | `subscription` | Age of the first event a Postgres subscription has not handled; 0 when caught up. |
| `framework_horizon_age_seconds` | gauge | — | How long the oldest open transaction that has written has been open; 0 when none is. |
| `framework_queue_depth` | gauge | `queue` | Messages of a Postgres queue not done yet. |

The gauges are sampled: a running Postgres subscription measures its lag and
the horizon every `sampleInterval` (five seconds), and a running relay counts
its queue as often. `subscription.lag`, `reader.horizonBlocker` and
`outbox.depth` measure on demand and set the same gauges.

A stalled consumer reads off these. `events_handled` not moving with
`batches_failed` rising: a handler is failing, and the log says which event.
`events_handled` not moving, nothing failing, `lag_seconds` rising with
`horizon_age_seconds`: an open transaction is holding the log back — see the
caveat below. `lag_seconds` rising alone: the consumer is not keeping up, or
not running.

An exporter of spans or logs is one more place personal data is sent:
`Repository.load` and `Repository.append` attach `aggregate.id` to every span
(which is personal data whenever an id is a natural key such as an email
address), and consumer logs carry failure text unless `failureText: "safe"` is
set. Configure `aggregateId` once, on a store's layer (`layerPg`, `layerSqlite`,
`layerD1`, `layerDurableObject`):

```ts
const Store = layerPg({
	url: databaseUrl,
	aggregateId: "hashed",
	// Optional: supply a key to correlate hashes across processes or restarts.
	aggregateIdKey: Redacted.make(process.env.TRACE_ID_KEY!),
});
```

- **`"plain"`** (the default) records the aggregate id as-is on spans and
  parking log lines.
- **`"hashed"`** records a keyed HMAC-SHA256 hex digest instead of the raw id,
  so spans for one aggregate still correlate through a trace without exposing
  the id. Without `aggregateIdKey`, a random 32-byte key is generated once per
  store layer, when the layer function is called: building that same layer
  again keeps it, and calling the function again makes a new one.
- **`"omit"`** omits `aggregate.id` from spans and parking log lines.

The policy belongs to the store, not to whatever is in context when a span
starts: the layer binds it to the store's own `SqlClient` or
`SqliteDatabase`, and a repository or a consumer takes it from there when it
is built. So `Layer.provide` keeps it as well as `Layer.provideMerge` does,
and two stores in one runtime each apply their own. The key is copied when the
layer is built: filling or zeroing the array afterwards changes no hash. A
database built by hand, with no layer, is `"plain"` unless
`bindAggregateIdFormatter(db, makeAggregateIdFormatter(options))` binds one to
it before its repositories are made. `examples/sqlite-tracing` runs a hashed
store and an omitting one side by side.

### What holds the log back

```ts
const reader = yield* makePgEventStoreReader();

// Nothing open that has written: undefined. Otherwise, who the log waits for.
const blocker = yield* reader.horizonBlocker;
// { transactionId: 812n, pid: 4242, age: 42 seconds,
//   state: "idle in transaction", application: "psql", database: "app", user: "ops" }

const status = yield* projector.lag;
// { behind: 42 seconds, settled: false }
```

`horizonBlocker` reads `pg_stat_activity`, so it sees what the role may:
without `pg_read_all_stats` another role's sessions are hidden. When events
are held back by a transaction older than every session in sight, it names
that transaction by id alone, with how long this reader has seen it hold the
horizon. `describeBlocker(blocker)` puts it in a sentence. `settled` is false
only when the consumer's next unhandled event (the first one its filter takes)
is held back by an open transaction: a transaction that began writing later
committed it, and it waits behind the open one. A subscription's `run` warns,
naming what it waits for, once it has been behind and unsettled for
`unsettledWarningAfter` (thirty seconds), and again as often for as long as
that lasts.

## Requirements and caveats

- **Bun** 1.4, **Postgres** 14 or later (developed against 16).
- `effect` is an exact peer dependency. `@effect/sql-pg` is an optional exact
  peer, needed only for `eventstore-pg/effect-pg`; everything else depends on
  Effect's `SqlClient` interface.
  Effect marks its SQL and persistence modules unstable: expect to move with
  them on an `effect` upgrade, which is why both peers are pinned exactly.
- **Long transactions delay consumers.** The reader's horizon is the oldest
  open transaction that has written anything, in the whole cluster — every
  database on the server, not only this one. A migration or a forgotten
  `BEGIN` that stays open holds every subscription back until it ends. Nothing
  is lost; it is latency. Keep write transactions short and set
  `idle_in_transaction_session_timeout`. When it happens,
  `reader.horizonBlocker` names the transaction and the
  `framework_horizon_age_seconds` gauge shows its age: see
  [What holds the log back](#what-holds-the-log-back).
- **The log belongs to its cluster.** It is ordered by the cluster's
  transaction counter. Physical backups, streaming replicas and `pg_upgrade`
  keep that counter; `pg_dump`/restore and logical replication do not. If the
  counter of the new cluster is behind the log, new events would sort before
  old ones and never reach consumers, so `installPgEventStore` refuses to
  start. Move the counter past the log first (`pg_resetwal
  --next-transaction-id` on the stopped cluster).
- **A write can conflict without a version race.** A transaction that wrote
  something before loading an aggregate — an idempotency key, a cascaded
  command's parent — is refused with `ConcurrencyConflict` if a newer
  transaction committed to that aggregate in between, because the log is
  ordered by transaction and its event would be filed out of order. Set
  `conflictRetry`; the retry runs in a newer transaction.
- **A dispatch inside a transaction joins it.** From a subscription's handler,
  for instance: it is not retried on conflict — the batch is — and its
  post-commit listeners run before the outer commit. To act on events once
  they are final, use a process manager.
- Without notifications — `layerPg({ notifications: false })`, or a driver
  that cannot `listen` — consumers poll (`pollInterval`, one second by
  default). `LISTEN` needs a direct connection, not a transaction-mode pooler.
- **JSON goes in as text.** Bind `JSON.stringify(value)` and cast
  `::text::jsonb`: drivers disagree on what a string bound to a `jsonb`
  parameter means, and this is the one form they all read the same way.
- `command_idempotency` and completed queue rows grow until pruned: see
  [Housekeeping](#housekeeping).

## Development

`bun run check` runs lint, typecheck, tests and boundaries. The Postgres suites
use `postgres://localhost:5432/fw`, each in a schema of its own, and are
skipped when it is unreachable; set `FRAMEWORK_PG_URL` to point elsewhere, and
then an unreachable database is a failure. They run on Effect's client;
`bun run test:pg:bun` runs them again on Bun's. The D1 suites run on a real
local D1, through Miniflare. The examples are run as tests too.

## Install from Git

Releases are tagged `framework@<version>`:

```sh
bun add "git+ssh://git@github.com/lemol/framework.git#framework@0.3.0"
```

`0.3.0` renames `@lemol/framework/monolith` to
`@lemol/framework/monolith-sqlite`.

### Upgrading past 0.3.0

A Postgres store made by 0.3.0 lacks what later subscriptions, projectors
and tagged events read. An application that installs its schema at startup runs
`installPgEventStore` and then `installPgSubscriptions`, as before, and they
add it, keeping every row. One that writes its own migrations adds five new
ones, and runs them before deploying; a migration that already ran is not
run again, so editing an old one changes nothing. `installPgCommandBus` adds
an index on `command_idempotency (created_at)`, which the pruner reads by;
with migrations of your own, `makePgIdempotencyTableSql` is a sixth. On a
large table, building it holds up dispatches until it is done: create it
first with `CREATE INDEX CONCURRENTLY command_idempotency_created_at_idx ON
command_idempotency (created_at)`, and the migration finds it there, under
any name. A concurrent build that fails leaves an invalid index behind:
drop it with `DROP INDEX CONCURRENTLY` and build again. The migration does
not count an invalid index, and builds a valid one beside it.

- `makePgEventTagsTableSql`: the tags of events, and a row to lock per tag
  value (`events_tags`, `events_tag_locks`). Without them a tagged store's
  `query` and `appendIf`, and `reader.query`, fail; nothing else reads them.
- `makePgCheckpointsTableSql`: the checkpoints' new columns (`paused`,
  `failures`, `last_error`, `filter`, `closed`). Without them a subscription
  fails where it is made, recording its filter, and so does the listing.
- `makePgProjectionVersionsTableSql`: `projection_versions`, which a
  projector for a version after the first fails without, where it is made.
- `makePgParkedAggregatesTableSql`: `subscription_parked_aggregates`.
  Without it every subscription, projector and process manager is refused
  where it is made, and `listPgSubscriptions` fails, with a message naming
  the table and all of the above. It is checked first, so a store missing
  everything gets that message, except from a later version's projector,
  which needs `projection_versions` before it makes its subscription.
- `makePgArchiveMigrationSql`: the events' `archived` flag, the partial
  live index, and the tombstones table (`events_tombstones`). Without the
  flag, every default-filter log read fails — `readAll`, and `lag`,
  `backlog`, subscriptions, projectors and listing counts through it — as
  does `archive`; opted-in reads, `readStream`, `query`, `load` and the
  writers do not touch the flag. Without the marker table, `load`,
  `save`/`append`, `archive` and `tombstone` fail on the marker check or
  guard, while `readAll`, `readStream`, `query` and tagged appends keep
  working.
