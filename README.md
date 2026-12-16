# @lemol/framework

Domain-free building blocks for DDD, event sourcing and CQRS in TypeScript on
Bun, built on [Effect](https://effect.website). The same domain code runs on a
single SQLite file, on Cloudflare D1 or Durable Objects, and on a fleet of processes sharing
Postgres: what changes is the wiring. [`examples/`](examples/README.md) has
one small bank running each way.

## Agent skill

```sh
npx skills add https://github.com/lemol/framework --skill lemol-framework
```

Alternatively, copy `node_modules/@lemol/framework/skills/lemol-framework`
into `.agents/skills/`, `.claude/skills/`, or both.

## Personal data skill

`skills/personal-data` is for an agent working in an application that uses
the framework: from undeclared event schemas and a rule's text to a preset
of its own. It declares fields (`personal`/`notPersonal` with whose each
field is), sorts the rule into settings the framework has, code the
application adds, and what is met by nothing here, then writes the preset
with `definePreset`, applies it with `layerPrivacy`, and works through the
check at start. Add it to an agent the same way:

```sh
npx skills add https://github.com/lemol/framework --skill personal-data
```

Alternatively, copy `node_modules/@lemol/framework/skills/personal-data`
into `.agents/skills/`, `.claude/skills/`, or both. Copy it from the
repository at the tag the application installed, so the skill matches the
API it describes.

## Public subpaths

| Subpath | What it holds |
| --- | --- |
| `@lemol/framework/core` | Aggregates, workflows, events, the `CommandBus` contract, projection definitions, queries over tagged events and `decide`. No store. |
| `@lemol/framework/eventstore-sqlite` | Event store, snapshots, reader and checkpoints on SQLite. |
| `@lemol/framework/eventstore-sqlite/bun-sqlite` | Driver: `bun:sqlite`. |
| `@lemol/framework/eventstore-sqlite/node-sqlite` | Driver: `node:sqlite`, which Node and Bun both ship. |
| `@lemol/framework/eventstore-sqlite/sql-js` | Driver: sql.js, SQLite compiled to WebAssembly. A database in memory, in a browser too. |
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
| `@lemol/framework/inspect` | A system as data: `describeSystem` (what the code declares), `buildRecording` (what a run did, personal values masked), the decisions a model was seen to make, both as Mermaid text, and `inspectHandler`, an HTTP endpoint over a running system: read-only, unless the application passes it actions. No store. |
| `@lemol/framework/inspect-sqlite` | `exportRecording`: a recording read from a SQLite store and the tables beside it. |
| `@lemol/framework/inspect-pg` | `exportRecording`: the same from Postgres, with queued messages, parked aggregates and dead letters. |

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

## Seeing a system

A system built from these parts can be read back as data. `describeSystem`
takes the definitions the application already has — sources, workflows,
projections, the policy — and returns what they declare: commands and their
fields, events, which fields are personal and whose, what reads what, and
what is left open, such as a read model over personal data with no `forget`.
It runs nothing and needs no store.

```ts
import { describeSystem, toMermaid } from "@lemol/framework/inspect";

const description = describeSystem({
	name: "bank",
	sources: [accountSource],
	workflows: accountWorkflows(AccountRepository),
	projections: [{ projection: balances, runs: "inline" }],
});

console.log(toMermaid(description));
```

This is the bank of the examples, as that text. A command is drawn to an
event only where something saw it store one, and the edge says what: a
`specify` spec, a recording, or `exploreDecisions`, which tries commands
against the pure rules. `Transfer` goes through a workflow of its own, so
nothing here saw what it stores and it is drawn to its aggregate, which is
all the code declares.

<!-- bank-model:start -->
```mermaid
flowchart LR
  subgraph commands["Commands"]
    c_OpenAccount(["OpenAccount"])
    c_Deposit(["Deposit"])
    c_Withdraw(["Withdraw"])
    c_CloseAccount(["CloseAccount"])
    c_Transfer(["Transfer"])
  end
  subgraph a_Account["Account"]
    e_Account_AccountOpened["AccountOpened<br><i>name</i>"]
    e_Account_Deposited["Deposited"]
    e_Account_Withdrawn["Withdrawn"]
    e_Account_AccountClosed["AccountClosed"]
  end
  c_OpenAccount -- "explored" --> e_Account_AccountOpened
  c_Deposit -- "explored" --> e_Account_Deposited
  c_Withdraw -- "explored" --> e_Account_Withdrawn
  c_CloseAccount -- "explored" --> e_Account_AccountClosed
  c_Transfer --> a_Account
  class e_Account_AccountOpened personal
```
<!-- bank-model:end -->

A run is read back the same way. `exportRecording`, from
`@lemol/framework/inspect-sqlite` or `@lemol/framework/inspect-pg`, reads
the log and the tables beside it into one journal: events with the state
and phase each left, refusals, privacy operations, tombstones, seals and
each consumer's position. Values at declared personal paths are replaced by
their category and their state — in the clear, sealed, kept apart, erased —
unless the export names a reader, which leaves a row in the access record.
An event of a source the export was not given is told with all of its
payload withheld.

A store too large to tell whole is told in part. `scope` names the streams
to hold, how many of the latest events, or both, and the recording says
which part it is and where the whole log stood:

```ts
exportRecording({
	system: "bank",
	sources: [accountSource],
	models: { Account: accountModel },
	scope: { streams: [{ aggregateType: "Account", aggregateId: "ana" }] },
});
// or the 200 latest events: scope: { last: 200 }
```

A stream the latest events join midway is read from its start, so the
state and phase of each event told are right. A marker that forgot a
subject is read wherever it is, so an erased value reads as erased. Beside
part of a log, a subject's requests, accesses and destroyed key are told
when a told event holds a value of theirs, and a tombstone or rewrite when
the scope's streams name its stream; consumers, seals and queued messages
are the store's own and are told whole.

Each event told carries the state its aggregate was left in, which for a
large aggregate is most of the recording. `states: false` folds each stream
for its phase and tells no state.

Both are plain JSON, with a schema (`decodeBundle`). `apps/inspector` draws
them: the model, a catalog, a privacy map, each aggregate's decisions by
phase, the log beside a core of its strata, conversations, streams version
by version, subjects, integrity and operations. `bun run inspect
bundle.json` serves it on this machine over a bundle, a directory of them or
a running system's address, and `bun run --cwd apps/inspector page` builds a
system and the inspector as one page, which runs in a browser with no server
behind it. See its README; the examples write the bundles it ships with.

A running system answers the same two things over HTTP. `inspectHandler`
takes the description and an effect that exports the recording, and returns
a `fetch` handler to mount beside the application's own routes:

```ts
import { inspectHandler } from "@lemol/framework/inspect";
import { exportRecording } from "@lemol/framework/inspect-sqlite";

const inspect = inspectHandler(
	{
		description,
		recording: exportRecording({ system: "bank", sources: [accountSource] }),
	},
	runtime, // a ManagedRuntime over the application's layers
	{ basePath: "/_inspect" },
);
```

It answers `GET /description`, `GET /recording` (with `?after=N`, only what
a reader who holds the log through position `N` has yet to see),
`GET /bundle`, and `GET /stream`, server-sent events that say when the
recording has moved. It only reads: every other method is refused, a failure
of the store answers 500 with no detail, and no other origin may read unless
`allowOrigin` names one. It applies no authentication of its own — mount it
where only those who may read the system's data can reach it. The inspector
follows such an address with `INSPECT_LIVE`;
[`examples/sqlite-live`](examples/sqlite-live/main.ts) runs one.

Given `actions`, the same handler lets a caller act. An action is a name
and an effect the application wrote, so a dispatch goes through the
application's bus and an erasure through its erasure service; the handler
has no way into the store of its own.

```ts
import { defineAction, dispatchAction } from "@lemol/framework/inspect";

const inspect = inspectHandler(system, runtime, {
	actions: {
		dispatch: dispatchAction({
			commands: AccountCommand,
			dispatch: (command) => bus.dispatch(command),
			// Asked with `dryRun`: what it would decide, storing nothing.
			tryCommand: (command) => decideOverLoaded(command),
		}),
		forget: defineAction({
			label: "Forget a subject",
			input: Schema.Struct({ subject: Schema.String, reason: Schema.String }),
			run: ({ subject, reason }) => erasure.forget(subject, { reason }),
		}),
	},
});
```

`GET /actions` lists them with the fields each asks for, read from its
schema; `POST /actions/<name>` with `{ input, dryRun }` answers `done` with
a result, `refused` with the failure's tag, or `invalid`. A `POST` must be
JSON and, from a browser, come from the handler's own origin or the one
`allowOrigin` names. There are none unless they are passed, and whoever can
reach the handler can ask for every one: pass them for a playground, a store
in memory, not for one that matters.
[`examples/sqlite-playground`](examples/sqlite-playground/main.ts) is one,
and `toSpecText` writes a path taken through it as a `specify` spec.

## Testing a domain

`decide` and `evolve` are pure, so a domain's rules need no store to be
tested. `@lemol/framework/testing` imports nothing but `core`, and depends on
no test runner: a spec that does not hold throws, and any runner reports it.

```ts
import { specify, storedEvents } from "@lemol/framework/testing";

// `initial` and `evolve` come with a repository's config; add `decide`.
const account = specify({ ...accountRepositoryConfig, decide }, "acc-1");

account
	.given([AccountOpened.make({ id: "acc-1" })])
	.when(Deposit.make({ id: "acc-1", amount: 10n }))
	.thenEmits([Deposited.make({ id: "acc-1", amount: 10n })]);

account
	.given([])
	.when(Deposit.make({ id: "acc-1", amount: 10n }))
	.thenFails({ _tag: "AccountNotOpen", id: "acc-1" });
```

`AccountOpened.make` is the constructor `Schema.TaggedStruct` gives every
event and command: it fills in `_tag`, checks the value against the schema and
throws when it does not hold. What it returns is a plain object, equal to the
literal `{ _tag: "AccountOpened", id: "acc-1" }`, so the two can be mixed. A
refusal declared as a plain type has no constructor and stays a literal.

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
	AccountOpened.make({ id: "acc-1" }),
	Deposited.make({ id: "acc-1", amount: 10n }),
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

Declare fields with `personal` and choose protection, erasure, retention and access
recording for your application. `definePolicy` and `checkPolicy` help check the
wiring at startup. The [personal data guide](docs/personal-data.md) maps
obligations to capabilities and explains the application's responsibilities.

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
schedule](docs/personal-data.md#ending-data-on-a-schedule)), `tombstone` changes nothing and fails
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
- **`keptApart()` keeps a message's values out of the queue.** Install and
  provide `layerPgKeptValues()` as for events. Publishing writes the declared
  values to `personal_values`, owned by the message (`message:<queue>:<id>`),
  in the publish's transaction, and the message holds references to them; a
  rolled-back publish leaves no row, and a second publish of a kept id writes
  none. Delivery reads the values back.
- **A kept-apart message's values go on completion, not at cleanup.** The
  transaction that marks a message completed deletes its rows, as does the
  one that cancels a scheduled message; the completed row the cleanup prunes
  later holds only references. A failed message keeps its values, as it keeps
  its `last_failure`, until the message goes. A `PersistedQueue.layerCleanup`
  given `failedTimeToLive` deletes them by owner in the transaction that
  prunes the message, in whatever process it runs: the store reads the table
  `layerPgQueues({ keptValuesTable })` names, `personal_values` by default.
  `forget` deletes the subject's waiting, scheduled and failed messages and,
  with each, every row it owns, another subject's too. Deleting a message by
  hand leaves its rows, to delete by its owner.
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
  [Pseudonyms and opaque ids](docs/personal-data.md#pseudonyms-and-opaque-ids).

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
  append's batch. See [Pseudonyms and opaque ids](docs/personal-data.md#pseudonyms-and-opaque-ids).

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

// SQLite as WebAssembly, where there is no file: a browser, for one.
import { layerSqlite } from "@lemol/framework/eventstore-sqlite/sql-js";

layerSqlite({ dbPath: ":memory:", schemaStatements });
```

| Driver | Needs | Notes |
| --- | --- | --- |
| `eventstore-pg/effect-pg` | `@effect/sql-pg` | Effect's own client; also gives the rest of an Effect application its `PgClient`. |
| `eventstore-pg/bun-sql` | nothing | Bun's built-in client. |
| `eventstore-sqlite/bun-sqlite` | nothing | Bun only. |
| `eventstore-sqlite/node-sqlite` | nothing | The module Node ships too; tested here on Bun. |
| `eventstore-sqlite/sql-js` | `sql.js` (optional peer) | SQLite compiled to WebAssembly: runs in a browser, and here on Bun. In memory only, so `dbPath` is `":memory:"` and a file is refused. A browser says where the WebAssembly is with `sqlJs`, which is what `initSqlJs` takes. Its build of SQLite has FTS4 and no FTS5. |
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

## In a browser

The SQLite modules, `privacy` and `integrity` run in a page: a store in
memory on `eventstore-sqlite/sql-js`, fields sealed and seals signed as on a
server. What changes is where the cryptography comes from, and the package
chooses by itself:

| Where | Cryptography | Needs |
| --- | --- | --- |
| Bun, Node, a Worker with `nodejs_compat` | `node:crypto` | nothing |
| A bundle built for a browser | JavaScript alone, from the @noble libraries | `@noble/hashes`, `@noble/ciphers`, `@noble/curves` (optional peers) |

Both are synchronous, so a synchronous store seals and opens inside its
transaction in a page too: `defaultFieldCipher()` and `layerLocalKeyWrap` are
the same calls. Each reads what the other wrote: the same AES-256-GCM
layout, the same PEM keys (PKCS8 and SPKI), the same pseudonyms and seal
signatures. The choice is a condition on `#crypto` in `package.json`: a
bundler that sets `browser` gets the second, one that sets `workerd` keeps
the first, and `pure-crypto` asks for the second anywhere, which is how it
is tested on Bun:

```sh
bun build page.ts --target browser         # JavaScript alone
bun --conditions=pure-crypto server.ts     # the same, on a server
```

A page says where the WebAssembly of sql.js is:

```ts
import { layerSqlite } from "@lemol/framework/eventstore-sqlite/sql-js";

layerSqlite({
	dbPath: ":memory:",
	schemaStatements,
	sqlJs: { locateFile: (file) => `/assets/${file}` },
});
```

Neither implementation is a validated cryptographic module, and a key in a
page is in the hands of whoever opens it: this is for a playground and for
data that belongs to the person at the browser.

## Observability

Every store records the same spans and metrics, through Effect's tracer and
`Metric`. Exporting them is the application's part: provide a tracer and a
metrics exporter — `effect/observability`'s `Otlp` or `PrometheusMetrics`, or
`@effect/opentelemetry` — and they flow; with none, they cost next to
nothing. The names are exported from `@lemol/framework/core` as `Spans`,
`SpanAttributes`, `Metrics` and `MetricAttributes`.

| Span | Attributes | Recorded by |
| --- | --- | --- |
| `CommandBus.dispatch` | `command`, `correlation.id`, `event.count` | every bus, around the whole dispatch and its retries; `correlation.id` is the one its events carry, `event.count` how many it stored, cascades included (0 for a repeat) |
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
  Effect's `SqlClient` interface. `@libsql/client`, `sql.js` and the three
  `@noble` libraries are optional exact peers too, each needed only by the
  driver or the browser build that names it.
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
`bun run test:crypto:pure` runs the privacy and integrity suites again on
the cryptography a browser gets.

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
