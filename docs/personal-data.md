# Personal data obligations

The following capability helps implement parts of these obligations. The
application must assess which obligations apply and implement the remaining work.

<!-- capabilities -->
| Obligation | Capability | Application responsibility |
| --- | --- | --- |
| GDPR Art. 5 | `personal`, `notPersonal`, `definePolicy`, `checkPolicy`, `policyFindings`, `policyRuleFindings`, `describePersonalData` | Choose purposes, lawful basis, accuracy and retention; keep the inventory current. |
| GDPR Art. 15, 20; CCPA know | `exportEventsOf`, `accesses` | Verify the requester, assemble all systems and supply a usable response. |
| GDPR Art. 16; CCPA correct | `correct` | Decide and propagate corrections to every copy and recipient. |
| GDPR Art. 17; CCPA delete | `forget`, `encrypted`, `keptApart` | Verify requests, decide exceptions and remove other copies and backups on their schedule. |
| GDPR Art. 18, 21 | `restrict`, `liftRestriction` | Decide objections and ensure all processing respects restrictions. |
| GDPR Art. 19 | `correct`, `forget`, `restrict` | Notify recipients of correction, erasure or restriction where required and tell the subject about recipients on request. |
| GDPR Art. 25 | `checkPolicy`, `encrypted`, `keptApart` | Design defaults, access controls and data minimisation across the application. |
| GDPR Art. 30 | `describePersonalData` | Maintain the complete record of processing, purposes, recipients and transfers. |
| GDPR Art. 32 | `encrypted`, `keptApart`, `rewrapSubjectKeys` | Operate access controls, secure key custody, recovery and testing. |
| GDPR Art. 33–34 | `accesses` | Detect, assess and notify breaches and affected people. |
| HIPAA 164.312 | `encrypted`, `withAccess`, `recordAccess` | Implement access control, authentication, transmission security and audit review. |
| HIPAA 164.316 | `describePersonalData` | Maintain policies, procedures and documentation. |
| HIPAA 164.524 | `exportEventsOf` | Verify identity and provide access across designated record sets. |
| HIPAA 164.526 | `correct` | Handle amendment requests, append or link amendments to affected records, and notify recipients. Encrypted sources cannot be corrected in place; `correct` replaces kept-apart values. |
| HIPAA 164.528 | `accesses`, `recordAccess` | Identify and record actual reportable disclosures, including recipients and details, even when a protected read was logged. |
| PCI DSS 3 | `definePolicy`, `checkPolicy`, `encrypted` | Forbid card-verification data after authorization under 3.3.1; encryption does not permit its retention. Control keys and retention. |
| PCI DSS 10 | `withAccess`, `recordAccess` | Collect, protect, review and retain audit logs across systems. |
| GDPR, HIPAA and PCI DSS: presets | `gdpr`, `hipaa`, `pciDss`, `definePreset`, `combine`, `PresetConflict`, `layerPrivacy`, `describePrivacy`, `PrivacySettings`, `unprotected`, `isAsStrict`, `presetSettingValue`, `claimPrivacyStores`, `releasePrivacyStores`, `refuseOutsidePrivacy`, `consumerUnderPrivacy`, `projectionUnderPrivacy`, `bindConsumerPrivacy`, `consumerPrivacyOf`, `checkConsumerPrivacy` | Choose the regimes that apply, decide where two disagree, and meet what each regime asks that no setting provides. A preset serves the clauses it names, and certifies nothing. |
| Protection reference operations | `keptValuePrefix`, `KeptValues`, `SyncKeptValues`, `BatchKeptValues`, `snapshotOwner`, `messageOwnerPrefix`, `messageOwner`, `parseMessageOwner`, `slotOf`, `formatKeptReference`, `parseKeptReference`, `isKeptApartProtection`, `hasKeptReference` | Operate the value store and protect its references and copies, including queued message values. |
| GDPR Art. 5 and 30: declaration and inventory | `PersonalDeclarationError`, `personalAnnotationKey`, `notPersonalAnnotationKey`, `knownPersonalCategories`, `specialPersonalCategories`, `aggregateSubject`, `isAggregateSubject`, `classifyPersonalCategory`, `isSpecialPersonalCategory`, `resolvePersonalLabel`, `personalFields`, `declaredPersonalFields`, `undeclaredFields`, `checkSourceSubject`, `warnUnretainedSources` | Declare fields accurately and maintain a complete inventory. |
| HIPAA 164.312: read scope | `ReadScope`, `readingAs`, `readingFor`, `AccessCall`, `oneAccessCall`, `accessKey`, `accessNotDeclared`, `isAccessNotDeclared` | Authenticate callers and supply accurate purpose and identity. |
| GDPR Art. 5: retention | `isScopedSourceRetention`, `parseRetentionDuration`, `addRetentionDuration`, `validateRetentionRule`, `validateCategoryRetentionRules`, `validateSourceRetention`, `resolveRetentionRule`, `resolveRetentionAnchor`, `evaluateRetention`, `evaluateRetentionNow` | Choose lawful retention periods and apply them across all stores. |
| HIPAA 164.312 and 164.528: access records | `AccessSink`, `CurrentReader`, `AccessLog`, `makeAccessLog`, `layerAccessLog`, `matchesAccessQuery`, `layerMemoryAccessSink`, `currentAccessLog`, `provideCallerAccess` | Record external accesses and review and retain audit records. |
| GDPR Art. 32: key management | `subjectKeyForgotten`, `SubjectKeys`, `SyncSubjectKeys`, `BatchSubjectKeys`, `KeyDestroyNotifications`, `layerLocalDestroyNotifications`, `layerSubjectKeys` | Protect and rotate keys and govern copies and backups. |
| GDPR Art. 25: pseudonyms | `Pseudonyms`, `makePseudonyms`, `pseudonymKeyId`, `wrapPseudonymKey`, `layerPseudonyms` | Protect pseudonym keys and assess linkability. |
| GDPR Art. 5 and 17: retention and erasure | `retentionActor`, `retentionForgetOptions`, `deferredForgetOptions`, `toRetentionBatchSize`, `makeRetentionPlans`, `retentionCutoff`, `makeRetentionKeptUntil`, `dueRetentionActions`, `makeRetentionSweeper`, `forgetOrDefer`, `layerRetentionSweeper` | Configure and run sweeps, holds and downstream deletion. |
| GDPR Art. 15 and 20: subject export | `encodeExportEvent`, `notCoveredProjections` | Verify requests and include data held outside these sources. |
| Privacy operations and configuration | `AccessLog`, `AccessSink`, `BatchKeptValues`, `BatchSubjectKeys`, `CurrentReader`, `DEFAULT_LEDGER_TABLE`, `EscapesTooDeep`, `FieldCipherError`, `InvalidForgetScenario`, `KeptValues`, `KeyDestroyNotifications`, `KeyWrap`, `KeyWrapError`, `MAX_ESCAPE_DEPTH`, `PseudonymKeyError`, `Pseudonyms`, `SubjectKeyStore`, `SubjectKeys`, `SubjectNotForgotten`, `SyncKeptValues`, `SyncSubjectKeys`, `accesses`, `adoptStoredEvent`, `appendAll`, `assertForgotten`, `associatedDataOf`, `bytesJson`, `cellText`, `checkForgotten`, `correctedMarker`, `correctionTarget`, `coverageFingerprint`, `coverageOf`, `currentAccessLog`, `currentPayload`, `declaredLocations`, `declaresEventFields`, `declaresFields`, `defaultFieldCipher`, `deferredForgetOptions`, `dueRetentionActions`, `encodeExportEvent`, `encrypted`, `eraseLocations`, `erasureRequestOf`, `eventRemainder`, `eventsProblems`, `exportEventsOf`, `findInRow`, `findInText`, `forgetOrDefer`, `forgottenMarker`, `formatKeptReference`, `formatProtectedValue`, `fromBase64Url`, `hasKeptReference`, `holdPlacedMarker`, `holdReleasedMarker`, `holdStreamOf`, `inlineCorrectFailed`, `inlineForgetFailed`, `isKeptApartProtection`, `isSyncFieldCipher`, `isWritableKeyId`, `jsonBytes`, `keepsRecordsWhole`, `keptApart`, `keptValuePrefix`, `keyGoneSubjects`, `layerAccessLog`, `layerLocalDestroyNotifications`, `layerLocalKeyWrap`, `layerMemoryAccessSink`, `layerMemorySubjectKeyStore`, `layerPseudonyms`, `layerRetentionSweeper`, `layerSubjectKeys`, `makeAccessLog`, `makePseudonyms`, `makeRetentionKeptUntil`, `makeRetentionPlans`, `makeRetentionSweeper`, `matchesAccessQuery`, `nodeFieldCipher`, `notCoveredProjections`, `parseKeptReference`, `parseProtectedValue`, `protectedValuePrefix`, `provideCallerAccess`, `pseudonymKeyId`, `reapplyReason`, `recordAccess`, `redactPayload`, `redactRunName`, `redactStoredEvent`, `refuseUnprotectedSources`, `remainingProblems`, `restrictedMarker`, `restrictionLiftedMarker`, `retentionActor`, `retentionCutoff`, `retentionForgetOptions`, `rewrapSubjectKeys`, `rowKey`, `scrubCoverage`, `scrubPayload`, `scrubRunName`, `selectTables`, `setLocationsAside`, `slotOf`, `snapshotCodecs`, `snapshotOwner`, `snapshotRemainder`, `splitProtected`, `storedEventRemainder`, `storedEventSubjects`, `subjectKeyForgotten`, `textSegment`, `toBase64Url`, `toRetentionBatchSize`, `uncoveredIndex`, `uncoveredTypes`, `webCryptoFieldCipher`, `withAccess`, `wrapPseudonymKey`, `adoptPgProtection`, `redactPgEvent`, `PolicyViolation` | Configure, operate and assess these capabilities for the application. |
| Store-specific privacy operations | `DEFAULT_KEPT_VALUES_TABLE`, `DEFAULT_RETENTION_HOLDS_TABLE`, `DEFAULT_SUBJECT_ACCESS_TABLE`, `DEFAULT_SUBJECT_KEYS_TABLE`, `DEFAULT_SUBJECT_RESTRICTIONS_TABLE`, `findPgValues`, `installPgErasure`, `installPgKeptValues`, `installPgSubjectAccess`, `installPgSubjectKeys`, `layerPgAccessLog`, `layerPgAccessSink`, `layerPgKeptValues`, `layerPgKeyDestroyNotifications`, `layerPgSubjectKeyStore`, `layerPgSubjectKeys`, `makePgAccessSink`, `makePgErasure`, `makePgErasureLedgerSql`, `makePgKeptValuesTableSql`, `makePgRetentionHoldsTableSql`, `makePgSubjectAccessTableSql`, `makePgSubjectIndex`, `makePgSubjectKeyStore`, `makePgSubjectKeysTableSql`, `makePgSubjectRestrictionsTableSql`, `makePgSubjectsCoverageSql`, `subjectsCoverageTableName`, `SqliteSubjectKeyChanged`, `findSqliteAsyncValues`, `findSqliteValues`, `installSqliteAsyncErasure`, `installSqliteAsyncKeptValues`, `installSqliteAsyncSubjectAccess`, `installSqliteAsyncSubjectKeys`, `installSqliteErasure`, `installSqliteKeptValues`, `installSqliteSubjectAccess`, `installSqliteSubjectKeys`, `isGone`, `latestSql`, `layerSqliteAccessLog`, `layerSqliteAsyncAccessLog`, `layerSqliteAsyncKeptValues`, `layerSqliteAsyncSubjectKeyStore`, `layerSqliteAsyncSubjectKeys`, `layerSqliteKeptValues`, `layerSqliteSubjectKeyStore`, `layerSqliteSubjectKeys`, `makeSqliteAccessSink`, `makeSqliteAsyncAccessSink`, `makeSqliteAsyncErasure`, `makeSqliteAsyncSubjectIndex`, `makeSqliteErasure`, `makeSqliteErasureLedgerSql`, `makeSqliteErasureLedgerUpgrade`, `makeSqliteKeptValuesTableSql`, `makeSqliteKeyAccess`, `makeSqliteRetentionHoldsTableSql`, `makeSqliteSubjectAccessTableSql`, `makeSqliteSubjectIndex`, `makeSqliteSubjectKeysIndexSql`, `makeSqliteSubjectKeysTableSql`, `makeSqliteSubjectRestrictionsTableSql`, `makeSqliteSubjectsCoverageSql`, `prepareSqliteBatchKey`, `rowOf`, `sqliteSubjectsCoverageTableName`, `tableOf`, `adoptSqliteAsyncProtection`, `adoptSqliteProtection`, `redactSqliteAsyncEvent`, `redactSqliteEvent` | Configure and operate the corresponding database stores and their retention. |
<!-- capabilities -->

## Checking a policy at startup

Write the categories and rules for the application, then run the check before
accepting work. A finding fails the Effect; these examples stop startup in all
environments. Supply the same sources, snapshots, consumers, access and erasure
options the application actually uses. An omitted component cannot be checked.

```ts
const policy = definePolicy({
  categories: {
    name: { protection: "either" },
    health: { protection: "encrypted", reads: "recorded" },
    "card-verification": { forbidden: true },
  },
});

yield* checkPolicy(policy, { sources, projections, queues, access, erasure: { sources } });
```

`strict: true` also requires a personal or non-personal declaration for each
eligible field. The check inspects source event and snapshot schemas, and the
consumer options supplied to it; it does not discover command schemas in a
queue. Declare and assess those separately. `describePersonalData` reports
fields and their status against the same policy.

## Presets

A preset is what a regime asks of the framework, written down once: each
setting with the clause it serves, as a plain value that can be read, printed
and compared. `gdpr()`, `hipaa({ keepAtLeast })` and `pciDss()` are written
with `definePreset`, the same function an application writes a regime of its
own with.

```ts
import { checkPolicy, combine, definePreset } from "@lemol/framework/core";
import { gdpr, pciDss } from "@lemol/framework/privacy";

const preset = combine(gdpr({ retention }), pciDss());

preset.settings;
// [{ setting: "protection", value: ["encrypted", "kept-apart"],
//    preset: "gdpr", from: "preset", clause: "GDPR Art. 32(1)(a)" }, …]

yield* checkPolicy(preset.policy, { sources, projections, queues, access, erasure: { sources } });
```

Each preset has a page listing every setting it turns on, the clause each
serves, its options, what it refuses at start, and what the regime asks that
no setting can provide: [`gdpr()`](presets/gdpr.md),
[`hipaa({ keepAtLeast })`](presets/hipaa.md) and
[`pciDss()`](presets/pci-dss.md). `examples/pg-gdpr`, `examples/pg-hipaa`
and `examples/pg-pci` wire each with one `layerPrivacy` call and check what
it turned on. That call reaches every part but the erasure, which does not
yet take a source's protection from the preset: `pg-gdpr` installs its
erasure with the retention and makes it with the protection and the
retention, and `pg-hipaa` installs and makes it with the protection.

`combine` takes the stricter of two settings. Where two presets ask for
opposite things, such as erasure on request against erasure deferred, it
throws `PresetConflict` naming the setting until the application decides which
holds for which category:
`combine(gdpr(), hipaa({ keepAtLeast }), { decide: { erasure: { health: "deferred" } } })`.

PCI DSS requires PAN to be unreadable wherever stored. Keeping it apart alone
does not achieve that, and a protection named `keyed-hash` must hash the entire
PAN with appropriate key management. Safe failure text helps limit display;
these settings alone do not establish compliance. HIPAA’s documentation
retention period does not set the medical record minimum; the caller supplies
that period, and deferral is a framework choice.

### Putting a preset in force

`layerPrivacy(preset)` is one line of wiring. Every repository, snapshot and
tagged store built under it — Postgres on either driver, SQLite, D1, libSQL
and Durable Objects — takes its protection and its retention rule from the
preset where its config states none, and is held to the preset when it is
built.

```ts
import { combine } from "@lemol/framework/core";
import { layerPg, makePgRepository } from "@lemol/framework/eventstore-pg";
import {
	describePrivacy,
	gdpr,
	keptApart,
	layerPrivacy,
	pciDss,
} from "@lemol/framework/privacy";
import { layerPgKeptValues, layerPgSubjectKeys } from "@lemol/framework/privacy-pg";

const Privacy = layerPrivacy(combine(gdpr({ retention }), pciDss())).pipe(
	Layer.provide(layerPgSubjectKeys().pipe(Layer.provideMerge(KeyWrapLive))),
);

// Customer keeps its values apart, which the preset allows: its own setting.
const CustomerRepositoryLive = Layer.effect(
	CustomerRepository,
	makePgRepository({ ...customerSource, protect: keptApart() }),
);

const App = CustomerRepositoryLive.pipe(
	// Everything above takes its settings from here.
	Layer.provideMerge(Privacy),
	Layer.provideMerge(layerPgKeptValues()),
	Layer.provideMerge(layerPg({ url: databaseUrl })),
);

yield* describePrivacy();
// [{ setting: "protection", value: ["encrypted", "kept-apart"], preset: "gdpr",
//    from: "preset", clause: "GDPR Art. 32(1)(a)" }, …,
//  { setting: "retention.rule", value: retention, preset: "gdpr",
//    from: "option", clause: "GDPR Art. 5(1)(e)" }, …,
//  { setting: "protection", value: "kept-apart", preset: "gdpr + pciDss",
//    from: "override", place: "Customer", clause: "GDPR Art. 32(1)(a)" }]
```

The protection it turns on is `encrypted()`, with the keys the layer is given:
`SubjectKeys`, and `SyncSubjectKeys` for synchronous SQLite or
`BatchSubjectKeys` for the asynchronous stores, which `layerSqliteSubjectKeys`
and `layerSqliteAsyncSubjectKeys` provide beside it. A source that keeps its
values apart says so with its own `protect: keptApart()`.

A setting given at one place wins where it is as strict as the preset's, and
`describePrivacy` lists it by its place once the place is built; a place
refused at start is listed nowhere. A place that weakens what the preset
sets — `protect: unprotected()`, a protection the preset does not accept, a
retention rule other than the preset's or under its minimum — or that stores
a forbidden category in any schema, fails at start with `PolicyViolation`:
each finding names the source, the path and the clause. A source that states
a retention rule for some categories keeps the preset's for the rest, and a
source that declares no field takes no retention from the preset. Only a
consumer's failure text, aggregate ids in spans and export may be weakened,
and only with a reason on record, which `describePrivacy` lists; a value the
setting does not take is refused, reason or not. With no `layerPrivacy`,
nothing changes.

Consumers read the preset too: projectors and subscriptions on Postgres and
SQLite, batch projectors, outbox relays, command workers, process managers
and the inline projections of a command bus. Each takes the preset in force
when it is built and keeps it for every run, wherever the run is called
from. It registers there, and a projection over a declared source with no
`forget` hook, where the preset requires one, fails with a `forget.hook`
finding. A projection's source that states no protection of its own reads
through a reader of every form the preset accepts for it, on the
consumer's face (the synchronous one on SQLite), so a handler is given the
values as they were written. Under `gdpr()` that is `encrypted()` and
`keptApart()`: each stored value says which it is (`pd1.A256GCM.`,
`pv1.KEPT.`), so a consumer reads what its repository wrote whichever of
the two it chose, whether the consumer is built before that repository or
on a node where none is built. A kept value is read through the
`KeptValues` where the consumer runs (`SyncKeptValues` on synchronous
SQLite); a consumer with none fails the read, naming it, and never hands the
reference on. A page of kept values is one lookup of the values table. A
reference counts only in a field the source declares, in the shape the
event was written in: the reader reads before the upcasters, so it brings a
copy of an older payload to the current shape to find where a declared
field was, and a field that has moved since is still read. A string typed
into a field nothing declares is read as an encrypted source reads it.

A form the layer cannot open on the consumer's face, such as `encrypted()`
on synchronous SQLite with no `SyncSubjectKeys`, is left to the read: a
value stored in it fails there, naming what to provide. The consumer is
refused when it is built only where it could read nothing, where the layer
can open none of the forms on its face, or where a repository under the
same preset was built first with a form the consumer cannot open: one the
repository took from the preset that the layer lacks keys for on the
consumer's face, or a protection of the application's own. Then the consumer
states that `protect` in its source, or the layer is given the keys. A
consumer built before such a repository, or apart from it, cannot know it,
and the guide does not pretend it can.

Failure text stays an option of `run`, `relay` and `work`, and is checked
when the consumer starts, before anything is delivered: a consumer of a
declared source that gives none takes the preset's; one as strict is listed
as an override at its place; `"full"`, or a formatter of the application's
own, under a preset that asks for `"safe"`, needs `failureTextReason` beside
it and otherwise dies with `PolicyViolation` naming the place, `failureText`
and the clause. What a run gives is judged whole, and replaces what an
earlier run of the same consumer listed, so a consumer started again with
the preset's defaults lists none; a consumer whose scope closes is listed no
more. Each consumer is held by itself, not by its name: two at one place,
such as an old instance and its replacement, each keep what they set until
each closes, and every lane of a partitioned projector is one consumer. The
`layer…` helpers that run a consumer check before they fork it, so the layer
fails at start. A source a consumer knows by its aggregate type alone, which
no repository under its own `layerPrivacy` has built — a consumer on a node
of its own — is held as declared, and so is a subscription with no filter.
One that a repository there has built is held as that repository declares
it, and asked again whenever a source is built under the preset: a
subscription asks before each batch and before it reports a failure, so a
version of the source that comes to declare a field is held to the preset
from the next batch, whether the subscription is started again or running.

Aggregate ids in spans and log lines follow the same rule for repositories
and consumers of declared sources. A mode the store's options leave to the
default yields to the preset's where that asks for more, keyed once per
`layerPrivacy`. A mode they state (`aggregateId`) is the place's own
setting: it is kept, listed as an override, and, weaker than the preset's,
needs `aggregateIdReason` beside it, or the repository or consumer is
refused when it is built or started.

A preset's own `rules` run over every source built under it so far, the one
being built with them, so a rule over the whole application refuses the
source that breaks it; a finding keeps the clause its rule gives. A rule
that asks for a source to be present answers at the first source built, so
write rules about what is there. Each source built runs the rules over all
before it, so the check grows with the square of the number of sources: a
few hundred cost milliseconds, a few thousand seconds.

A source built outside `layerPrivacy` takes nothing from it. Where it is
built on a database handle the preset is in force for — one `layerPrivacy`
is built with, or one a source under it is built on — and declares a field,
it is refused at start with an `outside-preset` finding for each field,
whichever of the two is built first; a repository constructed directly with
`new SQLiteRepository` or `new AsyncSQLiteRepository` is held the same way.
Each lasts only as long as what made it. The preset is in force for a handle
until the `layerPrivacy` that put it there is released: a run with no
`layerPrivacy` after that, on the same handle, builds as it always did. A
source built outside the preset is remembered until the scope it was built
in closes — the layer that builds it — so a seed or migration run that has
finished does not refuse the application that starts after it; one built
with no scope at all, such as a repository constructed directly, is held
only to the preset in force when it is built. A source on a handle the
preset never sees, such as a second connection pool, is not caught: give
`layerPrivacy` the database layer the stores use.

A preset written outside the package combines settings the framework's parts
already read, and checks what it likes at start with its own `rules`. A
behaviour no part has, such as a new state of a subject or a new place data is
kept, is a change to the framework, not a preset. `examples/pg-own-preset`
writes one, `provincialHealth`, with its own name, categories, clauses and a
rule that health data stays in the chart, combines it with `gdpr()`, decides
where the two disagree, and is refused at start by its own rule.

What such a preset cannot do, beyond a new behaviour:

- Give a setting a meaning. A setting name is one of the framework's, and a
  part reads it as the framework defines it; a rule may check something no
  setting names, and only at start, over the sources and fields it is given.
- Apply a protection by itself other than `encrypted()`. A preset that accepts
  `kept-apart`, or a name of the application's own, accepts it where a
  source states it. A source with no `protect` of its own takes `encrypted()`
  only where the preset accepts `encrypted` for every field it declares;
  where it does not, as for a category that accepts only `kept-apart`, the
  source is refused when it is built, naming each field.
- Give one source two protections. A source is protected one way, so
  categories that ask for different ones, such as `encrypted` for health data
  and `kept-apart` for a card number, are held in different sources.
- Reach a part the preset does not reach. `makePgErasure` and
  `makeSqliteErasure` are given each source with the protection its
  repository took: they do not yet take it from the preset.

A preset changes with the package: when a rule changes, the preset changes in
a release that says so.

## Choosing protection

`encrypted()` seals declared values in the event payload under per-subject keys.
Choose it when the event log should retain protected values and destroying a key
is an appropriate part of erasure. `keptApart()` stores values separately and
leaves references in events. Choose it when values need independent correction
or deletion. Both require protecting snapshots, consumers and other copies.

## Responsibilities outside the framework

The application and operator decide lawful basis and consent, verify who asks,
provide notices, and make processor agreements. They own backups and their
retention, read models and logs they write, data sent elsewhere, and key
custody. They must propagate requests to those places and account for legal
holds and applicable exceptions. A policy check sees only the wiring supplied
to it; it does not inspect all infrastructure or make legal decisions.

## Explaining a destroyed key

For an auditor, destruction marks the subject key destroyed and removes live wrapped key bytes from the configured store. Unwrapped keys may remain in live caches until invalidated or expired; recoverable copies and backups must also expire or be destroyed before they cease to permit recovery. It does not erase ciphertext, copies of keys, backups,
plaintext in logs or read models, or data sent elsewhere. Evidence requires
operational records of destruction, key custody, backup expiry and downstream
handling; the framework alone cannot establish those facts.

## Reference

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

[`examples/pg-kept-apart`](../examples/pg-kept-apart/main.ts) runs the customers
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

[`examples/pg-forget`](../examples/pg-forget/main.ts) stores two customers'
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

The shipped `layerLocalKeyWrap` wraps keys with AES-256-GCM, via `node:crypto`
on a server and in JavaScript alone in a browser,
under a 32-byte key from `Config.redacted`, binding each wrapped key to its
`(keyId, version)` as associated data so a row cannot be transplanted onto
another subject. Cryptographic module status depends on the deployed module and its configuration.

`KeyWrap` is the seam where a cryptographic module, HSM or managed KMS (AWS KMS,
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
for reviewing protected reads. The application must identify and record actual reportable disclosures and their recipients and details; a read record alone does not establish a disclosure accounting.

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
[A tamper-evident log](../README.md#a-tamper-evident-log).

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
queues](../README.md#personal-data-in-the-queues)), and closes the request in the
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
  supports evidence only for the configured stores and indexed fields it checks; it does not establish erasure elsewhere.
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

[`examples/pg-retention`](../examples/pg-retention/main.ts) runs three
customers on a test clock: one past the rule and swept, one who asks early
and is deferred then erased, and one held, refused, and erased once the hold
is released.

### Pseudonyms and opaque ids

Encryption covers a payload's fields. It does not cover what has to stay
findable: a tag such as an email address that a [conditional
append](../README.md#rules-across-entities-tags-and-a-conditional-append) keeps unique,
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

[`examples/pg-forget`](../examples/pg-forget/main.ts) keeps an address unique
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
  log](../README.md#a-tamper-evident-log), `verifyLog` joins `event_rewrites` and reports a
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

[`examples/pg-adopt`](../examples/pg-adopt/main.ts) writes a customer log and
snapshots in the clear, adopts `encrypted()` in bounded batches while a writer
keeps dispatching, checks that the events table held names before and holds
none after and that the read model rebuilt from the rewritten log matches what
it held before, redacts a card number pasted into a free-text note, and forgets
a customer whose events predated protection.
