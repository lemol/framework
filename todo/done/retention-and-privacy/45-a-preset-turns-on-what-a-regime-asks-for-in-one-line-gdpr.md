---
title: "A preset turns on what a regime asks for in one line: gdpr(), hipaa(),
  pciDss()"
depends_on: [44, 42, 36]
group: Retention and privacy
completed_at: 2026-12-11T23:10:29Z
outcome: completed
---
**Why.** Every part before this is opt-in, one setting at a time: a protection on each repository, safe failure text on each consumer, a hook on each projection, a retention rule on each source, recording of reads, sealing of the log. A team that has to meet a regime should not have to know that list, and should not be able to leave one item off by accident. It wants to say which regime and get the combination: one declaration that turns the settings on, and holds the application to them at start.

**What to build.**
- **A preset is a function that answers with settings,** as a plain value that can be read, printed and compared: `gdpr(options)`, `hipaa(options)`, `pciDss(options)`. Each entry carries the clause it serves.
- **`definePreset` is exported,** and is how each of the three is written. `gdpr`, `hipaa` and `pciDss` use nothing an application cannot: a regime the framework has never heard of is a preset written in the application, with its own name, its own categories, its own clauses and its own rules, and `layerPrivacy`, `combine` and `describePrivacy` treat it as they treat the three.
- **One place to apply it.** `layerPrivacy(preset)` in the application's wiring. Every repository, snapshot, tagged store, queue, subscription, projector and process manager built under it takes its defaults from it; `forget`, the sweeper and the recording of reads do the same. A setting given at one of those places still wins, where the preset allows it to.
- **What each sets:**
  - `gdpr()`: every declared field protected, encrypted unless a source says kept apart; safe failure text and hashed aggregate ids in spans for consumers of declared sources; a `forget` hook required of their projections; erasure allowed, and scrubbed; a retention rule required of every declared source; export on.
  - `hipaa({ keepAtLeast })`: health data encrypted; reads recorded, and refused without a declared reader; emergency access always recorded; safe failure text; the minimum retention it is given; a request to erase is refused or deferred, and correction is a new event; a dispatch has to name its actor; the log sealed.
  - `pciDss()`: card numbers always protected — encrypted, kept apart or as a keyed hash, which contribute to requirement 3.5.1 but require additional controls; security codes and track data forbidden in any schema; reads recorded and kept twelve months; safe failure text; the log sealed.
- **Options are the regime's own choices,** not the framework's: `gdpr({ scrub, retention })`, `hipaa({ keepAtLeast, emergencyPurposes })`, `pciDss({ cardCategories })`.
- **Combining.** `combine(gdpr(), pciDss())` takes the stricter of two settings. Where two regimes ask for opposite things — erase on request, never erase — it does not pick: it fails where it is called, naming the setting, until the application says which holds for which category.
- **Held to it.** A preset carries its policy. `layerPrivacy` runs the policy check when the layers are built, so an override that weakens the preset, or a source wired outside it, is reported with the source, the path and the clause.
- **`describePrivacy()`** answers with the settings in force and where each came from: the preset, an option, or an override at one place.
- An application that provides no `layerPrivacy` behaves exactly as it does without this task.

**Decide first.**
- How a preset reaches the places it sets. A service those places read their defaults from means one line of wiring, and its tag has to live in `core`, since the event stores do not import `privacy`. A value passed to each place is explicit and is the list of places all over again.
- Which settings an override may weaken with a reason on record, and which it may not at all.
- Whether `pciDss()` offers a keyed hash of a card number, which needs the pseudonyms task, or only encryption and keeping apart.
- How a preset changes when a rule does: with the package's version and a note in the changelog, or by a date in its name.
- What a preset written outside the package cannot do, said plainly in the docs: it combines settings the framework's parts already read, and checks what it likes. A behaviour no part has — a new state of a subject, a new place data is kept — is a change to the framework.
- The words. A preset is called by its regime because it serves that regime's clauses; nothing says an application that uses it is compliant.

Record the choices in this task before building.

**Decided.**
- **Consumer runtime options.** Failure text stays at its existing run, relay or work option. Under `PrivacySettings`, it is checked before delivery, defaults to the preset, and is recorded through `override`; a weaker value needs a reason. Span ids are no run option: they are the store's `aggregateId` and `aggregateIdReason`, held as the span-ids bullet below says. Consumer registration and the projection forget-hook check happen at construction. Without a preset, behavior is unchanged.
- `hipaa` takes its minimum retention as a required option, `hipaa({ keepAtLeast })`, and does not compile without it. There is no one right period: six years is HIPAA's rule for documentation, and a medical record's is set by state law, so the preset supplies none.
- `gdpr()` scrubs by default: under it a `forget` also overwrites the subject's stored values, after its transaction, in batches. `gdpr({ scrub: false })` turns that off and leaves the ciphertext with its key destroyed. `forget` with no preset does not scrub unless asked.
- **How a preset reaches the places it sets: a service.** `PrivacySettings`, a tag in `core` (the event stores, `utils-*`, `distributed-pg` and the buses import `core`, never `privacy`), is read with `Effect.serviceOption` by each place when it is built. Absent, every place does what it does today, so an application without `layerPrivacy` is unchanged. `layerPrivacy(preset)` lives in `privacy`, because the protection it turns on (`encrypted()`) needs `SubjectKeys`, which the application provides under it. A value passed to each place is not offered: it is the list of places again.
- **Where the pieces live.** `definePreset`, `combine`, the `Preset` value and its errors are in `core` (`src/core/preset.ts`): a preset is plain data and a policy, and `core` already holds the policy. `gdpr`, `hipaa` and `pciDss` are in `privacy` (`src/privacy/presets.ts`) and import only `@lemol/framework/core`'s public `definePreset`, so a test can build `gdpr` again from the public subpath and compare.
- **A preset's value.** `{ _tag: "Preset", name, settings, rules, policy }`. `settings` is a flat, frozen list of entries `{ setting, category?, value, preset, from, clause? }`: `setting` is a dotted name (`protection`, `failure-text`, `reads`, `retention.required`, `retention.minimum`, `retention.rule`, `erasure`, `forbidden`, `special`, `strict`, `spans.aggregate-id`, `forget.hook`, `forget.scrub`, `export`, `reads.reader`, `reads.emergency`, `reads.keep`, `correction`, `dispatch.actor`, `log`); `category` is absent for an entry that holds for every declared category or for the whole application; `preset` names the preset it came from; `from` is `preset`, `option` (the caller chose it) or `decision` (an application's decision in `combine`), and later `override`. `policy` is the `definePolicy` value the settings imply, the preset's own `rules` included, so `checkPolicy` holds a model to a preset as it holds it to any policy. A protection is a list of the names that satisfy it, the first being the one `layerPrivacy` applies: `either` reads as `["encrypted", "kept-apart"]`.
- **The policy gains two forms for presets.** A category's `protection` may be a list of names, any of which satisfies it (`pciDss` takes `encrypted`, `kept-apart` or `keyed-hash`), and a policy may state `declared`, the entry a declared category with no entry of its own is held to, instead of being reported `unknown-category` (`gdpr` asks for protection of every declared field whatever its category).
- **Combining.** Per setting and category, the stricter of two values: a protection is the names both accept, in the first preset's order; `safe` over `full`; `recorded` over `unrecorded`; `required` over `optional`; `true` over `false`; the longer minimum when comparable (otherwise an explicit decision); `omit` over `hashed` over `plain` for aggregate ids in spans; `sealed` over `unsealed`; the union of emergency purposes; `forbidden` over anything a category states. A category's own entry and the every-declared entry are merged the same way when the policy is made. Two protections with no name in common, two different erasures (`allowed` against `deferred` or `never`), two different retention rules and two different corrections are not ordered: `combine` throws `PresetConflict` where it is called, naming the setting, the category and the presets, until the application decides it with `combine(a, b, { decide: { erasure: { health: "deferred", "*": "allowed" } } })`; `"*"` is every declared category and the whole application, and a decision's entries read `from: "decision"`. Equal values keep the first preset's entry and add the second's clause after it.
- **Overrides.** A setting given at one place wins when it is as strict as the preset's or stricter. It may weaken the preset only for settings that serve how the application is observed and not what it stores, and only with a reason on record: a consumer's failure text, aggregate ids in spans, and export. Nothing may weaken a protection, a forbidden category, a retention requirement or minimum, an erasure of `deferred` or `never`, recorded reads and their reader, emergency recording, the actor on a dispatch, or sealing; an override that tries is a finding at start, naming the source, the path and the clause. (Built in the slices that wire the places; recorded here so they read it.)
- **`pciDss()` offers a keyed hash.** The pseudonyms task (35) is done: its keyed hash already serves tags and ids. A card number's field is satisfied by `encrypted`, `kept-apart` or a protection named `keyed-hash`; the framework ships no payload transform of that name, so an application that wants one names its own, and the policy checks it by name as it checks any.
- **A preset changes with the package.** When a rule changes, the preset changes in a release, its version and a line in the changelog say so; a preset carries no date in its name. An application that must hold to an older reading pins the version or writes the old one with `definePreset`.
- **What a preset written outside the package cannot do.** It combines settings the framework's parts already read and adds checks of its own at start. A behaviour no part has — a new state of a subject, a new place data is kept, a new kind of protection the stores apply — is a change to the framework. The guide says so in those words.
- **The words.** A preset is called by its regime because it serves that regime's clauses, and each entry names one. Nothing — names, docs, `describePrivacy` — says an application that uses one is compliant.
- **How a place reads the preset (layer-stores).** Each repository, tagged store and snapshot is built through `underPrivacy(config, { store, face })` in `core`: with no `PrivacySettings` it hands the config back (less an `unprotected()`), so nothing changes; under one, a place that states no `protect` and no `payload` takes, where its declared fields ask for protection, the first name every field's category accepts, in the preset's order, that the layer can apply — `layerPrivacy` applies `encrypted` only, so `kept-apart` is the place's own `protect: keptApart()`. The preset's protection is bound for the store's face (`transform`, `syncTransform`, `batchTransform`) there. `layerPrivacy` captures `SubjectKeys`, and `SyncSubjectKeys` and `BatchSubjectKeys` where it is given them; its type still asks only `SubjectKeys`, and a store whose face needs a key service it was not given is refused when it is built, naming the source, the preset and the service.
- **Retention per declared category.** A source takes, for each category it declares, its own rule where it states one and the preset's (the category's, else every declared one's) otherwise; a source that declares nothing takes nothing from the preset. A rule of its own that differs from the preset's is refused: `retention.rule` is exact, as `combine` holds it. The minimum is checked against the rule in force, inherited or stated; a category with no rule at all is the required-rule check, held where the erasure wiring is built.
- **A place that breaks the preset dies with `PolicyViolation`** when it is built, as the stores' other wiring refusals are defects: the makers keep their error channels, so an application with no `layerPrivacy` sees no type change. Each finding carries the `clause` its setting serves. At the place the framework's checks run the schema's rules (undeclared field, unknown and forbidden category, protection) and retention as above; reads, erasure, failure text and a missing required rule need wiring the place does not have, and are held where that wiring is built (`consumers`, `erasure-access`). The preset's own rules run separately (`policyRuleFindings`), over every source built under the preset with the one being built, and their findings keep their own rule names and clauses.
- **A source built outside the preset is refused at start.** A layer graph cannot make a sibling read a service, so the stores' database handle is the meeting point: `layerPrivacy` claims every service it is built with, a place under it claims its handle, and a source built with no preset on a claimed handle — through a maker or `new SQLiteRepository` / `new AsyncSQLiteRepository` — is refused with an `outside-preset` finding per declared field; one built first, in a scope still open, is refused when the handle is claimed. Both last as long as what made them: a claim is released with its `layerPrivacy` (a finalizer), and a note of an outside source with the scope it was built in; a source built with no scope is held only to the claim in force then. So a finished seed run does not refuse a later application, and a later run with no `layerPrivacy` builds as before. A source on a handle the preset never sees is not caught; the guide says so.
- **A place is recorded once it is built.** The source and its overrides are recorded only after every check passed and its protection is bound, one per aggregate type, so a refused or retried place is listed nowhere and `describePrivacy` lists what is in force.
- **`unprotected()`** is a place's explicit word for no protection: with no preset it stores what no `protect` stores; under one it is an override, refused wherever the preset asks for protection.
- **Overrides are recorded through `PrivacySettings.override`**, `{ setting, category?, place, schema?, path?, value, reason? }`: a value the setting does not take is refused first (`presetSettingValue`), reason or not; as strict as the preset (`isAsStrict`, the order `combine` uses) is recorded; failure text, spans and export weakened with a reason that has words in it are recorded with it; anything else is a finding at the setting's path. `describePrivacy()` lists the preset's settings, then each accepted override with `from: "override"`, its `place` and the clauses of the categories it touches.
- **Readers under the default protection.** A projection or reader over a source that took `encrypted()` from the preset reads through a protection only if its source states one; making projectors and subscriptions take the preset's protection is the `consumers` slice's.
- **How a consumer holds the preset (consumers).** Each consumer is built through `consumerUnderPrivacy` or, over a projection, `projectionUnderPrivacy` in `core`: it reads `PrivacySettings` once, when it is built, registers there (the forget-hook check), and keeps that preset for every run, so a run called where no preset is in context is held to it all the same. A projection's source that states no `protect` and no `payload` is rebuilt over the protection the preset would give its repository (`readerProtection`), bound for the consumer's face — the synchronous one for the SQLite projector, the effectful one elsewhere — so a handler is given the values as written. That protection is a reader of every form the preset accepts that the layer knows (`PrivacyProtections.read`): `encrypted` with the layer's keys and `kept-apart` through the `KeptValues` where the consumer runs, told apart by each value's prefix (`pd1.A256GCM.`, `pv1.KEPT.`), so the consumer reads what was written whether it is built before the repository, after it, or on a node of its own. A kept reference counts only in a field declared in the shape the event was written in: the reader runs before the upcasters, so it brings a copy of an older payload up through the source's upcasters (`ProtectionTarget.schemaVersion`, `upcasters`, which a projection gives) to find it, and a string typed into an undeclared field is read as encrypted. Read where no `KeptValues` is provided, a kept reference fails the read and is never handed on; a page goes to each form's decoder in one call, on both faces. A form the layer lacks the key service for on the consumer's face is not bound and fails at the read, naming the service. A consumer is refused at build only where it could read nothing: where the layer can open none of the accepted forms on its face, or a repository under the same preset was built first with a form the consumer cannot open — one it states that the reader does not know, or one it took from the preset that the layer lacks keys for on the consumer's face. One built before such a repository, or apart from it, cannot know it. Overrides are kept by the kind of their place, source or consumer, so a consumer named like an aggregate type never clears that source's, and a consumer's by the consumer itself, so two at one place each keep theirs; the lanes of a partitioned projector share one handle (`PgProjectorOptions.privacy`). The metadata is not a public config field: a subscription takes the handle `projectionUnderPrivacy` made (`privacy`), which only registering makes.
- **Sources a consumer cannot see.** A source given by its aggregate type alone that no repository under the consumer's own `layerPrivacy` has built — a consumer on a node of its own — is held as declared in every category, and so is a consumer with no sources (a subscription with no filter). A projection's source tells its declaration itself, so it is held as it declares. The categories of an events schema are walked once per schema and subject, and cached by that object. One a repository there has built is held as it declares, and that can change: `PrivacySettings.revision()` moves with every source built, a consumer's cached answer holds only while it stands, and a subscription asks again before each batch and before it reports a failure, so a restart with the same options and a run that is open both see a source that has come to declare a field.
- **Run-time settings are judged whole.** A run's failure text and span ids are judged together (`PrivacySettings.replace`, given the consumer as `owner`); one refused records nothing; once all pass they replace what that consumer listed for those settings, so a consumer started again with the preset's defaults lists none, and another at the same place keeps its own. A consumer built in a scope is taken out of force, with its overrides, when the scope closes. A `layer…` helper checks the same handle before it forks the run (`checkConsumerPrivacy`), and the run finds the same options judged.
- **Span ids: stated or left to the default.** A store whose options leave `aggregateId` to the default yields to the preset's `spans.aggregate-id` for repositories and consumers of declared sources. One whose options state it has set it: the mode is kept and held as an override at the repository or consumer, which a weaker one passes only with `aggregateIdReason` from the same options. A repository binds the mode it settled on, so its load and append spans, the workflow's and both buses' carry it.

**Tests first.**
- Under `layerPrivacy(gdpr())` and nothing else: a declared field is stored encrypted, a parked aggregate's error holds no value, `forget` works and leaves no ciphertext of the subject in the events table, and a projection with no `forget` hook is refused at start.
- Under `gdpr({ scrub: false })`, `forget` leaves the stored events as they were.
- Under `hipaa({ keepAtLeast })`: a load outside `withAccess` fails, one inside it is recorded, a dispatch without an actor is refused, and `forget` inside the minimum answers that it is deferred or refused. `hipaa()` with no period does not compile.
- Under `pciDss()`: a schema with a security code is refused at start, and a card number is readable in no row of the events table.
- An override that turns protection off for a source under `gdpr()` fails at start, naming the source and the clause.
- `combine(gdpr(), hipaa({ keepAtLeast }))` fails on erasure until the application decides it per category, and then passes.
- `gdpr` built again in a test from the public subpaths alone gives the same settings as the one shipped.
- A preset written in the test, with a category and a rule of its own, is applied, combined with `gdpr()`, refused at start when its rule fails, and listed by `describePrivacy` under its own name.
- With no `layerPrivacy`, every existing test passes unchanged.
- On both Postgres drivers, on SQLite and on D1.

**Example.** The shape intended; names may change in the building.

```ts
const Privacy = layerPrivacy(
	combine(
		gdpr({ retention: { after: "3 years", from: "last-event" } }),
		pciDss(),
	),
).pipe(Layer.provide(Keys));

const App = makePgCommandBusLayer({ workflows, projections: [customers] }).pipe(
	Layer.provideMerge(CustomerRepositoryLive),
	// Everything above takes its settings from here.
	Layer.provideMerge(Privacy),
	Layer.provideMerge(layerPg({ url: databaseUrl })),
);

yield* describePrivacy();
// [{ setting: "protection", value: "encrypted", from: "gdpr", clause: "GDPR Art. 32(1)(a)" },
//  { setting: "forget.scrub", value: true, from: "gdpr" },
//  { setting: "retention", value: { after: "3 years", from: "last-event" }, from: "option" },
//  { setting: "card-verification", value: "forbidden", from: "pciDss", clause: "PCI DSS 3.3.1" }, …]
```

A regime of the application's own is the same call the three are made with:

```ts
// Written in the application; the framework knows nothing of it.
const provincialHealth = (options: { readonly keepAtLeast: Duration.Input }) =>
	definePreset({
		name: "provincial-health",
		categories: {
			health: {
				protection: "encrypted",
				reads: "recorded",
				retention: { minimum: options.keepAtLeast },
				clause: "s. 12(1)",
			},
			"health-card-number": { protection: "kept-apart", clause: "s. 34" },
		},
		failureText: "safe",
		erasure: "deferred",
		// Something the framework has no setting for, checked at start all the same.
		rules: [everyDispatchNamesAPurpose],
	});

const Privacy = layerPrivacy(combine(gdpr({ retention }), provincialHealth({ keepAtLeast: "10 years" })));
```

Ship one example per preset — `examples/pg-gdpr`, `examples/pg-hipaa`, `examples/pg-pci` — each a small domain with one line of privacy wiring, and checks of what that line turned on — and `examples/pg-own-preset`, where the preset is written in the example. Each also shows one refusal at start.

**Docs.** The guide gains a page per preset: every setting it turns on, the clause each serves, its options, and what the regime asks that no setting can provide.

**Done when.** One line of wiring turns on what a regime asks of the framework, a model that falls short is told so at start, an application can write a preset of its own with the function the three are written with, and `bun run check` passes.

**Out of scope.** Regimes beyond these three, which an application writes as a preset of its own from the same parts; legal advice; certifying anything.

## Comments

### @agent at 2026-12-11 23:10:29 +00:00

Done in 5 slices (split by the splitter, split#1):
- values          Record the preset decisions and ship definePreset, combine, gdpr, hipaa and pciDss as values                                                                           landed 0100265
- layer-stores    layerPrivacy and describePrivacy; repositories, snapshots and tagged stores take their protection and retention from it, and the start check holds them to the preset  landed b2d6afd
- consumers       Queues, subscriptions, projectors and process managers take failure text, span ids and the forget-hook requirement from the preset                                     landed 362478d
- erasure-access  forget, the sweeper, reads, dispatch and sealing follow the preset                                                                                                     landed 2b9f8f4
- examples-guide  Examples pg-gdpr, pg-hipaa, pg-pci and pg-own-preset, and a guide page per preset                                                                                      this change

run 01M9GJH10DXN8F23AA761WTKG2
