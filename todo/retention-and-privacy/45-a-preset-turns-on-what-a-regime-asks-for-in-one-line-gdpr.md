---
title: "A preset turns on what a regime asks for in one line: gdpr(), hipaa(),
  pciDss()"
depends_on: [44, 42, 36]
---
**Why.** Every part before this is opt-in, one setting at a time: a protection on each repository, safe failure text on each consumer, a hook on each projection, a retention rule on each source, recording of reads, sealing of the log. A team that has to meet a regime should not have to know that list, and should not be able to leave one item off by accident. It wants to say which regime and get the combination: one declaration that turns the settings on, and holds the application to them at start.

**What to build.**
- **A preset is a function that answers with settings,** as a plain value that can be read, printed and compared: `gdpr(options)`, `hipaa(options)`, `pciDss(options)`. Each entry carries the clause it serves.
- **`definePreset` is exported,** and is how each of the three is written. `gdpr`, `hipaa` and `pciDss` use nothing an application cannot: a regime the framework has never heard of is a preset written in the application, with its own name, its own categories, its own clauses and its own rules, and `layerPrivacy`, `combine` and `describePrivacy` treat it as they treat the three.
- **One place to apply it.** `layerPrivacy(preset)` in the application's wiring. Every repository, snapshot, tagged store, queue, subscription, projector and process manager built under it takes its defaults from it; `forget`, the sweeper and the recording of reads do the same. A setting given at one of those places still wins, where the preset allows it to.
- **What each sets:**
  - `gdpr()`: every declared field protected, encrypted unless a source says kept apart; safe failure text and hashed aggregate ids in spans for consumers of declared sources; a `forget` hook required of their projections; erasure allowed, and scrubbed; a retention rule required of every declared source; export on.
  - `hipaa({ keepAtLeast })`: health data encrypted; reads recorded, and refused without a declared reader; emergency access always recorded; safe failure text; the minimum retention it is given; a request to erase is refused or deferred, and correction is a new event; a dispatch has to name its actor; the log sealed.
  - `pciDss()`: card numbers always protected — encrypted, kept apart or as a keyed hash, which are the forms requirement 3.5.1 allows; security codes and track data forbidden in any schema; reads recorded and kept twelve months; safe failure text; the log sealed.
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
- `hipaa` takes its minimum retention as a required option, `hipaa({ keepAtLeast })`, and does not compile without it. There is no one right period: six years is HIPAA's rule for documentation, and a medical record's is set by state law, so the preset supplies none.
- `gdpr()` scrubs by default: under it a `forget` also overwrites the subject's stored values, after its transaction, in batches. `gdpr({ scrub: false })` turns that off and leaves the ciphertext with its key destroyed. `forget` with no preset does not scrub unless asked.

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
				retention: { keepAtLeast: options.keepAtLeast },
				clause: "s. 12(1)",
			},
			"health-card-number": { protection: "kept-apart", clause: "s. 34" },
		},
		failureText: "safe",
		erasure: "deferred-by-retention",
		// Something the framework has no setting for, checked at start all the same.
		rules: [everyDispatchNamesAPurpose],
	});

const Privacy = layerPrivacy(combine(gdpr({ retention }), provincialHealth({ keepAtLeast: "10 years" })));
```

Ship one example per preset — `examples/pg-gdpr`, `examples/pg-hipaa`, `examples/pg-pci` — each a small domain with one line of privacy wiring, and checks of what that line turned on — and `examples/pg-own-preset`, where the preset is written in the example. Each also shows one refusal at start.

**Docs.** The guide gains a page per preset: every setting it turns on, the clause each serves, its options, and what the regime asks that no setting can provide.

**Done when.** One line of wiring turns on what a regime asks of the framework, a model that falls short is told so at start, an application can write a preset of its own with the function the three are written with, and `bun run check` passes.

**Out of scope.** Regimes beyond these three, which an application writes as a preset of its own from the same parts; legal advice; certifying anything.

