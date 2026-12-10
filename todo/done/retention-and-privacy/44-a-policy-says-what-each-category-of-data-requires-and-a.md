---
title: A policy says what each category of data requires, and a model that breaks it
  is refused at start
depends_on: [33, 34, 38, 43, 39]
group: Retention and privacy
completed_at: 2026-12-10T18:10:25Z
outcome: completed
---
**Why.** The parts are options, and options can be left off: a new event adds an `email` field and nobody declares it; a health field is declared and its source is wired without encryption; a card's security code is stored, which PCI DSS forbids even encrypted (3.3.1). What a team needs is to say once what each kind of data requires and have the wiring checked against it at start. The presets filed after this — `gdpr()`, `hipaa()`, `pciDss()` — are built on it: each sets what a regime asks for and hands this check the policy to hold the result to. No library makes an application compliant, and the documentation has to say what remains.

**What to build.**
- **`definePolicy`:** for each category, what it requires — protection (encrypted, kept apart, either, or none), whether its consumers keep only safe failure text, whether reads are recorded, a retention rule with or without a minimum, whether erasure is allowed, deferred or never — and categories that may not be stored at all.
- **`checkPolicy(policy, wiring)`,** run where the layers are built: every declared field's category has an entry; every source, snapshot, queue and read model that carries it is wired to satisfy it; a forbidden category appears in no schema. A failure names the source, the event, the path and the rule.
- **Categories, protections and rules of the application's own.** The set of categories is open: a policy may name one the framework has never seen. A payload transform the application wrote is given a name where it is wired, and a policy can require it by that name as it requires `encrypted`. And a policy takes rules beside its categories — functions given the declared fields and the wiring, answering with findings in the form the built-in checks use — so a requirement the framework has no setting for is still checked at start.
- **Completeness.** In strict mode every field that could hold free text or an identifier — a string, a record, unknown JSON — is declared `personal(…)` or `notPersonal(…)`, so adding a field is a decision someone made.
- **`describePersonalData`** takes the policy and answers with each field's protection, retention and status against it.
- **A guide,** a document of its own linked from the README:
  - one table from obligation to capability — GDPR Art. 5, 15 to 21, 25, 30, 32 to 34; HIPAA 164.312, 164.316, 164.524 to 164.528; PCI DSS 3 and 10; CCPA's delete, correct and know — each row naming the function and what is left to the application;
  - how to choose between encrypting a field and keeping it apart;
  - what stays the application's or its operator's: a lawful basis, consent, verifying who asks, notices, agreements with processors, backups and their retention, read models and logs it writes itself, what was sent to other systems, key custody;
  - what to tell an auditor a destroyed key is, and is not.

**Decide first.**
- Whether a failed check stops the application or warns, and whether that differs by environment.
- The words. The guide says "helps implement" and names clauses; it never says "compliant", "validated" or "anonymised".

Record the choices in this task before building.

**Decisions.**
- A failed check stops the start: `checkPolicy` fails with `PolicyViolation`, which carries every finding at once, not the first. It does not differ by environment; the framework reads no environment. An application that wants a warning somewhere catches `PolicyViolation` there and logs its findings; that is its decision, written in its own code. `policyFindings` answers the same findings as a value, for a test or a report.
- A finding is one shape for every check, built-in or the application's own: `rule` (a name, e.g. `undeclared-field`, `unknown-category`, `forbidden-category`; later checks add their own), `source` (the aggregate type, or the projection, queue or read model's name), `schema` (`events` or `snapshot`, and later `projection`, `queue`, `read-model`), `event` (the event's tag; empty for a snapshot), `path` (as `personalFields` writes it, except that an `undeclared-field` path writes an empty name as `\""` and escapes a literal `[` in a property name so it cannot read as an array step), `category` when there is one, and `message`, a sentence naming all of them.
- `definePolicy` takes plain objects — literals or null-prototype objects — for the policy, its categories, each entry and each retention, and refuses a class instance or an `Object.create(proto)` value; it reads own settings only, non-enumerable ones included, and refuses any own name it does not know. Inherited settings are not supported, so the view checked for unknown names is the view read.
- A forbidden category is refused wherever it is declared, whatever the source's wiring, and a forbidden entry states nothing else.
- Strict mode asks for a decision on every string, record, and unknown JSON (`Schema.Json`, `Unknown`, `Any`, `object`) reached through structs, arrays, tuples, unions, optional fields, suspensions and transformations; a declaration — `personal` or `notPersonal` — on a node covers everything beneath it. Literals, numbers, booleans and opaque types such as `Date` hold no free text and need none.
- A source's protection is read by name: its `protect` when it has one, else its `payload` transform. `encrypted()` is named `encrypted` and `keptApart()` `kept-apart`; `Protection`, `PayloadDecoder` and `SyncPayloadDecoder` take an optional `name`, given where the application wires its own (`payload: { ...transform, name: "tokenized" }`). A transform or protection with no name reads as `unnamed` and satisfies only `none`; a policy cannot require `unnamed`, and a wired name of `none`, `either`, `unnamed` or `""` is refused with a `RangeError` naming the source. `either` is `encrypted` or `kept-apart`, never an application's own. A name is the application's statement: the check trusts it, as it trusts a declaration.
- A snapshot goes through its source's transform, so its declared fields are held to the same wiring, and a finding names `schema: "snapshot"`. A field in a forbidden or unknown category gets that finding alone, not a protection one too.
- `definePolicy` takes `rules`: an array of functions, each given `{ policy, fields, wiring }` — every declared field of every source and snapshot, with its category, subject and wired protection, whatever its category's entry — and answering `PolicyFinding`s. Their findings follow the framework's, in rule order, in the same `PolicyViolation`. An answer not in that form is refused with a `TypeError` naming the rule; a rule that throws stops the start as a defect.
- `describePersonalData(sources, { policy })` adds to each entry the source's `protection` by name (`none` when unwired), `status` (`met` or `unmet`) and the `findings` at that field — the policy's own rules' included. Without a policy, entries are as they were. It moved from `personal.ts` to `policy.ts`, so `policy.ts` imports `personal.ts` at run time, while `personal.ts` imports only policy types; there is no runtime cycle. `checkSourceSubject` stays in `personal.ts` for it.
- The words: the guide says "helps implement" and names clauses; it never says "compliant", "validated" or "anonymised".

**Tests first.**
- Under a policy that requires health data encrypted, a source with a health field and no encryption fails, naming the path; the same source wired with it passes.
- A schema with a field in a forbidden category fails whatever its wiring.
- A category of the application's own, required to use a protection of the application's own, passes when a source is wired with it and fails, by its name, when not.
- A rule of the application's own that answers with a finding stops the start with that finding beside the built-in ones.
- In strict mode an undeclared string field fails, and passes once declared either way.
- Under a policy that allows erasure, a projection over a declared source with no `forget` fails.
- A consumer of a declared source left on the full failure text fails a policy that requires the safe one.
- The guide's table has a row for every exported capability, checked by a test that reads both.

**Example.** The shape intended; names may change in the building.

```ts
const policy = definePolicy({
	strict: true,
	erasure: "allowed",
	categories: {
		name: { protection: "either", failureText: "safe" },
		contact: { protection: "either", failureText: "safe" },
		health: { protection: "encrypted", reads: "recorded", special: true },
		"card-verification": { forbidden: true },
	},
});

yield* checkPolicy(policy, { sources, projections, queues });
// fails: Patient.DiagnosisRecorded "diagnosis" is declared health,
// which this policy requires encrypted; its source has no protection.
```

Run `checkPolicy` in every example that declares a field, with a policy written out in the example.

**Docs.** The guide above, and the README's personal data section reduced to an overview that points to it.

**Done when.** A team states what each category requires, gets told at start what its model lacks, and can read what the framework does for each obligation and what it does not, and `bun run check` passes.

**Out of scope.** Presets per regime, which the next task builds on this; legal advice; certifying anything; detecting personal data in values at run time.

## Comments

### @agent at 2026-12-10 18:10:25 +00:00

Done in 4 slices (split by the splitter, split#2):
- completeness-findings  Close review#4's completeness findings: empty keys, tagged-class variants, record rests, boxed retention minimums  landed 122621f
- protection             Check sources and snapshots against required protections, named transforms and custom rules                        landed 84ef6c5
- consumers              Check projections, queues and read models against erasure, failure text, reads and retention                       landed 5956d59
- guide                  Run the check in examples and write the obligations guide                                                          this change

run 01M9G1ANZ3PJM5XZ4W3NCS3N74
