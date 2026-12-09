---
title: A field of an event is declared personal data, with whose it is and what kind
group: Retention and privacy
completed_at: 2026-12-09T06:18:23Z
outcome: completed
---
**Why.** Everything that protects personal data has to know which fields are personal and whose they are: encrypting a field, keeping it out of the log, exporting a subject's data, listing what the system holds. Today nothing says so — a codec is a `Schema.Codec<Event, Schema.Json>` and the store treats the payload as opaque. Axon marks fields with `@PersonalData` and the owner with `@DataSubjectId`, Patchlevel with `#[PersonalData]` and `#[DataSubjectId]`, Cratis Chronicle with `[PII]`, Rails Event Store with an `encryption_schema` beside the event, Akka with a wrapper type. Here the schema is already the one description of an event, so the declaration is an annotation on the field.

**What to build.**
- **`personal(schema, options)`** in `core`, which annotates a field's schema and changes nothing about how it encodes:
  - `category`: what kind of data it is, from an open set with well-known members — `name`, `contact`, `address`, `identifier`, `financial`, `health`, `biometric`, `location`, `free-text`, `card-number`. A category may be marked special (GDPR Art. 9).
  - `subject`: whose it is — the name of a field of the same event that holds the subject's id, or the aggregate itself, said explicitly. A source states it once, for all of its declared fields; a field states its own only when it is about someone else. Two fields of one event may name different subjects.
  - `erased`: the value the field reads as once its subject is forgotten. It has to type-check against the field.
  - `label`: a name for the field that survives a rename, for what binds a stored value to its place. Defaults to the field's name.
- **`personalFields(codec)`** walks a codec and answers with every declared field: event type, path, category, subject, erased value, label. Through structs, unions of tagged structs, arrays, optional fields, nested structs and suspended schemas. It reads the annotation wherever `effect` 4.0.0 puts it: on the node (`ast.annotations`), on the last check (`SchemaAST.resolveAt`), and on the key (`ast.context.annotations`), and on the type side of a transformation, since `SchemaAST.toEncoded` drops it.
- **What it refuses, where the source is defined:** a declared field with no subject of its own in a source that states none; a `subject` that names no field of the event; a declared field inside another declared field; an `erased` value the field's schema does not accept; a shape it cannot walk.
- **`describePersonalData(sources)`** answers with the whole map as JSON — source, event type, path, category, special or not, subject — which is the raw material of a record of processing (GDPR Art. 30) and what a review reads. Later tasks add how each field is protected and how long it is kept.
- The same declaration works on a snapshot's state codec, a command schema and an outbox message schema.
- A declared codec with no protection configured stores exactly what it stores today.

**Decide first.**
- That a subject's id is opaque. It ends up in the clear in indexes, in markers and in ledgers, so it is a generated id, never an email address; Akka's guide says the same, and Chronicle forbids `[PII]` on an event's source id. Whether anything checks it.
- A declared container — an array, a record, a nested struct — is one value, protected whole.
- The annotation's key and its typing, by augmenting `effect/Schema`'s `Annotations`.

Record the choices in this task before building.

**Decided.**
- Where the code lives. `core` gets only what its own types refer to: this declaration and its walker, the payload transform's types, and a projection's `forget` hook. Everything else — keys, the cipher, forgetting, export, retention, the access record — goes in three new subpaths: `privacy`, which imports only `core`, and `privacy-pg` and `privacy-sqlite` beside it, with D1 building on the SQLite one. `test/boundaries.test.ts` gains the rule.
- A subject is always stated and never assumed. A source states it once — a field's name, or the aggregate — and a field overrides it. With neither, the source is refused. An aggregate that is not a person, an order with a shipping name, would otherwise be keyed by its own id, and forgetting the customer would leave the name readable with nothing failing.

**Tests first.**
- The walker finds a declared field through a union, an array, an optional field, a nested struct and a transformation, whichever of `annotate`, `annotate` after a `check`, and `annotateKey` declared it.
- Each refusal names the event type and the path.
- A wrong category or an `erased` of the wrong type does not compile.
- The map of the example below is what the test expects, entry by entry.
- A source with declarations and no protection stores byte for byte what it stored before, on Postgres, SQLite and D1.

**Example.** The shape intended; names may change in the building.

```ts
const CustomerRegistered = Schema.TaggedStruct("CustomerRegistered", {
	id: Schema.String,
	name: personal(Schema.String, { category: "name", erased: "" }),
	email: personal(Schema.String, {
		category: "contact",
		erased: "erased@invalid.example",
	}),
	referredBy: Schema.String,
	// About someone else, so it says who: the customer who made the referral.
	referrerNote: personal(Schema.String, {
		category: "free-text",
		subject: "referredBy",
		erased: "",
	}),
});

const customerSource = {
	aggregateType: "Customer",
	events: Schema.toCodecJson(CustomerEvent),
	schemaVersion: 1,
	// Whose a declared field is, unless the field says otherwise.
	subject: "id",
} as const;

describePersonalData([customerSource]);
// [{ source: "Customer", event: "CustomerRegistered", path: "name",
//    category: "name", special: false, subject: "id" }, …]
```

Add the declarations to `examples/bank/domain.ts` — an account holder's name — and a step in `examples/specs/main.ts` that prints the map and checks it.

**Docs.** README, a new section on personal data: how to declare a field, how to choose a subject's id, and that a declaration by itself protects nothing.

**Done when.** A field of an event can be declared personal data in the schema that defines it, and the whole of what a system holds can be listed from its sources, and `bun run check` passes.

**Out of scope.** Protecting, erasing or exporting anything, which the tasks after this one do; finding personal data nobody declared.

## Comments

### @agent at 2026-12-09 06:18:23 +00:00

Done in 3 slices (split by the splitter, split#1):
- declaration  Finalize personal data declaration API and types                landed 3882c38
- walker       Walk Effect ASTs and validate personal declarations             landed 63e298c
- integration  Describe sources, update examples and docs, and verify storage  this change

run 01M9CKK7JB2XKZDE775QTQ76RB
