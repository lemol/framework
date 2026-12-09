---
title: Declared fields are stored encrypted under their subject's key and read as
  erased once it is destroyed
depends_on: [10, 28, 29]
group: Retention and privacy
completed_at: 2026-12-09T23:11:34Z
outcome: completed
---
**Why.** With fields declared, a seam in the repository and a key per subject, the protection most frameworks ship can be one line of wiring: each declared field stored encrypted under its subject's key, and unreadable once that key is destroyed. Axon, Patchlevel, Rails Event Store, Akka and Cratis Chronicle all do it at the field, and all read an erased field as a replacement value — an empty string, a fallback, a null object — instead of failing. It is also the argument PCI DSS makes against relying on an encrypted disk (3.5.1.2), and the condition under which a breach of the database need not be told to the people in it (GDPR Art. 34(3)(a)): the data was unintelligible and the key was elsewhere.

**What to build.**
- **`encrypted()`,** a payload transform built from a source's declarations.
- **Writing.** After the codec, each declared field's JSON value is replaced by a string that carries its own description — a format version, the algorithm, the key's opaque id and version, a nonce and the ciphertext — as in Vault Transit's `vault:v1:…` or cloak's `v1.aesgcm256.…`. AES-256-GCM with a random 96-bit nonce is the one authenticated cipher native to Bun, Node and Workers. The associated data binds the value to its event's id, its stream, its key and the field's label.
- **Reading.** Every such string in a payload is opened wherever it is, before the upcasters run, so reading depends on no schema: an event from an older version, with the field somewhere else, reads the same. A value whose key is destroyed becomes the field's erased value. A value that fails to authenticate is an error, not an erasure.
- **Knowing.** A handler can tell an erased field from one that really was empty: the stored event it is given lists the labels that were erased. Chronicle warns that an erased `""` is otherwise indistinguishable from a real one.
- **Synchronous and not.** One cipher interface with two faces: `node:crypto`, synchronous, for a synchronous SQLite transaction and wherever else it exists; WebCrypto elsewhere. A load opens each key once.
- **Snapshots** take the same transform over the state codec's declarations. **Tagged events** take it in their store's config. **Projections** read through `EventSource`, which carries it.
- **A choice per projection source:** apply an event with erased fields as it is, or skip it.

**Decide first.**
- The exact string, and that it stays a string so a protected field's stored type is the same whatever it held.
- The erased value written into the stored string when the event is written, or looked up from the current schema when it is read. Stored, an old event keeps the fallback of its day and reading stays free of the schema; looked up, a fallback can be changed later.
- One encryption per field, or one per event and subject that holds all of that subject's fields.
- What is bound as associated data. The stream's id means an event cannot be copied to another stream; the label, not the path, means an upcaster can move a field.
- Whether a field codec that encrypts inside the schema — `SchemaGetter.transformEffect` carries a service requirement in 4.0.0 — is offered as well. It makes every decode an effect, and `decodeUnknownSync` throws on it.
- Decoding with no key service configured: an error at wiring, not a payload full of ciphertext handed to `evolve`.

Record the choices in this task before building.

**Decided.**
- Protection is opt-in, per source. A source with no `protect` stores what it stores today, declared fields included.
- Encryption is the first protection built and the one the docs recommend. Keeping values apart follows it, as the alternative.
- The string is `pd1.A256GCM.<key id>.<key version>.<label>.<erased>.<nonce>.<ciphertext>`: the format version, the algorithm, the key's opaque id (letters, digits, `-` and `_` only, or the write is refused) and its version in decimal, then base64url of the field's label, of the JSON of its erased value, of the 96-bit nonce and of the ciphertext with its 128-bit tag. It is always a string, whatever the field held: the plaintext is the JSON of the field's value.
- The erased value is written into the string, as JSON, when the event is written. Reading needs no schema, an old event keeps the fallback of its day, and an upcaster that wants a new fallback maps the old one. The value written is the declared `erased` encoded through the field's own schema, so a `Date` field's fallback is its JSON.
- One encryption per field. Each string stands alone, so an upcaster can move or rename one field without touching another, and two subjects in one event need nothing between them.
- The associated data is the JSON array of the header — format, algorithm, key id, version, label, erased — of the value's place in the stored payload (its keys and indices), and of what the value belongs to: for an event, `"event"`, its aggregate type, its aggregate id and its event id; for a snapshot, `"snapshot"`, its aggregate type, its aggregate id and the version it holds. Binding the stream refuses a copy into another stream, the event id a copy into another event, the label and the place a copy into another field. The place is the stored one, and a value is opened where it was written, before the upcasters run, so an upcaster still moves or renames a field: the current schema's path is never bound.
- No field codec that encrypts inside the schema. A codec with `SchemaGetter.transformEffect` makes every decode an effect, `decodeUnknownSync` throws on it, and the transform seam already sits where it is needed: after the codec on the way in, before the upcasters on the way out.
- A source with `protect` needs `SubjectKeys`: the repository's and the projection source's requirements say so, so a missing key service is a type error or a layer that does not build, never ciphertext handed to `evolve`. `protect` beside a hand-written `payload` is refused when the repository is made.
- The stored event a handler is given carries `erased`: the labels of the fields that read as erased. A decoder says so by answering `erasedPayload(payload, labels)`.
- Writing for a destroyed subject: an event with a declared field of that subject is refused with `SubjectForgotten`, since there is no key to write under and minting one would resurrect it; a snapshot writes that field's erased value in the clear. A snapshot asks `keyFor` like an event, so it may mint a key for a subject that never had one; it cannot resurrect a destroyed one, since `keyFor` fails with `SubjectForgotten` once the subject is destroyed and never mints a new key (`grep -n "never a" src/privacy/keys.ts` → `59: * Fails with \`SubjectForgotten\` once the subject is destroyed — never a`).
- Any string in a payload that begins with the protected-value prefix `pd1.A256GCM.`, in a declared field or an undeclared one, whether it parses or not, is refused at write: reading fails on every string with that prefix that does not open, so otherwise a value someone typed could make a stream unreadable. The check is case-sensitive, as reading is.
- A field's subject is the aggregate's id when it is the aggregate, else the value of the event's top-level field it names, which must be a non-empty string. A snapshot's declarations are walked with the aggregate as subject unless a field states its own.
- The cipher is `node:crypto` where `process.getBuiltinModule` finds it — Bun, Node, Workers with `nodejs_compat` — with a synchronous face; WebCrypto, asynchronous only, elsewhere. A load or a page opens each key it names once.
- A projection source chooses with `on(source, handlers, { erased: "skip" })`; the default applies the event as it is.

**Tests first.**
- No declared value is readable in the events table or the snapshots table, on any store.
- After the key is destroyed: `load` gives the erased values and still succeeds, the snapshot written afterwards holds them, a rebuild gives them, and the handler is told which fields were erased.
- An event that names two subjects, one forgotten: the other's fields still read.
- A stored value moved to another event, to another field or to another aggregate fails to authenticate.
- An upcaster that renames a declared field still reads events written before it.
- A dispatch on synchronous SQLite stays one transaction, and on D1 one batch.
- On both Postgres drivers, on both SQLite drivers and on D1.

**Example.** The shape intended; names may change in the building.

```ts
const CustomerRepositoryLive = Layer.effect(
	CustomerRepository,
	makePgRepository({
		...customerSource,
		evolve,
		initial,
		snapshots: { codec: CustomerState, schemaVersion: 1, every: 100 },
		protect: encrypted(),
	}),
).pipe(Layer.provide(Keys));

// events.payload:
// { "_tag": "CustomerRegistered", "id": "cus-1",
//   "name": "pd1.A256GCM.k_8f2c.1.mJ3…", "email": "pd1.A256GCM.k_8f2c.1.Qz7…" }

yield* keys.destroy("cus-1");

yield* customers.load("cus-1");
// { id: "cus-1", version: 3, state: { name: "", email: "erased@invalid.example", … } }
```

Rewrite `examples/pg-forget/main.ts` on it, and add `examples/sqlite-forget/main.ts` and a step in `examples/d1-worker`: two customers with snapshots and a read model, one key destroyed, then checks that the table never held a name, that the forgotten customer loads with erased values, and that the other is untouched.

**Docs.** README, with the personal data section: what is encrypted and what is not — an aggregate's id, an event's type, its metadata and its tags are stored in the clear — and that a destroyed key makes data unintelligible, which regulators treat as a strong measure and not as anonymisation (EDPB Guidelines 02/2025).

**Done when.** Declaring a field and adding one line to a repository's config stores it encrypted under its subject's key on every store, and it reads as erased once the key is gone, and `bun run check` passes.

**Out of scope.** Finding by an encrypted value; encrypting metadata, tags or ids; re-encrypting stored events under a new key.

## Comments

### @agent at 2026-12-09 23:11:34 +00:00

Done in 4 slices (split by the splitter, split#1):
- pg-encrypted     encrypted() and its core seam, on PostgreSQL repositories, snapshots and projections  landed ea2e2f3
- sqlite-sync      Encrypted declared fields on synchronous SQLite, both drivers                         landed 41b7fba
- sqlite-batch-d1  Encrypted declared fields on asynchronous SQLite and D1                               landed 8449886
- tagged-docs      Tagged events take protect in their store's config, and the README documents it       this change

run 01M9DW87AC4DV89JCQKAM6BA8E
