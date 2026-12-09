---
title: Declared fields are stored encrypted under their subject's key and read as
  erased once it is destroyed
depends_on: [10, 28, 29]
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

