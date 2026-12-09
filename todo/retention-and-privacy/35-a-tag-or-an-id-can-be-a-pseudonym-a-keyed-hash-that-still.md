---
title: "A tag or an id can be a pseudonym: a keyed hash that still finds its events
  and goes with its subject"
depends_on: [29, 32]
---
**Why.** Encryption covers a payload's fields. It does not cover what has to stay findable: a tag such as `email:ada@example.org`, which a conditional append needs in order to keep an address unique; an aggregate's id that is a natural key; an idempotency key derived from a phone number. These sit in the clear in the log, in indexes and in every span. A keyed hash keeps them findable without storing them. It is still personal data for whoever holds the key — the EDPB says so of salted and keyed hashes (Guidelines 02/2025, para 52) — so the entries have to go when their subject does. PCI DSS allows a card number as a keyed hash with managed keys and not as a plain one (3.5.1.1).

**What to build.**
- **`pseudonym(namespace, value)`** answers with a short string, `email:p1.9f3kQ…`: HMAC-SHA-256 under a key that is not any subject's, over the normalized value, truncated. The same value gives the same string on every instance, so a tag made from it still matches.
- **Normalizing** is declared per namespace — trim, lower-case, digits only — so that two spellings of one address meet.
- **Its key** comes through `KeyWrap` or `Config.redacted`, one per namespace, with its version in the string.
- **A personal tag.** `personalTag(tag, subject)` marks a tag of an event as a subject's. `forget` deletes that subject's personal tags from the tags table, in its transaction. The address is then free to register again, and the hash is gone from the index. An event's payload is the log; its tags are an index beside it.
- **Guidance and a check for ids.** An aggregate's id and an `actor` are stored in the clear for good. A test helper asserts that a source's ids are not shaped like an email address or a phone number.

**Decide first.**
- The length it is truncated to: shorter leaks less and collides more, and a collision here is a false "already taken".
- What `SequencedEvent.tags` holds for an event after its subject's tags are deleted, and whether a query that named the tag before `forget` and one after can disagree about history.
- Rotating the hashing key means every tag made under the old one has to be written again. Say whether that is offered or a version is for good.
- Whether a random token with a lookup table is offered beside the keyed hash. HIPAA's Safe Harbor does not accept a code derived from the person's data (45 CFR 164.514(c)); a random one passes, and is what keeping values apart already does.

Record the choices in this task before building.

**Tests first.**
- Two registrations with the same address, differently spelt, on two nodes: one is refused by the conditional append, and no table holds the address.
- After `forget`, the address registers again, and the tags table holds no tag of the forgotten subject.
- The same value under another namespace, and under another key, gives another string.
- On both Postgres drivers; SQLite and D1 once they have tags.

**Example.** The shape intended; names may change in the building.

```ts
const emailTag = pseudonym("email", command.email);
// "email:p1.9f3kQ2vX0aLr"

yield* decide(
	store,
	{ query: { items: [{ tags: [emailTag] }] }, initial: false, evolve: () => true },
	(taken) =>
		taken
			? Effect.fail({ _tag: "EmailTaken" })
			: Effect.succeed([
					{
						event: { _tag: "CustomerRegistered", id, email: command.email },
						tags: [personalTag(emailTag, id)],
					},
				]),
);
```

Extend `examples/campus` or the example that forgets a customer: a unique address kept by a pseudonymous tag, a second registration refused, the first customer forgotten, and the address registered again.

**Docs.** README, under "Rules across entities" and in the personal data section: a pseudonym is not anonymous, who can reverse it, and what `forget` does to it.

**Done when.** A value can be kept unique and findable without being stored, and stops being findable when its subject is forgotten, and `bun run check` passes.

**Out of scope.** Searching by prefix, range or similarity; encrypting an aggregate's id; format-preserving encryption.
