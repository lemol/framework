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

**Decisions.** Recorded before building.

- **Length: 128 bits, 22 base64url characters, fixed.** A false "already
  taken" for a new value comes with probability about n / 2^bits, n being the
  values already tagged: at 72 bits (the 12 characters of the sketch) a
  billion addresses give 2·10⁻¹³ per registration and a pair colliding
  somewhere about 10⁻⁴; at 128 bits both are past any scale. Truncating buys
  no privacy worth the collisions: the hash is kept secret by its key, and
  whoever holds the key confirms a guessed address at any length long enough
  to be usable. The string is `<namespace>:p<version>.<22 characters>`.
- **`SequencedEvent.tags` holds the tags the index holds now.** `forget`
  deletes a forgotten subject's personal tags from the tags table; a read
  after it neither finds the event by such a tag nor lists the tag on it. So a
  query naming the tag before `forget` and the same query after it disagree,
  on purpose: the tag is an index beside the log, not history, and the
  address being free again is the point. The event, its position and its
  other tags do not change, so a position read before `forget` stays valid as
  a condition's `after`; a projection folds events by aggregate type, not by
  tag, so a rebuild gives what it gave.
- **A key version is for good; rewriting old tags is not offered.** The store
  never held the value, so it has nothing to hash again. A namespace lists one
  or more key versions; `pseudonym` writes under the newest, and
  `pseudonymsOf` answers one string per listed version, so a query or
  condition names them all (its items are OR-ed) and a value tagged under an
  old key still counts. A version is dropped from the list only when no tag
  made under it needs finding any more.
- **No random token beside the keyed hash.** A random token is found again
  only through a table from value to token, which holds the value or its
  keyed hash: the problem back again. Keeping a value apart (framework:33)
  already gives a random reference where nothing has to be found by value.
  The README says that a keyed hash, being derived from the person's data, is
  not a Safe Harbor code (45 CFR 164.514(c)).
- **Where it lives.** `personalTag(tag, subject)` is in `core`: a tag of a
  `TaggedEvent` is a string or a `PersonalTag`. `Pseudonyms` is in `privacy`,
  HMAC-SHA-256 over `namespace NUL normalized value` (so one key reused across
  namespaces still gives another hash), with normalizers `trim`,
  `lower-case`, `digits-only`, `nfkc` or a function, applied in order. Its key
  is 32 bytes, from `Config.redacted` (base64) or unwrapped by `KeyWrap` under
  the key id `$pseudonym/<namespace>` and its version.
- **Which tags are personal is a table beside the tags table**,
  `<events>_personal_tags (global_seq, tag, subject)`, made by the tags-table
  makers (`makePgEventTagsTableSql`, `makeEventTagsTableSql`). A log whose
  tags table predates it still appends plain tags; an append with a personal
  tag is refused, naming the maker. `forget` deletes, in its transaction or
  batch, the subject's tag rows, their personal rows, and on Postgres a tag's
  lock row once no tag row is left (an append that finds its lock row gone
  makes it again). `Forgotten.tagsDeleted` counts the tag rows.
- **A personal tag of a forgotten subject is refused** with
  `SubjectForgotten`: on Postgres under a shared hold of the lock `forget`
  takes on the subject, so the two serialize; on SQLite in the write
  transaction; on D1 by a guard statement in the batch.
- **Ids.** `assertOpaqueIds(events)` in `testing` throws naming every
  aggregate id or `actor` shaped like an email address (something `@`
  something) or a phone number (7 to 15 digits, with `+`, spaces, dots,
  dashes and brackets allowed). A purely numeric id that long reads as a phone
  number too; prefix it.
