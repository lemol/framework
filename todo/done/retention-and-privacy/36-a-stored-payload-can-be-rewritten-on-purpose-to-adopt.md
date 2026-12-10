---
title: A stored payload can be rewritten on purpose, to adopt protection or to
  redact, and leaves a record
depends_on: [30, 31]
group: Retention and privacy
completed_at: 2026-12-10T06:59:37Z
outcome: completed
---
**Why.** Two cases have no other answer. A log written before protection holds its personal data in the clear, and declaring a field changes only what is written from then on. And personal data turns up where no declaration covers it: a diagnosis in a free-text note, a card number pasted into a comment. Marten rewrites stored events in place with masking rules (`ApplyEventDataMasking`), KurrentDB has a redaction tool that overwrites an event's data and flags it, Cratis Chronicle replaces a payload with a marker, and Akka ships a one-time migration for adopting its encryption. An immutable log is a discipline, not a law: a rewrite should be rare, said out loud and on the record.

**What to build.**
- **`rewriteEvents({ select, transform, reason, actor })`.** `select` is an aggregate, a list of event ids, an event type or a whole source. `transform` is given the stored event and answers with a new payload or leaves it. It changes the payload and nothing else: not the position, the version, the type, the ids or the instants.
- It works in bounded batches while the system runs, keeps its place, and can be stopped and resumed.
- **A record of each change:** `event_rewrites` holds the event's id, when, why, by whom, and a hash of the payload before and after. Never the payload.
- **Consequences, handled or named.** Snapshots of the aggregates touched are deleted. No checkpoint moves. The answer lists the projections that read the event types touched, since each is stale until rebuilt.
- **`adoptProtection(source)`,** built on it: every stored event of the source gets its declared fields protected as a new event would, and its row in the subject index.
- **`redact(eventId, paths)`,** for the single event: each path is replaced by its declared erased value, or by `null` where there is no declaration.

**Decide first.**
- An old event's shape. Declarations sit on the current schema, and an event from an earlier version may keep the field elsewhere. Either `adoptProtection` upcasts and stores the event in its current shape and version, or a source declares what was personal in each version it ever wrote.
- Whether a rewritten event is flagged in its own row, as KurrentDB's `IsRedacted` is, so that a reader can tell without the side table.
- What a tamper-evident log makes of it: the rewrite's record, with both hashes, is what lets a verifier tell a recorded change from an unrecorded one.
- Whether a rewrite is refused while a subscription is behind the events it touches, since that consumer would see the new payload and others the old.

Record the choices in this task before building.

**Decisions (recorded do#1, visit 1).**
- Old event's shape: `adoptProtection` seals in place and never upcasts. It locates each declared field in the stored payload as-is and stores the sealed payload under the event's existing schema version; neither `schema_version`, stream version, position, type, ids nor instants change. Ground: reads already prove this works — the payload transform decodes before the upcasters run (`src/eventstore-sqlite/index.ts`, load path decodes then calls `decodeStoredEvent`, which upcasts), and the encrypted reader opens protected values wherever they sit with no schema ("a field an upcaster since moved reads the same", `src/privacy/encrypted.ts`). An event whose stored shape holds no locatable declared field is left untouched and reported, not rewritten. Per-version declarations stay possible later; they are not required now.
- No row flag: a rewritten event is not flagged in its own row. The `event_rewrites` side table is the record, and the tamper-evident verifier already joins it (`recordedRewrites` in `src/integrity-pg/store.ts` and `src/integrity-sqlite/store.ts`, `rewritesOf` in `src/integrity/log.ts`). A flag would change the row beyond the payload and duplicate the side table behind a column migration on every store.
- Tamper-evident log: no sealer change. A rewrite inserts its record with both payload hashes; the next seal commits to the entry, and `verifyLog` reports the event as rewritten (sealed or not) when `verifyRewriteChain` (`src/integrity/types.ts`) connects the sealed hash to the current payload, and as `altered` otherwise. A recorded change is distinguishable from an unrecorded one by that chain, not by silence.
- No refusal while a subscription is behind: a rewrite is never refused for lag. Positions are untouched by construction so no checkpoint can move, and the staleness a lagging consumer sees is the named consequence, not a refusal: the answer lists the projections reading the touched event types as stale until rebuilt. Refusal would deadlock production, where something is always behind.
- Already protected is decided per field, not per event (do#2): a value already sealed or kept apart stays byte for byte, and the event's fields still in the clear, such as one declared after protection was on, are sealed beside it. This is what lets the pg slice adopt a newly declared field on an already-protected source. A key holding both (an array partly sealed) is left whole, and its event is reported in `left`.

**Tests first.**
- After `adoptProtection`, no declared value is readable in the events table, `load` and a rebuild give what they gave before, and `forget` then works on events written before protection.
- Interrupted halfway and started again, it finishes and rewrites no event twice.
- It runs while dispatches go on, and none of them fails or waits past a bound.
- `redact` changes one event's one path; its position, version and every other event are as they were.
- Each rewrite has its record, and the record holds no payload.
- On both Postgres drivers, on SQLite and on D1.

**Example.** The shape intended; names may change in the building.

```ts
// A log from before protection.
const adopted = yield* adoptProtection(customerSource, {
	reason: "adopt field encryption",
	actor: "ops-1",
});
// { rewritten: 18230, stale: ["customers", "mailing_list"] }

// A card number someone typed into a note.
yield* redact(eventId, ["note"], {
	reason: "card number in free text",
	actor: "dpo-2",
});
```

Ship it as `examples/pg-adopt/main.ts`: a log of customers written in the clear, protection adopted while a writer keeps dispatching, then one customer forgotten, with checks that the table held names before and none after, and that the read model rebuilt from the rewritten log matches the one from before.

**Docs.** README: when a rewrite is the right tool and when it is not, what it leaves stale, and that backups taken before it still hold the old payloads.

**Done when.** A log that predates protection can adopt it, and a value that should never have been stored can be removed, each leaving a record, and `bun run check` passes.

**Out of scope.** Changing an event's type, order or stream; copying a log into a new one; rewriting backups.

## Comments

### @agent at 2026-12-10 06:59:37 +00:00

Done in 4 slices (split by the splitter, split#1):
- sqlite-rewrite-events  rewriteEvents and the event_rewrites record on SQLite and D1         landed 31149f0
- sqlite-adopt-redact    adoptProtection and redact on SQLite and D1                          landed 9f86e23
- pg-rewrite             rewriteEvents, adoptProtection and redact on Postgres, both drivers  landed ab81c7a
- adopt-example-docs     pg-adopt example, README and the full gate                           this change

run 01M9F6WME8K2X8D1M53K88CN7E
