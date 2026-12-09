# framework

## Testing and observability

## Projections and consumers

## Consistency boundaries

- [ ] [07 - A conditional append on SQLite and D1, under the same conformance suite](./consistency-boundaries/07-a-conditional-append-on-sqlite-and-d1-under-the-same.md)
- [ ] [15 - A SQLite dispatch or catch-up waits for another connection's write instead of failing](./consistency-boundaries/15-a-sqlite-dispatch-or-catch-up-waits-for-another-connection-s.md)
- [ ] [27 - A decision over tagged events runs through the command bus, with retries and idempotency](./consistency-boundaries/27-a-decision-over-tagged-events-runs-through-the-command-bus.md)

## Retention and privacy

- [ ] [09 - An aggregate's events can be archived, and an aggregate tombstoned](./retention-and-privacy/09-an-aggregate-s-events-can-be-archived-and-an-aggregate.md)
- [ ] [10 - A payload transform lets personal data be encrypted per subject and forgotten](./retention-and-privacy/10-a-payload-transform-lets-personal-data-be-encrypted-per.md)
- [ ] [28 - A field of an event is declared personal data, with whose it is and what kind](./retention-and-privacy/28-a-field-of-an-event-is-declared-personal-data-with-whose-it.md)
- [ ] [29 - Each subject has a key, kept wrapped, that can be rotated, expired and destroyed for good](./retention-and-privacy/29-each-subject-has-a-key-kept-wrapped-that-can-be-rotated.md)
- [ ] [30 - Declared fields are stored encrypted under their subject's key and read as erased once it is destroyed](./retention-and-privacy/30-declared-fields-are-stored-encrypted-under-their-subject-s.md)
- [ ] [31 - Events are indexed by the subjects they hold, and what is held about one can be exported](./retention-and-privacy/31-events-are-indexed-by-the-subjects-they-hold-and-what-is.md)
- [ ] [32 - Forgetting a subject is an event in the log, and every consumer follows it](./retention-and-privacy/32-forgetting-a-subject-is-an-event-in-the-log-and-every.md)
- [ ] [33 - Declared fields can be kept out of the log, in a table that is erased and corrected](./retention-and-privacy/33-declared-fields-can-be-kept-out-of-the-log-in-a-table-that.md)
- [ ] [34 - Queued commands and outbox messages protect declared fields and do not outlive their subject](./retention-and-privacy/34-queued-commands-and-outbox-messages-protect-declared-fields.md)
- [ ] [35 - A tag or an id can be a pseudonym: a keyed hash that still finds its events and goes with its subject](./retention-and-privacy/35-a-tag-or-an-id-can-be-a-pseudonym-a-keyed-hash-that-still.md)
- [ ] [36 - A stored payload can be rewritten on purpose, to adopt protection or to redact, and leaves a record](./retention-and-privacy/36-a-stored-payload-can-be-rewritten-on-purpose-to-adopt.md)
- [ ] [37 - A subject's processing can be restricted: the data stays and commands about them are refused](./retention-and-privacy/37-a-subject-s-processing-can-be-restricted-the-data-stays-and.md)
- [ ] [38 - Retention rules end data on a schedule, an erasure waits for a duty to keep, and a hold stops both](./retention-and-privacy/38-retention-rules-end-data-on-a-schedule-an-erasure-waits-for.md)
- [ ] [39 - What a consumer stores about a failure holds no personal values](./retention-and-privacy/39-what-a-consumer-stores-about-a-failure-holds-no-personal.md)
- [ ] [40 - A test can show a subject is gone: nothing the framework stores still holds their values](./retention-and-privacy/40-a-test-can-show-a-subject-is-gone-nothing-the-framework.md)
- [ ] [44 - A policy says what each category of data requires, and a model that breaks it is refused at start](./retention-and-privacy/44-a-policy-says-what-each-category-of-data-requires-and-a.md)
- [ ] [45 - A preset turns on what a regime asks for in one line: gdpr(), hipaa(), pciDss()](./retention-and-privacy/45-a-preset-turns-on-what-a-regime-asks-for-in-one-line-gdpr.md)
- [ ] [46 - A skill takes an application from undeclared schemas and a rule's text to a preset of its own](./retention-and-privacy/46-a-skill-takes-an-application-from-undeclared-schemas-and-a.md)

## Process managers

- [ ] [11 - A process manager can schedule a command for later and cancel it](./process-managers/11-a-process-manager-can-schedule-a-command-for-later-and.md)

## Drivers

- [ ] [12 - A driver for the SQLite of a Durable Object](./drivers/12-a-driver-for-the-sqlite-of-a-durable-object.md)
- [ ] [13 - A driver for libSQL](./drivers/13-a-driver-for-libsql.md)

## Audit and integrity

- [ ] [41 - A dispatch says why as well as who: its context is stored with every event](./audit-and-integrity/41-a-dispatch-says-why-as-well-as-who-its-context-is-stored.md)
- [ ] [42 - The log is tamper-evident: events are hashed and sealed, and a verifier says where it breaks](./audit-and-integrity/42-the-log-is-tamper-evident-events-are-hashed-and-sealed-and-a.md)
- [ ] [43 - Reading a subject's protected data is recorded: who, when and why](./audit-and-integrity/43-reading-a-subject-s-protected-data-is-recorded-who-when-and.md)
