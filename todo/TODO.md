# framework

## Testing and observability

- [ ] [49 - A Durable Object test call survives a dropped connection to the local workerd](./testing-and-observability/49-a-durable-object-test-call-survives-a-dropped-connection-to.md)

## Projections and consumers

## Consistency boundaries

## Retention and privacy

- [ ] [32 - Forgetting a subject is an event in the log, and every consumer follows it](./retention-and-privacy/32-forgetting-a-subject-is-an-event-in-the-log-and-every.md)
- [ ] [33 - Declared fields can be kept out of the log, in a table that is erased and corrected](./retention-and-privacy/33-declared-fields-can-be-kept-out-of-the-log-in-a-table-that.md)
- [ ] [34 - Queued commands and outbox messages protect declared fields and do not outlive their subject](./retention-and-privacy/34-queued-commands-and-outbox-messages-protect-declared-fields.md)
- [ ] [35 - A tag or an id can be a pseudonym: a keyed hash that still finds its events and goes with its subject](./retention-and-privacy/35-a-tag-or-an-id-can-be-a-pseudonym-a-keyed-hash-that-still.md)
- [ ] [36 - A stored payload can be rewritten on purpose, to adopt protection or to redact, and leaves a record](./retention-and-privacy/36-a-stored-payload-can-be-rewritten-on-purpose-to-adopt.md)
- [ ] [37 - A subject's processing can be restricted: the data stays and commands about them are refused](./retention-and-privacy/37-a-subject-s-processing-can-be-restricted-the-data-stays-and.md)
- [ ] [38 - Retention rules end data on a schedule, an erasure waits for a duty to keep, and a hold stops both](./retention-and-privacy/38-retention-rules-end-data-on-a-schedule-an-erasure-waits-for.md)
- [ ] [40 - A test can show a subject is gone: nothing the framework stores still holds their values](./retention-and-privacy/40-a-test-can-show-a-subject-is-gone-nothing-the-framework.md)
- [ ] [44 - A policy says what each category of data requires, and a model that breaks it is refused at start](./retention-and-privacy/44-a-policy-says-what-each-category-of-data-requires-and-a.md)
- [ ] [45 - A preset turns on what a regime asks for in one line: gdpr(), hipaa(), pciDss()](./retention-and-privacy/45-a-preset-turns-on-what-a-regime-asks-for-in-one-line-gdpr.md)
- [ ] [46 - A skill takes an application from undeclared schemas and a rule's text to a preset of its own](./retention-and-privacy/46-a-skill-takes-an-application-from-undeclared-schemas-and-a.md)
- [ ] [48 - forget(subject, { scrub: true }) overwrites the subject's stored values through the rewrite of stored payloads](./retention-and-privacy/48-forget-subject-scrub-true-overwrites-the-subject-s-stored.md)

## Process managers

## Drivers

## Audit and integrity

- [ ] [48 - The access record is sealed by the tamper-evident log](./audit-and-integrity/48-the-access-record-is-sealed-by-the-tamper-evident-log.md)
