# `gdpr()`

`gdpr(options)` turns on what the GDPR asks of the framework's parts, each
setting with the article it serves. It is written with `definePreset`, as an
application writes a regime of its own. It serves the clauses below; it does
not say that an application meets the regulation, and the last section lists
what the regulation asks that no setting can provide.

```ts
import { gdpr, layerPrivacy } from "@lemol/framework/privacy";

const Privacy = layerPrivacy(
	gdpr({ retention: { after: "3 years", from: "last-event", then: "forget-subject" } }),
).pipe(Layer.provide(Keys));
```

[`examples/pg-gdpr`](../../examples/pg-gdpr/main.ts) is a small domain with
this one call, checks of what it turned on, and one refusal at start. The
call reaches every part but the erasure, which does not yet take a source's
protection from the preset: the example installs its erasure with the
retention, and makes it with the protection and the retention.

## Settings

"All" is every declared category, or the whole application for a setting no
category holds.

<!-- settings -->
| Setting | Applies to | Value | Clause | What the framework does with it |
| --- | --- | --- | --- | --- |
| `protection` | all | `["encrypted","kept-apart"]` | GDPR Art. 32(1)(a) | A repository, snapshot or tagged store that states no `protect` is built with `encrypted()`; one that states `keptApart()` keeps it; `unprotected()` or a protection of another name is refused at start. |
| `failure-text` | all | `"safe"` | GDPR Art. 5(1)(f) | A consumer of a declared source that gives no `failureText` records errors that hold no value; `"full"` needs `failureTextReason`. |
| `retention.required` | all | `true` | GDPR Art. 5(1)(e) | A declared source with no retention rule of its own takes the `retention` option; a rule other than it is refused at start. |
| `erasure` | all | `"allowed"` | GDPR Art. 17(1) | `forget` erases a subject when asked; combined with a preset that defers or refuses erasure, `combine` asks which holds. |
| `spans.aggregate-id` | all | `"hashed"` | GDPR Art. 25(1) | Repositories and consumers of declared sources hash aggregate ids in spans and log lines; `"plain"` needs `aggregateIdReason`. |
| `forget.hook` | all | `"required"` | GDPR Art. 17(1) | A projection over a declared source with no `forget` hook is refused when its projector or bus is built. |
| `forget.scrub` | all | `true` | GDPR Art. 17(1) | `forget` also overwrites the subject's stored values, after its transaction, in batches, so no ciphertext of theirs stays in the events table. |
| `export` | all | `true` | GDPR Art. 15(3), 20(1) | Declared on, and listed by `describePrivacy`; an override that turns it off at a place is accepted only with a reason on record. No part reads it yet: `exportSubject` exports a subject whether it is on or off, so the application wires export and decides who may call it. |
<!-- settings -->

## Options

- `scrub` — `true` by default. `gdpr({ scrub: false })` leaves the stored
  events as they were after `forget`: the ciphertext stays, its key
  destroyed. `describePrivacy` lists the choice as `from: "option"`.
- `retention` — the rule a declared source takes when it states none, such as
  `{ after: "3 years", from: "last-event", then: "forget-subject" }`. Listed
  as `retention.rule`, `from: "option"`. With no `retention`, each declared
  source states its own.

## What it refuses at start

- A source that turns protection off, or names a protection the preset does
  not accept: a `PolicyViolation` naming the source, the path and Art. 32(1)(a).
- A projection over a declared source with no `forget` hook, where one is put
  together by hand: `defineProjection` refuses it before that.
- A source built outside `layerPrivacy` on a database the preset is in force
  for: an `outside-preset` finding for each declared field.

## What no setting provides

The framework has no part for these; the application does them, or they are
done outside it:

- Choosing a lawful basis for each purpose (Art. 6, 9), and recording consent
  where it is the basis (Art. 7).
- The record of processing activities (Art. 30): `describePersonalData` lists
  declared fields, not purposes, recipients or transfers.
- Choosing retention periods (Art. 5(1)(e)): the preset requires a rule; it
  does not know how long is right.
- Verifying who asks for access, erasure or export, and answering within the
  time the regulation sets (Art. 12).
- Deciding the exceptions to erasure (Art. 17(3)) and telling recipients
  (Art. 19).
- Copies outside the event store: backups, logs kept elsewhere, exports
  already sent, processors' systems (Art. 28), and fields nobody declared.
- Access control, authentication and key custody (Art. 32): the preset
  encrypts with the keys it is given.
- Impact assessments (Art. 35), breach detection and notification (Art. 33,
  34), transfers (Chapter V) and a data protection officer (Art. 37).

`makePgErasure` and `makeSqliteErasure` are given each source with the
protection its repository took: they do not yet take it from the preset, and
refuse a declared source that states none.
