# `hipaa({ keepAtLeast })`

`hipaa(options)` turns on what the HIPAA Security and Privacy Rules ask of
the framework's parts, for the `health` category, each setting with the
section of 45 CFR it serves. It is written with `definePreset`, as an
application writes a regime of its own. It serves the sections below; it does
not say that an application meets the rules, and the last section lists what
they ask that no setting can provide.

```ts
import { hipaa, layerPrivacy } from "@lemol/framework/privacy";

const Privacy = layerPrivacy(hipaa({ keepAtLeast: "6 years" })).pipe(
	Layer.provide(Keys),
);
```

[`examples/pg-hipaa`](../../examples/pg-hipaa/main.ts) is a small domain with
this one call, checks of what it turned on, and one refusal at start. The
call reaches every part but the erasure, which does not yet take a source's
protection from the preset: the example installs and makes its erasure with
the protection.

## Settings

"All" is every declared category, or the whole application for a setting no
category holds.

<!-- settings -->
| Setting | Applies to | Value | Clause | What the framework does with it |
| --- | --- | --- | --- | --- |
| `reads.reader` | all | `"required"` | HIPAA 45 CFR 164.312(a)(1) | A load of protected values outside `withAccess` is refused with `AccessNotDeclared` and hands back nothing. |
| `reads.emergency` | all | `["emergency"]` | HIPAA 45 CFR 164.312(a)(2)(ii) | A read for one of these purposes is always recorded, marked as emergency access, and `accesses({ emergency: true })` lists it for review. |
| `correction` | all | `"new-event"` | HIPAA 45 CFR 164.526 | A correction is a new event: `correct`, which replaces kept-apart values in place, is refused under the preset, naming the clause. |
| `dispatch.actor` | all | `"required"` | HIPAA 45 CFR 164.312(b) | A dispatch that names no `actor` is refused, naming the section. |
| `log` | all | `"sealed"` | HIPAA 45 CFR 164.312(c)(1) | A dispatch through a command bus is refused until a log sealer runs on the database (`makePgLogSealer`, `layerPgLogSealer`). |
| `protection` | health | `["encrypted"]` | HIPAA 45 CFR 164.312(a)(2)(iv) | A source holding health data is built with `encrypted()`; `keptApart()` or `unprotected()` is refused at start. |
| `failure-text` | health | `"safe"` | HIPAA 45 CFR 164.502(b) | A consumer of a source holding health data records errors that hold no value; `"full"` needs `failureTextReason`. |
| `reads` | health | `"recorded"` | HIPAA 45 CFR 164.312(b) | A read of health data inside `withAccess` is recorded: one access record per subject and scope it opens in that call, so a call that opens two subjects writes two. |
| `retention.required` | health | `true` | none: the period is the caller's | A source holding health data carries a retention rule; the preset supplies none. |
| `retention.minimum` | health | `"6 years"` | none: the period is the caller's | The `keepAtLeast` given; a source's rule that keeps health data for less is refused at start. |
| `erasure` | health | `"deferred"` | none: a framework choice | `forget` within the minimum answers `deferred`, and the sweeper carries it out once the minimum has passed. |
<!-- settings -->

The value of `retention.minimum` is the `keepAtLeast` given: `"6 years"` in
the table is the call above.

## Options

- `keepAtLeast` — required, and `hipaa()` without it does not compile. There
  is no one right period: six years is HIPAA's rule for documentation
  (164.316(b)(2)), and a medical record's is set by state law, so the preset
  supplies none. Listed as `retention.minimum`, `from: "option"`.
- `emergencyPurposes` — the purposes that are emergency access, `["emergency"]`
  by default. Listed as `reads.emergency`, `from: "option"` when given.

## What it refuses at start

- A source that keeps health data apart instead of encrypting it, or turns
  protection off: a `PolicyViolation` naming the source, the path and
  164.312(a)(2)(iv).
- A source whose retention rule keeps health data for less than `keepAtLeast`.
- A source built outside `layerPrivacy` on a database the preset is in force
  for.

Combined with `gdpr()`, the two ask for opposite erasure of health data:
`combine` fails, naming `erasure`, until the application decides it:
`combine(gdpr(), hipaa({ keepAtLeast }), { decide: { erasure: { health: "deferred" } } })`.

## What no setting provides

The framework has no part for these; the application does them, or they are
done outside it:

- The risk analysis and risk management (164.308(a)(1)), workforce training
  and sanctions, and the policies and their documentation (164.316).
- Authenticating the person behind `actor` (164.312(d)): the preset requires
  a name, and trusts the one given.
- Transmission security (164.312(e)), backups and contingency plans
  (164.308(a)(7)).
- Reviewing the access records (164.308(a)(1)(ii)(D)): the preset records
  reads and lists emergency ones; someone has to read them.
- The accounting of disclosures (164.528): `accesses` lists reads, and the
  application decides which are disclosures and adds those it made outside
  the framework.
- Amendment requests (164.526): deciding them, linking the amendment, and
  telling those who received the record.
- Business associate agreements (164.502(e), 164.504(e)), the notice of
  privacy practices (164.520), and breach notification (164.400–414).
- The minimum necessary standard (164.502(b)) beyond error text: who may see
  what is the application's access control.
- The retention period itself, which the caller supplies.

`makePgErasure` and `makeSqliteErasure` are given each source with the
protection its repository took: they do not yet take it from the preset, and
refuse a declared source that states none.
