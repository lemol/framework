# `pciDss()`

`pciDss(options)` turns on what PCI DSS v4.0 asks of the framework's parts
for cardholder data, each setting with the requirement it serves. It is
written with `definePreset`, as an application writes a regime of its own. It
serves the requirements below; it does not say that an application meets the
standard or is assessed against it, and the last section lists what the
standard asks that no setting can provide.

```ts
import { layerPrivacy, pciDss } from "@lemol/framework/privacy";

const Privacy = layerPrivacy(pciDss()).pipe(Layer.provide(Keys));
```

[`examples/pg-pci`](../../examples/pg-pci/main.ts) is a small domain with
this one line of wiring, checks of what it turned on, and one refusal at start.

## Settings

"All" is every declared category, or the whole application for a setting no
category holds.

<!-- settings -->
| Setting | Applies to | Value | Clause | What the framework does with it |
| --- | --- | --- | --- | --- |
| `reads.keep` | all | `"12 months"` | PCI DSS 10.5.1 | Nothing deletes an access record, so recorded reads outlast twelve months; the setting holds the period for `describePrivacy` and for a preset combined with it, and no part shortens it. |
| `log` | all | `"sealed"` | PCI DSS 10.3.4 | A dispatch through a command bus is refused until a log sealer runs on the database. |
| `protection` | card-number | `["encrypted","kept-apart","keyed-hash"]` | PCI DSS 3.5.1 | A source holding a card number is built with `encrypted()`; one that states `keptApart()` or a protection named `keyed-hash` keeps it; `unprotected()` is refused at start. |
| `failure-text` | card-number | `"safe"` | PCI DSS 3.4.1 | A consumer of a source holding a card number records errors that hold no value; `"full"` needs `failureTextReason`. |
| `reads` | card-number | `"recorded"` | PCI DSS 10.2.1.1 | A read of a card number inside `withAccess` is recorded: one access record per subject and scope it opens in that call, so a call that opens two subjects writes two. |
| `forbidden` | card-verification | `true` | PCI DSS 3.3.1.2 | A schema with a field declared `card-verification` is refused at start, in any source. |
| `forbidden` | track-data | `true` | PCI DSS 3.3.1.1 | A schema with a field declared `track-data` is refused at start, in any source. |
<!-- settings -->

`keyed-hash` names a protection the application writes: a `Protection` whose
`name` is `keyed-hash`. The framework ships none; the preset accepts it, and
never applies it by itself.

## Options

- `cardCategories` — the categories that hold a card number, `["card-number"]`
  by default. Each takes the `protection`, `failure-text` and `reads` rows
  above, listed `from: "option"` when given.

## What it refuses at start

- A schema that declares a security code or track data, in any source: a
  `PolicyViolation` naming the source, the path and 3.3.1.2 or 3.3.1.1.
  Encrypting it does not make it allowed after authorization.
- A source holding a card number that turns protection off.
- A source built outside `layerPrivacy` on a database the preset is in force
  for.

## What no setting provides

The framework has no part for these; the application does them, or they are
done outside it:

- Rendering the card number unreadable wherever it is stored (3.5.1):
  keeping it apart alone does not, since the values table holds it whole;
  a keyed hash must cover the entire number, with its key managed as 3.5.1.1
  says. Encryption depends on the keys it is given.
- Key management (3.6, 3.7): generation, custody, rotation
  (`rewrapSubjectKeys` rotates the wrapping key; the schedule is yours) and
  retirement.
- The retention and disposal policy for cardholder data (3.2.1), and
  deciding what is stored at all.
- Masking the card number where it is displayed (3.4.1): safe failure text
  covers errors, not screens or reports.
- Undeclared copies: a card number typed into a free-text field nobody
  declared (`redactPgEvent` clears one found later), logs kept elsewhere,
  backups.
- Network security, secure configuration, transmission (Requirements 1, 2,
  4), anti-malware (5), secure development (6), access control and
  authentication (7, 8), and physical security (9).
- Keeping the latest three months of audit log immediately available for
  analysis (10.5.1). `reads.keep` declares the twelve-month minimum, and
  nothing deletes an access record; how quickly older records can be
  searched, and where they are archived, is the application's.
- Reviewing audit logs (10.4), time synchronisation (10.6), testing (11),
  and policies and scope (12).
