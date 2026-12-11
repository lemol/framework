---
name: personal-data
description: Take an application using @lemol/framework from undeclared event schemas and a rule's text to a privacy preset of its own. Use this skill whenever the user mentions personal data, privacy, declaring fields, GDPR, HIPAA, PCI DSS, retention, erasure, forgetting a subject, or asks for a preset, a policy, or whether their application complies — even if they do not name this skill. It declares fields, sorts a rule into settings, own code and what is not met here, writes the preset, and works through the check at start.
---

# Personal data: from schemas and a rule's text to a preset

One skill for the whole of it: declare first, then write the preset. The
second leans on the first — never write a preset over undeclared schemas.

## Before writing anything, read the installed version

Names here may change in the building. Resolve `@lemol/framework` from the
application's manifest and lockfile, as in `docs/implementation/guide.md`,
and read the installed package before writing anything:

- Its `package.json` `exports` and exact peer versions.
- The preset API it ships: `definePreset`, `combine`, `PresetConflict`,
  `layerPrivacy`, `describePrivacy` (from `@lemol/framework/core` and
  `@lemol/framework/privacy`).
- The declaration API: `personal`, `notPersonal`, `undeclaredFields`,
  `describePersonalData`, `checkPolicy` (from `@lemol/framework/core`).
- `docs/personal-data.md` and the `docs/presets/` pages in the installed package
  for what each setting reaches and what each regime asks that no setting
  provides. `examples/pg-gdpr` and `examples/pg-own-preset` show the wiring.

Import public subpaths only, never internal paths. If the installed package
lacks an export this skill names, stop and say which version is installed
and what is missing — do not work around it by reaching inside.

The application gets this skill by copying `skills/personal-data` from the
repository at the tag it installed, into `.agents/skills/`, `.claude/skills/`,
or both, so the skill matches the API it describes.

## The rule's text comes from the user alone

Work only from rule text the user puts in front of you: an attached
document, a pasted clause, a file they name. Never fetch a link, never search
the web for regulation text, never quote a clause from memory. If the user
gives only a link or a regime's name, ask for the text before going on.
Every clause the preset carries must come from text the user supplied, and
you say which text each came from. The one exception is a clause the
installed preset or `describePrivacy` already records: you may report it as
that preset's, attributed to it, while saying you were shown no text of that
clause and quoting none of its wording.

## 1. Declaring: walk every field, ask whose

Walk the application's sources, commands, and snapshot codecs — events and
snapshots hold the values, commands show what arrives. For each field propose
`personal(…)` or `notPersonal(…)` with the reason, reading what is already
declared rather than re-deciding it:

- `personal(Schema.String, { category, erased })`: what kind
  (`name`, `contact`, `address`, `identifier`, `financial`, `health`,
  `biometric`, `location`, `free-text`, `card-number`, or a custom
  `{ name, special }` pair that says explicitly whether it is special),
  and what the field reads as once its subject is forgotten (`erased`,
  which must type-check against the field).
- `subject`: whose the field is — the name of a field of the same event
  holding the subject's id, or the aggregate where the id is the key. A
  field about someone else states its own.
- `notPersonal(…)`: an explicit decision with the reason, for fields that
  could look personal and are not.

Where you cannot tell, ask — above all whose a field is. Never guess a
subject. A subject's id stays opaque (a generated id, never an email
address or a name): say so when a schema puts personal values in ids, tags,
metadata, or diagnostics.

Then show the map from `describePersonalData` over the sources for a person
to review, before any preset is discussed. Keep the inventory current: new
schemas mean new declarations.

## 2. From the rule to the three places

Break the user's text into requirements, and put each in one of three
places, in a table the user sees before any code is written:

| Requirement (with its clause) | Met by a setting the framework has | Met by something the application adds | Met by nothing here |
| --- | --- | --- | --- |

- **Met by a setting**: protection, failure text, recorded reads, retention
  rules and minima, erasure, forbidden categories, forget hooks and scrub,
  export, readers, emergency purposes, read retention, correction,
  dispatch actors, sealed logs — with the setting and the clause it serves.
- **Met by the application's own code**: a category, a protection or a rule
  of its own (as in `examples/pg-own-preset`), with a sketch of it. A rule
  runs at start over the sources and fields it is given; a behaviour no part
  has — residency, a new state of a subject, a new place data is kept — is a
  change to the framework, not a preset, and goes in the third column even
  when a rule could check for it.
- **Met by nothing here**: an organisational duty (training, notices,
  processor agreements, backups and their retention, key custody, data sent
  elsewhere), or a behaviour the framework would need to gain. These are
  listed and never papered over: no code is proposed for them.

Proceed with the preset only for the first two groups, and only after the
user has seen the table.

## 3. Writing it: the preset, the check, the findings

Write the preset with `definePreset`, each entry carrying the clause the
user's text gave it. Combine regimes with `combine`, and where two ask for
opposite things, stop with the `PresetConflict` and ask the application to
decide — do not pick. Apply it with `layerPrivacy`, which every repository,
snapshot and tagged store is built under; a place that weakens what the
preset sets fails at start unless the user states the reason on record
(`failureTextReason`, `aggregateIdReason`), and you weaken nothing without
the user saying so.

Then run the check at start over the wiring the application actually uses —
the same sources, snapshots, consumers, access and erasure options — and work
through its findings one by one, never in bulk:

- A missing `forget` hook on a projection over a declared source.
- A source without the protection the preset asks for.
- A consumer on the full failure text where the preset asks for safe.
- A source built outside the preset (`outside-preset`): give `layerPrivacy`
  the database layer the stores use.
- A forbidden category stored in any schema: remove it, never keep it.

A finding is closed by changing the wiring, deciding a conflict, or stating
a reason the user approved — never by editing the check away.

## 4. Showing it: the scan and what is in force

Show two things for the user to review:

- A test with the forget conformance suite (`forget-suite` of
  `@lemol/framework/privacy-sqlite` or `@lemol/framework/privacy-pg`) over
  the application's own steps, and the value scan (`findSqliteValues`,
  `findSqliteAsyncValues`, `findPgValues`) for a subject's values after
  `forget`. Name what a clean scan proves and what it does not: it proves
  the strings named are absent, not that no personal data is.
- The output of `describePrivacy`: each setting, where it came from
  (`preset`, `option`, `decision`, `override`), and the clause it serves.

## What this skill does not do

- It does not give legal advice, and it does not say an application is
  compliant. Asked "is this compliant?", answer with what is set (each with
  its clause) and what is not covered — and stop there.
- It does not quote a clause it was not shown. Asked to cite what no
  supplied text contains, say it was shown none.
- It weakens no setting of a preset without the user saying so.
- It does not run `forget`, a scrub, or a rewrite against a real database.
  Those run on disposable instances, as in `docs/implementation/guide.md`;
  destructive maintenance stays separate from implementation.
