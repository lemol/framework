---
title: Erasure takes a source's protection from the preset in force
---
**Why.** Under `layerPrivacy(gdpr())` a repository that states no `protect`
is built with `encrypted()`, but `makePgErasure` and `makeSqliteErasure`
run `refuseUnprotectedSources` over the sources they are given and refuse
the same source: "Member declares personal fields and is not protected:
forget can neither erase nor hold off its data". So an application under a
preset still writes `protect: encrypted()` into the source it hands the
erasure (and the sweeper), a second line of privacy wiring the preset was
meant to remove. `examples/pg-gdpr`, `pg-hipaa` and `pg-own-preset` do
exactly that, with a comment, and `docs/presets/*.md` and
`docs/personal-data.md` say so.

Reproduce: remove `protect: encrypted()` from the erasure sources in
`examples/pg-gdpr/main.ts` and run it.

**What to build.** Under `PrivacySettings`, an erasure source that states
no `protect` takes the protection its repository took under the preset (or
the reader of every form the preset accepts, as consumers do through
`readerProtection`), on Postgres, SQLite, D1 and libSQL; with no preset,
the refusal stays. Then drop the stated protection from the examples and
the sentence from the docs.

**Done when.** Under `layerPrivacy(gdpr())` alone, `forget` on a source
with no `protect` erases and scrubs on every driver, and `bun run check`
passes.
