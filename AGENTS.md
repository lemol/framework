# AGENTS.md

`@lemol/framework` holds domain-free event-sourcing primitives for TypeScript
and Bun, with one subpath export per module.

## Rules

- **Blank lines carry structure.** Separate value consts from function
  consts; leave a blank line after a multi-line const, between consts and
  a following call, around every `if`, loop, `switch` and `try`, and
  before `return`. An `if` whose body spans lines takes braces; a one-line
  `if (x) return y` does not. oxlint enforces this (`.oxlintrc.json`,
  local rules in `lint/style.js`) and `bun fmt` formats (`.oxfmtrc.json`);
  `bun run fix` applies both.
- **One gate.** `bun run check` runs lint, typecheck, tests and boundaries.
- **Effect version.** `effect` is an exact peer dependency. Before
  writing Effect code, read `node_modules/effect/AGENTS.md` completely.
