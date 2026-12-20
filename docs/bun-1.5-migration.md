# Bun 1.5.0 migration (2026-12-20)

A dated record of moving the framework from Bun 1.4.4 to 1.5.0.

## What changed

| Area | Before | After |
| --- | --- | --- |
| CI | `bun-version: 1.4.4` | `bun-version: 1.5.0` |
| `@types/bun` | `latest`, locked at 1.4.4/1.4.5 | `latest`, locked at 1.5.0 (root and `apps/inspector`) |
| Lint | `oxlint --disable-nested-config` | `bun lint --no-script --disable-nested-config`, same `.oxlintrc.json`; oxlint removed |

Commits: 523d059, 36b34af, dac1642, 241a795.

Nothing broke on 1.5.0. `bun run check` passed before and after (3426 pass,
3 skip, 0 fail; boundaries 21; inspector 36), with the Postgres suites;
`test:pg:bun` (787), `test:contracts` (18) and `test:git-consumer` (2) passed too.

## Lint: oxlint to bun lint

`bun lint` reads `.oxlintrc.json` including `jsPlugins` (`@stylistic` and
`lint/style.js` run in JavaScript, the rest natively). Nothing stays on oxlint.

- Bun files `typescript/no-non-null-asserted-nullish-coalescing` and
  `unicorn/no-useless-error-capture-stack-trace` outside correctness and
  suspicious, so the config names them. `$schema` went with the oxlint package.
- Ten planted violations (const-groups, the five padding cases, curly,
  use-isnan, the two rules above): identical findings at the same line and
  column; `--fix` output byte-identical. Whole repo: 0 from both, 411 files.
- One edge: oxlint flags `x! ?? y` for a `declare const` with no initializer;
  bun lint, like upstream typescript-eslint, exempts it.
- Time (interleaved, 7 runs, load ~17): oxlint 609 ms (574–796), `bun lint`
  263 ms (215–318). At load 1.3: 435 ms against 170 ms.

## Workarounds

| Workaround | On 1.5.0 | Action |
| --- | --- | --- |
| Local `SafeIntegerStatement`: `@types/bun` omitted `Statement.safeIntegers` | 1.5.0 types declare `safeIntegers(enabled): this` | removed |
| `[...pgDrivers]` copies for `describe.each` (17 sites) | readonly arrays accepted by the 1.4.4 and 1.5.0 types | removed |
| `bun:sqlite` answers a missing row with `null`; names the extended result code | unchanged (`SQLITE_CONSTRAINT_UNIQUE`, errno 2067) | kept, still accurate |
| `apps/inspector/hmr-jsx.ts`, ECONNRESET `TypeError` shape | not re-verified | kept |
