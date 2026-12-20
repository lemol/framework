# AGENTS.md

`@lemol/framework` holds domain-free event-sourcing primitives for TypeScript
and Bun, with one subpath export per module.

## Rules

- **Blank lines carry structure.** Separate value consts from function
  consts; leave a blank line after a multi-line const, between consts and
  a following call, around every `if`, loop, `switch` and `try`, and
  before `return`. An `if` whose body spans lines takes braces; a one-line
  `if (x) return y` does not. `bun lint` enforces this from the
  oxlint-format `.oxlintrc.json` (local rules in `lint/style.js`), and
  `bun fmt` formats (`.oxfmtrc.json`); `bun run fix` applies both.
- **One gate.** `bun run check` runs lint, typecheck, tests and boundaries.
  The typecheck covers `src`, `test` and `examples`.
- **Effect version.** `effect` is an exact peer dependency. Before
  writing Effect code, read `node_modules/effect/AGENTS.md` completely.
- **Modules by store.** `core` knows no store. A `*-sqlite` module never
  imports a `*-pg` one, nor the reverse; what both need goes in `core`.
  `eventstore-d1`, `eventstore-do` and `eventstore-libsql` are SQLite
  reached another way and build on the SQLite modules.
  `test/boundaries.test.ts` enforces all of this.
- **Drivers are one file each.** No module but a driver's own imports a
  driver. Postgres modules depend on Effect's `SqlClient`; a driver
  provides it: `src/eventstore-pg/effect-pg.ts` (the only file that
  imports `@effect/sql-pg`, an optional peer) and
  `src/eventstore-pg/bun-sql.ts`, the latter through the `PgDriver`
  interface in `driver.ts`. SQLite modules depend on `SqliteDatabase` and
  `SqliteAsyncDatabase`; `bun-sqlite.ts`, `node-sqlite.ts`, `sql-js.ts`,
  `eventstore-d1`, `eventstore-do` and `eventstore-libsql` provide them.
  `src/eventstore-libsql/index.ts` is the only file that imports
  `@libsql/client`, and `src/eventstore-sqlite/sql-js.ts` the only one that
  imports `sql.js`; both are optional peers. Drivers for one store export
  the same entry point (`layerPg`, `layerSqlite`) with the same options.
- **One seam for cryptography.** Modules import `#crypto`, never
  `node:crypto`. The `imports` of `package.json` resolve it to
  `src/crypto/node.ts`, the only file that imports `node:crypto` and the
  only one that uses `Buffer`, or to `src/crypto/noble.ts`, the only file
  that imports the `@noble` libraries, which are optional peers pinned
  exactly. A browser build gets the second; `workerd` comes first in the
  list, so a Worker keeps `node:crypto`. Everything in the seam is
  synchronous. A new primitive goes in `types.ts` and in both files, and
  both pass the same tests: `test/crypto/primitives.test.ts` has each read
  what the other wrote, `bun run test:crypto:pure` runs the privacy and
  integrity suites on the second, and `test/crypto/browser.test.ts` runs a
  browser bundle with Node's globals taken away.
- **The sql.js driver runs in a browser.** `sql-js.ts` imports nothing from
  Node or Bun, and its database is in memory only: it refuses a file. It
  reads SQLite's extended result code from sql.js's errors (`code`,
  `errcode`), which is why `sql.js` is pinned to an exact version.
- **Every driver passes the same tests.** `FRAMEWORK_PG_DRIVER=bun` runs
  the Postgres suites on Bun's client (`bun run test:pg:bun`); the default
  is Effect's. `test/eventstore-pg/driver.test.ts`,
  `test/eventstore-sqlite/driver.test.ts` and the contract suite run on
  every driver in one go. D1 tests run on a real local D1, through
  Miniflare (`test/support/sqlite.ts`). A test that needs what one driver
  cannot have says so by name there (`memoryOnly`, `fullText`) instead of
  leaving the driver out of the list.
- **An asynchronous SQLite has no transaction.** What must be atomic on
  `SqliteAsyncDatabase` goes in one `batch`; a read cannot be part of it.
  A checkpoint moves by compare-and-swap (`guardStatement`).
- **Examples are tests.** Each `examples/*/main.ts` checks its own outcome
  and `test/examples.test.ts` runs them. Keep them simple and complete.
- **Postgres tests run against a real database.** They use
  `postgres://localhost:5432/fw`, or `FRAMEWORK_PG_URL`, each fixture in a
  schema of its own (`test/support/pg.ts`), and are skipped only when the
  default is unreachable. Another transaction anywhere in the database can
  hold the reader's horizon back, so a test waits for a position
  (`catchUp`, `reader.tip`) instead of asserting how much one read returns.
- **Select `xid8` as text.** Effect's driver cannot decode it; `rows.ts` and the
  checkpoint queries cast `transaction_id::text`. Never `RETURNING *` from
  the events table.
