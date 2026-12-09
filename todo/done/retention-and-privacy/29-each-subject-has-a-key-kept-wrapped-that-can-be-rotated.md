---
title: Each subject has a key, kept wrapped, that can be rotated, expired and
  destroyed for good
group: Retention and privacy
completed_at: 2026-12-09T17:03:19Z
outcome: completed
---
**Why.** Erasing by destroying a key is only as good as the key's handling, and the payload transform leaves that to the application. Each part is easy to get subtly wrong: a cache that keeps a destroyed key usable on another instance; a backup of the key table that outlives the erasure; a key minted again for a subject who was forgotten. Losing a key by accident is the opposite failure, and regulators count it as a breach of availability (EDPB Guidelines 9/2022). PCI DSS asks that the key that wraps be kept apart from the keys it wraps (3.6.1) and that keys have a lifetime and an end (3.7.4, 3.7.5).

**What to build.**
- **`SubjectKeys`,** a service: `keyFor(subject)` finds or makes the subject's current key; `open(keyId, version)` finds the one a stored value names; `destroy(subject)`; `status(subject)`.
- **Stores.** A table of wrapped keys on Postgres, on synchronous SQLite and on D1, each row with an opaque random key id, a version, the wrapped bytes, which master key wrapped it, and its dates. One held in memory, for tests.
- **A master key.** `KeyWrap` is a second small service, `wrap` and `unwrap`, so that the bytes in the table are useless without something the database does not hold. Shipped: AES-256-GCM under a key from `Config.redacted`, with the row's key id and version as associated data, so a wrapped key cannot be moved to another row. The interface is small enough for an application to put AWS KMS, Google Cloud KMS or Vault Transit behind it; no cloud SDK is a dependency.
- **Destroyed is a state, not an absence.** `destroy` removes the wrapped bytes and keeps the row, marked. `keyFor` then fails with a typed `SubjectForgotten` instead of minting a new key; Chronicle calls this an erasure fence.
- **Every instance learns.** An unwrapped key is held in memory for a bounded time. On Postgres a `destroy` is notified to every instance, which drops it at once; elsewhere the bound is the whole of the delay. An append checks the key's row in its own transaction, so a stale cache can read for that long but never write.
- **Rotation.** The master key: rows are wrapped again under a new one, in batches, and no event is touched. A subject's key: a new version is used from now on and stored values keep naming the version that wrote them.
- **Expiry.** A key may be made with an end; a sweeper on every instance destroys the ones past it, as idempotency keys are pruned. Data whose key has expired reads as erased.

**Decide first.**
- One key per subject, or one per subject and period, which lets a retention rule expire a year of someone's data and keep the rest.
- A key above the subject's — per tenant — so that offboarding a tenant is one destroy.
- How a synchronous store unwraps. `node:crypto` is synchronous and present wherever a synchronous SQLite driver is; a master key behind a network call is not, and its keys have to be opened before the transaction.
- NIST SP 800-57 suggests a few years of use for a data key. A subject's key that must read for decades is a stated exception, or the master key's rotation is the answer.

Record the choices in this task before building.

**Decided.**
- A key is destroyed at once, in the transaction that asks, and there is no undo. A wait would need a way back for read models that already deleted their rows, and is that much longer the data can return. The safety is before the act: an erasure is requested and then carried out, two steps with a ledger between them, and a subject an operator is unsure of is restricted, which can be lifted.
- Where the table lives. Beside the events by default, on every store: a key is made in the transaction or batch that first uses it. On Postgres the key store takes a client of its own, which defaults to the application's; pointed at another database, the keys can have a backup retention as short as the erasure deadline, and a key is then made before the append. The docs say what the default means: every backup of the data is a backup of the keys, and a restore brings a forgotten subject back until the erasures are applied again.
- Where the code lives. The services and the store in memory go in a new subpath `privacy`, which imports only `core`; the tables in `privacy-pg` and `privacy-sqlite`, with D1 building on the SQLite one. `test/boundaries.test.ts` gains the rule that `privacy` imports nothing but `core`.

**Tests first.**
- Three nodes ask for a new subject's key at once and one key results.
- After `destroy` on one node, no node can open the key once the bound has passed, and on Postgres at once; `keyFor` fails with `SubjectForgotten` on all of them.
- After the master key is rotated, every row names the new one and a value written before still opens.
- A wrapped key copied onto another subject's row does not unwrap.
- An expired key is destroyed by the sweeper, once, with three nodes sweeping.
- One suite, passed by the Postgres store on both drivers, the SQLite store on both drivers, the D1 store and the one in memory.

**Example.** The shape intended; names may change in the building.

```ts
const Keys = layerPgSubjectKeys({ cacheFor: "30 seconds" }).pipe(
	Layer.provide(layerLocalKeyWrap(Config.redacted("PERSONAL_DATA_MASTER_KEY"))),
);

const keys = yield* SubjectKeys;

yield* keys.destroy("cus-1");
yield* keys.status("cus-1");
// { state: "destroyed", destroyedAt: … }

yield* rewrapSubjectKeys({ to: nextMasterKey });
// { rewrapped: 18230 }
```

Extend `examples/pg-forget/main.ts` to take its keys from this, and rotate the master key halfway through.

**Docs.** README: where the keys are, who can read them, and what a key in a backup, a replica, a write-ahead log or D1's Time Travel (30 days, always on) means for an erasure — it is complete when the last copy of the key has aged out. That WebCrypto and `node:crypto` are not validated cryptographic modules, and that `KeyWrap` is where one goes.

**Done when.** An application gets per-subject keys that are wrapped, cached safely, rotated and destroyed for good without writing any of it, and `bun run check` passes.

**Out of scope.** A client for any key management service; hardware security modules; splitting a key among several holders.

## Comments

### @agent at 2026-12-09 17:03:19 +00:00

Done in 3 slices (split by the splitter, split#1):
- privacy-pg         Postgres wrapped-key store and notify  landed 20d1d8e
- privacy-sqlite-d1  SQLite and D1 wrapped-key stores       landed 2cd681d
- example-docs       Example integration and erasure docs   this change

run 01M9DRZ6NRRFT35DHX8ADEK9NQ
