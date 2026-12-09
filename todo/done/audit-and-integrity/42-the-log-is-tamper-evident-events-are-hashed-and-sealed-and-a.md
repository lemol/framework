---
title: "The log is tamper-evident: events are hashed and sealed, and a verifier says
  where it breaks"
group: Audit and integrity
completed_at: 2026-12-09T18:40:52Z
outcome: completed
---
**Why.** An event log is offered as an audit trail, and it is one only if a row changed behind the application's back can be found. Today any role that may `UPDATE events` can change history and nothing notices. Rules that ask for a record's integrity ask for exactly this: HIPAA's integrity and audit controls (45 CFR 164.312(b), (c)), 21 CFR Part 11's audit trails, PCI DSS requirement 10 on protecting audit logs, and the audit-trail alternative of SEC rule 17a-4. Certificate Transparency and immudb chain hashes; Azure SQL Ledger keeps a digest outside the database.

**What to build.**
- **A hash per event,** computed by the sealer as it reads the event and kept in a table of the sealer's own: SHA-256 over a canonical form of what is stored — ids, stream, version, type, schema version, payload, metadata, the instant it happened. It is taken over the payload as stored, after any protection, so destroying a subject's key changes no hash. The events table and the append are as they are today.
- **Seals.** The sealer is a consumer behind a checkpoint, added like a projector by an application that wants it. It walks the log in its final order and, every so many events, writes a seal: the position it reached and a hash chained from the previous seal over every event hash since. Writers are not serialized by it and take no new lock. A seal is the only place the order of the whole log is committed to, so a removed event, a reordered one and an altered one all break it.
- **Signed and taken out.** A seal may be signed with a key the database does not hold, and an `onSeal` hook is given each one, to store where the database's own administrators cannot write: object storage with a lock, a timestamping service, another account.
- **`verifyLog({ from, to })`** recomputes and answers with the first break and its kind — altered, missing, out of order — or with the position it verified up to. Events after the last seal are reported as not yet sealed, not as sound.
- **Changes that are meant.** An archive or a tombstone (task 9) and a recorded rewrite of a payload are not tampering. Each leaves a record that is sealed in its turn, and `verifyLog` reports them as what they are.
- **Refusing the write in the first place,** on Postgres: a migration that revokes `UPDATE` and `DELETE` on the events table from the application's role, as a documented option, since a hash finds a change and a grant prevents one.

**Decide first.**
- The canonical form. Postgres stores `jsonb` normalized, so the bytes written are not the bytes read back; RFC 8785 (JCS) computed in the application is one answer.
- The signature: an HMAC under a key from `Config.redacted`, or Ed25519 so that a verifier needs no secret.

Record the choices in this task before building.

**Decided.**
- Seals over the whole log by a consumer, not a chain per aggregate written with each event. A seal sees an event altered, removed or out of order anywhere, tagged events included, and a whole aggregate deleted, which a per-aggregate chain does not.
- Nothing is added to the events table or to an append. A hash stored in an event's own row can be changed by whoever changes the row; the sealer computes each event's hash when it reads it. Tamper evidence is a layer an application adds, and one that does not add it pays nothing.
- The price is known and documented: events newer than the last seal are not yet covered, and the sealer has to be running.
- **Canonical form: RFC 8785 (JCS)** computed in the application in pure TypeScript, so Postgres `jsonb` normalization and SQLite `TEXT` produce byte-identical UTF-8 before hashing. Each event is hashed in two levels — `envelopeHash` (ids, stream, version, event type, schema version, metadata, `occurredAt` as ISO-8601 UTC; excluding `archived` so archiving breaks no hash) and `payloadHash` (SHA-256 over canonical JCS of stored `payload`), combined into `eventHash` — so a recorded payload rewrite (task 36) can be verified against `payloadHashBefore`/`payloadHashAfter` while still proving no envelope field was altered.
- **Signatures: both HMAC-SHA256 and Ed25519** behind one `SealSigner` / `SealVerifier` interface (`SealSigner extends SealVerifier`). `hmacSeal` reads a secret from `Config.redacted` (or `Redacted`) with constant-time verification for simple deployments; `ed25519Seal` signs with a private key and `ed25519SealVerifier` verifies with only the public key so an auditor or verifier needs no secret.
- **Module layout:** `integrity` (store-free canonicalization, hashing, seal chaining, signing and verification contracts), `integrity-pg` (Postgres sealer, verifier and role-grant migration) and `integrity-sqlite` (sync SQLite and async/D1 batch sealer and verifier), mirroring `privacy` / `privacy-pg` / `privacy-sqlite`. The verification loop and seal preparation are store-free and live in `integrity` (`verifySealedLog`, `prepareSeal`, over a `LogIntegrityReads` each store implements), so both stores verify alike.
- **SQLite and D1 commit a seal by compare-and-swap, and offer it after it commits.** A sealer reads and signs outside any transaction, then commits the seal, its hashes and the checkpoint together: on a synchronous SQLite in an immediate transaction that first checks the checkpoint and the last seal have not moved; on D1 and every asynchronous SQLite in one batch behind the checkpoint's `guardStatement`, the seal number's primary key refusing a second seal under it. A refused sealer reads again. With no transaction to hold, `onSeal` cannot run before the commit as on Postgres, or a sealer that lost the race would offer a seal that never committed; it runs after, a seal is marked `offered` when it succeeds, and one not marked is offered again at the start of the next pass, so every committed seal is offered at least once and nothing else is.

**Tests first.**
- A payload, a metadata value, an event type and an `occurred_at` changed by SQL are each found, at the right event.
- A deleted event and a deleted whole aggregate are found; two events with their positions swapped are found.
- Three nodes run the sealer at once and one chain of seals results.
- A seal's signature made with another key is refused.
- A key destroyed for a subject breaks nothing; a tombstoned aggregate is reported as tombstoned.
- On both Postgres drivers and on SQLite; D1 through its batch.

**Example.** The shape intended; names may change in the building.

```ts
const Sealing = layerPgLogSealer({
	every: 1000,
	sign: hmacSeal(Config.redacted("LOG_SEAL_KEY")),
	onSeal: (seal) => putObjectLocked(`seals/${seal.position.globalSeq}.json`, seal),
});

const report = yield* verifyLog();
// { status: "sound", sealedTo: position, unsealed: 12 }
// { status: "broken", at: position, kind: "altered", eventId }
```

Ship it as `examples/pg-tamper/main.ts`: a few accounts, a seal, then a balance changed by SQL behind the application's back, and a check that `verifyLog` names that event; and a second run where an event is deleted.

**Docs.** README: what a seal proves and what it does not — nothing about events newer than the last seal, and nothing at all unless seals are kept somewhere the database's administrators cannot reach.

**Done when.** A change to stored history made outside the framework is found and located, and `bun run check` passes.

**Out of scope.** Preventing a change by a database superuser; write-once storage; proofs for a single event without the rest of the log (Merkle inclusion proofs).

## Comments

### @agent at 2026-12-09 18:40:52 +00:00

Done in 3 slices (split by the splitter, split#1):
- integrity-pg         Postgres log sealer, verifier, and role-hardening migration  landed b36de50
- integrity-sqlite-d1  SQLite and D1 log sealer and verifier                        landed e3ff482
- example-docs         Tamper-detection example and README documentation            this change

run 01M9DZ2RQP7VNWXFKW1PKYFDP9
