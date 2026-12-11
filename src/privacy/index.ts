/**
 * Per-subject keys, kept wrapped: erasing by destroying a key, without
 * writing any of the machinery an application would otherwise hand-roll.
 *
 * ## Decisions
 *
 * One key per subject, in versions — not one per subject and period. A
 * retention rule that expires one year of someone's data and keeps the rest
 * wants period keys, but no caller in this repository states that rule yet;
 * versions already give rotation (`rotateSubject`) and per-row expiry
 * (`expiresAt`) without multiplying keys per subject. Period scoping stays a
 * later extension, recorded here so it is not mistaken for an oversight.
 *
 * No key above the subject's — no per-tenant key. Offboarding a tenant is a
 * sweep over its subjects (`sweepExpired`, one `destroy` each), not one
 * destroy. A tenant key would make every subject key depend on two wraps and
 * turn a single lost tenant key into many lost subjects.
 *
 * A synchronous store unwraps synchronously. `KeyWrap` always offers the
 * `Effect` API for network master keys (KMS, Vault Transit), and
 * additionally `wrapSync`/`unwrapSync` when the master key is local: the
 * cryptography is synchronous wherever a synchronous SQLite driver is,
 * `node:crypto` on a server and JavaScript alone in a browser (`#crypto` in
 * `package.json` chooses). Synchronous stores require the sync pair at layer build and
 * refuse a network-only `KeyWrap` there; asynchronous stores open their keys
 * before the transaction instead.
 *
 * The subject's key is long-lived by exception; the master key's rotation is
 * the answer to NIST SP 800-57's few years of use. `rewrapSubjectKeys`
 * rewrites every row under a new master key and touches no event, so the
 * cryptoperiod turns over without re-encrypting data. A subject key that must
 * read for decades stays readable because its wrap stays fresh.
 *
 * A key is destroyed at once, in the transaction that asks, and there is no
 * undo. A wait would need a way back for read models that already deleted
 * their rows, and is that much longer the data can return. The safety is
 * before the act: an erasure is requested and then carried out, two steps
 * with a ledger between them, and a subject an operator is unsure of is
 * restricted, which can be lifted.
 *
 * @module privacy
 */

export * from "./keywrap";
export * from "./store";
export * from "./keys";
export * from "./cipher";
export * from "./protected-value";
export * from "./encrypted";
export * from "./kept-apart";
export * from "./subjects";
export * from "./access";
export * from "./pseudonym";
export * from "./erasure";
export * from "./retention";
export * from "./rewrite";
export * from "./find-values";
export * from "./forget-check";
export * from "./presets";
export * from "./settings";
