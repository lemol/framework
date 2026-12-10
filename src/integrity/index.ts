/**
 * Tamper-evident log primitives: canonical JSON (RFC 8785 JCS), two-level
 * SHA-256 event hashing, chained seal digests, and HMAC-SHA256 / Ed25519
 * seal signing and verification.
 *
 * ## Decisions
 *
 * **Canonical form: RFC 8785 (JCS).** Postgres normalizes `jsonb` whitespace,
 * key order and numeric formatting, while SQLite stores `TEXT`. Computing JCS
 * in the application over the parsed `Schema.Json` produces identical UTF-8
 * bytes across every database and driver.
 *
 * **Two-level event digest.** Each event is hashed into `envelopeHash` (ids,
 * stream, version, event type, schema version, metadata, `occurredAt` in
 * ISO-8601 UTC; excluding `archived` so archiving breaks no hash) and
 * `payloadHash` (SHA-256 over canonical JCS of the stored `payload`, after any
 * protection), then combined into `eventHash`. Destroying a subject's key
 * leaves the stored ciphertext and every hash unchanged; a recorded payload
 * rewrite (task 36) is verified through `payloadHashBefore -> payloadHashAfter`
 * while `envelopeHash` still proves no envelope field was altered.
 *
 * **Signatures: both HMAC-SHA256 and Ed25519** behind one `SealSigner` /
 * `SealVerifier` interface (`SealSigner extends SealVerifier`). `hmacSeal`
 * takes a key from `Config.redacted` for simple single-secret setups;
 * `ed25519Seal` + `ed25519SealVerifier` separate signing from verification so
 * auditors need no secret.
 *
 * **One chain for events and access records.** `subject_access` rows are
 * hashed in `seq` order and committed as `access` entries in the same seal
 * chain as events, under the same signing key and `onSeal`. One chain avoids
 * colliding `sealSeq` across `onSeal` and `externalSeals`, verifies both logs
 * in one pass, and bounds reads and writes relative to seal boundaries (within
 * a single seal, events and access records are ordered independently by their
 * own sequences rather than interleaved by wall clock). Each seal takes at
 * most `every` events and at most `every` access records so a busy read path
 * never starves the event sealer. When no access table exists, seals hold no
 * access entries and their hashes are unchanged.
 *
 * **One verification for every store.** `verifySealedLog` and `prepareSeal`
 * hold the algorithms; a store answers the reads of `LogIntegrityReads`, and
 * its sealer commits a prepared seal however it commits.
 *
 * @module integrity
 */
export * from "./jcs";
export * from "./types";
export * from "./hash";
export * from "./signing";
export * from "./log";
