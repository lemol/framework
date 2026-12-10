/**
 * A tamper-evident log on Postgres: the sealer that hashes each event and each
 * `subject_access` record (in `seq` order) and writes a seal whenever `every`
 * events or `every` access records are ready (mixed or access-only), the
 * verifier that recomputes the seals and says where either log breaks, and the
 * grant that refuses a change to an event or access record in the first place.
 *
 * A seal proves the events and access records it covers are the ones it saw,
 * in that order, and nothing about rows past the last seal. Kept only in the
 * database, it proves nothing against whoever can write there: sign seals with
 * a key the database does not hold, and keep them, through `onSeal`, where its
 * administrators cannot write.
 *
 * @module integrity-pg
 */
export * from "./schema";
export * from "./sealer";
export * from "./verifier";
