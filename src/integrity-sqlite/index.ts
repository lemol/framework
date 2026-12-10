/**
 * A tamper-evident log on SQLite and D1: the sealer that hashes each event and
 * each `subject_access` record (in `seq` order) and writes a seal whenever
 * `every` events or `every` access records are ready (mixed or access-only),
 * and the verifier that recomputes the seals and says where either log breaks.
 *
 * On a synchronous SQLite (`SqliteDatabase`) a seal commits in one
 * transaction that holds the write lock. On an asynchronous one
 * (`SqliteAsyncDatabase`, D1 among them) there is no transaction to hold: the
 * seal, its hashes and the checkpoint commit in one batch behind the
 * checkpoint's compare-and-swap, so concurrent sealers never fork the chain.
 * `onSeal` is given a seal once it has committed.
 *
 * A seal proves the events and access records it covers are the ones it saw,
 * in that order, and nothing about rows past the last seal. Kept only in the
 * database, it proves nothing against whoever can write there: sign seals with
 * a key the database does not hold, and keep them, through `onSeal`, where its
 * administrators cannot write. SQLite has no grant to refuse the write in the
 * first place: whoever can open the file can change it.
 *
 * @module integrity-sqlite
 */
export * from "./schema";
export * from "./sealer";
export * from "./verifier";
