/**
 * Per-subject keys on SQLite: the wrapped-key table and its store, on a
 * synchronous `SqliteDatabase` and on an asynchronous `SqliteAsyncDatabase`,
 * which is how D1 reaches it (`makeD1Database`).
 *
 * The table lives beside the events, in the same database file, and whoever
 * can read that file reads the wrapped keys: they are useless without the
 * master key behind `KeyWrap`, but every backup or copy of the file is a copy
 * of the keys, so a restore brings a forgotten subject back until the
 * erasures are applied again.
 *
 * In the append path a key is made with the append: `makeSqliteKeyAccess`
 * inside a synchronous transaction, which unwraps with the `KeyWrap`'s
 * synchronous pair; `prepareSqliteBatchKey` before an asynchronous batch,
 * whose statements go in that batch and refuse it if the key changed.
 *
 * @module privacy-sqlite
 */
export * from "./schema";
export * from "./store";
export * from "./append";
export * from "./subjects";
export * from "./access";
export * from "./erasure";
export * from "./kept-apart";
export * from "./find-values";
