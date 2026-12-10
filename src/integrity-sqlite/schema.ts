import { type DataError, storageError } from "@lemol/framework/core";
import {
	SqliteAsyncDatabase,
	SqliteDatabase,
} from "@lemol/framework/eventstore-sqlite";
import { Effect } from "effect";

/** The sealer's hash of each event it sealed, one row per event. */
export const eventHashesTableName = (eventsTable: string): string =>
	`${eventsTable}_hashes`;

/** The sealer's hash of each access record it sealed, one row per record. */
export const accessHashesTableName = (eventsTable: string): string =>
	`${eventsTable}_access_hashes`;

/** One row per seal, in the order of the chain. */
export const sealsTableName = (eventsTable: string): string =>
	`${eventsTable}_seals`;

/** The tombstones and rewrites each seal committed to, in its order. */
export const sealEntriesTableName = (eventsTable: string): string =>
	`${eventsTable}_seal_entries`;

/**
 * The sealer's tables, derived from the events table's name so two logs in
 * one database never share them. The events table and the append are left as
 * they are: a hash kept in an event's own row could be changed with it.
 *
 * A seal commits to its events in log order, each as its id, position and
 * hash, followed by its entries in `seal_entries`: the tombstones and the
 * recorded rewrites that it was the first to see. `offered` says whether
 * `onSeal` has taken the seal yet.
 */
export function makeSqliteIntegritySchemaSql(
	eventsTable = "events",
): ReadonlyArray<string> {
	const hashes = eventHashesTableName(eventsTable);
	const accessHashes = accessHashesTableName(eventsTable);
	const seals = sealsTableName(eventsTable);
	const entries = sealEntriesTableName(eventsTable);

	return [
		`CREATE TABLE IF NOT EXISTS ${seals} (
    seal_seq INTEGER PRIMARY KEY CHECK (seal_seq > 0),
    previous_hash TEXT NOT NULL,
    seal_hash TEXT NOT NULL,
    event_count INTEGER NOT NULL CHECK (event_count >= 0),
    global_seq INTEGER NOT NULL,
    sealed_at TEXT NOT NULL,
    signature TEXT,
    offered INTEGER NOT NULL DEFAULT 0
  )`,
		`CREATE TABLE IF NOT EXISTS ${hashes} (
    global_seq INTEGER PRIMARY KEY,
    event_id TEXT NOT NULL UNIQUE,
    aggregate_type TEXT NOT NULL,
    aggregate_id TEXT NOT NULL,
    envelope_hash TEXT NOT NULL,
    payload_hash TEXT NOT NULL,
    event_hash TEXT NOT NULL,
    seal_seq INTEGER NOT NULL
  )`,
		`CREATE INDEX IF NOT EXISTS ${hashes}_seal_idx ON ${hashes} (seal_seq, global_seq)`,
		`CREATE TABLE IF NOT EXISTS ${accessHashes} (
    seq INTEGER PRIMARY KEY,
    access_id TEXT NOT NULL UNIQUE,
    access_hash TEXT NOT NULL,
    seal_seq INTEGER NOT NULL
  )`,
		`CREATE INDEX IF NOT EXISTS ${accessHashes}_seal_idx ON ${accessHashes} (seal_seq, seq)`,
		`CREATE TABLE IF NOT EXISTS ${entries} (
    seal_seq INTEGER NOT NULL,
    ordinal INTEGER NOT NULL,
    kind TEXT NOT NULL CHECK (kind IN ('tombstone', 'rewrite')),
    aggregate_type TEXT,
    aggregate_id TEXT,
    event_id TEXT,
    entry TEXT NOT NULL,
    PRIMARY KEY (seal_seq, ordinal)
  )`,
		`CREATE UNIQUE INDEX IF NOT EXISTS ${entries}_tombstone_key ON ${entries} (aggregate_type, aggregate_id) WHERE kind = 'tombstone'`,
		`CREATE INDEX IF NOT EXISTS ${entries}_event_idx ON ${entries} (event_id) WHERE kind = 'rewrite'`,
	];
}

/**
 * The same tables on D1, which is SQLite: for a `wrangler d1 migrations`
 * file, or for `installSqliteAsyncLogSealer`.
 */
export function makeD1IntegritySchemaSql(
	eventsTable = "events",
): ReadonlyArray<string> {
	return makeSqliteIntegritySchemaSql(eventsTable);
}

export interface SqliteLogSealerSchemaOptions {
	readonly eventsTable?: string | undefined;
}

/**
 * Creates the sealer's tables if they are missing. Safe to run on every start,
 * and required when upgrading an existing deployment so
 * `<eventsTable>_access_hashes` is in place before starting the sealer or
 * verifier. The event store's own tables, its checkpoints among them, are the
 * event store's to create.
 */
export const installSqliteLogSealer = (
	options: SqliteLogSealerSchemaOptions = {},
): Effect.Effect<void, DataError, SqliteDatabase> =>
	Effect.flatMap(Effect.service(SqliteDatabase), (db) =>
		Effect.try({
			try: () => {
				for (const sql of makeSqliteIntegritySchemaSql(options.eventsTable)) {
					db.exec(sql);
				}
			},
			catch: (error) =>
				storageError("Failed to install the log sealer's tables", error),
		}),
	);

/** `installSqliteLogSealer` in one batch, on D1 and every asynchronous SQLite. */
export const installSqliteAsyncLogSealer = (
	options: SqliteLogSealerSchemaOptions = {},
): Effect.Effect<void, DataError, SqliteAsyncDatabase> =>
	Effect.flatMap(Effect.service(SqliteAsyncDatabase), (db) =>
		Effect.tryPromise({
			try: () =>
				db.batch(
					makeSqliteIntegritySchemaSql(options.eventsTable).map((sql) => ({
						sql,
					})),
				),
			catch: (error) =>
				storageError("Failed to install the log sealer's tables", error),
		}),
	).pipe(Effect.asVoid);
