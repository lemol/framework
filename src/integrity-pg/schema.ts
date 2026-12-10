import type { DataError } from "@lemol/framework/core";
import {
	DEFAULT_EVENTS_TABLE,
	derivedName,
	installSchema,
	quoteIdentifier,
} from "@lemol/framework/eventstore-pg";
import {
	DEFAULT_EVENT_REWRITES_TABLE,
	DEFAULT_SUBJECT_ACCESS_TABLE,
} from "@lemol/framework/integrity";
import type { Effect } from "effect";
import type { SqlClient } from "effect/sql/SqlClient";

/**
 * Where a recorded rewrite of a payload is read from. On Postgres its columns
 * are `event_id uuid`, `rewritten_at timestamptz`, `reason text`,
 * `actor text`, `payload_hash_before text` and `payload_hash_after text`.
 */
export { DEFAULT_EVENT_REWRITES_TABLE, DEFAULT_SUBJECT_ACCESS_TABLE };

/** The sealer's hash of each event it sealed, one row per event. */
export const eventHashesTableName = (eventsTable: string): string =>
	derivedName(eventsTable, "_hashes");

/** The sealer's hash of each access record it sealed, one row per record. */
export const accessHashesTableName = (eventsTable: string): string =>
	derivedName(eventsTable, "_access_hashes");

/** One row per seal, in the order of the chain. */
export const sealsTableName = (eventsTable: string): string =>
	derivedName(eventsTable, "_seals");

/** The tombstones and rewrites each seal committed to, in its order. */
export const sealEntriesTableName = (eventsTable: string): string =>
	derivedName(eventsTable, "_seal_entries");

const unqualified = (name: string): string => name.split(".").at(-1) ?? name;

const localName = (tableName: string, suffix: string): string =>
	quoteIdentifier(`${unqualified(tableName)}${suffix}`);

/**
 * The sealer's tables, derived from the events table's name so two logs in
 * one database never share them. The events table and the append are left as
 * they are: a hash kept in an event's own row could be changed with it.
 *
 * A seal commits to its events in log order, each as its id, position and
 * hash, followed by its entries in `seal_entries`: the tombstones and the
 * recorded rewrites that it was the first to see.
 */
export function makePgLogSealerSchemaSql(
	eventsTable = DEFAULT_EVENTS_TABLE,
): ReadonlyArray<string> {
	const hashes = eventHashesTableName(eventsTable);
	const accessHashes = accessHashesTableName(eventsTable);
	const seals = sealsTableName(eventsTable);
	const entries = sealEntriesTableName(eventsTable);

	return [
		`CREATE TABLE IF NOT EXISTS ${quoteIdentifier(seals)} (
    seal_seq INTEGER PRIMARY KEY CHECK (seal_seq > 0),
    previous_hash TEXT NOT NULL,
    seal_hash TEXT NOT NULL,
    event_count INTEGER NOT NULL CHECK (event_count >= 0),
    transaction_id XID8 NOT NULL,
    global_seq BIGINT NOT NULL,
    sealed_at TIMESTAMPTZ NOT NULL,
    signature JSONB
  )`,
		`CREATE TABLE IF NOT EXISTS ${quoteIdentifier(hashes)} (
    global_seq BIGINT PRIMARY KEY,
    transaction_id XID8 NOT NULL,
    event_id UUID NOT NULL UNIQUE,
    aggregate_type TEXT NOT NULL,
    aggregate_id TEXT NOT NULL,
    envelope_hash TEXT NOT NULL,
    payload_hash TEXT NOT NULL,
    event_hash TEXT NOT NULL,
    seal_seq INTEGER NOT NULL
  )`,
		`CREATE INDEX IF NOT EXISTS ${localName(hashes, "_seal_idx")} ON ${quoteIdentifier(hashes)} (seal_seq, transaction_id, global_seq)`,
		`CREATE TABLE IF NOT EXISTS ${quoteIdentifier(accessHashes)} (
    seq BIGINT PRIMARY KEY,
    transaction_id XID8 NOT NULL DEFAULT '0'::xid8,
    access_id TEXT NOT NULL UNIQUE,
    access_hash TEXT NOT NULL,
    seal_seq INTEGER NOT NULL
  )`,
		`CREATE INDEX IF NOT EXISTS ${localName(accessHashes, "_seal_idx")} ON ${quoteIdentifier(accessHashes)} (seal_seq, transaction_id, seq)`,
		`CREATE INDEX IF NOT EXISTS ${localName(accessHashes, "_tx_seq_idx")} ON ${quoteIdentifier(accessHashes)} (transaction_id, seq)`,
		`CREATE TABLE IF NOT EXISTS ${quoteIdentifier(entries)} (
    seal_seq INTEGER NOT NULL,
    ordinal INTEGER NOT NULL,
    kind TEXT NOT NULL CHECK (kind IN ('tombstone', 'rewrite')),
    aggregate_type TEXT,
    aggregate_id TEXT,
    event_id UUID,
    entry JSONB NOT NULL,
    PRIMARY KEY (seal_seq, ordinal)
  )`,
		`CREATE UNIQUE INDEX IF NOT EXISTS ${localName(entries, "_tombstone_key")} ON ${quoteIdentifier(entries)} (aggregate_type, aggregate_id) WHERE kind = 'tombstone'`,
		`CREATE INDEX IF NOT EXISTS ${localName(entries, "_event_idx")} ON ${quoteIdentifier(entries)} (event_id) WHERE kind = 'rewrite'`,
	];
}

export interface PgLogSealerSchemaOptions {
	readonly eventsTable?: string | undefined;
}

/**
 * Creates the sealer's tables if they are missing. Safe to run on every start,
 * and required when upgrading an existing deployment (alongside
 * `installPgSubjectAccess` when `subject_access` is in use) so
 * `<eventsTable>_access_hashes` and `subject_access.transaction_id` are in
 * place before starting the sealer or verifier. The event store's own tables,
 * its checkpoints among them, are `installPgEventStore`'s.
 */
export const installPgLogSealer = (
	options: PgLogSealerSchemaOptions = {},
): Effect.Effect<void, DataError, SqlClient> =>
	installSchema(makePgLogSealerSchemaSql(options.eventsTable));

const dollarTag = (body: string): string => {
	let tag = "$revoke$";
	let n = 0;

	while (body.includes(tag)) {
		n++;
		tag = `$revoke_${n}$`;
	}

	return tag;
};

/**
 * Takes the right to change or remove events — and access records when the
 * access table exists — away from a role: a hash finds a change, a grant
 * prevents one. Run it as the table's owner, for the role the application
 * connects as, once its other grants are in place.
 *
 * `TRUNCATE` goes with them, since it removes every row at once. A role
 * without `UPDATE` and `DELETE` cannot `archive` or `tombstone` either: run
 * those, and the erasures that need them, as another role. The table's owner
 * and a superuser keep every right; this does not stop them.
 */
export function makePgRevokeEventsWriteSql(
	role: string,
	eventsTable = DEFAULT_EVENTS_TABLE,
	accessTable = DEFAULT_SUBJECT_ACCESS_TABLE,
): ReadonlyArray<string> {
	const quotedRole = `"${role.replaceAll('"', '""')}"`;
	const quotedAccess = quoteIdentifier(accessTable);
	const accessLiteral = `'${quotedAccess.replaceAll("'", "''")}'`;
	const revokeAccess = `REVOKE UPDATE, DELETE, TRUNCATE ON ${quotedAccess} FROM ${quotedRole}`;
	const body = ` BEGIN IF to_regclass(${accessLiteral}) IS NOT NULL THEN EXECUTE '${revokeAccess.replaceAll("'", "''")}'; END IF; END `;
	const tag = dollarTag(body);

	return [
		`REVOKE UPDATE, DELETE, TRUNCATE ON ${quoteIdentifier(eventsTable)} FROM ${quotedRole}`,
		`DO ${tag}${body}${tag}`,
	];
}
