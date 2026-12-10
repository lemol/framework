import type { DataError } from "@lemol/framework/core";
import {
	SqliteAsyncDatabase,
	SqliteDatabase,
} from "@lemol/framework/eventstore-sqlite";
import {
	DEFAULT_EVENT_REWRITES_TABLE,
	DEFAULT_SUBJECT_ACCESS_TABLE,
	type EventDigest,
	type SealSigningError,
	type VerifyLogOptions,
	type VerifyLogReport,
	hashStoredEvent,
	verifySealedLog,
} from "@lemol/framework/integrity";
import { Effect } from "effect";
import {
	type SqliteQuery,
	asyncQuery,
	makeIntegrityStore,
	syncQuery,
} from "./store";

export interface SqliteLogVerifierOptions {
	readonly eventsTable?: string | undefined;
	/** Where recorded rewrites are read: see `DEFAULT_EVENT_REWRITES_TABLE`. */
	readonly rewritesTable?: string | undefined;
	/** Where access records are read: see `DEFAULT_SUBJECT_ACCESS_TABLE`. */
	readonly accessTable?: string | undefined;
}

export interface SqliteLogVerifier {
	/**
	 * Recomputes every seal from `from` (or `afterSealSeq`) to `to` — every one
	 * when omitted — from the events and access records as they are stored now,
	 * and answers with the first break and its kind, or with what was verified
	 * up to. Events and access records past the last seal are counted as
	 * `unsealed` and `unsealedAccesses`, not as sound.
	 *
	 * A tombstoned aggregate's sealed events are gone on purpose, and an event
	 * whose payload changed through a chain of recorded rewrites was changed on
	 * purpose: both are reported as what they are, with whether a seal has
	 * committed to the record of it yet.
	 *
	 * It reads statement by statement, with no transaction held open: a
	 * tombstone or a rewrite that lands while it reads is read again before an
	 * event is called missing or altered, and a seal that lands is left for
	 * the next verification.
	 */
	readonly verifyLog: (
		options?: VerifyLogOptions,
	) => Effect.Effect<VerifyLogReport, DataError | SealSigningError>;
	/** The digest of an event as it is stored now, or `undefined` when it is not. */
	readonly hashOf: (
		eventId: string,
	) => Effect.Effect<EventDigest | undefined, DataError>;
}

const makeVerifier = (
	query: SqliteQuery,
	options: SqliteLogVerifierOptions,
): SqliteLogVerifier => {
	const store = makeIntegrityStore(
		query,
		options.eventsTable ?? "events",
		options.rewritesTable ?? DEFAULT_EVENT_REWRITES_TABLE,
		options.accessTable ?? DEFAULT_SUBJECT_ACCESS_TABLE,
	);

	return {
		verifyLog: (verifyOptions) => verifySealedLog(store, verifyOptions),
		hashOf: (eventId) =>
			Effect.map(store.eventsById([eventId]), (found) => {
				const event = found.get(eventId);

				return event === undefined ? undefined : hashStoredEvent(event);
			}),
	};
};

/** The log's verifier on a synchronous SQLite. */
export const makeSqliteLogVerifier = (
	options: SqliteLogVerifierOptions = {},
): Effect.Effect<SqliteLogVerifier, never, SqliteDatabase> =>
	Effect.map(Effect.service(SqliteDatabase), (db) =>
		makeVerifier(syncQuery(db), options),
	);

/** The log's verifier on D1 and every asynchronous SQLite. */
export const makeSqliteAsyncLogVerifier = (
	options: SqliteLogVerifierOptions = {},
): Effect.Effect<SqliteLogVerifier, never, SqliteAsyncDatabase> =>
	Effect.map(Effect.service(SqliteAsyncDatabase), (db) =>
		makeVerifier(asyncQuery(db), options),
	);

/** `verifyLog` on a synchronous SQLite, on the default tables or the ones given. */
export const verifySqliteLog = (
	options: VerifyLogOptions & SqliteLogVerifierOptions = {},
): Effect.Effect<
	VerifyLogReport,
	DataError | SealSigningError,
	SqliteDatabase
> =>
	Effect.flatMap(makeSqliteLogVerifier(options), (verifier) =>
		verifier.verifyLog(options),
	);

/** `verifySqliteLog` on D1 and every asynchronous SQLite. */
export const verifySqliteAsyncLog = (
	options: VerifyLogOptions & SqliteLogVerifierOptions = {},
): Effect.Effect<
	VerifyLogReport,
	DataError | SealSigningError,
	SqliteAsyncDatabase
> =>
	Effect.flatMap(makeSqliteAsyncLogVerifier(options), (verifier) =>
		verifier.verifyLog(options),
	);
