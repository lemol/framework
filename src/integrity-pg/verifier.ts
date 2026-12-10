import type { DataError } from "@lemol/framework/core";
import {
	DEFAULT_EVENTS_TABLE,
	transactional,
} from "@lemol/framework/eventstore-pg";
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
import { SqlClient } from "effect/sql/SqlClient";
import { makeIntegrityStore } from "./store";

export interface PgLogVerifierOptions {
	readonly eventsTable?: string | undefined;
	/** Where recorded rewrites are read: see `DEFAULT_EVENT_REWRITES_TABLE`. */
	readonly rewritesTable?: string | undefined;
	/** Where access records are read: see `DEFAULT_SUBJECT_ACCESS_TABLE`. */
	readonly accessTable?: string | undefined;
}

export interface PgLogVerifier {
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
	 * It reads in one read-only transaction of its own: call it outside any.
	 */
	readonly verifyLog: (
		options?: VerifyLogOptions,
	) => Effect.Effect<VerifyLogReport, DataError | SealSigningError>;
	/** The digest of an event as it is stored now, or `undefined` when it is not. */
	readonly hashOf: (
		eventId: string,
	) => Effect.Effect<EventDigest | undefined, DataError>;
}

export const makePgLogVerifier = Effect.fnUntraced(function* (
	options: PgLogVerifierOptions = {},
): Effect.fn.Return<PgLogVerifier, never, SqlClient> {
	const sql = (yield* SqlClient).withoutTransforms();

	const store = makeIntegrityStore(
		sql,
		options.eventsTable ?? DEFAULT_EVENTS_TABLE,
		options.rewritesTable ?? DEFAULT_EVENT_REWRITES_TABLE,
		options.accessTable ?? DEFAULT_SUBJECT_ACCESS_TABLE,
	);

	const hashOf = (eventId: string) =>
		Effect.map(store.eventById(eventId), (event) =>
			event === undefined ? undefined : hashStoredEvent(event),
		);

	// One snapshot for every read, so a tombstone or a seal that commits
	// while the log is read cannot show as a break. Read-only, it takes no
	// transaction id and holds no consumer's horizon back.
	const verifyLog = (verifyOptions?: VerifyLogOptions) =>
		transactional(
			sql,
			"Failed to verify the log",
		)(
			Effect.andThen(
				sql`SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY`,
				verifySealedLog(store, verifyOptions),
			),
		);

	return { verifyLog, hashOf };
});

/** `verifyLog` on the default tables, or the ones given. */
export const verifyPgLog = (
	options: VerifyLogOptions & PgLogVerifierOptions = {},
): Effect.Effect<VerifyLogReport, DataError | SealSigningError, SqlClient> =>
	Effect.flatMap(makePgLogVerifier(options), (verifier) =>
		verifier.verifyLog(options),
	);
