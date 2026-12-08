import {
	type DataError,
	type StorageError,
	storageError,
} from "@lemol/framework/core";
import { Effect, Predicate } from "effect";
import { SqlClient } from "effect/sql/SqlClient";
import { toDataError } from "./errors";
import { DEFAULT_PROJECTION_VERSIONS_TABLE, quoteIdentifier } from "./schema";

/** Why `admit` refused: the version is going live, or this transaction cannot tell. */
export interface ProjectionVersionBusy {
	readonly _tag: "ProjectionVersionBusy";
	readonly name: string;
}

/**
 * A refusal that passes: the same transaction run again succeeds once the
 * version has gone live. A consumer that retries should not count it toward
 * giving up on an event.
 */
export const isProjectionVersionBusy = (
	error: unknown,
): error is StorageError & { readonly cause: ProjectionVersionBusy } =>
	Predicate.isTagged(error, "StorageError") &&
	Predicate.isTagged(
		(error as { readonly cause?: unknown }).cause,
		"ProjectionVersionBusy",
	);

const busy = (name: string, message: string): StorageError =>
	storageError(message, {
		_tag: "ProjectionVersionBusy",
		name,
	} satisfies ProjectionVersionBusy);

/**
 * Who feeds each version of a projection after its first: its projector, while
 * it is being built, or the command bus once it has gone live inline. A
 * version's row is created by its projector and taken away when it retires;
 * the state only ever moves from building to inline.
 *
 * The handover is a lock per version. While a version is building, whoever
 * feeds it or skips it takes the lock shared, before writing anything, and
 * reads the state under it; going live takes it exclusively. So every
 * transaction that skipped the version has committed before it goes live, and
 * none commits after.
 */
export interface PgProjectionVersions {
	/** Creates the version's row, building, unless it has one. */
	readonly ensure: (name: string) => Effect.Effect<void, DataError>;
	/**
	 * Takes the version's lock shared, for the rest of the current transaction,
	 * and reads whether it is inline under it. Waits while the version goes
	 * live — unless the transaction has already written: a waiter with a
	 * transaction id would hold back the log that going live has to read to
	 * its end, so it fails instead, for the transaction to run again.
	 *
	 * Under READ COMMITTED the state is read afresh once the lock is held. A
	 * stricter isolation reads it from a snapshot that may predate going live,
	 * so the row is read `FOR SHARE`, which fails if the version went live
	 * since; and a version with no row yet, one its projector has not begun,
	 * is refused, since a snapshot cannot tell it from one created since. Both
	 * refusals pass when the transaction runs again.
	 */
	readonly admit: (name: string) => Effect.Effect<boolean, DataError>;
	/** Takes the version's lock exclusively, for the rest of the current transaction. */
	readonly lockExclusive: (name: string) => Effect.Effect<void, DataError>;
	readonly isInline: (name: string) => Effect.Effect<boolean, DataError>;
	readonly markInline: (name: string) => Effect.Effect<void, DataError>;
	readonly remove: (name: string) => Effect.Effect<void, DataError>;
}

export const makePgProjectionVersions = Effect.fnUntraced(function* (
	tableName: string = DEFAULT_PROJECTION_VERSIONS_TABLE,
): Effect.fn.Return<PgProjectionVersions, never, SqlClient> {
	const sql = (yield* SqlClient).withoutTransforms();
	const table = sql(tableName);

	// Advisory locks are the database's, not the schema's: the table's oid
	// keeps the projections of two schemas apart. Quoted as the DDL quotes it,
	// or a name with capitals would be folded to another.
	const regclass = quoteIdentifier(tableName);

	const key = (name: string) =>
		sql`hashtextextended(${regclass}::text::regclass::oid::text || ':' || ${name}, 0)`;

	const isInline = (name: string) =>
		sql<{ readonly inline: boolean }>`
			SELECT inline_since IS NOT NULL AS inline FROM ${table} WHERE name = ${name}
		`.pipe(
			Effect.mapError(toDataError(`Failed to read projection version ${name}`)),
			Effect.map((rows) => rows[0]?.inline === true),
		);

	const admit = Effect.fnUntraced(function* (
		name: string,
	): Effect.fn.Return<boolean, DataError> {
		const tried = yield* sql<{
			readonly locked: boolean;
			readonly written: boolean;
			readonly isolation: string;
		}>`
			SELECT pg_try_advisory_xact_lock_shared(${key(name)}) AS locked,
				pg_current_xact_id_if_assigned() IS NOT NULL AS written,
				current_setting('transaction_isolation') AS isolation
		`.pipe(
			Effect.mapError(toDataError(`Failed to lock projection version ${name}`)),
		);

		const row = tried[0];

		if (row?.locked !== true) {
			if (row?.written === true) {
				return yield* Effect.fail(
					busy(
						name,
						`Projection version ${name} is going live; run the transaction again`,
					),
				);
			}

			yield* sql`SELECT pg_advisory_xact_lock_shared(${key(name)})`.pipe(
				Effect.mapError(
					toDataError(`Failed to lock projection version ${name}`),
				),
			);
		}

		// A statement of its own: one that began before the lock was granted
		// could still see the version building after it went live.
		if (row?.isolation === "read committed") return yield* isInline(name);

		// Fails with a serialization error if the row changed since the
		// snapshot: the version went live, which this transaction cannot see.
		const shared = yield* sql<{ readonly inline: boolean }>`
			SELECT inline_since IS NOT NULL AS inline FROM ${table} WHERE name = ${name} FOR SHARE
		`.pipe(
			Effect.mapError((error) =>
				error.reason._tag === "SerializationError"
					? busy(
							name,
							`Projection version ${name} went live after this ${row?.isolation} transaction began; run it again`,
						)
					: toDataError(`Failed to read projection version ${name}`)(error),
			),
		);

		const state = shared[0];

		if (state === undefined) {
			return yield* Effect.fail(
				busy(
					name,
					`Projection version ${name} has not begun building, which a ${row?.isolation} transaction cannot tell from having gone live; start its projector, or run the transaction again`,
				),
			);
		}

		return state.inline;
	});

	return {
		ensure: (name) =>
			sql`INSERT INTO ${table} (name) VALUES (${name}) ON CONFLICT (name) DO NOTHING`.pipe(
				Effect.mapError(
					toDataError(`Failed to create projection version ${name}`),
				),
				Effect.asVoid,
			),
		admit,
		lockExclusive: (name) =>
			sql`SELECT pg_advisory_xact_lock(${key(name)})`.pipe(
				Effect.mapError(
					toDataError(`Failed to lock projection version ${name}`),
				),
				Effect.asVoid,
			),
		isInline,
		markInline: (name) =>
			sql`
				INSERT INTO ${table} (name, inline_since) VALUES (${name}, now())
				ON CONFLICT (name) DO UPDATE
				SET inline_since = coalesce(${table}.inline_since, excluded.inline_since)
			`.pipe(
				Effect.mapError(
					toDataError(`Failed to mark projection version ${name} inline`),
				),
				Effect.asVoid,
			),
		remove: (name) =>
			sql`DELETE FROM ${table} WHERE name = ${name}`.pipe(
				Effect.mapError(
					toDataError(`Failed to remove projection version ${name}`),
				),
				Effect.asVoid,
			),
	};
});
