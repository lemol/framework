import {
	type DataError,
	concurrencyConflict,
	constraintViolation,
	storageError,
} from "@lemol/framework/core";
import { Effect } from "effect";
import { type SqlError, isSqlError } from "effect/sql/SqlError";

/**
 * Whether the database turned the statement down because another transaction
 * got there first: a duplicate key, a serialization failure under a stricter
 * isolation level, or a deadlock it resolved by picking a victim.
 */
export const isWriteConflict = (error: SqlError): boolean => {
	const tag = error.reason._tag;

	return (
		tag === "UniqueViolation" ||
		tag === "SerializationError" ||
		tag === "DeadlockError"
	);
};

/**
 * The reading of a driver error every writer of a table shares. A unique
 * violation names its constraint, so a caller can say which value collided
 * instead of echoing SQL at the user; everything else is storage.
 */
export const toDataError =
	(message: string) =>
	(error: SqlError): DataError => {
		const reason = error.reason;

		if (reason._tag === "UniqueViolation") {
			return constraintViolation(reason.constraint, error);
		}

		return storageError(message, error);
	};

/** For a write to one aggregate's stream, where losing a race is a conflict. */
export const toStreamError =
	(aggregateId: string, expectedVersion: number, message: string) =>
	(error: SqlError): DataError =>
		isWriteConflict(error)
			? concurrencyConflict(aggregateId, expectedVersion, error)
			: storageError(message, error);

/**
 * Narrows the error channel of a statement to the framework's own errors, so
 * a handler written with the SQL client fits where a `DataError` is expected.
 */
export const asDataError =
	(message: string) =>
	<A, E, R>(
		self: Effect.Effect<A, E | SqlError, R>,
	): Effect.Effect<A, Exclude<E, SqlError> | DataError, R> =>
		Effect.catchIf(self, isSqlError, (error) =>
			Effect.fail(toDataError(message)(error)),
		) as Effect.Effect<A, Exclude<E, SqlError> | DataError, R>;
