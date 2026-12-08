import type { DataError } from "@lemol/framework/core";
import { Effect } from "effect";
import type { SqlClient } from "effect/sql/SqlClient";
import { type SqlError, isSqlError } from "effect/sql/SqlError";
import { toDataError } from "./errors";

/**
 * Runs an effect in one transaction of the given client, with the driver's
 * errors read as the framework's own.
 *
 * The client reports a failed `COMMIT` or `ROLLBACK` as a defect; here it comes
 * back in the error channel, because for a unit of work "the commit did not
 * happen" is an outcome a caller has to be able to handle.
 */
export const transactional =
	(sql: SqlClient, message = "Transaction failed and rolled back") =>
	<A, E, R>(
		effect: Effect.Effect<A, E, R>,
	): Effect.Effect<A, Exclude<E, SqlError> | DataError, R> =>
		sql.withTransaction(effect).pipe(
			Effect.catchDefect((defect) =>
				isSqlError(defect)
					? Effect.fail(toDataError(message)(defect))
					: Effect.die(defect),
			),
			Effect.catchIf(isSqlError, (error) =>
				Effect.fail(toDataError(message)(error)),
			),
		) as Effect.Effect<A, Exclude<E, SqlError> | DataError, R>;
