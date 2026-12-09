import { type DataError, storageError } from "@lemol/framework/core";
import { Duration, Effect, Layer, Schedule } from "effect";
import { SqlClient } from "effect/sql/SqlClient";
import { DEFAULT_IDEMPOTENCY_TABLE } from "./bus";

export interface PruneIdempotencyOptions {
	/**
	 * How long a key answers a repeat. It has to outlast the longest
	 * redelivery — a queue's `maxAttempts` across its retry schedule, a client
	 * retrying a request — because a pruned key lets its command run again.
	 * Defaults to 30 days.
	 */
	readonly olderThan?: Duration.Input | undefined;
	/** Keys deleted per statement. Defaults to 1000. */
	readonly batchSize?: number | undefined;
	readonly idempotencyTable?: string | undefined;
}

export interface IdempotencyCleanupOptions extends PruneIdempotencyOptions {
	/** How often to prune. Defaults to an hour. */
	readonly every?: Duration.Input | undefined;
}

/**
 * Deletes the keys older than the retention, a batch per statement until
 * none is left, and resolves to how many went. Each batch commits on its own,
 * so a dispatch never waits on more than one; keys another pruner is
 * deleting are skipped, so any number of instances can prune at once.
 */
export const prunePgIdempotencyKeys = Effect.fnUntraced(function* (
	options: PruneIdempotencyOptions = {},
): Effect.fn.Return<number, DataError, SqlClient> {
	const sql = (yield* SqlClient).withoutTransforms();
	const table = sql(options.idempotencyTable ?? DEFAULT_IDEMPOTENCY_TABLE);
	const batchSize = Math.max(1, Math.floor(options.batchSize ?? 1000));

	const age = `${Duration.toMillis(Duration.fromInputUnsafe(options.olderThan ?? "30 days"))} milliseconds`;

	const batch = sql<{ readonly deleted: string }>`
		WITH doomed AS (
			SELECT key FROM ${table}
			WHERE created_at < now() - ${age}::interval
			ORDER BY created_at
			LIMIT ${batchSize}
			FOR UPDATE SKIP LOCKED
		), deleted AS (
			DELETE FROM ${table} AS t USING doomed
			WHERE t.key = doomed.key
			RETURNING 1
		)
		SELECT count(*)::text AS deleted FROM deleted
	`.pipe(Effect.map((rows) => Number(rows[0]?.deleted ?? 0)));

	let total = 0;

	for (;;) {
		const deleted = yield* batch.pipe(
			Effect.mapError((error) =>
				storageError("Failed to prune idempotency keys", error),
			),
		);

		total += deleted;

		if (deleted < batchSize) return total;
	}
});

/**
 * Prunes idempotency keys for as long as the layer lives, now and then every
 * `every`. Safe on every instance at once; a failed round is logged and the
 * next one tries again.
 */
export const layerPgIdempotencyCleanup = (
	options: IdempotencyCleanupOptions = {},
): Layer.Layer<never, never, SqlClient> =>
	Layer.effectDiscard(
		prunePgIdempotencyKeys(options).pipe(
			Effect.catchCause((cause) =>
				Effect.logWarning("Failed to prune idempotency keys", cause),
			),
			Effect.repeat(
				Schedule.spaced(Duration.fromInputUnsafe(options.every ?? "1 hour")),
			),
			Effect.interruptible,
			Effect.annotateLogs({
				module: "@lemol/framework/monolith-pg",
				fiber: "idempotency cleanup",
			}),
			Effect.forkScoped,
		),
	);
