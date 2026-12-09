import { type DataError, storageError } from "@lemol/framework/core";
import { Duration, Effect, Layer, Schedule } from "effect";
import { SqlClient } from "effect/sql/SqlClient";
import { DEFAULT_IDEMPOTENCY_TABLE } from "./bus";

export interface PruneIdempotencyOptions {
	/**
	 * How long a key answers a repeat, from the start of the transaction
	 * that claimed it. It has to outlast the last time the command can
	 * arrive again — the handler and its commit, a queue's `maxAttempts`
	 * across its retry schedule, a crashed worker's lock, a client retrying a
	 * request — because a pruned key lets its command run again. Defaults to
	 * 30 days; an infinite retention keeps every key, and a negative one is
	 * refused with a `RangeError`.
	 */
	readonly olderThan?: Duration.Input | undefined;
	/** Keys deleted per statement. Defaults to 1000. */
	readonly batchSize?: number | undefined;
	readonly idempotencyTable?: string | undefined;
}

export interface IdempotencyCleanupOptions extends PruneIdempotencyOptions {
	/**
	 * How often to prune. Defaults to an hour; zero, negative or infinite is
	 * refused with a `RangeError`.
	 */
	readonly every?: Duration.Input | undefined;
}

/** A batch size, or a `RangeError` saying why it is not one. */
const toBatchSize = (batchSize: number | undefined): number => {
	const size = batchSize ?? 1000;

	if (!Number.isSafeInteger(size) || size < 1) {
		throw new RangeError(
			`An idempotency cleanup batch must be a positive whole number of keys, not ${size}`,
		);
	}

	return size;
};

/** A cadence, or a `RangeError` saying why it is not one. */
const toInterval = (every: Duration.Input | undefined): Duration.Duration => {
	const interval = Duration.fromInputUnsafe(every ?? "1 hour");

	if (
		!Duration.isFinite(interval) ||
		Duration.isLessThanOrEqualTo(interval, Duration.zero)
	) {
		throw new RangeError(
			`An idempotency cleanup must run every finite, positive interval, not ${Duration.format(interval)}`,
		);
	}

	return interval;
};

/**
 * A retention, or a `RangeError` for a negative one: it would reach past
 * now and delete keys still in use.
 */
const toRetention = (
	olderThan: Duration.Input | undefined,
): Duration.Duration => {
	const retention = Duration.fromInputUnsafe(olderThan ?? "30 days");

	if (Duration.isLessThan(retention, Duration.zero)) {
		throw new RangeError(
			`An idempotency key retention cannot be negative, not ${Duration.format(retention)}`,
		);
	}

	return retention;
};

/**
 * Deletes the keys older than the retention, a batch per statement until
 * none is left, and resolves to how many went. An infinite retention keeps
 * every key. A batch size that is not a positive whole number, or a
 * negative retention, is a defect.
 *
 * Run it outside a transaction, as the layer does: each batch then commits
 * on its own, so a dispatch never waits on more than one, and keys another
 * pruner is deleting are skipped, so any number of instances can prune at
 * once. Inside a caller's transaction every batch joins it, and holds its
 * keys until that commits.
 */
export const prunePgIdempotencyKeys = Effect.fnUntraced(function* (
	options: PruneIdempotencyOptions = {},
): Effect.fn.Return<number, DataError, SqlClient> {
	const batchSize = toBatchSize(options.batchSize);
	const retention = toRetention(options.olderThan);

	if (!Duration.isFinite(retention)) return 0;

	const sql = (yield* SqlClient).withoutTransforms();
	const table = sql(options.idempotencyTable ?? DEFAULT_IDEMPOTENCY_TABLE);
	const age = `${Duration.toMillis(retention)} milliseconds`;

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
 * next one tries again. An infinite retention prunes nothing, and starts
 * nothing. Throws a `RangeError` for a batch size that is not a positive
 * whole number, a negative retention, or an `every` that is not a finite,
 * positive interval.
 */
export const layerPgIdempotencyCleanup = (
	options: IdempotencyCleanupOptions = {},
): Layer.Layer<never, never, SqlClient> => {
	toBatchSize(options.batchSize);

	const interval = toInterval(options.every);

	if (!Duration.isFinite(toRetention(options.olderThan))) return Layer.empty;

	return Layer.effectDiscard(
		prunePgIdempotencyKeys(options).pipe(
			Effect.catchCause((cause) =>
				Effect.logWarning("Failed to prune idempotency keys", cause),
			),
			Effect.repeat(Schedule.spaced(interval)),
			Effect.interruptible,
			Effect.annotateLogs({
				module: "@lemol/framework/monolith-pg",
				fiber: "idempotency cleanup",
			}),
			Effect.forkScoped,
		),
	);
};
