import {
	type DataError,
	type Projection,
	applyProjection,
	projectionInterest,
} from "@lemol/framework/core";
import type { EventPartition } from "@lemol/framework/eventstore-pg";
import { Effect, Layer } from "effect";
import type { SqlClient } from "effect/sql/SqlClient";
import {
	type PgSubscription,
	type RunOptions,
	type SubscriptionError,
	makePgSubscription,
} from "./subscription";

export interface PgProjectorOptions {
	/** The checkpoint's name; the projection's own unless given. */
	readonly name?: string | undefined;
	readonly batchSize?: number | undefined;
	readonly partition?: EventPartition | undefined;
	readonly eventsTable?: string | undefined;
	readonly checkpointsTable?: string | undefined;
	readonly deadLettersTable?: string | undefined;
}

export interface PgProjector<E = never, R = never> extends PgSubscription<
	E,
	R
> {
	/**
	 * Empties the read model and replays the whole log into it. The reset and
	 * the rewind are one transaction; the replay then proceeds in batches, so
	 * readers see the model fill up again rather than a single switch.
	 */
	readonly rebuild: Effect.Effect<number, SubscriptionError<E>, R>;
}

/**
 * Keeps a read model up to date from the log, behind a checkpoint. The model's
 * writes and the checkpoint commit together, so each event is applied exactly
 * once however often a batch is retried or which process ran it.
 *
 * The same `Projection` given to a command bus instead runs inline, in the
 * command's transaction: choose per read model whether it must be consistent
 * with the write or may lag behind it.
 */
export const makePgProjector = Effect.fnUntraced(function* <E, R>(
	projection: Projection<E, R>,
	options: PgProjectorOptions = {},
): Effect.fn.Return<PgProjector<E, R>, DataError, SqlClient> {
	const interest = projectionInterest(projection);

	const subscription = yield* makePgSubscription<E | DataError, R>({
		name: options.name ?? projection.name,
		handle: (event) => applyProjection(projection, event),
		filter: {
			aggregateTypes: interest.aggregateTypes,
			eventTypes: interest.eventTypes,
			partition: options.partition,
		},
		batchSize: options.batchSize,
		eventsTable: options.eventsTable,
		checkpointsTable: options.checkpointsTable,
		deadLettersTable: options.deadLettersTable,
	});

	return {
		...subscription,
		rebuild: Effect.andThen(
			subscription.reset(projection.reset),
			subscription.catchUp,
		),
	} as PgProjector<E, R>;
});

/** Runs a projection for as long as the layer lives, on every instance that has it. */
export const layerPgProjector = <E, R>(
	projection: Projection<E, R>,
	options?: PgProjectorOptions & RunOptions,
): Layer.Layer<never, DataError, R | SqlClient> =>
	Layer.effectDiscard(
		Effect.gen(function* () {
			const projector = yield* makePgProjector(projection, options);

			yield* Effect.forkScoped(projector.run(options));
		}),
	);
