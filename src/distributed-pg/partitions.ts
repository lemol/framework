import {
	type DataError,
	type Projection,
	aggregateIdFormatterOf,
	checkConsumerPrivacy,
	projectionUnderPrivacy,
	projectionVersionName,
} from "@lemol/framework/core";
import {
	makePgCheckpoints,
	transactional,
} from "@lemol/framework/eventstore-pg";
import {
	type ParkedAggregate,
	type PgProjector,
	type PgProjectorOptions,
	type RunOptions,
	type SubscriptionError,
	type SubscriptionPaused,
	type SubscriptionRemoved,
	type SubscriptionStatus,
	makePgProjector,
	refusePaused,
	refuseRemoved,
} from "@lemol/framework/utils-pg";
import { Effect, Layer } from "effect";
import { SqlClient } from "effect/sql/SqlClient";

export interface PartitionedProjectorOptions extends Omit<
	PgProjectorOptions,
	"partition" | "privacy"
> {
	/**
	 * How many independent lanes the log is split into, by aggregate id. This
	 * is the read model's parallelism across the whole deployment, and it is
	 * part of each checkpoint's name: change it and the model has to be rebuilt.
	 */
	readonly partitions: number;
}

export interface PartitionedProjector<E = never, R = never> {
	readonly name: string;
	readonly partitions: ReadonlyArray<PgProjector<E, R>>;
	/** Every partition caught up with what was committed before the call. */
	readonly catchUp: Effect.Effect<
		number,
		SubscriptionError<E> | SubscriptionPaused | SubscriptionRemoved,
		R
	>;
	/**
	 * Empties the read model and replays the log into it. Every partition is
	 * locked before the model is emptied, so no lane can write into the gap.
	 * Refused with `SubscriptionRemoved` once any lane's checkpoint is gone,
	 * and makes none again. Started together with `retire`, which deletes the
	 * lanes in no set order, one of the two may fail with a deadlock instead.
	 */
	readonly rebuild: Effect.Effect<
		number,
		SubscriptionError<E> | SubscriptionPaused | SubscriptionRemoved,
		R
	>;
	/**
	 * `PgProjector.goLive`, across every partition. Refused with
	 * `SubscriptionRemoved` once any lane's checkpoint is gone, and makes none
	 * again; started together with `retire`, it may fail with a deadlock, as
	 * `rebuild` may.
	 */
	readonly goLive: Effect.Effect<
		number,
		SubscriptionError<E> | SubscriptionPaused | SubscriptionRemoved,
		R
	>;
	/**
	 * `PgSubscription.pause`, on every partition at once, on every instance.
	 * With one lane's checkpoint gone it fails with `SubscriptionRemoved` and
	 * pauses none.
	 */
	readonly pause: Effect.Effect<void, DataError | SubscriptionRemoved>;
	/** `PgSubscription.resume`, on every partition, or on none. */
	readonly resume: Effect.Effect<void, DataError | SubscriptionRemoved>;
	/**
	 * Each partition's `PgSubscription.status`, in partition order; fails with
	 * `SubscriptionRemoved` for the first lane whose checkpoint is gone.
	 */
	readonly status: Effect.Effect<
		ReadonlyArray<SubscriptionStatus>,
		DataError | SubscriptionRemoved
	>;
	/** Every partition's `PgSubscription.parked`, in partition order. */
	readonly parked: Effect.Effect<
		ReadonlyArray<ParkedAggregate>,
		DataError | SubscriptionRemoved
	>;
	/**
	 * `PgSubscription.retryParked`, in the partition that parked the
	 * aggregate; resolves to false when none did.
	 */
	readonly retryParked: (
		aggregateType: string,
		aggregateId: string,
	) => Effect.Effect<
		boolean,
		SubscriptionError<E> | SubscriptionPaused | SubscriptionRemoved,
		R
	>;
	/** `PgProjector.retire`: another version's checkpoints go, every partition's. */
	readonly retire: (version: number) => Effect.Effect<void, DataError>;
	/** Follows the log on every partition until interrupted. */
	readonly run: (options?: RunOptions) => Effect.Effect<never, never, R>;
}

/**
 * One read model kept by several consumers at once. Events of one aggregate
 * always fall in the same partition, so they are still applied in order;
 * events of different aggregates no longer wait for each other.
 *
 * Every instance may run every partition: a partition is handled by whichever
 * instance holds its checkpoint at that moment, so the lanes spread over the
 * instances that are up, and an instance that goes away is simply replaced by
 * the next one to ask.
 */
export const makePartitionedProjector = Effect.fnUntraced(function* <E, R>(
	projection: Projection<E, R>,
	options: PartitionedProjectorOptions,
): Effect.fn.Return<PartitionedProjector<E, R>, DataError, SqlClient> {
	const inTransaction = transactional(
		yield* SqlClient,
		`Partitioned projector ${options.name ?? projection.name} failed`,
	);

	const checkpoints = yield* makePgCheckpoints(options.checkpointsTable);

	const count = Math.max(1, Math.floor(options.partitions));
	const name = options.name ?? projection.name;
	const version = projection.version ?? 1;

	// Every lane is one consumer under the preset in force: registered once,
	// at the version's place, its overrides recorded once.
	const held = yield* projectionUnderPrivacy(projection, {
		place: projectionVersionName(name, version),
		face: "effect",
		aggregateIds: aggregateIdFormatterOf(yield* SqlClient),
	});

	const partitions = yield* Effect.forEach(
		Array.from({ length: count }, (_, index) => index),
		(index) =>
			// Each lane's checkpoint is `partitionName(name, index, count)`.
			makePgProjector(projection, {
				...options,
				name,
				partition: { count, index },
				privacy: held,
			}),
	);

	const total = (counts: ReadonlyArray<number>) =>
		counts.reduce((sum, handled) => sum + handled, 0);

	const catchUp = Effect.map(
		Effect.forEach(partitions, (partition) => partition.catchUp, {
			concurrency: "unbounded",
		}),
		total,
	);

	// Any lane hands the version over whole, and retires another's whole.
	const first = partitions[0] as PgProjector<E, R>;

	// Each reset nests inside the previous one's lock, in partition order, so
	// the read model is emptied only once every lane is held — and two
	// rebuilds started together queue up instead of deadlocking. With every
	// lane held, none can be paused unseen; a paused one would not catch up.
	const reset = partitions.reduceRight<
		Effect.Effect<
			unknown,
			SubscriptionError<E> | SubscriptionPaused | SubscriptionRemoved,
			R
		>
	>(
		(inner, partition) => partition.reset(inner),
		Effect.andThen(
			refusePaused(partitions),
			(projection.reset ?? Effect.void) as Effect.Effect<
				unknown,
				SubscriptionError<E>,
				R
			>,
		),
	);

	/** Every lane in one transaction: all of them change, or none. */
	const everyLane = (
		change: (
			lane: PgProjector<E, R>,
		) => Effect.Effect<void, DataError | SubscriptionRemoved>,
	) => inTransaction(Effect.forEach(partitions, change, { discard: true }));

	return {
		name: projectionVersionName(name, version),
		partitions,
		catchUp,
		// Every lane held, in partition order, before the resets, which would
		// make a missing checkpoint again.
		rebuild: Effect.andThen(
			inTransaction(
				Effect.andThen(refuseRemoved(checkpoints, partitions), reset),
			),
			catchUp,
		),
		goLive: first.goLive,
		retire: first.retire,
		pause: everyLane((lane) => lane.pause),
		resume: everyLane((lane) => lane.resume),
		status: Effect.forEach(partitions, (partition) => partition.status),
		parked: Effect.map(
			Effect.forEach(partitions, (partition) => partition.parked),
			(lanes) => lanes.flat(),
		),
		// Only the lane that owns the aggregate can have parked it. Looking
		// takes no lock, so neither the others' batches nor their pauses matter.
		retryParked: (aggregateType, aggregateId) =>
			Effect.gen(function* () {
				for (const partition of partitions) {
					const parked = yield* partition.parked;

					if (
						parked.some(
							(each) =>
								each.aggregateType === aggregateType &&
								each.aggregateId === aggregateId,
						)
					) {
						return yield* partition.retryParked(aggregateType, aggregateId);
					}
				}

				return false;
			}),
		run: (runOptions) =>
			Effect.forEach(partitions, (partition) => partition.run(runOptions), {
				concurrency: "unbounded",
				discard: true,
			}) as Effect.Effect<never, never, R>,
	};
});

/** Runs every partition of a read model for as long as the layer lives. */
export const layerPartitionedProjector = <E, R>(
	projection: Projection<E, R>,
	options: PartitionedProjectorOptions & RunOptions,
): Layer.Layer<never, DataError, R | SqlClient> =>
	Layer.effectDiscard(
		Effect.gen(function* () {
			const projector = yield* makePartitionedProjector(projection, options);

			// A setting the preset refuses fails the layer, not the fiber: every
			// lane is the one consumer, at one place.
			yield* checkConsumerPrivacy(projector.partitions[0]!, options);
			yield* Effect.forkScoped(projector.run(options));
		}),
	);
