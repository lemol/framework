import {
	type ConsumerUnderPrivacy,
	type DataError,
	MetricAttributes,
	Metrics,
	type Projection,
	applyProjection,
	count,
	correctedStream,
	forgottenStream,
	isCorrectedMarker,
	isSubjectMarker,
	prepareProjection,
	projectionInterest,
	projectionVersionName,
	storageError,
	subjectsNamedBy,
	aggregateIdFormatterOf,
	bindConsumerPrivacy,
	checkConsumerPrivacy,
	projectionUnderPrivacy,
} from "@lemol/framework/core";
import {
	DEFAULT_CHECKPOINTS_TABLE,
	DEFAULT_EVENTS_TABLE,
	EVENT_COLUMNS,
	type EventPartition,
	type EventPosition,
	type EventRow,
	type PgStoredEvent,
	decodeRows,
	makePgCheckpoints,
	makePgEventStoreReader,
	makePgProjectionVersions,
	toDataError,
	toPgStoredEvent,
	transactional,
} from "@lemol/framework/eventstore-pg";
import { Effect, Layer, Option } from "effect";
import { SqlClient } from "effect/sql/SqlClient";
import {
	DEFAULT_DEAD_LETTERS_TABLE,
	DEFAULT_PARKED_AGGREGATES_TABLE,
	type PgSubscription,
	type RunOptions,
	type SubscriptionError,
	type SubscriptionPaused,
	type SubscriptionRemoved,
	makePgSubscription,
	partitionName,
	refusePaused,
	refuseRemoved,
} from "./subscription";

export interface PgProjectorOptions {
	/**
	 * The checkpoint's name, before the version and the partition are added to
	 * it; the projection's own unless given.
	 */
	readonly name?: string | undefined;
	readonly batchSize?: number | undefined;
	readonly partition?: EventPartition | undefined;
	readonly eventsTable?: string | undefined;
	readonly checkpointsTable?: string | undefined;
	readonly deadLettersTable?: string | undefined;
	readonly parkedAggregatesTable?: string | undefined;
	readonly projectionVersionsTable?: string | undefined;
	/**
	 * Replay archived events too, instead of skipping them. Applies to
	 * `catchUp` and `rebuild` alike.
	 */
	readonly includeArchived?: boolean | undefined;
	/**
	 * The projection as a consumer already built over it holds it under the
	 * preset in force, from `projectionUnderPrivacy`: given, the projector
	 * registers nothing of its own and runs as that consumer. Every lane of
	 * a partitioned projector is one consumer, at one place.
	 */
	readonly privacy?:
		| {
				readonly projection: Projection<any, any>;
				readonly privacy: ConsumerUnderPrivacy;
		  }
		| undefined;
}

export interface PgProjector<E = never, R = never> extends PgSubscription<
	E,
	R
> {
	/** The projection's version this projector builds; 1 unless it says. */
	readonly version: number;
	/**
	 * Empties the read model and replays the whole log into it. The reset and
	 * the rewind are one transaction; the replay then proceeds in batches, so
	 * readers see the model fill up again rather than a single switch. To
	 * change a model that is being read, build a new version beside it instead.
	 * Refused, as `reset` is, for a version that has gone live inline; and,
	 * unlike `reset`, with `SubscriptionRemoved` once its checkpoint is gone,
	 * which it never makes again: it would replay the log into a version that
	 * was retired.
	 */
	readonly rebuild: Effect.Effect<
		number,
		SubscriptionError<E> | SubscriptionPaused | SubscriptionRemoved,
		R
	>;
	/**
	 * Hands this version to the command bus that lists it inline. It catches
	 * up, then, holding the version's lock against every dispatch, catches up
	 * once more and marks the version inline; from then on the bus applies it
	 * in each dispatch and this projector does nothing. Resolves to how many
	 * events it applied on the way, across every partition.
	 *
	 * Run it once every instance that writes the projection's events lists
	 * this version inline: one that does not list it neither applies it nor
	 * waits for the handover. For a version 2 or later only; the first is
	 * always applied inline by a bus that lists it. Refused with
	 * `SubscriptionRemoved` before anything moves once any lane's checkpoint
	 * is gone, which it never makes again.
	 */
	readonly goLive: Effect.Effect<
		number,
		SubscriptionError<E> | SubscriptionPaused | SubscriptionRemoved,
		R
	>;
	/**
	 * Removes what another version of the projection kept: its checkpoints,
	 * every partition's among them, its dead letters, the aggregates it parked
	 * and its state. Run it once no instance runs that version any more. The
	 * tables it wrote are the application's to drop.
	 */
	readonly retire: (version: number) => Effect.Effect<void, DataError>;
}

/**
 * Keeps a read model up to date from the log, behind a checkpoint. The model's
 * writes and the checkpoint commit together, so each event is applied exactly
 * once however often a batch is retried or which process ran it.
 *
 * The same `Projection` given to a command bus instead runs inline, in the
 * command's transaction: choose per read model whether it must be consistent
 * with the write or may lag behind it.
 *
 * A projection with a `version` keeps its checkpoint under `name@version`, so
 * a new version replays the log from the beginning while the old one goes on
 * serving reads; `catchUp` says when it has reached the tip.
 */
export const makePgProjector = Effect.fnUntraced(function* <E, R>(
	defined: Projection<E, R>,
	options: PgProjectorOptions = {},
): Effect.fn.Return<PgProjector<E, R>, DataError, SqlClient> {
	const client = yield* SqlClient;
	const sql = client.withoutTransforms();
	const interest = projectionInterest(defined);
	const version = defined.version ?? 1;
	const base = options.name ?? defined.name;
	const name = yield* Effect.try({
		try: () => projectionVersionName(base, version),
		catch: (error) =>
			storageError(
				`Invalid version ${version} for projection ${defined.name}`,
				error,
			),
	});

	// Held to the preset in force, if any, before anything else is made: a
	// source the preset protects is read through its protection.
	const { projection, privacy } = (options.privacy ??
		(yield* projectionUnderPrivacy(defined, {
			place: name,
			face: "effect",
			aggregateIds: aggregateIdFormatterOf(client),
		}))) as {
		readonly projection: Projection<E, R>;
		readonly privacy: ConsumerUnderPrivacy;
	};

	// The version's state is the projection's, whatever the checkpoint is
	// called: the bus knows the projection, not this projector's options.
	const state = projectionVersionName(projection.name, version);

	const versions = yield* makePgProjectionVersions(
		options.projectionVersionsTable,
	);

	// The first version is not handed over: a bus that lists it applies it.
	const handsOver = version > 1;

	if (handsOver) yield* versions.ensure(state);

	/** Set once this process has seen the version live: it never goes back. */
	let live = false;

	const open = Effect.suspend(() =>
		live
			? Effect.succeed(false)
			: Effect.map(versions.admit(state), (inline) => {
					live = inline;

					return !inline;
				}),
	);

	const eventsTable = sql(options.eventsTable ?? DEFAULT_EVENTS_TABLE);
	const eventColumns = sql.literal(EVENT_COLUMNS);

	/**
	 * After events handled out of their place: a marker this projector has
	 * already passed, of a subject they name, is applied again, so what they
	 * wrote of that subject goes as it went the first time.
	 */
	const forgetAgain = (
		late: ReadonlyArray<PgStoredEvent>,
		upTo: EventPosition,
	): Effect.Effect<void, E | DataError, R> =>
		Effect.gen(function* () {
			const subjects = subjectsNamedBy(projection, late);

			if (subjects.length === 0) return;

			const rows = yield* sql<EventRow>`
				SELECT ${eventColumns} FROM ${eventsTable}
				WHERE aggregate_type IN (${forgottenStream}, ${correctedStream})
					AND ${sql.in("aggregate_id", subjects)}
					AND (transaction_id, global_seq) <= (${upTo.transactionId.toString()}::text::xid8, ${upTo.globalSeq}::bigint)
				ORDER BY transaction_id, global_seq
			`.pipe(
				Effect.mapError(
					toDataError(`Projector ${name} failed to read the markers it passed`),
				),
			);

			const markers = yield* decodeRows(
				rows,
				toPgStoredEvent,
				`Projector ${name} failed to read the markers it passed`,
			);

			for (const marker of markers) {
				if (
					isSubjectMarker(marker, marker.aggregateId) ||
					isCorrectedMarker(marker, marker.aggregateId)
				) {
					yield* applyProjection(projection, marker);
				}
			}
		});

	const lane = (partition: EventPartition | undefined) =>
		makePgSubscription<E | DataError, R>({
			name,
			handle: (event) => applyProjection(projection, event),
			prepare: (page) => prepareProjection(projection, page),
			late: forgetAgain,
			filter: {
				aggregateTypes: interest.aggregateTypes,
				eventTypes: interest.eventTypes,
				partition,
				// A projector's forget is due in every lane its rows may sit in.
				markersInEveryPartition: true,
				includeArchived: options.includeArchived,
			},
			gate: handsOver ? open : undefined,
			batchSize: options.batchSize,
			eventsTable: options.eventsTable,
			checkpointsTable: options.checkpointsTable,
			deadLettersTable: options.deadLettersTable,
			parkedAggregatesTable: options.parkedAggregatesTable,
			privacy,
		});

	const subscription = yield* lane(options.partition);
	const inTransaction = transactional(sql, `Projector ${name} failed`);
	const reader = yield* makePgEventStoreReader(options.eventsTable);

	const checkpointsTable =
		options.checkpointsTable ?? DEFAULT_CHECKPOINTS_TABLE;

	const checkpoints = sql(checkpointsTable);
	const checkpointStore = yield* makePgCheckpoints(checkpointsTable);

	const deadLetters = sql(
		options.deadLettersTable ?? DEFAULT_DEAD_LETTERS_TABLE,
	);

	const parkedAggregates = sql(
		options.parkedAggregatesTable ?? DEFAULT_PARKED_AGGREGATES_TABLE,
	);

	/** The checkpoint and every partition's: lanes are `name#index/count`. */
	const ofVersion = (column: string, checkpoint: string) =>
		sql`(${sql(column)} = ${checkpoint} OR starts_with(${sql(column)}, ${`${checkpoint}#`}))`;

	const notInline = handsOver
		? Effect.flatMap(versions.admit(state), (inline) =>
				inline
					? Effect.fail(
							storageError(
								`Projection version ${state} is live inline and cannot be rebuilt; build a new version instead`,
								undefined,
							),
						)
					: Effect.void,
			)
		: Effect.void;

	/**
	 * A model that skipped an event is wrong, and one that set an aggregate's
	 * aside is behind on it: the bus will apply neither later.
	 */
	const noDeadLetters = Effect.flatMap(
		sql<{
			readonly letters: number | string | bigint;
			readonly aggregates: number | string | bigint;
		}>`
			SELECT
				(SELECT count(*) FROM ${deadLetters} WHERE ${ofVersion("subscription", name)}) AS letters,
				(SELECT count(*) FROM ${parkedAggregates} WHERE ${ofVersion("subscription", name)}) AS aggregates
		`.pipe(
			Effect.mapError(
				toDataError(`Failed to read what projection version ${name} parked`),
			),
		),
		(rows) => {
			const letters = Number(rows[0]?.letters ?? 0);
			const aggregates = Number(rows[0]?.aggregates ?? 0);

			if (letters > 0) {
				return Effect.fail(
					storageError(
						`Projection version ${name} has ${letters} dead letters and cannot go live; retry them first`,
						undefined,
					),
				);
			}

			return aggregates === 0
				? Effect.void
				: Effect.fail(
						storageError(
							`Projection version ${name} has ${aggregates} parked aggregates and cannot go live; retry them first`,
							undefined,
						),
					);
		},
	);

	const goLive = Effect.gen(function* () {
		if (!handsOver) {
			return yield* Effect.fail(
				storageError(
					`Projection ${projection.name} is at version 1, which a bus that lists it always applies; only a later version goes live`,
					undefined,
				),
			);
		}

		// Inside a caller's transaction that has written, the log would never
		// be final past that transaction's id, and the catch-up would wait for it.
		if (Option.isSome(yield* Effect.serviceOption(sql.transactionService))) {
			return yield* Effect.fail(
				storageError(
					`Projection version ${name} goes live in a transaction of its own, not inside another`,
					undefined,
				),
			);
		}

		yield* noDeadLetters;

		const lanesOf = options.partition?.count ?? 1;
		const own = options.partition?.index ?? 0;
		const indexes = Array.from({ length: lanesOf }, (_, index) => index);

		// Every lane, not only this projector's own: the version goes live
		// whole. Each is held, in partition order, before any is made, which
		// would make a missing checkpoint again at the start of the log.
		const lanes = yield* inTransaction(
			Effect.andThen(
				refuseRemoved(
					checkpointStore,
					indexes.map((index) =>
						index === own
							? subscription
							: { name: partitionName(name, index, lanesOf) },
					),
				),
				Effect.forEach(indexes, (index) =>
					index === own
						? Effect.succeed(subscription)
						: lane({ index, count: lanesOf }),
				),
			),
		);

		/** What each lane handled, by its name. */
		const catchUp = Effect.fnUntraced(function* (target: EventPosition) {
			const handled: Array<readonly [string, number]> = [];

			for (const each of lanes) {
				handled.push([each.name, yield* each.catchUpTo(target)]);
			}

			return handled;
		});

		const total = (handled: ReadonlyArray<readonly [string, number]>) =>
			handled.reduce((sum, [, events]) => sum + events, 0);

		// Most of the way without the lock, so dispatches wait only for the rest.
		const before = yield* Effect.flatMap(reader.tip, catchUp);

		// The lock and the target both come before anything here writes. Until
		// then this transaction has no id: the dispatches the lock waits for
		// are not held back by it, and every one that skipped the version is
		// behind the target. Past its own id, once it has one, the log is
		// never final while it is open. Each statement has to see what
		// committed before it, hence READ COMMITTED whatever the default.
		const after = yield* inTransaction(
			Effect.gen(function* () {
				yield* sql`SET TRANSACTION ISOLATION LEVEL READ COMMITTED`;
				yield* versions.lockExclusive(state);

				const handled = yield* Effect.flatMap(reader.tip, catchUp);

				// No lane parks an event from here on: each waits on the lock.
				yield* noDeadLetters;
				yield* versions.markInline(state);

				return handled;
			}),
		);

		// Its lanes stepped inside the transaction, which counted nothing:
		// what they handled is counted now that it has committed.
		yield* Effect.forEach(
			after,
			([lane, events]) =>
				count(
					Metrics.eventsHandled,
					MetricAttributes.subscription,
					lane,
					events,
				),
			{ discard: true },
		);

		return total(before) + total(after);
	});

	const retire = (other: number): Effect.Effect<void, DataError> =>
		Effect.gen(function* () {
			if (other === version) {
				return yield* Effect.fail(
					storageError(
						`Projector ${name} cannot retire its own version`,
						undefined,
					),
				);
			}

			if (other > version) {
				return yield* Effect.fail(
					storageError(
						`Projector ${name} cannot retire version ${other}, which is newer; retire a version from one that replaces it`,
						undefined,
					),
				);
			}

			const names = yield* Effect.try({
				try: () => ({
					checkpoint: projectionVersionName(base, other),
					state: projectionVersionName(projection.name, other),
				}),
				catch: (error) => storageError(String(error), error),
			});

			yield* inTransaction(
				Effect.gen(function* () {
					yield* sql`DELETE FROM ${checkpoints} WHERE ${ofVersion("name", names.checkpoint)}`;
					yield* sql`DELETE FROM ${deadLetters} WHERE ${ofVersion("subscription", names.checkpoint)}`;
					yield* sql`DELETE FROM ${parkedAggregates} WHERE ${ofVersion("subscription", names.checkpoint)}`;
					yield* versions.remove(names.state);
				}),
			);
		});

	// Refused for a version the bus feeds: emptied, it would stay empty.
	const reset = <E2 = never, R2 = never>(
		prepare?: Effect.Effect<unknown, E2, R2>,
	) => subscription.reset(Effect.andThen(notInline, prepare ?? Effect.void));

	return bindConsumerPrivacy(
		{
			...subscription,
			version,
			reset,
			// Its checkpoint held before the reset, which would make a missing one.
			rebuild: Effect.andThen(
				inTransaction(
					Effect.andThen(
						refuseRemoved(checkpointStore, [subscription]),
						reset(
							Effect.andThen(
								refusePaused([subscription]),
								projection.reset ?? Effect.void,
							),
						),
					),
				),
				subscription.catchUp,
			),
			goLive,
			retire,
		} as PgProjector<E, R>,
		privacy,
	);
});

/** Runs a projection for as long as the layer lives, on every instance that has it. */
export const layerPgProjector = <E, R>(
	projection: Projection<E, R>,
	options?: PgProjectorOptions & RunOptions,
): Layer.Layer<never, DataError, R | SqlClient> =>
	Layer.effectDiscard(
		Effect.gen(function* () {
			const projector = yield* makePgProjector(projection, options);

			// A setting the preset refuses fails the layer, not the fiber.
			yield* checkConsumerPrivacy(projector, options);
			yield* Effect.forkScoped(projector.run(options));
		}),
	);
