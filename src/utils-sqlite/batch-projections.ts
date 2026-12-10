import {
	type BatchStatement,
	type DataError,
	MetricAttributes,
	Metrics,
	type Projection,
	SpanAttributes,
	Spans,
	type SubscriptionRemoved,
	prepareProjection,
	constraintViolation,
	count,
	formatFailure,
	isSubscriptionRemoved,
	projectionVersionName,
	storageError,
	subscriptionRemoved,
	aggregateIdFormatterOf,
	checkConsumerPrivacy,
	consumerPrivacy,
	registerPrivacyConsumer,
} from "@lemol/framework/core";
import {
	AsyncSQLiteEventStoreReader,
	AsyncSQLiteProjectionCheckpoints,
	SqliteAsyncDatabase,
	SqliteDatabase,
	uniqueConstraintOf,
} from "@lemol/framework/eventstore-sqlite";
import { Cause, Effect, Layer, Option } from "effect";
import type { SqliteProjectorOptions, SqliteRunOptions } from "./projections";

export interface SqliteBatchProjector<E = never, R = never> {
	/** The checkpoint's name: `name@version` from the second version on. */
	readonly name: string;
	/** The projection's version this projector builds; 1 unless it says. */
	readonly version: number;
	/**
	 * Applies every event after the checkpoint, a batch at a time, and resolves
	 * to how many log entries it stepped over. The read model's writes and the
	 * checkpoint commit together, and a batch built from a checkpoint that has
	 * since moved or been removed is refused whole, so each event is applied
	 * exactly once however many callers catch up at the same time. Fails with
	 * `SubscriptionRemoved` once its checkpoint is gone, writing nothing.
	 */
	readonly catchUp: Effect.Effect<
		number,
		E | DataError | SubscriptionRemoved,
		R
	>;
	/**
	 * Empties the read model and replays the whole log into it. To change a
	 * model that is being read, build a new version beside it instead. Fails
	 * with `SubscriptionRemoved` once its checkpoint is gone, before anything is
	 * emptied or written.
	 */
	readonly rebuild: Effect.Effect<
		number,
		E | DataError | SubscriptionRemoved,
		R
	>;
	/**
	 * Catches up at an interval until interrupted, surviving failures. Without
	 * its checkpoint it handles nothing, says so once and looks again every
	 * `pollInterval`, going on if the checkpoint is made again.
	 */
	readonly run: (options?: SqliteRunOptions) => Effect.Effect<never, never, R>;
	/**
	 * The sequence number of the last log entry stepped over. Fails with
	 * `SubscriptionRemoved` once its checkpoint is gone.
	 */
	readonly position: Effect.Effect<number, DataError | SubscriptionRemoved>;
	/**
	 * Removes what another version of the projection kept: its checkpoint.
	 * Run it once no instance runs that version any more: a projector made
	 * afresh makes its checkpoint again at the start. The tables it wrote
	 * are the application's to drop.
	 */
	readonly retire: (version: number) => Effect.Effect<void, DataError>;
}

const NO_READS =
	"A batch projector's handlers can only write: the statements are collected and committed together afterwards, so there is nothing for a query to read from";

/** Stands in for the database while handlers run, and keeps what they write. */
const recorder = (statements: Array<BatchStatement>): SqliteDatabase => ({
	run: (sql, ...params) => {
		statements.push({ sql, params });
	},
	exec: (sql) => {
		statements.push({ sql });
	},
	all: () => {
		throw new Error(NO_READS);
	},
	get: () => {
		throw new Error(NO_READS);
	},
	transaction: (fn) => fn,
});

/**
 * `makeSqliteProjector` for a database that has no transaction to hold open —
 * Cloudflare D1, or any other reached through `SqliteAsyncDatabase`.
 *
 * The projection is the same one: its handlers write through `execute` as
 * they would anywhere. Here those statements are collected instead of run,
 * then committed in one batch with the checkpoint. What a handler cannot do is
 * read, so a read model kept this way is written with statements that need no
 * prior state: `INSERT … ON CONFLICT DO UPDATE SET total = total + excluded.total`.
 *
 * A projection with a `version` keeps its checkpoint under `name@version`, so
 * a new version replays the log from the beginning while the old one goes on
 * serving reads; once it has caught up, reads move to it. There is no
 * handover to a bus: the batch bus keeps no projection inline.
 */
export const makeSqliteBatchProjector = Effect.fnUntraced(function* <E, R>(
	projection: Projection<E, R>,
	options: SqliteProjectorOptions = {},
): Effect.fn.Return<
	SqliteBatchProjector<E, Exclude<R, SqliteDatabase>>,
	DataError,
	SqliteAsyncDatabase
> {
	type Services = Exclude<R, SqliteDatabase>;

	const db = yield* Effect.service(SqliteAsyncDatabase);
	const reader = new AsyncSQLiteEventStoreReader(db, options.eventsTable);

	const checkpoints = new AsyncSQLiteProjectionCheckpoints(
		db,
		options.checkpointsTable,
	);

	const version = projection.version ?? 1;
	const base = options.name ?? projection.name;
	const name = yield* Effect.try({
		try: () => projectionVersionName(base, version),
		catch: (error) =>
			storageError(
				`Invalid version ${version} for projection ${projection.name}`,
				error,
			),
	});

	// Held to the preset in force, if any, before anything else is made.
	yield* registerPrivacyConsumer({
		place: name,
		kind: "projection",
		sources: projection.sources,
		forget: projection.forget,
	});

	const batchSize = options.batchSize ?? 500;
	const metric = [MetricAttributes.subscription, name] as const;

	yield* checkpoints.ensure(name);

	const collect = <A>(
		effect: Effect.Effect<A, E | DataError, R>,
		statements: Array<BatchStatement>,
	) =>
		Effect.provideService(
			effect,
			SqliteDatabase,
			recorder(statements),
		) as Effect.Effect<A, E | DataError, Services>;

	const commit = (statements: ReadonlyArray<BatchStatement>) =>
		Effect.tryPromise({
			try: () => db.batch(statements),
			catch: (error): DataError => {
				const constraint = uniqueConstraintOf(error);

				return constraint === undefined
					? storageError(`Projection ${name} could not commit a batch`, error)
					: constraintViolation(constraint, error);
			},
		});

	/** How many entries it stepped over, or nothing if another caller got there first. */
	const step: Effect.Effect<
		number | undefined,
		E | DataError | SubscriptionRemoved,
		Services
	> = Effect.gen(function* () {
		const from = yield* checkpoints.read(name);

		if (from === undefined) {
			return yield* Effect.fail(subscriptionRemoved(name));
		}

		const rows = yield* reader.readAll(
			from,
			batchSize,
			options.includeArchived ?? false,
		);

		const last = rows.at(-1);

		if (last === undefined) return 0;

		const statements = [checkpoints.guardStatement(name, from)];
		let handled = 0;
		// A source with a payload transform decodes the page with one
		// `decodeMany`, before any handler runs.
		// Decoding writes nothing: what it records is dropped.
		const apply = yield* collect(prepareProjection(projection, rows), []);

		for (const stored of rows) {
			if (yield* collect(apply(stored), statements)) {
				handled += 1;
			}
		}

		statements.push(checkpoints.writeStatement(name, last.globalSeq));

		const stepped = yield* commit(statements).pipe(
			Effect.as<number | undefined>(rows.length),
			// Whatever the driver calls the guard's failure, it shows in the
			// checkpoint: if it is gone the version was retired; if it moved,
			// the batch was refused, not broken.
			Effect.catch((error) =>
				Effect.flatMap(
					checkpoints.read(name),
					(now): Effect.Effect<undefined, DataError | SubscriptionRemoved> =>
						now === undefined
							? Effect.fail(subscriptionRemoved(name))
							: now === from
								? Effect.fail(error)
								: Effect.succeed(undefined),
				),
			),
		);

		if (stepped !== undefined) {
			yield* Effect.annotateCurrentSpan(SpanAttributes.eventCount, handled);
			yield* count(Metrics.eventsHandled, ...metric, handled);
		}

		return stepped;
	}).pipe(
		Effect.tap((stepped) =>
			Effect.annotateCurrentSpan(
				SpanAttributes.outcome,
				stepped === undefined ? "busy" : stepped === 0 ? "idle" : "processed",
			),
		),
		Effect.tapCause((cause) =>
			Cause.hasInterruptsOnly(cause) ||
			Option.exists(Cause.findErrorOption(cause), isSubscriptionRemoved)
				? Effect.void
				: count(Metrics.batchesFailed, ...metric),
		),
		Effect.withSpan(Spans.step, {
			attributes: { [SpanAttributes.subscription]: name },
		}),
	);

	const catchUp: Effect.Effect<
		number,
		E | DataError | SubscriptionRemoved,
		Services
	> = Effect.gen(function* () {
		let total = 0;

		while (true) {
			const stepped = yield* step;

			if (stepped === undefined) continue;

			total += stepped;

			if (stepped < batchSize) return total;
		}
	});

	const rebuild: Effect.Effect<
		number,
		E | DataError | SubscriptionRemoved,
		Services
	> = Effect.gen(function* () {
		if ((yield* checkpoints.read(name)) === undefined) {
			return yield* Effect.fail(subscriptionRemoved(name));
		}

		const statements: Array<BatchStatement> = [
			checkpoints.guardStatement(name),
		];

		if (projection.reset) {
			yield* collect(Effect.asVoid(projection.reset), statements);
		}

		statements.push(checkpoints.writeStatement(name, 0));

		yield* commit(statements).pipe(
			Effect.catch((error) =>
				Effect.flatMap(
					checkpoints.read(name),
					(now): Effect.Effect<never, DataError | SubscriptionRemoved> =>
						now === undefined
							? Effect.fail(subscriptionRemoved(name))
							: Effect.fail(error),
				),
			),
		);

		return yield* catchUp;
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

			const retired = yield* Effect.try({
				try: () => projectionVersionName(base, other),
				catch: (error) => storageError(String(error), error),
			});

			yield* commit([checkpoints.removeStatement(retired)]);
		});

	return {
		name,
		version,
		catchUp,
		rebuild,
		retire,
		position: Effect.flatMap(
			Effect.suspend(() => checkpoints.read(name)),
			(seq) =>
				seq === undefined
					? Effect.fail(subscriptionRemoved(name))
					: Effect.succeed(seq),
		),
		run: (runOptions) =>
			Effect.gen(function* () {
				const pollInterval = runOptions?.pollInterval ?? "1 second";
				// Held to the preset in force before anything is delivered.
				const { failureText } = yield* consumerPrivacy({
					place: name,
					kind: "projection",
					sources: projection.sources,
					failureText: runOptions?.failureText,
					failureTextReason: runOptions?.failureTextReason,
					aggregateIds: aggregateIdFormatterOf(db),
				});

				const onFailure = runOptions?.onFailure;
				let removed = false;

				while (true) {
					const outcome = yield* catchUp.pipe(
						Effect.as({ status: "ok" } as const),
						Effect.catchCause((cause) =>
							Cause.hasInterruptsOnly(cause)
								? Effect.failCause(cause as Cause.Cause<never>)
								: Effect.succeed({ status: "failed", cause } as const),
						),
					);

					if (
						outcome.status === "failed" &&
						Option.exists(
							Cause.findErrorOption(outcome.cause),
							isSubscriptionRemoved,
						)
					) {
						if (!removed) {
							removed = true;
							yield* Effect.logWarning(
								`Projection ${name} has no checkpoint: it was retired or removed, and handles nothing until the checkpoint is made again`,
							);
						}

						yield* Effect.sleep(pollInterval);
						continue;
					}

					if (removed) {
						removed = false;
						yield* Effect.logInfo(
							`Projection ${name} has its checkpoint again`,
						);
					}

					if (outcome.status === "failed") {
						if (onFailure !== undefined) {
							yield* onFailure(outcome.cause).pipe(
								Effect.catchCause((cause) =>
									Cause.hasInterruptsOnly(cause)
										? Effect.failCause(cause as Cause.Cause<never>)
										: Effect.void,
								),
							);
						}

						yield* failureText === "full"
							? Effect.logWarning(`Projection ${name} failed`, outcome.cause)
							: Effect.logWarning(
									`Projection ${name} failed: ${formatFailure(outcome.cause, failureText)}`,
								);
					}

					yield* Effect.sleep(pollInterval);
				}
			}).pipe(
				Effect.annotateLogs({ module: "@lemol/framework/utils-sqlite" }),
			) as Effect.Effect<never, never, Services>,
	};
});

/** Runs a projection for as long as the layer lives. */
export const layerSqliteBatchProjector = <E, R>(
	projection: Projection<E, R>,
	options?: SqliteProjectorOptions & SqliteRunOptions,
): Layer.Layer<
	never,
	DataError,
	Exclude<R, SqliteDatabase> | SqliteAsyncDatabase
> =>
	Layer.effectDiscard(
		Effect.gen(function* () {
			const projector = yield* makeSqliteBatchProjector(projection, options);

			// A setting the preset refuses fails the layer, not the fiber.
			yield* checkConsumerPrivacy({
				place: projectionVersionName(
					options?.name ?? projection.name,
					projection.version ?? 1,
				),
				kind: "projection",
				sources: projection.sources,
				failureText: options?.failureText,
				failureTextReason: options?.failureTextReason,
			});
			yield* Effect.forkScoped(projector.run(options));
		}),
	);
