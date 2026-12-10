import {
	type DataError,
	type FailureText,
	MetricAttributes,
	Metrics,
	type Projection,
	SpanAttributes,
	Spans,
	type SubscriptionRemoved,
	prepareProjection,
	count,
	formatFailure,
	isSubscriptionRemoved,
	projectionSourceMode,
	projectionVersionName,
	storageError,
	subscriptionRemoved,
	aggregateIdFormatterOf,
	checkConsumerPrivacy,
	consumerPrivacy,
	registerPrivacyConsumer,
} from "@lemol/framework/core";
import {
	SQLiteEventStoreReader,
	SQLiteProjectionCheckpoints,
	SQLiteProjectionVersions,
	SqliteDatabase,
	runSqliteImmediateTransaction,
	runSqliteTransaction,
} from "@lemol/framework/eventstore-sqlite";
import {
	Cause,
	type Context,
	type Duration,
	Effect,
	Exit,
	Layer,
	Option,
	Result,
} from "effect";

export interface SqliteProjectorOptions {
	/**
	 * The checkpoint's name, before the version is added to it; the
	 * projection's own unless given.
	 */
	readonly name?: string | undefined;
	/** Events per transaction. Defaults to 500. */
	readonly batchSize?: number | undefined;
	readonly eventsTable?: string | undefined;
	readonly checkpointsTable?: string | undefined;
	/** Where `goLive` marks a version inline. The batch projector has none. */
	readonly projectionVersionsTable?: string | undefined;
	/**
	 * Replay archived events too, instead of skipping them. Applies to
	 * `catchUp`, `rebuild` and the inline listener alike.
	 */
	readonly includeArchived?: boolean | undefined;
}

export interface SqliteRunOptions {
	readonly pollInterval?: Duration.Input | undefined;
	/**
	 * What is kept about a failure in the projector's log lines. Defaults to
	 * `"full"` (`Cause.pretty`); pass `"safe"` or a custom formatter to keep
	 * personal values out.
	 */
	readonly failureText?: FailureText | undefined;
	/**
	 * Why `failureText` is weaker than the preset in force asks: required
	 * for it under a preset, and listed by `describePrivacy` with it.
	 */
	readonly failureTextReason?: string | undefined;
	/**
	 * Called with the full failure `cause` on each failed catch-up attempt, so
	 * the application can report it to a sink its own rules allow while keeping
	 * logged text `"safe"`.
	 */
	readonly onFailure?:
		| ((cause: Cause.Cause<unknown>) => Effect.Effect<unknown, unknown>)
		| undefined;
}

export interface SqliteProjector<E = never, R = never> {
	/** The checkpoint's name: `name@version` from the second version on. */
	readonly name: string;
	/** The projection's version this projector builds; 1 unless it says. */
	readonly version: number;
	/**
	 * Applies every event after the checkpoint, a batch per transaction, and
	 * resolves to how many log entries it stepped over. The read model's writes
	 * and the checkpoint commit together, so each event is applied exactly once.
	 * Fails with `SubscriptionRemoved` once its checkpoint is gone, writing
	 * nothing.
	 */
	readonly catchUp: Effect.Effect<
		number,
		E | DataError | SubscriptionRemoved,
		R
	>;
	/**
	 * Applies at most one batch after the checkpoint, in one transaction, and
	 * resolves to how many log entries it stepped over: 0 once nothing is
	 * left. `batchSize` is this step's alone, so `step(1)` moves a read model
	 * one event at a time. Fails as `catchUp` does.
	 */
	readonly step: (
		batchSize?: number,
	) => Effect.Effect<number, E | DataError | SubscriptionRemoved, R>;
	/**
	 * Empties the read model and replays the whole log into it. To change a
	 * model that is being read, build a new version beside it instead. Refused
	 * for a version that has gone live inline, and with `SubscriptionRemoved`
	 * once its checkpoint is gone, before anything is emptied or written.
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
	 * For a command bus's `transactionalListeners`: catches up inside the
	 * dispatch's own transaction, so the read model commits with the events and
	 * shares one code path with catch-up and rebuild.
	 *
	 * A version after the first does nothing here until it has gone live: its
	 * projector builds it from the log, and `goLive` hands it over.
	 */
	readonly inline: () => Effect.Effect<void, E | DataError, R>;
	/**
	 * Hands this version to the command buses that list its `inline`. It
	 * catches up, then, in one transaction, catches up the rest and marks the
	 * version inline. SQLite has one writer at a time, so every dispatch that
	 * skipped the version committed before that transaction, and every one
	 * after it applies the version. Resolves to how many events it applied on
	 * the way.
	 *
	 * The listener and this projector must keep the same checkpoint: give them
	 * the same `name`. It runs in transactions of its own, each holding the
	 * write lock from its start, and is refused inside another. For a version
	 * 2 or later only; the first is always applied by a bus that lists it.
	 * Refused with `SubscriptionRemoved` once its checkpoint is gone.
	 */
	readonly goLive: Effect.Effect<
		number,
		E | DataError | SubscriptionRemoved,
		R
	>;
	/**
	 * Removes what another version of the projection kept: its checkpoint and
	 * its state. Run it once no instance runs that version any more, nor lists
	 * it inline: a projector made afresh makes its checkpoint again at the
	 * start, and a bus that still lists it fails its next dispatch. The tables
	 * it wrote are the application's to drop.
	 */
	readonly retire: (version: number) => Effect.Effect<void, DataError>;
}

/**
 * Keeps a read model up to date from the log, behind a checkpoint.
 *
 * A projection with a `version` keeps its checkpoint under `name@version`, so
 * a new version replays the log from the beginning while the old one goes on
 * serving reads.
 *
 * Handlers run inside a transaction the driver holds open only for a
 * synchronous call, so they must not suspend: write through the `execute` and
 * `query` helpers, or `Effect.sync` over the database directly.
 */
export const makeSqliteProjector = Effect.fnUntraced(function* <E, R>(
	projection: Projection<E, R, "sync">,
	options: SqliteProjectorOptions = {},
): Effect.fn.Return<SqliteProjector<E, R>, DataError, SqliteDatabase> {
	const db = yield* Effect.service(SqliteDatabase);
	const reader = new SQLiteEventStoreReader(db, options.eventsTable);

	const checkpoints = new SQLiteProjectionCheckpoints(
		db,
		options.checkpointsTable,
	);

	const versions = new SQLiteProjectionVersions(
		db,
		options.projectionVersionsTable,
	);

	const version = projection.version ?? 1;
	const base = options.name ?? projection.name;
	const effectSource = projection.sources.find(
		(source) =>
			(source[projectionSourceMode] as string | undefined) === "effect",
	);

	if (effectSource !== undefined) {
		return yield* Effect.fail(
			storageError(
				`Projection ${projection.name} reads ${effectSource.aggregateType} through an effectful source: build it with onSync or projectionSourceSync for SQLite`,
				undefined,
			),
		);
	}

	// The state goes by the checkpoint's name, not the projection's: here the
	// bus applies a version by catching its checkpoint up.
	const name = yield* Effect.try({
		try: () => projectionVersionName(base, version),
		catch: (error) =>
			storageError(
				`Invalid version ${version} for projection ${projection.name}`,
				error,
			),
	});

	// The first version is not handed over: a bus that lists it applies it.
	// Held to the preset in force, if any, before anything else is made.
	yield* registerPrivacyConsumer({
		place: name,
		kind: "projection",
		sources: projection.sources,
		forget: projection.forget,
	});

	const handsOver = version > 1;
	const batchSize = options.batchSize ?? 500;
	const metric = [MetricAttributes.subscription, name] as const;

	/** Whether a bus that lists this version applies it. Once it does, it always will. */
	let live = !handsOver;

	// Read now, so that a database without the table fails here and not in
	// every dispatch of a bus that lists the version.
	if (handsOver) {
		live = yield* Effect.fromResult(versions.isInline(name)).pipe(
			Effect.mapError((error) =>
				storageError(
					`Projection version ${name} keeps its state in ${options.projectionVersionsTable ?? "projection_versions"}, which could not be read; create it with makeSqliteEventStoreSchemaSql or makeProjectionVersionsTableSql`,
					error,
				),
			),
		);
	}

	yield* Effect.fromResult(checkpoints.ensure(name));

	/** Runs an effect to completion inside the open transaction. */
	const runNow = <A>(
		effect: Effect.Effect<A, E | DataError, R>,
		context: Context.Context<R>,
		what: string,
	): Result.Result<A, E | DataError> => {
		const exit = Effect.runSyncExit(Effect.provide(effect, context));

		if (Exit.isSuccess(exit)) return Result.succeed(exit.value);

		const failure = Cause.findErrorOption(exit.cause);
		const defect = Cause.squash(exit.cause);

		// A handler that suspended is still running. Stop it: what it would
		// write later lands outside the transaction that is about to roll back.
		if (Cause.isAsyncFiberError(defect)) defect.fiber.interruptUnsafe();

		return Result.fail(
			Option.isSome(failure)
				? failure.value
				: storageError(
						`Projection ${name} could not ${what}; a handler must run synchronously and must not throw`,
						Cause.squash(exit.cause),
					),
		);
	};

	/** Log entries stepped over, and how many of them a handler took. */
	interface Stepped {
		readonly stepped: number;
		readonly handled: number;
	}

	const batch = (
		context: Context.Context<R>,
		locked = false,
		size = batchSize,
	): Result.Result<Stepped, E | DataError | SubscriptionRemoved> =>
		runSqliteTransaction(
			db,
			(): Result.Result<Stepped, E | DataError | SubscriptionRemoved> => {
				const from = checkpoints.read(name);

				if (Result.isFailure(from)) return Result.fail(from.failure);

				if (from.success === undefined) {
					return Result.fail(subscriptionRemoved(name));
				}

				const rows = reader.readAll(
					from.success,
					size,
					options.includeArchived ?? false,
				);

				if (Result.isFailure(rows)) return Result.fail(rows.failure);

				const prepared = runNow(
					prepareProjection(projection, rows.success),
					context,
					"prepare projection page",
				);

				if (Result.isFailure(prepared)) return Result.fail(prepared.failure);

				let handled = 0;

				for (const stored of rows.success) {
					const applied = runNow(
						prepared.success(stored),
						context,
						`apply event ${stored.eventId}`,
					);

					if (Result.isFailure(applied)) return Result.fail(applied.failure);

					if (applied.success) handled += 1;
				}

				const last = rows.success.at(-1);

				if (last) {
					const written = checkpoints.write(name, last.globalSeq);

					if (Result.isFailure(written)) return Result.fail(written.failure);
				}

				return Result.succeed({ stepped: rows.success.length, handled });
			},
			locked ? "immediate" : "deferred",
		);

	/**
	 * One batch, in a span that the handlers' own spans sit under. Inside a
	 * dispatch the batch is not counted, handled or failed, as on Postgres:
	 * that transaction may still roll back, and the dispatch counts what it
	 * commits. A `locked` batch holds the write lock from the start, so
	 * another connection's writes make it wait rather than fail.
	 */
	const step = (
		inline: boolean,
		locked = false,
		size = batchSize,
	): Effect.Effect<Stepped, E | DataError | SubscriptionRemoved, R> =>
		Effect.gen(function* () {
			const context = yield* Effect.context<R>();

			const stepped = yield* Effect.fromResult(batch(context, locked, size));

			yield* Effect.annotateCurrentSpan({
				[SpanAttributes.outcome]: stepped.stepped === 0 ? "idle" : "processed",
				[SpanAttributes.eventCount]: stepped.handled,
			});

			if (!inline) {
				yield* count(Metrics.eventsHandled, ...metric, stepped.handled);
			}

			return stepped;
		}).pipe(
			Effect.tapCause((cause) =>
				inline ||
				Cause.hasInterruptsOnly(cause) ||
				Option.exists(Cause.findErrorOption(cause), isSubscriptionRemoved)
					? Effect.void
					: count(Metrics.batchesFailed, ...metric),
			),
			Effect.withSpan(Spans.step, {
				attributes: { [SpanAttributes.subscription]: name },
			}),
		);

	/** Every batch there is; resolves to the entries and the events handled. */
	const steps = (
		inline: boolean,
		locked = false,
	): Effect.Effect<Stepped, E | DataError | SubscriptionRemoved, R> =>
		Effect.gen(function* () {
			let total = 0;
			let handled = 0;

			while (true) {
				const done = yield* step(inline, locked);

				total += done.stepped;
				handled += done.handled;

				if (done.stepped < batchSize) return { stepped: total, handled };
			}
		});

	const catchUp: Effect.Effect<number, E | DataError | SubscriptionRemoved, R> =
		Effect.map(steps(false, true), (done) => done.stepped);

	const applied = (): Result.Result<boolean, DataError> => {
		if (live) return Result.succeed(true);

		const inline = versions.isInline(name);

		if (Result.isSuccess(inline)) live = inline.success;

		return inline;
	};

	const rebuild: Effect.Effect<number, E | DataError | SubscriptionRemoved, R> =
		Effect.gen(function* () {
			const context = yield* Effect.context<R>();

			yield* Effect.fromResult(
				runSqliteTransaction(
					db,
					(): Result.Result<void, E | DataError | SubscriptionRemoved> => {
						const current = checkpoints.read(name);

						if (Result.isFailure(current)) return Result.fail(current.failure);

						if (current.success === undefined) {
							return Result.fail(subscriptionRemoved(name));
						}

						// Read in the transaction that empties it: emptied once the bus
						// feeds it, it would stay empty.
						const inline = handsOver ? applied() : Result.succeed(false);

						if (Result.isFailure(inline)) return Result.fail(inline.failure);

						if (inline.success) {
							return Result.fail(
								storageError(
									`Projection version ${name} is live inline and cannot be rebuilt; build a new version instead`,
									undefined,
								),
							);
						}

						if (projection.reset) {
							const cleared = runNow(
								Effect.asVoid(projection.reset),
								context,
								"reset its read model",
							);

							if (Result.isFailure(cleared)) return cleared;
						}

						return checkpoints.write(name, 0);
					},
					"immediate",
				),
			);

			return yield* catchUp;
		});

	/**
	 * The rest of the log and the mark, in one transaction that holds the write
	 * lock from its start: no dispatch commits between its read and its mark.
	 */
	const handOver = (
		context: Context.Context<R>,
	): Result.Result<Stepped, E | DataError | SubscriptionRemoved> =>
		runSqliteImmediateTransaction(
			db,
			(): Result.Result<Stepped, E | DataError | SubscriptionRemoved> => {
				let stepped = 0;
				let handled = 0;

				while (true) {
					const done = batch(context);

					if (Result.isFailure(done)) return done;

					stepped += done.success.stepped;
					handled += done.success.handled;

					if (done.success.stepped < batchSize) break;
				}

				const marked = versions.markInline(name);

				if (Result.isFailure(marked)) return Result.fail(marked.failure);

				return Result.succeed({ stepped, handled });
			},
		);

	const goLive: Effect.Effect<number, E | DataError | SubscriptionRemoved, R> =
		Effect.gen(function* () {
			if (!handsOver) {
				return yield* Effect.fail(
					storageError(
						`Projection ${projection.name} is at version 1, which a bus that lists it always applies; only a later version goes live`,
						undefined,
					),
				);
			}

			// Refuse nesting before any preliminary batch can change the checkpoint.
			yield* Effect.fromResult(
				runSqliteImmediateTransaction(db, () => Result.succeed(undefined)),
			);

			// Most of the way in batches of their own, so dispatches wait only for
			// the rest. Each holds the write lock from its start, and so cannot
			// run inside another transaction: one that rolled back would leave the
			// version marked in this process alone.
			const before = yield* steps(false, true);
			const context = yield* Effect.context<R>();

			const after = yield* Effect.suspend(() =>
				Effect.fromResult(handOver(context)),
			).pipe(
				Effect.tap((done) =>
					Effect.annotateCurrentSpan({
						[SpanAttributes.outcome]: "processed",
						[SpanAttributes.eventCount]: done.handled,
					}),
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

			yield* count(Metrics.eventsHandled, ...metric, after.handled);

			live = true;

			return before.handled + after.handled;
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

			yield* Effect.fromResult(
				runSqliteTransaction(db, (): Result.Result<void, DataError> => {
					const removed = checkpoints.remove(retired);

					if (Result.isFailure(removed)) return removed;

					return versions.remove(retired);
				}),
			);
		});

	const inline = steps(true).pipe(
		Effect.catchIf(isSubscriptionRemoved, (error) =>
			Effect.fail(storageError(error.message, error)),
		),
		Effect.tap((done) =>
			Effect.annotateCurrentSpan(SpanAttributes.eventCount, done.handled),
		),
		Effect.asVoid,
		Effect.withSpan(Spans.project, {
			attributes: { [SpanAttributes.projection]: name },
		}),
	);

	return {
		name,
		version,
		catchUp,
		step: (size) =>
			size !== undefined && (!Number.isInteger(size) || size < 1)
				? Effect.fail(
						storageError(
							`Projection ${name} steps a whole number of events, at least 1; got ${size}`,
							undefined,
						),
					)
				: Effect.map(step(false, true, size), (done) => done.stepped),
		rebuild,
		goLive,
		retire,
		position: Effect.suspend(() =>
			Effect.flatMap(Effect.fromResult(checkpoints.read(name)), (seq) =>
				seq === undefined
					? Effect.fail(subscriptionRemoved(name))
					: Effect.succeed(seq),
			),
		),
		// Read in the dispatch's transaction, after its events are written: it
		// holds the one write lock SQLite has, so `goLive` is wholly before it
		// or wholly after.
		inline: () =>
			Effect.suspend(() => {
				const applies = applied();

				if (Result.isFailure(applies)) return Effect.fail(applies.failure);

				return applies.success ? inline : Effect.void;
			}),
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
			) as Effect.Effect<never, never, R>,
	};
});

/** Runs a projection for as long as the layer lives. */
export const layerSqliteProjector = <E, R>(
	projection: Projection<E, R, "sync">,
	options?: SqliteProjectorOptions & SqliteRunOptions,
): Layer.Layer<never, DataError, R | SqliteDatabase> =>
	Layer.effectDiscard(
		Effect.gen(function* () {
			const projector = yield* makeSqliteProjector(projection, options);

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
