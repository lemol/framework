import {
	type DataError,
	MetricAttributes,
	Metrics,
	type Projection,
	SpanAttributes,
	Spans,
	applyProjection,
	count,
	storageError,
} from "@lemol/framework/core";
import {
	SQLiteEventStoreReader,
	SQLiteProjectionCheckpoints,
	SqliteDatabase,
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
	/** The checkpoint's name; the projection's own unless given. */
	readonly name?: string | undefined;
	/** Events per transaction. Defaults to 500. */
	readonly batchSize?: number | undefined;
	readonly eventsTable?: string | undefined;
	readonly checkpointsTable?: string | undefined;
}

export interface SqliteProjector<E = never, R = never> {
	readonly name: string;
	/**
	 * Applies every event after the checkpoint, a batch per transaction, and
	 * resolves to how many log entries it stepped over. The read model's writes
	 * and the checkpoint commit together, so each event is applied exactly once.
	 */
	readonly catchUp: Effect.Effect<number, E | DataError, R>;
	/** Empties the read model and replays the whole log into it. */
	readonly rebuild: Effect.Effect<number, E | DataError, R>;
	/** Catches up at an interval until interrupted, surviving failures. */
	readonly run: (options?: {
		readonly pollInterval?: Duration.Input | undefined;
	}) => Effect.Effect<never, never, R>;
	/** The sequence number of the last log entry stepped over. */
	readonly position: Effect.Effect<number, DataError>;
	/**
	 * For a command bus's `transactionalListeners`: catches up inside the
	 * dispatch's own transaction, so the read model commits with the events and
	 * shares one code path with catch-up and rebuild.
	 */
	readonly inline: () => Effect.Effect<void, E | DataError, R>;
}

/**
 * Keeps a read model up to date from the log, behind a checkpoint.
 *
 * Handlers run inside a transaction the driver holds open only for a
 * synchronous call, so they must not suspend: write through the `execute` and
 * `query` helpers, or `Effect.sync` over the database directly.
 */
export const makeSqliteProjector = Effect.fnUntraced(function* <E, R>(
	projection: Projection<E, R>,
	options: SqliteProjectorOptions = {},
): Effect.fn.Return<SqliteProjector<E, R>, never, SqliteDatabase> {
	// The checkpoint, the handover and retiring are Postgres's alone so far:
	// here a later version would share the first one's place in the log.
	if ((projection.version ?? 1) > 1) {
		return yield* Effect.die(
			new Error(
				`Projection ${projection.name} is at version ${projection.version}; versions after the first are not supported on SQLite yet`,
			),
		);
	}

	const db = yield* Effect.service(SqliteDatabase);
	const reader = new SQLiteEventStoreReader(db, options.eventsTable);

	const checkpoints = new SQLiteProjectionCheckpoints(
		db,
		options.checkpointsTable,
	);

	const name = options.name ?? projection.name;
	const batchSize = options.batchSize ?? 500;
	const metric = [MetricAttributes.subscription, name] as const;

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
	): Result.Result<Stepped, E | DataError> =>
		runSqliteTransaction(db, (): Result.Result<Stepped, E | DataError> => {
			const from = checkpoints.read(name);

			if (Result.isFailure(from)) return Result.fail(from.failure);

			const rows = reader.readAll(from.success, batchSize);

			if (Result.isFailure(rows)) return Result.fail(rows.failure);

			let handled = 0;

			for (const stored of rows.success) {
				const applied = runNow(
					applyProjection(projection, stored),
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
		});

	/**
	 * One batch, in a span that the handlers' own spans sit under. Inside a
	 * dispatch the batch is not counted: that transaction may still roll back,
	 * and the dispatch counts what it commits.
	 */
	const step = (inline: boolean): Effect.Effect<Stepped, E | DataError, R> =>
		Effect.gen(function* () {
			const context = yield* Effect.context<R>();
			const stepped = yield* Effect.fromResult(batch(context));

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
				Cause.hasInterruptsOnly(cause)
					? Effect.void
					: count(Metrics.batchesFailed, ...metric),
			),
			Effect.withSpan(Spans.step, {
				attributes: { [SpanAttributes.subscription]: name },
			}),
		);

	/** Every batch there is; resolves to the entries and the events handled. */
	const steps = (inline: boolean): Effect.Effect<Stepped, E | DataError, R> =>
		Effect.gen(function* () {
			let total = 0;
			let handled = 0;

			while (true) {
				const done = yield* step(inline);

				total += done.stepped;
				handled += done.handled;

				if (done.stepped < batchSize) return { stepped: total, handled };
			}
		});

	const catchUp: Effect.Effect<number, E | DataError, R> = Effect.map(
		steps(false),
		(done) => done.stepped,
	);

	const rebuild: Effect.Effect<number, E | DataError, R> = Effect.gen(
		function* () {
			const context = yield* Effect.context<R>();

			yield* Effect.fromResult(
				runSqliteTransaction(db, (): Result.Result<void, E | DataError> => {
					if (projection.reset) {
						const cleared = runNow(
							Effect.asVoid(projection.reset),
							context,
							"reset its read model",
						);

						if (Result.isFailure(cleared)) return cleared;
					}

					return checkpoints.write(name, 0);
				}),
			);

			return yield* catchUp;
		},
	);

	return {
		name,
		catchUp,
		rebuild,
		position: Effect.suspend(() => Effect.fromResult(checkpoints.read(name))),
		inline: () =>
			steps(true).pipe(
				Effect.tap((done) =>
					Effect.annotateCurrentSpan(SpanAttributes.eventCount, done.handled),
				),
				Effect.asVoid,
				Effect.withSpan(Spans.project, {
					attributes: { [SpanAttributes.projection]: name },
				}),
			),
		run: (runOptions) =>
			catchUp.pipe(
				Effect.catchCause((cause) =>
					Cause.hasInterruptsOnly(cause)
						? Effect.failCause(cause as Cause.Cause<never>)
						: Effect.logWarning(`Projection ${name} failed`, cause),
				),
				Effect.andThen(Effect.sleep(runOptions?.pollInterval ?? "1 second")),
				Effect.forever,
				Effect.annotateLogs({ module: "@lemol/framework/utils-sqlite" }),
			),
	};
});

/** Runs a projection for as long as the layer lives. */
export const layerSqliteProjector = <E, R>(
	projection: Projection<E, R>,
	options?: SqliteProjectorOptions & {
		readonly pollInterval?: Duration.Input | undefined;
	},
): Layer.Layer<never, never, R | SqliteDatabase> =>
	Layer.effectDiscard(
		Effect.gen(function* () {
			const projector = yield* makeSqliteProjector(projection, options);

			yield* Effect.forkScoped(projector.run(options));
		}),
	);
