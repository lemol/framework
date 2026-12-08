import {
	type BatchStatement,
	type DataError,
	MetricAttributes,
	Metrics,
	type Projection,
	SpanAttributes,
	Spans,
	applyProjection,
	constraintViolation,
	count,
	projectionVersionName,
	storageError,
} from "@lemol/framework/core";
import {
	AsyncSQLiteEventStoreReader,
	AsyncSQLiteProjectionCheckpoints,
	SqliteAsyncDatabase,
	SqliteDatabase,
	uniqueConstraintOf,
} from "@lemol/framework/eventstore-sqlite";
import { Cause, type Duration, Effect, Layer } from "effect";
import type { SqliteProjectorOptions } from "./projections";

export interface SqliteBatchProjector<E = never, R = never> {
	/** The checkpoint's name: `name@version` from the second version on. */
	readonly name: string;
	/** The projection's version this projector builds; 1 unless it says. */
	readonly version: number;
	/**
	 * Applies every event after the checkpoint, a batch at a time, and resolves
	 * to how many log entries it stepped over. The read model's writes and the
	 * checkpoint commit together, and a batch built from a checkpoint that has
	 * since moved is refused whole, so each event is applied exactly once
	 * however many callers catch up at the same time.
	 */
	readonly catchUp: Effect.Effect<number, E | DataError, R>;
	/**
	 * Empties the read model and replays the whole log into it. To change a
	 * model that is being read, build a new version beside it instead.
	 */
	readonly rebuild: Effect.Effect<number, E | DataError, R>;
	/** Catches up at an interval until interrupted, surviving failures. */
	readonly run: (options?: {
		readonly pollInterval?: Duration.Input | undefined;
	}) => Effect.Effect<never, never, R>;
	/** The sequence number of the last log entry stepped over. */
	readonly position: Effect.Effect<number, DataError>;
	/**
	 * Removes what another version of the projection kept: its checkpoint.
	 * Run it once no instance runs that version any more. The tables it wrote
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
	never,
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
	const name = projectionVersionName(base, version);
	const batchSize = options.batchSize ?? 500;
	const metric = [MetricAttributes.subscription, name] as const;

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
	const step: Effect.Effect<number | undefined, E | DataError, Services> =
		Effect.gen(function* () {
			const from = yield* checkpoints.read(name);
			const rows = yield* reader.readAll(from, batchSize);
			const last = rows.at(-1);

			if (last === undefined) return 0;

			const statements = [checkpoints.guardStatement(name, from)];
			let handled = 0;

			for (const stored of rows) {
				if (yield* collect(applyProjection(projection, stored), statements)) {
					handled += 1;
				}
			}

			statements.push(checkpoints.writeStatement(name, last.globalSeq));

			const stepped = yield* commit(statements).pipe(
				Effect.as<number | undefined>(rows.length),
				// Whatever the driver calls the guard's failure, it shows in the
				// checkpoint: if that moved, the batch was refused, not broken.
				Effect.catch((error) =>
					Effect.flatMap(checkpoints.read(name), (now) =>
						now === from ? Effect.fail(error) : Effect.succeed(undefined),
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
				Cause.hasInterruptsOnly(cause)
					? Effect.void
					: count(Metrics.batchesFailed, ...metric),
			),
			Effect.withSpan(Spans.step, {
				attributes: { [SpanAttributes.subscription]: name },
			}),
		);

	const catchUp: Effect.Effect<number, E | DataError, Services> = Effect.gen(
		function* () {
			let total = 0;

			while (true) {
				const stepped = yield* step;

				if (stepped === undefined) continue;

				total += stepped;

				if (stepped < batchSize) return total;
			}
		},
	);

	const rebuild: Effect.Effect<number, E | DataError, Services> = Effect.gen(
		function* () {
			const statements: Array<BatchStatement> = [];

			if (projection.reset) {
				yield* collect(Effect.asVoid(projection.reset), statements);
			}

			statements.push(checkpoints.writeStatement(name, 0));

			yield* commit(statements);

			return yield* catchUp;
		},
	);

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
		position: Effect.suspend(() => checkpoints.read(name)),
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
export const layerSqliteBatchProjector = <E, R>(
	projection: Projection<E, R>,
	options?: SqliteProjectorOptions & {
		readonly pollInterval?: Duration.Input | undefined;
	},
): Layer.Layer<
	never,
	never,
	Exclude<R, SqliteDatabase> | SqliteAsyncDatabase
> =>
	Layer.effectDiscard(
		Effect.gen(function* () {
			const projector = yield* makeSqliteBatchProjector(projection, options);

			yield* Effect.forkScoped(projector.run(options));
		}),
	);
