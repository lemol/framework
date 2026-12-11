import {
	type BatchStatement,
	type DataError,
	markLogSealed,
	storageError,
	toSafeInteger,
} from "@lemol/framework/core";
import {
	AsyncSQLiteProjectionCheckpoints,
	SQLiteProjectionCheckpoints,
	SqliteAsyncDatabase,
	SqliteDatabase,
	runSqliteImmediateTransaction,
} from "@lemol/framework/eventstore-sqlite";
import {
	DEFAULT_EVENT_REWRITES_TABLE,
	DEFAULT_SUBJECT_ACCESS_TABLE,
	type PreparedSeal,
	type Seal,
	type SealSigner,
	type SealSigningError,
	pendingSealEntries,
	prepareSeal,
} from "@lemol/framework/integrity";
import { Clock, Duration, Effect, Layer, Result } from "effect";
import { accessHashesTableName, sealsTableName } from "./schema";
import {
	type IntegrityStore,
	asyncQuery,
	makeIntegrityStore,
	startSealPosition,
	syncQuery,
} from "./store";

export const DEFAULT_LOG_SEALER_NAME = "log-sealer";

export interface SqliteLogSealerOptions<E = never, R = never> {
	/**
	 * Maximum events and maximum access records a seal covers (each stream is
	 * batched independently up to `every`); 1000 unless given.
	 */
	readonly every?: number | undefined;
	/**
	 * Signs each seal, with a key the database does not hold: `hmacSeal` or
	 * `ed25519Seal` from `integrity`. Unsigned when omitted.
	 */
	readonly sign?: SealSigner | undefined;
	/**
	 * Given each seal once it has committed, to keep where the database's
	 * administrators cannot write: object storage with a lock, a timestamping
	 * service, another account. Only a seal that committed is offered, so
	 * sealers racing on one log never offer two seals under one `sealSeq`.
	 *
	 * A seal is marked offered when `onSeal` succeeds. One it failed for is
	 * offered again at the start of the next pass, before anything else is
	 * sealed; so is one whose sealer stopped in between, and every seal there
	 * already was when `onSeal` is first given. The same seal may be offered
	 * twice — by a sealer that stopped before it marked it, or by two that
	 * both found it unmarked — and is the same seal each time: keep one per
	 * `sealSeq`.
	 */
	readonly onSeal?: ((seal: Seal) => Effect.Effect<void, E, R>) | undefined;
	/**
	 * The checkpoint's name; `log-sealer` unless given. Every sealer of one
	 * log takes the same one: there is one chain of seals per log, and the
	 * checkpoint is what makes its sealers take turns.
	 */
	readonly name?: string | undefined;
	readonly eventsTable?: string | undefined;
	readonly checkpointsTable?: string | undefined;
	/** Where recorded rewrites are read: see `DEFAULT_EVENT_REWRITES_TABLE`. */
	readonly rewritesTable?: string | undefined;
	/** Where access records are read: see `DEFAULT_SUBJECT_ACCESS_TABLE`. */
	readonly accessTable?: string | undefined;
}

export type SqliteLogSealerError<E = never> = DataError | SealSigningError | E;

export interface SqliteLogSealerRunOptions {
	/** How long to wait between passes; one second unless given. */
	readonly interval?: Duration.Input | undefined;
}

export interface SqliteLogSealer<E = never, R = never> {
	readonly name: string;
	/**
	 * Writes one seal when `every` events or `every` access records past the
	 * last seal are there, and resolves to it; to `undefined` when fewer are,
	 * or when another sealer committed first.
	 */
	readonly step: Effect.Effect<Seal | undefined, SqliteLogSealerError<E>, R>;
	/**
	 * Seals every whole run of `every` events or `every` access records written
	 * before it was called, and resolves to the seals this sealer wrote. What
	 * is left, fewer than `every` of both, waits for the next seal.
	 */
	readonly catchUp: Effect.Effect<
		ReadonlyArray<Seal>,
		SqliteLogSealerError<E>,
		R
	>;
	/**
	 * Like `catchUp`, and seals what is left too — remaining events, access
	 * records, tombstones and recorded rewrites not sealed yet: nothing written
	 * before it was called is left out of a seal.
	 */
	readonly sealNow: Effect.Effect<
		ReadonlyArray<Seal>,
		SqliteLogSealerError<E>,
		R
	>;
	/** `catchUp` over and over, a pass every `interval`; a failure waits for the next. */
	readonly run: (
		options?: SqliteLogSealerRunOptions,
	) => Effect.Effect<never, never, R>;
}

type Commit = "committed" | "busy";

/** What tells one SQLite from another: how a seal commits, and how it is marked. */
interface Backend {
	readonly store: IntegrityStore;
	readonly checkpoint: Effect.Effect<number | undefined, DataError>;
	readonly tip: Effect.Effect<number, DataError>;
	/**
	 * Commits the seal's statements and moves the checkpoint from `from` to
	 * `next`, all or nothing, unless the checkpoint has moved or a seal has
	 * been written since `last` was read: then commits nothing and answers
	 * `busy`.
	 */
	readonly commit: (
		prepared: PreparedSeal,
		from: number,
		last: Seal | undefined,
		next: number,
		fromAccess: number | undefined,
	) => Effect.Effect<Commit, DataError>;
	readonly run: (
		statements: ReadonlyArray<BatchStatement>,
	) => Effect.Effect<void, DataError>;
}

interface PassBounds {
	readonly eventUpTo: number;
	readonly accessUpTo: number | undefined;
}

type Advance =
	| { readonly status: "busy" }
	| {
			readonly status: "sealed";
			readonly seal: Seal;
			readonly next: number;
			readonly nextAccess: number | undefined;
	  }
	| {
			readonly status: "waiting";
			readonly next: number;
			readonly nextAccess: number | undefined;
	  };

const accessReached = (
	current: number | undefined,
	target: number | undefined,
): boolean =>
	target === undefined || (current !== undefined && current >= target);

const makeSealer = <E, R>(
	backend: Backend,
	options: SqliteLogSealerOptions<E, R>,
	every: number,
	name: string,
): SqliteLogSealer<E, R> => {
	const { store } = backend;
	const onSeal = options.onSeal;

	const offer = (seal: Seal): Effect.Effect<void, E | DataError, R> =>
		onSeal === undefined
			? Effect.void
			: Effect.andThen(
					onSeal(seal),
					backend.run([store.offeredStatement(seal.sealSeq)]),
				);

	/** Offers every committed seal `onSeal` has not taken yet, in chain order. */
	const offerPending: Effect.Effect<void, E | DataError, R> =
		onSeal === undefined
			? Effect.void
			: Effect.flatMap(store.unofferedSeals, (seals) =>
					Effect.forEach(seals, offer, { discard: true }),
				);

	const advance = (
		force: boolean,
		bounds?: PassBounds,
	): Effect.Effect<Advance, SqliteLogSealerError<E>, R> =>
		Effect.gen(function* () {
			yield* offerPending;

			// Read the predecessor seal first so any concurrent seal committed
			// after this point (including an access-only seal that leaves the
			// event checkpoint unchanged) is detected at commit time.
			const last = yield* store.latestSeal;
			const from = yield* backend.checkpoint;

			if (from === undefined) {
				return yield* Effect.fail(
					storageError(
						`The log sealer's checkpoint ${name} is gone: make it again at the last sealed position to go on`,
						undefined,
					),
				);
			}

			const events = yield* store.eventsAfter(
				{ globalSeq: from },
				every,
				bounds?.eventUpTo,
			);

			const next = events.at(-1)?.position.globalSeq ?? from;
			const fromAccess = yield* store.latestAccessSeq;
			const accesses =
				bounds !== undefined && bounds.accessUpTo === undefined
					? []
					: yield* store.accessesAfter(fromAccess, every, bounds?.accessUpTo);

			const nextAccess = accesses.at(-1)?.seq ?? fromAccess;

			if (events.length < every && accesses.length < every && !force) {
				return { status: "waiting", next, nextAccess } as const;
			}

			const records = yield* pendingSealEntries(store);

			if (
				events.length === 0 &&
				accesses.length === 0 &&
				records.length === 0
			) {
				return { status: "waiting", next, nextAccess } as const;
			}

			const prepared = yield* prepareSeal({
				events,
				accesses,
				records,
				last,
				start: startSealPosition,
				sealedAt: new Date(yield* Clock.currentTimeMillis),
				sign: options.sign,
			});

			if (
				(yield* backend.commit(prepared, from, last, next, fromAccess)) ===
				"busy"
			) {
				return { status: "busy" } as const;
			}

			yield* offer(prepared.seal);

			return {
				status: "sealed",
				seal: prepared.seal,
				next,
				nextAccess,
			} as const;
		});

	// Whatever was written before the call is final: SQLite commits one
	// writer at a time, in the order of `global_seq` and `seq`.
	const sealUpTo = (force: boolean) =>
		Effect.gen(function* () {
			const bounds: PassBounds = {
				eventUpTo: yield* backend.tip,
				accessUpTo: yield* store.accessTip,
			};

			const sealed: Array<Seal> = [];

			while (true) {
				const outcome = yield* advance(force, bounds);

				if (outcome.status === "busy") {
					// Another sealer committed first: read again what it left.
					yield* Effect.sleep("5 millis");

					continue;
				}

				if (outcome.status === "sealed") sealed.push(outcome.seal);

				if (
					outcome.status === "waiting" ||
					(outcome.next >= bounds.eventUpTo &&
						accessReached(outcome.nextAccess, bounds.accessUpTo))
				) {
					return sealed as ReadonlyArray<Seal>;
				}
			}
		});

	const catchUp = sealUpTo(false);

	return {
		name,
		step: Effect.map(advance(false), (outcome) =>
			outcome.status === "sealed" ? outcome.seal : undefined,
		),
		catchUp,
		sealNow: sealUpTo(true),
		run: (runOptions: SqliteLogSealerRunOptions = {}) =>
			catchUp.pipe(
				Effect.catch((error) =>
					Effect.logWarning("The log sealer failed a pass", error),
				),
				Effect.andThen(
					Effect.sleep(runOptions.interval ?? Duration.seconds(1)),
				),
				Effect.forever,
			),
	};
};

const everyOf = (every: number | undefined) =>
	every === undefined
		? Effect.succeed(1000)
		: Number.isInteger(every) && every >= 1
			? Effect.succeed(every)
			: Effect.die(
					new RangeError(`every must be a positive integer, not ${every}`),
				);

const latestSealSql = (eventsTable: string) =>
	`SELECT CAST(COALESCE(MAX(seal_seq), 0) AS TEXT) AS seq FROM ${sealsTableName(eventsTable)}`;

const latestAccessSql = (eventsTable: string) => {
	const table = accessHashesTableName(eventsTable);

	return `SELECT CAST(seq AS TEXT) AS seq FROM ${table} ORDER BY ${table}.seq DESC LIMIT 1`;
};

const tipSql = (eventsTable: string) =>
	`SELECT CAST(COALESCE(MAX(global_seq), 0) AS TEXT) AS seq FROM ${eventsTable}`;

const seqOf = (row: unknown): number =>
	row == null ? 0 : toSafeInteger((row as { readonly seq: string }).seq, "seq");

const optionalSeqOf = (row: unknown): number | undefined =>
	row == null
		? undefined
		: toSafeInteger((row as { readonly seq: string }).seq, "seq");

/**
 * The log's sealer on a synchronous SQLite: a consumer behind a checkpoint,
 * like a projector, that walks the whole event log in order (archived events
 * included) and `subject_access` in `seq` order, hashes each event and access
 * record as it reads it, and writes a seal whenever `every` events or `every`
 * access records are ready (taking at most `every` of each per seal, including
 * mixed and access-only seals). A seal holds the event position it reached
 * and a hash chained from the last seal over every event hash and access hash
 * since, plus each tombstone and recorded rewrite it is the first to see.
 *
 * It reads and signs outside any transaction, then commits the seal, its
 * hashes and the checkpoint in one transaction that holds the write lock and
 * first checks that neither the checkpoint nor the last seal has moved since
 * it read them. Sealers on several connections take turns that way: one
 * commits, the others read again, so there is one chain however many run.
 * Writers take no new lock and wait for nothing but that commit.
 */
export const makeSqliteLogSealer = Effect.fnUntraced(function* <
	E = never,
	R = never,
>(
	options: SqliteLogSealerOptions<E, R> = {},
): Effect.fn.Return<SqliteLogSealer<E, R>, DataError, SqliteDatabase> {
	const db = yield* Effect.service(SqliteDatabase);

	markLogSealed(db);

	const every = yield* everyOf(options.every);
	const name = options.name ?? DEFAULT_LOG_SEALER_NAME;
	const eventsTable = options.eventsTable ?? "events";
	const checkpoints = new SQLiteProjectionCheckpoints(
		db,
		options.checkpointsTable,
	);

	const store = makeIntegrityStore(
		syncQuery(db),
		eventsTable,
		options.rewritesTable ?? DEFAULT_EVENT_REWRITES_TABLE,
		options.accessTable ?? DEFAULT_SUBJECT_ACCESS_TABLE,
	);

	yield* Effect.fromResult(checkpoints.ensure(name));

	const scalar = (sql: string, message: string) =>
		Effect.try({
			try: () => seqOf(db.get(sql)),
			catch: (error) => storageError(message, error),
		});

	const run = (statements: ReadonlyArray<BatchStatement>) =>
		Effect.try({
			try: () => {
				for (const statement of statements) {
					db.run(statement.sql, ...(statement.params ?? []));
				}
			},
			catch: (error) => storageError("Failed to write the seals", error),
		});

	const commit = (
		prepared: PreparedSeal,
		from: number,
		last: Seal | undefined,
		next: number,
		fromAccess: number | undefined,
	) =>
		Effect.fromResult(
			runSqliteImmediateTransaction(
				db,
				(): Result.Result<Commit, DataError> => {
					const now = checkpoints.read(name);

					if (Result.isFailure(now)) return Result.fail(now.failure);

					const latest = seqOf(db.get(latestSealSql(eventsTable)));
					const latestAccess = optionalSeqOf(
						db.get(latestAccessSql(eventsTable)),
					);

					if (
						now.success !== from ||
						latest !== (last?.sealSeq ?? 0) ||
						latestAccess !== fromAccess
					) {
						return Result.succeed("busy");
					}

					for (const statement of store.writeStatements(prepared)) {
						db.run(statement.sql, ...(statement.params ?? []));
					}

					const moved = checkpoints.write(name, next);

					return Result.isFailure(moved)
						? Result.fail(moved.failure)
						: Result.succeed("committed");
				},
			),
		);

	return makeSealer<E, R>(
		{
			store,
			checkpoint: Effect.suspend(() =>
				Effect.fromResult(checkpoints.read(name)),
			),
			tip: Effect.suspend(() =>
				scalar(
					tipSql(eventsTable),
					"Failed to read the latest global sequence",
				),
			),
			commit,
			run,
		},
		options,
		every,
		name,
	);
});

/**
 * The log's sealer on an asynchronous SQLite — D1, or any reached through
 * `SqliteAsyncDatabase` — which has no transaction to hold open. Like
 * `makeSqliteLogSealer`, it seals events and `subject_access` rows in `seq`
 * order (at most `every` of each per seal, including mixed and access-only
 * seals).
 *
 * It reads and signs, then commits the seal, the hashes of its events and
 * access records, its records and the checkpoint in one batch, after the
 * checkpoint's `guardStatement`: a batch read from a checkpoint that has since
 * moved is refused whole, and so is one whose seal number another sealer took.
 * The refused sealer reads again, so concurrent sealers never fork the chain.
 */
export const makeSqliteBatchLogSealer = Effect.fnUntraced(function* <
	E = never,
	R = never,
>(
	options: SqliteLogSealerOptions<E, R> = {},
): Effect.fn.Return<SqliteLogSealer<E, R>, DataError, SqliteAsyncDatabase> {
	const db = yield* Effect.service(SqliteAsyncDatabase);

	markLogSealed(db);

	const every = yield* everyOf(options.every);
	const name = options.name ?? DEFAULT_LOG_SEALER_NAME;
	const eventsTable = options.eventsTable ?? "events";
	const checkpoints = new AsyncSQLiteProjectionCheckpoints(
		db,
		options.checkpointsTable,
	);

	const store = makeIntegrityStore(
		asyncQuery(db),
		eventsTable,
		options.rewritesTable ?? DEFAULT_EVENT_REWRITES_TABLE,
		options.accessTable ?? DEFAULT_SUBJECT_ACCESS_TABLE,
	);

	yield* checkpoints.ensure(name);

	const scalar = (sql: string, message: string) =>
		Effect.tryPromise({
			try: async () => seqOf(await db.get(sql)),
			catch: (error) => storageError(message, error),
		});

	const run = (statements: ReadonlyArray<BatchStatement>) =>
		Effect.asVoid(
			Effect.tryPromise({
				try: () => db.batch(statements),
				catch: (error) => storageError("Failed to write the seals", error),
			}),
		);

	const latestSeal = scalar(
		latestSealSql(eventsTable),
		"Failed to read the last seal",
	);

	const commit = (
		prepared: PreparedSeal,
		from: number,
		last: Seal | undefined,
		next: number,
		fromAccess: number | undefined,
	): Effect.Effect<Commit, DataError> =>
		Effect.tryPromise({
			try: () =>
				db.batch([
					checkpoints.guardStatement(name, from),
					...store.writeStatements(prepared),
					checkpoints.writeStatement(name, next),
				]),
			catch: (error) => error,
		}).pipe(
			Effect.as<Commit>("committed"),
			// Whatever the driver calls the refusal, it shows in what moved: the
			// checkpoint, the last seal, or the last sealed access record.
			Effect.catch((error) =>
				Effect.gen(function* () {
					const now = yield* checkpoints.read(name);
					const latest = yield* latestSeal;
					const latestAccess = yield* store.latestAccessSeq;

					if (
						now !== from ||
						latest !== (last?.sealSeq ?? 0) ||
						latestAccess !== fromAccess
					) {
						return "busy" as const;
					}

					return yield* Effect.fail(
						storageError("Failed to seal the log", error),
					);
				}),
			),
		);

	return makeSealer<E, R>(
		{
			store,
			checkpoint: Effect.suspend(() => checkpoints.read(name)),
			tip: Effect.suspend(() =>
				scalar(
					tipSql(eventsTable),
					"Failed to read the latest global sequence",
				),
			),
			commit,
			run,
		},
		options,
		every,
		name,
	);
});

/**
 * Runs a log sealer on a synchronous SQLite in the background for as long as
 * the layer lives: add it to an application the way a projector is added.
 */
export const layerSqliteLogSealer = <E = never, R = never>(
	options: SqliteLogSealerOptions<E, R> & SqliteLogSealerRunOptions = {},
): Layer.Layer<never, DataError, SqliteDatabase | R> =>
	Layer.effectDiscard(
		Effect.gen(function* () {
			const sealer = yield* makeSqliteLogSealer(options);

			yield* Effect.forkScoped(sealer.run(options));
		}),
	);

/** `layerSqliteLogSealer` on D1 and every asynchronous SQLite. */
export const layerSqliteBatchLogSealer = <E = never, R = never>(
	options: SqliteLogSealerOptions<E, R> & SqliteLogSealerRunOptions = {},
): Layer.Layer<never, DataError, SqliteAsyncDatabase | R> =>
	Layer.effectDiscard(
		Effect.gen(function* () {
			const sealer = yield* makeSqliteBatchLogSealer(options);

			yield* Effect.forkScoped(sealer.run(options));
		}),
	);
