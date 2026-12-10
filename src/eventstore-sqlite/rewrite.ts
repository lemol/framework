import {
	type BatchStatement,
	type DataError,
	type RewriteEventsOptions,
	type RewriteResult,
	type RewriteSelect,
	type RewrittenType,
	type StoredEvent,
	answerOf,
	rewriteBatchSize,
	rewriteRunName,
	rewrittenTypeKey,
	staleProjections,
	storageError,
	toSafeInteger,
} from "@lemol/framework/core";
import {
	type SqliteAsyncDatabase,
	SqliteAsyncDatabase as SqliteAsyncDatabaseService,
	type SqliteDatabase,
	SqliteDatabase as SqliteDatabaseService,
	runSqliteImmediateTransaction,
} from "@lemol/framework/eventstore-sqlite";
import {
	DEFAULT_EVENT_REWRITES_TABLE,
	hashPayload,
} from "@lemol/framework/integrity";
import { Clock, Effect, Result, type Schema } from "effect";

/**
 * `rewriteEvents` on SQLite, synchronous and asynchronous, D1 among the
 * latter. A subpath of its own, since its record's hash is the integrity
 * module's, and a store that never rewrites need not load it.
 *
 * Each batch is read, transformed outside any lock, then written in one
 * commit guarded by compare-and-swap: on the run's place, which says no other
 * start of the same run has written the batch, and on each event's stored
 * payload, which says nothing changed it since it was read. A guard that
 * fails undoes the commit whole, and the batch is read again.
 *
 * @module eventstore-sqlite/rewrite
 */

export interface SqliteRewriteTables {
	readonly eventsTable?: string | undefined;
	/** Where each change is recorded: see `DEFAULT_EVENT_REWRITES_TABLE`. */
	readonly rewritesTable?: string | undefined;
}

export type SqliteRewriteEventsOptions<
	E = never,
	R = never,
> = RewriteEventsOptions<E, R> & SqliteRewriteTables;

/**
 * What the lower face of a rewrite answers for one event: the payload to
 * store, and statements to commit in the same batch, after the event's update
 * and its record, so they commit with the change or not at all: an index
 * row, a key a protection made.
 */
export interface SqliteRewriteAnswer {
	readonly payload: Schema.Json;
	readonly statements?: ReadonlyArray<BatchStatement> | undefined;
}

/**
 * `SqliteRewriteEventsOptions` whose transform also answers statements: what
 * a rewrite built on this one, such as adopting a protection, needs.
 */
export type SqliteRewriteWithOptions<E = never, R = never> = Omit<
	SqliteRewriteEventsOptions<E, R>,
	"transform"
> & {
	readonly transform: (
		event: StoredEvent,
	) => Effect.Effect<SqliteRewriteAnswer | undefined, E, R>;
};

/** Where each run of a rewrite keeps its place, beside its records. */
export const eventRewriteRunsTableName = (
	rewritesTable = DEFAULT_EVENT_REWRITES_TABLE,
): string => `${rewritesTable}_runs`;

/**
 * One row per change: the event's id, when, why, by whom, and the payload's
 * hash before and after, never the payload. The columns are the ones a
 * sealer and a verifier read.
 */
export function makeEventRewritesTableSql(
	rewritesTable = DEFAULT_EVENT_REWRITES_TABLE,
): string {
	return `CREATE TABLE IF NOT EXISTS ${rewritesTable} (
    event_id TEXT NOT NULL,
    rewritten_at TEXT NOT NULL,
    reason TEXT NOT NULL,
    actor TEXT NOT NULL,
    payload_hash_before TEXT NOT NULL,
    payload_hash_after TEXT NOT NULL
  );`;
}

/**
 * One row per run: how far through the log it has read, how many events it
 * has changed, and which types, so a run started again answers for all of it.
 */
export function makeEventRewriteRunsTableSql(
	rewritesTable = DEFAULT_EVENT_REWRITES_TABLE,
): string {
	return `CREATE TABLE IF NOT EXISTS ${eventRewriteRunsTableName(rewritesTable)} (
    run TEXT PRIMARY KEY,
    global_seq INTEGER NOT NULL,
    rewritten INTEGER NOT NULL,
    touched TEXT NOT NULL
  );`;
}

/** Every statement the rewrite tables need, in order. */
export const makeSqliteEventRewritesSql = (
	rewritesTable = DEFAULT_EVENT_REWRITES_TABLE,
): ReadonlyArray<string> => [
	makeEventRewritesTableSql(rewritesTable),
	`CREATE INDEX IF NOT EXISTS ${rewritesTable}_event_idx ON ${rewritesTable} (event_id)`,
	makeEventRewriteRunsTableSql(rewritesTable),
];

/** Creates the rewrite tables on a synchronous SQLite. */
export const installSqliteEventRewrites = (
	options: Pick<SqliteRewriteTables, "rewritesTable"> = {},
): Effect.Effect<void, DataError, SqliteDatabase> =>
	Effect.flatMap(Effect.service(SqliteDatabaseService), (db) =>
		Effect.try({
			try: () => {
				for (const sql of makeSqliteEventRewritesSql(options.rewritesTable)) {
					db.exec(sql);
				}
			},
			catch: (error) =>
				storageError("Failed to create the rewrite tables", error),
		}),
	);

/** Creates the rewrite tables on D1 and every asynchronous SQLite. */
export const installSqliteAsyncEventRewrites = (
	options: Pick<SqliteRewriteTables, "rewritesTable"> = {},
): Effect.Effect<void, DataError, SqliteAsyncDatabase> =>
	Effect.flatMap(Effect.service(SqliteAsyncDatabaseService), (db) =>
		Effect.tryPromise({
			try: () =>
				db.batch(
					makeSqliteEventRewritesSql(options.rewritesTable).map((sql) => ({
						sql,
					})),
				),
			catch: (error) =>
				storageError("Failed to create the rewrite tables", error),
		}),
	);

type Integer = number | bigint | string;

interface EventRow {
	readonly global_seq: Integer;
	readonly event_id: string;
	readonly aggregate_type: string;
	readonly aggregate_id: string;
	readonly version: Integer;
	readonly event_type: string;
	readonly schema_version: Integer;
	readonly payload: string;
	readonly metadata: string;
	readonly occurred_at: string;
}

interface RunRow {
	readonly global_seq: Integer;
	readonly rewritten: Integer;
	readonly touched: string;
}

interface RunState {
	readonly place: number;
	readonly rewritten: number;
	readonly touched: ReadonlyArray<RewrittenType>;
}

interface Change {
	readonly event: StoredEvent;
	readonly stored: string;
	readonly next: string;
	readonly before: string;
	readonly after: string;
	readonly statements: ReadonlyArray<BatchStatement>;
}

/** One read, the same whether the database answers at once or later. */
type Query = <T>(
	message: string,
	sql: string,
	...params: ReadonlyArray<unknown>
) => Effect.Effect<ReadonlyArray<T>, DataError>;

/** One commit of statements, all or none. */
type Commit = (
	statements: ReadonlyArray<BatchStatement>,
) => Effect.Effect<void, DataError>;

const EVENT_COLUMNS =
	"CAST(global_seq AS TEXT) AS global_seq, event_id, aggregate_type, aggregate_id, CAST(version AS TEXT) AS version, event_type, CAST(schema_version AS TEXT) AS schema_version, payload, metadata, occurred_at";

/** Few enough bound ids per statement for D1, which allows 100. */
const ID_CHUNK = 90;

/** How many times a batch is read again after a guard refused it. */
const MAX_CONFLICTS = 20;

const toStoredEvent = (row: EventRow): StoredEvent => ({
	globalSeq: toSafeInteger(row.global_seq, "global_seq"),
	eventId: row.event_id,
	aggregateType: row.aggregate_type,
	aggregateId: row.aggregate_id,
	version: toSafeInteger(row.version, "version"),
	eventType: row.event_type,
	schemaVersion: toSafeInteger(row.schema_version, "schema_version"),
	payload: JSON.parse(row.payload) as Schema.Json,
	metadata: JSON.parse(row.metadata) as Schema.Json,
	occurredAt: new Date(row.occurred_at),
});

/** The `WHERE` condition of a selection other than by event ids. */
const selectCondition = (
	select: Exclude<RewriteSelect, { readonly eventIds: ReadonlyArray<string> }>,
): { readonly sql: string; readonly params: ReadonlyArray<unknown> } => {
	if ("aggregate" in select) {
		return {
			sql: "aggregate_type = ? AND aggregate_id = ?",
			params: [select.aggregate.aggregateType, select.aggregate.aggregateId],
		};
	}

	if ("eventType" in select) {
		return select.aggregateType === undefined
			? { sql: "event_type = ?", params: [select.eventType] }
			: {
					sql: "event_type = ? AND aggregate_type = ?",
					params: [select.eventType, select.aggregateType],
				};
	}

	return { sql: "aggregate_type = ?", params: [select.source.aggregateType] };
};

/** A conflict: a guard refused the commit, so the batch is read again. */
class Conflict {
	readonly _tag = "RewriteConflict";
}

const rewriteWith = <E, R>(
	query: Query,
	commit: Commit,
	options: SqliteRewriteWithOptions<E, R>,
): Effect.Effect<RewriteResult, E | DataError, R> => {
	const events = options.eventsTable ?? "events";
	const rewrites = options.rewritesTable ?? DEFAULT_EVENT_REWRITES_TABLE;
	const runs = eventRewriteRunsTableName(rewrites);
	const run = rewriteRunName(options);
	const batchSize = rewriteBatchSize(options.batchSize);
	const projections = options.projections ?? [];
	const snapshots = options.snapshots ?? {};
	const select = options.select;

	const readRun: Effect.Effect<RunState, DataError> = Effect.flatMap(
		query<RunRow>(
			`Failed to read the place of rewrite ${run}`,
			`SELECT CAST(global_seq AS TEXT) AS global_seq, CAST(rewritten AS TEXT) AS rewritten, touched FROM ${runs} WHERE run = ?`,
			run,
		),
		([row]) =>
			Effect.try({
				try: (): RunState =>
					row === undefined
						? { place: 0, rewritten: 0, touched: [] }
						: {
								place: toSafeInteger(row.global_seq, "global_seq"),
								rewritten: toSafeInteger(row.rewritten, "rewritten"),
								touched: JSON.parse(
									row.touched,
								) as ReadonlyArray<RewrittenType>,
							},
				catch: (error) =>
					storageError(`Failed to read the place of rewrite ${run}`, error),
			}),
	);

	// Selected by ids, the events are found once, in log order: a batch is then
	// the next ids past the place, read by position.
	const selectedSeqs: Effect.Effect<
		ReadonlyArray<number> | undefined,
		DataError
	> =
		"eventIds" in select
			? Effect.map(
					Effect.forEach(
						Array.from(
							{ length: Math.ceil(select.eventIds.length / ID_CHUNK) },
							(_, index) =>
								select.eventIds.slice(index * ID_CHUNK, (index + 1) * ID_CHUNK),
						),
						(chunk) =>
							query<{ readonly global_seq: Integer }>(
								"Failed to find the events to rewrite",
								`SELECT CAST(global_seq AS TEXT) AS global_seq FROM ${events} WHERE event_id IN (${chunk.map(() => "?").join(", ")})`,
								...chunk,
							),
					),
					(found) =>
						found
							.flat()
							.map((row) => toSafeInteger(row.global_seq, "global_seq"))
							.toSorted((a, b) => a - b),
				)
			: Effect.succeed(undefined);

	const readBatch = (
		place: number,
		seqs: ReadonlyArray<number> | undefined,
	): Effect.Effect<ReadonlyArray<EventRow>, DataError> => {
		if (seqs !== undefined) {
			const next = seqs.filter((seq) => seq > place).slice(0, batchSize);

			if (next.length === 0) return Effect.succeed([]);

			return query<EventRow>(
				"Failed to read the events to rewrite",
				`SELECT ${EVENT_COLUMNS} FROM ${events} WHERE global_seq IN (${next.map(() => "?").join(", ")}) ORDER BY ${events}.global_seq`,
				...next,
			);
		}

		const condition = selectCondition(
			select as Exclude<
				RewriteSelect,
				{ readonly eventIds: ReadonlyArray<string> }
			>,
		);

		return query<EventRow>(
			"Failed to read the events to rewrite",
			`SELECT ${EVENT_COLUMNS} FROM ${events} WHERE global_seq > ? AND ${condition.sql} ORDER BY ${events}.global_seq LIMIT ?`,
			place,
			...condition.params,
			batchSize,
		);
	};

	const changeOf = (
		row: EventRow,
	): Effect.Effect<Change | undefined, E | DataError, R> =>
		Effect.flatMap(
			Effect.try({
				try: () => toStoredEvent(row),
				catch: (error) =>
					storageError(`Failed to read event ${row.event_id}`, error),
			}),
			(event) =>
				Effect.flatMap(options.transform(event), (answer) =>
					Effect.try({
						try: (): Change | undefined => {
							if (answer === undefined) return undefined;

							const next = JSON.stringify(answer.payload);
							const before = hashPayload(event.payload);
							const after = hashPayload(JSON.parse(next) as Schema.Json);

							return before === after
								? undefined
								: {
										event,
										stored: row.payload,
										next,
										before,
										after,
										statements: answer.statements ?? [],
									};
						},
						catch: (error) =>
							storageError(
								`Failed to hash the payload of event ${row.event_id}`,
								error,
							),
					}),
				),
		);

	/**
	 * The batch's statements: the run's guard first, then for each change its
	 * guard, its update and its record, then the snapshots, then the place.
	 */
	const statementsOf = (
		state: RunState,
		place: number,
		changes: ReadonlyArray<Change>,
		touched: ReadonlyArray<RewrittenType>,
		at: string,
	): ReadonlyArray<BatchStatement> => {
		const statements: Array<BatchStatement> = [
			{
				sql: `INSERT INTO ${runs} (run, global_seq, rewritten, touched) SELECT ?, NULL, 0, '[]' WHERE COALESCE((SELECT global_seq FROM ${runs} WHERE run = ?), 0) <> ?`,
				params: [run, run, state.place],
			},
		];

		for (const change of changes) {
			statements.push(
				{
					sql: `INSERT INTO ${rewrites} (event_id, rewritten_at, reason, actor, payload_hash_before, payload_hash_after) SELECT ?, NULL, '', '', '', '' WHERE NOT EXISTS (SELECT 1 FROM ${events} WHERE global_seq = ? AND payload = ?)`,
					params: [change.event.eventId, change.event.globalSeq, change.stored],
				},
				{
					sql: `UPDATE ${events} SET payload = ? WHERE global_seq = ?`,
					params: [change.next, change.event.globalSeq],
				},
				{
					sql: `INSERT INTO ${rewrites} (event_id, rewritten_at, reason, actor, payload_hash_before, payload_hash_after) VALUES (?, ?, ?, ?, ?, ?)`,
					params: [
						change.event.eventId,
						at,
						options.reason,
						options.actor,
						change.before,
						change.after,
					],
				},
				...change.statements,
			);
		}

		// One deletion per touched aggregate, keyed by its snapshots table.
		const deletions = new Map<string, BatchStatement>();

		for (const { event } of changes) {
			const table = snapshots[event.aggregateType];

			if (table !== undefined) {
				deletions.set(`${table}\u0000${event.aggregateId}`, {
					sql: `DELETE FROM ${table} WHERE aggregate_id = ?`,
					params: [event.aggregateId],
				});
			}
		}

		statements.push(...deletions.values());

		statements.push({
			sql: `INSERT INTO ${runs} (run, global_seq, rewritten, touched) VALUES (?, ?, ?, ?) ON CONFLICT (run) DO UPDATE SET global_seq = excluded.global_seq, rewritten = excluded.rewritten, touched = excluded.touched`,
			params: [
				run,
				place,
				state.rewritten + changes.length,
				JSON.stringify(touched),
			],
		});

		return statements;
	};

	/** Whether a guard of the batch would refuse it now. */
	const conflicted = (
		state: RunState,
		changes: ReadonlyArray<Change>,
	): Effect.Effect<boolean, DataError> =>
		Effect.gen(function* () {
			const now = yield* readRun;

			if (now.place !== state.place) return true;

			for (const change of changes) {
				const [row] = yield* query<{ readonly payload: string }>(
					`Failed to read event ${change.event.eventId}`,
					`SELECT payload FROM ${events} WHERE global_seq = ?`,
					change.event.globalSeq,
				);

				if (row?.payload !== change.stored) return true;
			}

			return false;
		});

	/** One batch: `undefined` once nothing is left past the place. */
	const step = (
		seqs: ReadonlyArray<number> | undefined,
	): Effect.Effect<RunState | undefined, E | DataError | Conflict, R> =>
		Effect.gen(function* () {
			const state = yield* readRun;
			const batch = yield* readBatch(state.place, seqs);

			if (batch.length === 0) return undefined;

			const changes: Array<Change> = [];

			for (const row of batch) {
				const change = yield* changeOf(row);

				if (change !== undefined) changes.push(change);
			}

			const place = toSafeInteger(
				(batch[batch.length - 1] as EventRow).global_seq,
				"global_seq",
			);

			const touched = new Map(
				state.touched.map((type) => [rewrittenTypeKey(type), type]),
			);

			for (const change of changes) {
				const type = {
					aggregateType: change.event.aggregateType,
					eventType: change.event.eventType,
				};

				touched.set(rewrittenTypeKey(type), type);
			}

			const at = new Date(yield* Clock.currentTimeMillis).toISOString();

			const written = yield* Effect.result(
				commit(statementsOf(state, place, changes, [...touched.values()], at)),
			);

			if (Result.isFailure(written)) {
				return yield* (yield* conflicted(state, changes))
					? Effect.fail(new Conflict())
					: Effect.fail(written.failure);
			}

			return {
				place,
				rewritten: state.rewritten + changes.length,
				touched: [...touched.values()],
			};
		});

	return Effect.gen(function* () {
		const seqs = yield* selectedSeqs;
		let conflicts = 0;

		for (;;) {
			const done = yield* Effect.result(step(seqs));

			if (Result.isFailure(done)) {
				const failure = done.failure;

				if (!(failure instanceof Conflict)) return yield* Effect.fail(failure);

				conflicts += 1;

				if (conflicts > MAX_CONFLICTS) {
					return yield* Effect.fail(
						storageError(
							`Rewrite ${run} was refused ${conflicts} times by changes made beside it`,
							undefined,
						),
					);
				}

				continue;
			}

			if (done.success === undefined) break;

			conflicts = 0;
		}

		const state = yield* readRun;

		return {
			rewritten: state.rewritten,
			stale: staleProjections(projections, state.touched),
		};
	});
};

/**
 * Rewrites the selected events' payloads on a synchronous SQLite: see
 * `RewriteEventsOptions`. Each batch is written in one transaction that
 * holds the write lock only while it writes, so dispatches go on between
 * batches and wait for at most one batch's statements.
 */
export const rewriteSqliteEvents = <E = never, R = never>(
	options: SqliteRewriteEventsOptions<E, R>,
): Effect.Effect<RewriteResult, E | DataError, R | SqliteDatabase> =>
	rewriteSqliteEventsWith(withPayloads(options));

/** The transform of the upper face, answering a payload alone. */
const withPayloads = <E, R>(
	options: SqliteRewriteEventsOptions<E, R>,
): SqliteRewriteWithOptions<E, R> => ({
	...options,
	transform: (event) =>
		Effect.map(answerOf(options.transform, event), (payload) =>
			payload === undefined ? undefined : { payload },
		),
});

/**
 * `rewriteSqliteEvents`, whose transform answers statements to commit with
 * each change as well as its payload.
 */
export const rewriteSqliteEventsWith = <E = never, R = never>(
	options: SqliteRewriteWithOptions<E, R>,
): Effect.Effect<RewriteResult, E | DataError, R | SqliteDatabase> =>
	Effect.flatMap(Effect.service(SqliteDatabaseService), (db) =>
		rewriteWith(
			<T>(message: string, sql: string, ...params: ReadonlyArray<unknown>) =>
				Effect.try({
					try: () => db.all(sql, ...params) as ReadonlyArray<T>,
					catch: (error) => storageError(message, error),
				}),
			(statements) => {
				const result = runSqliteImmediateTransaction(db, () => {
					for (const statement of statements) {
						db.run(statement.sql, ...(statement.params ?? []));
					}

					return Result.succeed(undefined);
				});

				return Result.isFailure(result)
					? Effect.fail(result.failure)
					: Effect.void;
			},
			options,
		),
	);

/**
 * `rewriteSqliteEvents` on D1 and every asynchronous SQLite. With no
 * transaction to hold, a batch's payload updates, records, snapshot deletions
 * and place go in one `batch`, guarded by compare-and-swap on the run's place
 * and on each event's payload as it was read.
 */
export const rewriteSqliteAsyncEvents = <E = never, R = never>(
	options: SqliteRewriteEventsOptions<E, R>,
): Effect.Effect<RewriteResult, E | DataError, R | SqliteAsyncDatabase> =>
	rewriteSqliteAsyncEventsWith(withPayloads(options));

/**
 * `rewriteSqliteAsyncEvents`, whose transform answers statements to commit
 * in each batch as well as each payload.
 */
export const rewriteSqliteAsyncEventsWith = <E = never, R = never>(
	options: SqliteRewriteWithOptions<E, R>,
): Effect.Effect<RewriteResult, E | DataError, R | SqliteAsyncDatabase> =>
	Effect.flatMap(Effect.service(SqliteAsyncDatabaseService), (db) =>
		rewriteWith(
			<T>(message: string, sql: string, ...params: ReadonlyArray<unknown>) =>
				Effect.tryPromise({
					try: () => db.all<T>(sql, ...params),
					catch: (error) => storageError(message, error),
				}),
			(statements) =>
				Effect.asVoid(
					Effect.tryPromise({
						try: () => db.batch(statements),
						catch: (error) =>
							storageError("Failed to write a batch of rewrites", error),
					}),
				),
			options,
		),
	);
