import {
	type BatchStatement,
	type BatchStatementResult,
	type DataError,
	type ObservabilityOptions,
	bindAggregateIdFormatter,
	makeAggregateIdFormatter,
	storageError,
} from "@lemol/framework/core";
import {
	SqliteAsyncDatabase,
	type SqliteAsyncTaggedEventStore,
	type SqliteAsyncTaggedEventStoreConfig,
	makeEventTagsTableSql,
	makeEventsArchiveIndexSql,
	makeEventsTableSql,
	makeProjectionCheckpointsTableSql,
	makeSnapshotsTableSql,
	makeSqliteAsyncTaggedEventStore,
	makeSqliteLifecycleMigrationSql,
	makeSqliteTombstonesTableSql,
	sqliteUniqueViolation,
} from "@lemol/framework/eventstore-sqlite";
import { Effect, Layer } from "effect";

/**
 * As much of Cloudflare's `D1Database` as the framework calls, so that
 * nothing here depends on the Workers types. The binding a Worker receives
 * (`env.DB`) fits as it is.
 */
export interface D1PreparedStatementLike {
	readonly bind: (...values: Array<unknown>) => D1PreparedStatementLike;
	readonly all: <T = unknown>() => Promise<{
		readonly results?: ReadonlyArray<T> | undefined;
	}>;
	readonly first: <T = unknown>() => Promise<T | null>;
	readonly run: () => Promise<{
		readonly meta?: { readonly changes?: number | undefined } | undefined;
	}>;
}

export interface D1DatabaseLike {
	readonly prepare: (sql: string) => D1PreparedStatementLike;
	readonly batch: (statements: Array<any>) => Promise<
		ReadonlyArray<{
			readonly meta?: { readonly changes?: number | undefined } | undefined;
		}>
	>;
}

/**
 * D1 binds no `bigint`, and returns every integer as a float64. One that fits
 * is bound as a number; one that does not would be silently rounded on the way
 * back, so it is refused here, where the mistake is still visible.
 */
const bindable = (value: unknown): unknown => {
	if (typeof value !== "bigint") return value;

	if (
		value > BigInt(Number.MAX_SAFE_INTEGER) ||
		value < BigInt(Number.MIN_SAFE_INTEGER)
	) {
		throw new RangeError(
			`D1 cannot hold the integer ${value} exactly; store it as text`,
		);
	}

	return Number(value);
};

/**
 * D1 reports a failure as a message alone, for example
 * `D1_ERROR: UNIQUE constraint failed: events.event_id: SQLITE_CONSTRAINT (extended: SQLITE_CONSTRAINT_UNIQUE)`.
 * A primary key breaks with the same wording, and is not a unique constraint
 * to the stores, which is what the extended code is read for.
 */
const UNIQUE =
	/UNIQUE constraint failed: (.+): SQLITE_CONSTRAINT \(extended: SQLITE_CONSTRAINT_UNIQUE\)$/;

const readable = (error: unknown): unknown => {
	const message = error instanceof Error ? error.message : "";
	const columns = message.match(UNIQUE)?.[1];

	if (columns === undefined) {
		return error;
	}

	return sqliteUniqueViolation(columns, error);
};

/**
 * A D1 database as the asynchronous SQLite the stores are written against.
 * Everything that runs on `SqliteAsyncDatabase` runs on this: the async
 * repository, the batch command bus, the batch projector.
 *
 * D1 has no transaction to hold open. `batch` is its unit of work: the
 * statements commit together or not at all.
 */
export function makeD1Database(d1: D1DatabaseLike): SqliteAsyncDatabase {
	const prepare = (sql: string, params: ReadonlyArray<unknown> = []) => {
		const statement = d1.prepare(sql);

		return params.length === 0
			? statement
			: statement.bind(...params.map(bindable));
	};

	const attempt = async <A>(run: () => Promise<A>): Promise<A> => {
		try {
			return await run();
		} catch (error) {
			throw readable(error);
		}
	};

	return {
		all: <T = unknown>(sql: string, ...params: ReadonlyArray<unknown>) =>
			attempt(async () => (await prepare(sql, params).all<T>()).results ?? []),
		get: <T = unknown>(sql: string, ...params: ReadonlyArray<unknown>) =>
			attempt(async () => (await prepare(sql, params).first<T>()) ?? undefined),
		// D1's own `exec` reads a statement per line, which no statement written
		// over several lines survives; a prepared statement has no such limit.
		exec: (sql) => attempt(async () => void (await prepare(sql).run())),
		batch: (
			statements: ReadonlyArray<BatchStatement>,
		): Promise<ReadonlyArray<BatchStatementResult>> =>
			attempt(async () => {
				// D1 rejects an empty batch.
				if (statements.length === 0) return [];

				const results = await d1.batch(
					statements.map((statement) =>
						prepare(statement.sql, statement.params),
					),
				);

				return results.map((result) => ({
					affectedRows: result.meta?.changes ?? 0,
				}));
			}),
		// D1 keeps these in every database, and refuses to create another `_cf_`
		// table.
		reservedTables: ["_cf_KV", "_cf_METADATA"],
	};
}

/** Provides a D1 binding as the database the SQLite modules ask for. */
export const layerD1 = (
	d1: D1DatabaseLike,
	options?: ObservabilityOptions,
): Layer.Layer<SqliteAsyncDatabase> => {
	// One policy and one key for the store, made once with the layer: every
	// build of it hashes alike.
	const formatId = makeAggregateIdFormatter(options);

	return Layer.sync(SqliteAsyncDatabase, () =>
		bindAggregateIdFormatter(makeD1Database(d1), formatId),
	);
};

export interface D1EventStoreSchemaOptions {
	readonly eventsTable?: string | undefined;
	readonly checkpointsTable?: string | undefined;
	/** One table per aggregate type that keeps snapshots. */
	readonly snapshotTables?: ReadonlyArray<string> | undefined;
	/** Read models and whatever else the application keeps beside the log. */
	readonly statements?: ReadonlyArray<string> | undefined;
}

/**
 * Every statement the event store needs, each one `CREATE TABLE IF NOT
 * EXISTS` — for a migration file, or for `installD1EventStore`.
 */
export function makeD1EventStoreSchemaSql(
	options: D1EventStoreSchemaOptions = {},
): ReadonlyArray<string> {
	return [
		makeEventsTableSql(options.eventsTable),
		makeEventsArchiveIndexSql(options.eventsTable),
		makeSqliteTombstonesTableSql(options.eventsTable),
		makeEventTagsTableSql(options.eventsTable),
		makeProjectionCheckpointsTableSql(options.checkpointsTable),
		...(options.snapshotTables ?? []).map(makeSnapshotsTableSql),
		...(options.statements ?? []),
	];
}

/** One-time upgrade of a pre-lifecycle D1 events table. */
export const makeD1LifecycleMigrationSql = makeSqliteLifecycleMigrationSql;

/** D1 binds at most 100 parameters to one statement; a condition that needs
 * more in one of its items is refused as `ConditionTooLarge`, never
 * truncated. */
export const D1_MAX_STATEMENT_PARAMS = 100;

/**
 * Tagged events on D1, with the same contract as the SQLite stores: the
 * condition travels as guard statements of the batch, so the events are
 * inserted only if no matching event lies after the position, and the batch
 * is refused whole otherwise. A payload transform's statements go in the
 * same batch.
 */
export function makeD1TaggedEventStore<Event, R = never>(
	config: Omit<
		SqliteAsyncTaggedEventStoreConfig<Event, R>,
		"maxStatementParams"
	>,
): Effect.Effect<
	SqliteAsyncTaggedEventStore<Event>,
	DataError,
	SqliteAsyncDatabase | R
> {
	return makeSqliteAsyncTaggedEventStore({
		...config,
		maxStatementParams: D1_MAX_STATEMENT_PARAMS,
	});
}

/**
 * Creates the tables, in one batch. Safe to run on every start; a deployment
 * that manages its schema with `wrangler d1 migrations` puts
 * `makeD1EventStoreSchemaSql` in a migration instead.
 */
export const installD1EventStore = (
	options: D1EventStoreSchemaOptions = {},
): Effect.Effect<void, DataError, SqliteAsyncDatabase> =>
	Effect.flatMap(Effect.service(SqliteAsyncDatabase), (db) =>
		Effect.tryPromise({
			try: () =>
				db.batch(makeD1EventStoreSchemaSql(options).map((sql) => ({ sql }))),
			catch: (error) =>
				storageError("Failed to install the event store schema", error),
		}),
	).pipe(Effect.asVoid);
