import {
	type BatchStatement,
	type BatchStatementResult,
	type DataError,
	storageError,
} from "@lemol/framework/core";
import {
	SqliteAsyncDatabase,
	SqliteDatabase,
	makeEventTagsTableSql,
	makeEventsTableSql,
	makeProjectionCheckpointsTableSql,
	makeProjectionVersionsTableSql,
	makeSnapshotsTableSql,
	sqliteUniqueViolation,
	uniqueConstraintOf,
} from "@lemol/framework/eventstore-sqlite";
import { Context, Effect, Layer } from "effect";

/**
 * As much of Cloudflare's `SqlStorageCursor` as the framework calls, so that
 * nothing here depends on the Workers types.
 */
export interface SqlStorageCursorLike {
	readonly toArray: () => Array<unknown>;
	readonly rowsWritten: number;
}

/**
 * As much of Cloudflare's `SqlStorage` as the framework calls.
 */
export interface SqlStorageLike {
	readonly exec: (
		query: string,
		...bindings: Array<any>
	) => SqlStorageCursorLike;
}

/**
 * As much of Cloudflare's `DurableObjectStorage` as the framework calls.
 * `this.ctx.storage` inside a SQLite-backed `DurableObject` fits as it is.
 */
export interface DurableObjectStorageLike {
	readonly sql: SqlStorageLike;
	readonly transactionSync: <T>(closure: () => T) => T;
}

/**
 * Durable Object SQLite binds no `bigint` and returns every integer as a
 * float64, and binds JS booleans as the text `"true"` / `"false"` rather than
 * `1` / `0`. Booleans become `1` / `0` (matching the other SQLite drivers);
 * a `bigint` that fits is bound as a number, and one that does not is refused
 * here before it can be silently rounded on the way back.
 */
const bindable = (value: unknown): unknown => {
	if (typeof value === "boolean") return value ? 1 : 0;

	if (typeof value !== "bigint") return value;

	if (
		value > BigInt(Number.MAX_SAFE_INTEGER) ||
		value < BigInt(Number.MIN_SAFE_INTEGER)
	) {
		throw new RangeError(
			`Durable Object SQLite cannot hold the integer ${value} exactly; store it as text`,
		);
	}

	return Number(value);
};

/**
 * Durable Object SQLite reports a failure as a message alone, for example
 * `UNIQUE constraint failed: events.event_id: SQLITE_CONSTRAINT (extended: SQLITE_CONSTRAINT_UNIQUE)`.
 * A primary key breaks with the same wording, and is not a unique constraint
 * to the stores, which is what the extended code is read for.
 */
const UNIQUE = /UNIQUE constraint failed:\s*(.+?)(?::\s*SQLITE_CONSTRAINT.*)?$/;

const readable = (error: unknown): unknown => {
	if (uniqueConstraintOf(error) !== undefined) return error;

	const message = error instanceof Error ? error.message : "";
	const columns = message.match(UNIQUE)?.[1];

	if (
		columns === undefined ||
		message.includes("SQLITE_CONSTRAINT_PRIMARYKEY")
	) {
		return error;
	}

	return sqliteUniqueViolation(columns.trim(), error);
};

const attempt = <A>(run: () => A): A => {
	try {
		return run();
	} catch (error) {
		throw readable(error);
	}
};

/**
 * A SQLite-backed Durable Object's storage as the synchronous SQLite the
 * stores are written against. Everything that runs on `SqliteDatabase` runs on
 * this: the synchronous repository, the monolith command bus, `makeSqliteProjector`,
 * and `makeSqliteTaggedEventStore`.
 */
export function makeDurableObjectDatabase(
	storage: DurableObjectStorageLike,
): SqliteDatabase {
	let depth = 0;

	const exec = (sql: string, params: ReadonlyArray<unknown> = []) =>
		attempt(() => storage.sql.exec(sql, ...params.map(bindable)));

	return {
		all: (sql, ...params) => exec(sql, params).toArray(),
		get: (sql, ...params) => exec(sql, params).toArray()[0],
		run: (sql, ...params) => {
			exec(sql, params);
		},
		transaction:
			<A>(fn: () => A) =>
			(): A =>
				attempt(() =>
					storage.transactionSync(() => {
						depth += 1;

						try {
							return fn();
						} finally {
							depth -= 1;
						}
					}),
				),
		isTransaction: () => depth > 0,
		exec: (sql) => {
			exec(sql);
		},
	};
}

/**
 * The same Durable Object storage offered as `SqliteAsyncDatabase`, for code
 * written against the asynchronous interface (and the SQLite contract suite).
 * Each batch runs atomically inside `transactionSync`.
 */
export function makeDurableObjectAsyncDatabase(
	storage: DurableObjectStorageLike,
): SqliteAsyncDatabase {
	const exec = (sql: string, params: ReadonlyArray<unknown> = []) =>
		attempt(() => storage.sql.exec(sql, ...params.map(bindable)));

	return {
		all: async <T = unknown>(sql: string, ...params: ReadonlyArray<unknown>) =>
			exec(sql, params).toArray() as ReadonlyArray<T>,
		get: async <T = unknown>(sql: string, ...params: ReadonlyArray<unknown>) =>
			exec(sql, params).toArray()[0] as T | undefined,
		exec: async (sql) => {
			exec(sql);
		},
		batch: async (
			statements: ReadonlyArray<BatchStatement>,
		): Promise<ReadonlyArray<BatchStatementResult>> => {
			if (statements.length === 0) return [];

			return attempt(() =>
				storage.transactionSync(() =>
					statements.map((statement) => {
						exec(statement.sql, statement.params ?? []);

						const row = storage.sql
							.exec("SELECT changes() AS changes")
							.toArray()[0] as { readonly changes?: number } | undefined;

						return { affectedRows: row?.changes ?? 0 };
					}),
				),
			);
		},
	};
}

/**
 * Provides a Durable Object's storage as both `SqliteDatabase` and
 * `SqliteAsyncDatabase`, the way `layerSqlite` does for `bun:sqlite` and
 * `node:sqlite`.
 */
export const layerDurableObject = (
	storage: DurableObjectStorageLike,
): Layer.Layer<SqliteDatabase | SqliteAsyncDatabase> =>
	Layer.succeedContext(
		Context.make(SqliteDatabase, makeDurableObjectDatabase(storage)).pipe(
			Context.add(SqliteAsyncDatabase, makeDurableObjectAsyncDatabase(storage)),
		),
	);

export interface DurableObjectEventStoreSchemaOptions {
	readonly eventsTable?: string | undefined;
	readonly checkpointsTable?: string | undefined;
	/** Where a projection's later versions are marked inline by `goLive`. */
	readonly projectionVersionsTable?: string | undefined;
	/** One table per aggregate type that keeps snapshots. */
	readonly snapshotTables?: ReadonlyArray<string> | undefined;
	/** Read models and whatever else the application keeps beside the log. */
	readonly statements?: ReadonlyArray<string> | undefined;
}

/**
 * Every statement the event store needs, each one `CREATE TABLE IF NOT
 * EXISTS` — for a Durable Object constructor or `installDurableObjectEventStore`.
 */
export function makeDurableObjectEventStoreSchemaSql(
	options: DurableObjectEventStoreSchemaOptions = {},
): ReadonlyArray<string> {
	return [
		makeEventsTableSql(options.eventsTable),
		makeEventTagsTableSql(options.eventsTable),
		makeProjectionCheckpointsTableSql(options.checkpointsTable),
		makeProjectionVersionsTableSql(options.projectionVersionsTable),
		...(options.snapshotTables ?? []).map(makeSnapshotsTableSql),
		...(options.statements ?? []),
	];
}

/**
 * Creates the tables in one `transactionSync`. Safe to run on every start, or
 * once inside `ctx.blockConcurrencyWhile`.
 */
export const installDurableObjectEventStore = (
	options: DurableObjectEventStoreSchemaOptions = {},
): Effect.Effect<void, DataError, SqliteDatabase> =>
	Effect.flatMap(Effect.service(SqliteDatabase), (db) =>
		Effect.try({
			try: () =>
				db.transaction(() => {
					for (const sql of makeDurableObjectEventStoreSchemaSql(options)) {
						db.exec(sql);
					}
				})(),
			catch: (error) =>
				storageError("Failed to install the event store schema", error),
		}),
	);
