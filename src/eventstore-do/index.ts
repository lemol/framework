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
	SqliteDatabase,
	makeEventTagsTableSql,
	makeEventsArchiveIndexSql,
	makeEventsTableSql,
	makeProjectionCheckpointsTableSql,
	makeProjectionVersionsTableSql,
	makeSnapshotsTableSql,
	makeSqliteTombstonesTableSql,
	sqliteUniqueViolation,
	uniqueConstraintOf,
} from "@lemol/framework/eventstore-sqlite";
import { Context, Effect, Layer } from "effect";

/**
 * As much of Cloudflare's `SqlStorageCursor` as the framework calls, so that
 * nothing here depends on the Workers types.
 */
export interface SqlStorageCursorLike {
	readonly next: () =>
		| { readonly done?: false; readonly value: unknown }
		| { readonly done: true; readonly value?: undefined };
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

const assertSafeNumber = (value: number): number => {
	if (Number.isInteger(value) && !Number.isSafeInteger(value)) {
		throw new RangeError(
			`Durable Object SQLite cannot hold the integer ${value} exactly; store it as text`,
		);
	}

	return value;
};

/**
 * Durable Object SQLite binds no `bigint` and returns every integer as a
 * float64, and binds JS booleans as the text `"true"` / `"false"` rather than
 * `1` / `0`. Booleans become `1` / `0` (matching the other SQLite drivers);
 * `bigint` and integer-valued `number` inputs within `±Number.MAX_SAFE_INTEGER`
 * bind as numbers, and values outside that range are refused with `RangeError`
 * before they can be silently rounded.
 */
const bindable = (value: unknown): unknown => {
	if (typeof value === "boolean") return value ? 1 : 0;

	if (typeof value === "number") return assertSafeNumber(value);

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
 * Because Durable Object SQLite returns both `INTEGER` and `REAL` columns as
 * JS float64 numbers, raw result values cannot distinguish a rounded 64-bit
 * SQLite integer from a `REAL` of magnitude `>= 2**53`. Refusing any
 * integer-valued result outside `±Number.MAX_SAFE_INTEGER` ensures an unsafe
 * integer is never returned silently rounded; store or `CAST` large integers
 * as `TEXT` instead.
 */
const assertSafeRow = <T>(row: T): T => {
	if (typeof row === "object" && row !== null) {
		for (const value of Object.values(row)) {
			if (typeof value === "number") assertSafeNumber(value);
		}
	}

	return row;
};

/**
 * Durable Object SQLite reports a unique constraint failure as a message with
 * the extended code suffix, for example:
 * `UNIQUE constraint failed: events.event_id: SQLITE_CONSTRAINT (extended: SQLITE_CONSTRAINT_UNIQUE)`.
 * Anchoring both ends ensures unrelated errors (like a missing quoted table
 * name) stay storage errors, and a primary key violation
 * (`SQLITE_CONSTRAINT_PRIMARYKEY`) is never misclassified while a genuine
 * unique constraint on any valid column identifier still matches.
 */
const UNIQUE =
	/^UNIQUE constraint failed: (.+): SQLITE_CONSTRAINT \(extended: SQLITE_CONSTRAINT_UNIQUE\)$/;

const readable = (error: unknown): unknown => {
	if (uniqueConstraintOf(error) !== undefined) return error;

	const message = error instanceof Error ? error.message : "";
	const columns = message.match(UNIQUE)?.[1];

	if (columns === undefined) return error;

	return sqliteUniqueViolation(columns, error);
};

const attempt = <A>(run: () => A): A => {
	try {
		return run();
	} catch (error) {
		throw readable(error);
	}
};

const drain = (cursor: SqlStorageCursorLike): void => {
	while (!cursor.next().done) {}
};

const firstRow = (cursor: SqlStorageCursorLike): unknown => {
	const step = cursor.next();

	if (step.done) return undefined;

	if (cursor.rowsWritten > 0) drain(cursor);

	return assertSafeRow(step.value);
};

const allRows = (cursor: SqlStorageCursorLike): ReadonlyArray<unknown> =>
	cursor.toArray().map(assertSafeRow);

/**
 * Open transaction depth per `DurableObjectStorage`, shared across all
 * framework wrappers over the same storage. Cloudflare's `DurableObjectStorage`
 * does not expose whether a raw `storage.transactionSync` or
 * `storage.transaction` call is currently active (and forbids raw
 * `BEGIN`/`SAVEPOINT` SQL), so callers should open transactions through
 * `SqliteDatabase.transaction` / `runSqliteTransaction` rather than nesting
 * framework immediate transactions inside a raw `storage.transactionSync` or
 * `storage.transaction`.
 */
const transactionDepths = new WeakMap<DurableObjectStorageLike, number>();

const runTrackedTransaction = <A>(
	storage: DurableObjectStorageLike,
	fn: () => A,
): A =>
	attempt(() =>
		storage.transactionSync(() => {
			const depth = transactionDepths.get(storage) ?? 0;

			transactionDepths.set(storage, depth + 1);

			try {
				return fn();
			} finally {
				if (depth === 0) {
					transactionDepths.delete(storage);
				} else {
					transactionDepths.set(storage, depth);
				}
			}
		}),
	);

/**
 * A SQLite-backed Durable Object's storage as the synchronous SQLite the
 * stores are written against. Everything that runs on `SqliteDatabase` runs on
 * this: the synchronous repository, the monolith command bus, `makeSqliteProjector`,
 * and `makeSqliteTaggedEventStore`.
 */
export function makeDurableObjectDatabase(
	storage: DurableObjectStorageLike,
): SqliteDatabase {
	const exec = (sql: string, params: ReadonlyArray<unknown> = []) =>
		storage.sql.exec(sql, ...params.map(bindable));

	return {
		all: (sql, ...params) => attempt(() => allRows(exec(sql, params))),
		get: (sql, ...params) => attempt(() => firstRow(exec(sql, params))),
		run: (sql, ...params) => {
			attempt(() => {
				drain(exec(sql, params));
			});
		},
		transaction:
			<A>(fn: () => A) =>
			(): A =>
				runTrackedTransaction(storage, fn),
		isTransaction: () => (transactionDepths.get(storage) ?? 0) > 0,
		exec: (sql) => {
			attempt(() => {
				drain(exec(sql));
			});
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
		storage.sql.exec(sql, ...params.map(bindable));

	return {
		all: async <T = unknown>(sql: string, ...params: ReadonlyArray<unknown>) =>
			attempt(() => allRows(exec(sql, params))) as ReadonlyArray<T>,
		get: async <T = unknown>(sql: string, ...params: ReadonlyArray<unknown>) =>
			attempt(() => firstRow(exec(sql, params))) as T | undefined,
		exec: async (sql) => {
			attempt(() => {
				drain(exec(sql));
			});
		},
		batch: async (
			statements: ReadonlyArray<BatchStatement>,
		): Promise<ReadonlyArray<BatchStatementResult>> => {
			if (statements.length === 0) return [];

			return runTrackedTransaction(storage, () =>
				statements.map((statement) => {
					const beforeRow = firstRow(
						storage.sql.exec("SELECT total_changes() AS total"),
					) as { readonly total?: number } | undefined;

					drain(exec(statement.sql, statement.params ?? []));

					const afterRow = firstRow(
						storage.sql.exec(
							"SELECT total_changes() AS total, changes() AS changes",
						),
					) as
						| { readonly total?: number; readonly changes?: number }
						| undefined;

					const affectedRows =
						(afterRow?.total ?? 0) === (beforeRow?.total ?? 0)
							? 0
							: (afterRow?.changes ?? 0);

					return { affectedRows };
				}),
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
	options?: ObservabilityOptions,
): Layer.Layer<SqliteDatabase | SqliteAsyncDatabase> => {
	// One policy and one key for the store, made once with the layer: every
	// build of it hashes alike, and both ways of reaching it share them.
	const formatId = makeAggregateIdFormatter(options);

	return Layer.effectContext(
		Effect.sync(() =>
			Context.make(
				SqliteDatabase,
				bindAggregateIdFormatter(makeDurableObjectDatabase(storage), formatId),
			).pipe(
				Context.add(
					SqliteAsyncDatabase,
					bindAggregateIdFormatter(
						makeDurableObjectAsyncDatabase(storage),
						formatId,
					),
				),
			),
		),
	);
};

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
 * Schema DDL entries the event store needs — each table (with the tags entry
 * including its `CREATE INDEX IF NOT EXISTS`), any snapshot tables, and any
 * caller-supplied `statements` — for a Durable Object constructor or
 * `installDurableObjectEventStore`.
 */
export function makeDurableObjectEventStoreSchemaSql(
	options: DurableObjectEventStoreSchemaOptions = {},
): ReadonlyArray<string> {
	return [
		makeEventsTableSql(options.eventsTable),
		makeEventsArchiveIndexSql(options.eventsTable),
		makeSqliteTombstonesTableSql(options.eventsTable),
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
