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
import { createClient, type Client, type InArgs } from "@libsql/client";
import { Effect, Layer } from "effect";

const toArgs = (params: ReadonlyArray<unknown>): InArgs =>
	params as unknown as InArgs;

/**
 * libSQL reports a failure with a code and an extended code, for example
 * `SQLITE_CONSTRAINT` with `SQLITE_CONSTRAINT_PRIMARYKEY`. A primary key
 * breaks with the same message wording as a unique constraint, and is not a
 * unique constraint to the stores, which is what the extended code is read
 * for.
 */
const UNIQUE = /UNIQUE constraint failed: (.+)$/;

const readable = (error: unknown): unknown => {
	const { code, extendedCode } = error as {
		code?: unknown;
		extendedCode?: unknown;
	};

	if (
		code !== "SQLITE_CONSTRAINT_UNIQUE" &&
		extendedCode !== "SQLITE_CONSTRAINT_UNIQUE"
	) {
		return error;
	}

	const columns =
		error instanceof Error ? error.message.match(UNIQUE)?.[1] : undefined;

	if (columns === undefined) {
		return error;
	}

	return sqliteUniqueViolation(columns, error);
};

/**
 * A libSQL client as the asynchronous SQLite the stores are written against.
 * Everything that runs on `SqliteAsyncDatabase` runs on this: the async
 * repository, the batch command bus, the batch projector.
 *
 * Integers are read with `intMode: "bigint"`, so they arrive exactly, as
 * with the `bun:sqlite` and `node:sqlite` drivers; `bigint` binds as well.
 * libSQL has no transaction to hold open. `batch` in write mode is its unit
 * of work: the statements commit together or the batch is refused whole.
 */
export function makeLibsqlDatabase(client: Client): SqliteAsyncDatabase {
	const attempt = async <A>(run: () => Promise<A>): Promise<A> => {
		try {
			return await run();
		} catch (error) {
			throw readable(error);
		}
	};

	return {
		all: <T = unknown>(sql: string, ...params: ReadonlyArray<unknown>) =>
			attempt(
				async () =>
					(await client.execute({ sql, args: toArgs(params) }))
						.rows as unknown as ReadonlyArray<T>,
			),
		get: <T = unknown>(sql: string, ...params: ReadonlyArray<unknown>) =>
			attempt(async () => {
				const rows = (await client.execute({ sql, args: toArgs(params) }))
					.rows as unknown as ReadonlyArray<T>;

				return rows[0];
			}),
		// `executeMultiple` reads one statement or several, so schema text
		// written over lines, or holding more than one statement, survives.
		exec: (sql) =>
			attempt(async () => void (await client.executeMultiple(sql))),
		batch: (
			statements: ReadonlyArray<BatchStatement>,
		): Promise<ReadonlyArray<BatchStatementResult>> =>
			attempt(async () => {
				// An empty batch has nothing to commit.
				if (statements.length === 0) return [];

				const results = await client.batch(
					statements.map((statement) => ({
						sql: statement.sql,
						args: toArgs(statement.params ?? []),
					})),
					"write",
				);

				return results.map((result) => ({
					affectedRows: result.rowsAffected,
				}));
			}),
	};
}

export interface LibsqlConnectOptions extends ObservabilityOptions {
	/**
	 * Where the database lives: a `file:` path for a local database, or an
	 * `https:`/`wss:` URL for Turso. The contract suite and the example run
	 * on a local file, with no network.
	 */
	readonly url: string;
	/** A token for a remote database; unneeded for a local file. */
	readonly authToken?: string | undefined;
	/** Run on the database once it is open, each in order. */
	readonly schemaStatements?: ReadonlyArray<string> | undefined;
	/** How long a statement waits on a lock. Defaults to ten seconds. */
	readonly busyTimeoutMs?: number | undefined;
}

/**
 * A libSQL client as the database the SQLite modules ask for, closed with
 * the layer. The other async drivers export a layer that takes the database
 * itself; libSQL opens its own from a URL, so this one takes options after
 * `layerD1`'s and builds the client inside.
 */
export const layerLibsql = (
	options: LibsqlConnectOptions,
): Layer.Layer<SqliteAsyncDatabase> => {
	// One policy and one key for the store, made once with the layer: every
	// build of it hashes alike.
	const formatId = makeAggregateIdFormatter(options);

	return Layer.effect(
		SqliteAsyncDatabase,
		Effect.acquireRelease(
			Effect.promise(async () => {
				const client = createClient({
					url: options.url,
					...(options.authToken === undefined
						? {}
						: { authToken: options.authToken }),
					// Integers arrive exactly, as with the local drivers.
					intMode: "bigint",
					// How long a statement waits on a lock before it fails
					// with SQLITE_BUSY.
					timeout: options.busyTimeoutMs ?? 10_000,
				});

				for (const sql of options.schemaStatements ?? []) {
					await client.executeMultiple(sql);
				}

				return client;
			}),
			(client) => Effect.sync(() => client.close()),
		).pipe(
			Effect.map((client) =>
				bindAggregateIdFormatter(makeLibsqlDatabase(client), formatId),
			),
		),
	);
};

export interface LibsqlEventStoreSchemaOptions {
	readonly eventsTable?: string | undefined;
	readonly checkpointsTable?: string | undefined;
	/** One table per aggregate type that keeps snapshots. */
	readonly snapshotTables?: ReadonlyArray<string> | undefined;
	/** Read models and whatever else the application keeps beside the log. */
	readonly statements?: ReadonlyArray<string> | undefined;
}

/**
 * Every statement the event store needs, each one `CREATE TABLE IF NOT
 * EXISTS` — for a migration file, or for `installLibsqlEventStore`.
 */
export function makeLibsqlEventStoreSchemaSql(
	options: LibsqlEventStoreSchemaOptions = {},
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

/** One-time upgrade of a pre-lifecycle libSQL events table. */
export const makeLibsqlLifecycleMigrationSql = makeSqliteLifecycleMigrationSql;

/**
 * Tagged events on libSQL, with the same contract as the SQLite stores: the
 * condition travels as guard statements of the batch, so the events are
 * inserted only if no matching event lies after the position, and the batch
 * is refused whole otherwise. A payload transform's statements go in the
 * same batch. A remote database may take fewer bound parameters in one
 * statement than the default budget; pass `maxStatementParams` then.
 */
export function makeLibsqlTaggedEventStore<Event, R = never>(
	config: SqliteAsyncTaggedEventStoreConfig<Event, R>,
): Effect.Effect<
	SqliteAsyncTaggedEventStore<Event>,
	DataError,
	SqliteAsyncDatabase | R
> {
	return makeSqliteAsyncTaggedEventStore(config);
}

/**
 * Creates the tables, in one batch. Safe to run on every start.
 */
export const installLibsqlEventStore = (
	options: LibsqlEventStoreSchemaOptions = {},
): Effect.Effect<void, DataError, SqliteAsyncDatabase> =>
	Effect.flatMap(Effect.service(SqliteAsyncDatabase), (db) =>
		Effect.tryPromise({
			try: () =>
				db.batch(
					makeLibsqlEventStoreSchemaSql(options).map((sql) => ({ sql })),
				),
			catch: (error) =>
				storageError("Failed to install the event store schema", error),
		}),
	).pipe(Effect.asVoid);
