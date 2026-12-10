import {
	type BatchStatement,
	type DataError,
	storageError,
} from "@lemol/framework/core";
import {
	SqliteAsyncDatabase,
	SqliteDatabase,
} from "@lemol/framework/eventstore-sqlite";
import {
	BatchKeptValues,
	type KeptRow,
	KeptValues,
	SyncKeptValues,
} from "@lemol/framework/privacy";
import { Effect, Layer } from "effect";
import { tableOf } from "./schema";

/**
 * The values table on SQLite and D1: declared fields kept out of the log,
 * beside the events. On `SqliteDatabase` each row is written inside the
 * append's transaction; on `SqliteAsyncDatabase` (D1, DO and libSQL among
 * them) the statements go in the append's batch, after the event's insert.
 *
 * @module privacy-sqlite/kept-apart
 */

export const DEFAULT_KEPT_VALUES_TABLE = "personal_values";

export interface SqliteKeptValuesOptions {
	/** The values table; `personal_values` by default. */
	readonly table?: string | undefined;
}

/**
 * One row per owner — an event, or an aggregate's snapshot — and subject:
 * that subject's declared values in it, keyed by their place. Indexed by
 * subject, which is how a subject's rows are deleted or corrected.
 */
export const makeSqliteKeptValuesTableSql = (
	table: string = DEFAULT_KEPT_VALUES_TABLE,
): ReadonlyArray<string> => {
	const quoted = tableOf(table);
	const index = tableOf(`${table}_subject`);

	return [
		`CREATE TABLE IF NOT EXISTS ${quoted} (
			owner TEXT NOT NULL,
			subject TEXT NOT NULL,
			aggregate_type TEXT NOT NULL,
			aggregate_id TEXT NOT NULL,
			fields TEXT NOT NULL,
			written_at TEXT NOT NULL,
			PRIMARY KEY (owner, subject)
		)`,
		`CREATE INDEX IF NOT EXISTS ${index} ON ${quoted} (subject)`,
	];
};

/** Creates the values table if it is missing. Safe to run on every start. */
export const installSqliteKeptValues = (
	options: SqliteKeptValuesOptions = {},
): Effect.Effect<void, DataError, SqliteDatabase> =>
	Effect.flatMap(SqliteDatabase, (db) =>
		Effect.try({
			try: () => {
				for (const statement of makeSqliteKeptValuesTableSql(options.table)) {
					db.exec(statement);
				}
			},
			catch: (cause) => storageError("Failed to install kept values", cause),
		}),
	);

/** Creates the values table on an asynchronous SQLite (D1 among them). */
export const installSqliteAsyncKeptValues = (
	options: SqliteKeptValuesOptions = {},
): Effect.Effect<void, DataError, SqliteAsyncDatabase> =>
	Effect.flatMap(SqliteAsyncDatabase, (db) =>
		Effect.tryPromise({
			try: async () => {
				for (const statement of makeSqliteKeptValuesTableSql(options.table)) {
					await db.exec(statement);
				}
			},
			catch: (cause) => storageError("Failed to install kept values", cause),
		}),
	);

interface ValueRow {
	readonly owner: string;
	readonly subject: string;
	readonly aggregate_type: string;
	readonly aggregate_id: string;
	readonly fields: string;
}

const toKeptRow = (row: ValueRow): KeptRow => ({
	owner: row.owner,
	subject: row.subject,
	aggregateType: row.aggregate_type,
	aggregateId: row.aggregate_id,
	fields: JSON.parse(row.fields) as KeptRow["fields"],
});

const insertStatements = (
	table: string,
	rows: ReadonlyArray<KeptRow>,
	now: string,
): ReadonlyArray<BatchStatement> =>
	rows.map((row) => ({
		sql: `INSERT INTO ${table} (owner, subject, aggregate_type, aggregate_id, fields, written_at) VALUES (?, ?, ?, ?, ?, ?)`,
		params: [
			row.owner,
			row.subject,
			row.aggregateType,
			row.aggregateId,
			JSON.stringify(row.fields),
			now,
		],
	}));

const replaceStatements = (
	table: string,
	owner: string,
	rows: ReadonlyArray<KeptRow>,
	now: string,
): ReadonlyArray<BatchStatement> => {
	const remove: BatchStatement =
		rows.length === 0
			? {
					sql: `DELETE FROM ${table} WHERE owner = ?`,
					params: [owner],
				}
			: {
					sql: `DELETE FROM ${table} WHERE owner = ? AND subject NOT IN (SELECT value FROM json_each(?))`,
					params: [owner, JSON.stringify(rows.map((row) => row.subject))],
				};

	const upserts: ReadonlyArray<BatchStatement> = rows.map((row) => ({
		sql: `INSERT INTO ${table} (owner, subject, aggregate_type, aggregate_id, fields, written_at)
			VALUES (?, ?, ?, ?, ?, ?)
			ON CONFLICT (owner, subject) DO UPDATE SET
				aggregate_type = excluded.aggregate_type,
				aggregate_id = excluded.aggregate_id,
				fields = excluded.fields,
				written_at = excluded.written_at`,
		params: [
			row.owner,
			row.subject,
			row.aggregateType,
			row.aggregateId,
			JSON.stringify(row.fields),
			now,
		],
	}));

	return [remove, ...upserts];
};

// `json_each(?)` binds one parameter whatever the load or page size, so a
// 500-event load stays one query even on D1's 100-parameter statement limit.
const readSql = (table: string): string =>
	`SELECT owner, subject, aggregate_type, aggregate_id, fields
		FROM ${table}
		WHERE owner IN (SELECT value FROM json_each(?))`;

const runAllSync = (
	db: SqliteDatabase,
	statements: ReadonlyArray<BatchStatement>,
): void => {
	for (const statement of statements) {
		db.run(statement.sql, ...(statement.params ?? []));
	}
};

/**
 * `KeptValues` and `SyncKeptValues` over `SqliteDatabase`: rows are written
 * inside the append's transaction, and a load or projector page resolves
 * every reference with one query.
 */
export const layerSqliteKeptValues = (
	options: SqliteKeptValuesOptions = {},
): Layer.Layer<KeptValues | SyncKeptValues, never, SqliteDatabase> => {
	const table = tableOf(options.table ?? DEFAULT_KEPT_VALUES_TABLE);

	const makeSync = (db: SqliteDatabase): SyncKeptValues => ({
		insert: (rows) => {
			if (rows.length === 0) return;

			try {
				runAllSync(db, insertStatements(table, rows, new Date().toISOString()));
			} catch (cause) {
				throw storageError("Failed to write the kept values", cause);
			}
		},
		replace: (owner, rows) => {
			try {
				db.transaction(() => {
					runAllSync(
						db,
						replaceStatements(table, owner, rows, new Date().toISOString()),
					);
				})();
			} catch (cause) {
				throw storageError(
					`Failed to replace the kept values of ${owner}`,
					cause,
				);
			}
		},
		read: (owners) => {
			if (owners.length === 0) return [];

			try {
				const rows = db.all(
					readSql(table),
					JSON.stringify(owners),
				) as ReadonlyArray<ValueRow>;

				return rows.map(toKeptRow);
			} catch (cause) {
				throw storageError("Failed to read the kept values", cause);
			}
		},
	});

	return Layer.merge(
		Layer.effect(
			SyncKeptValues,
			Effect.map(SqliteDatabase, (db) => SyncKeptValues.of(makeSync(db))),
		),
		Layer.effect(
			KeptValues,
			Effect.map(SqliteDatabase, (db) => {
				const sync = makeSync(db);

				return KeptValues.of({
					insert: (rows) =>
						Effect.try({
							try: () => {
								db.transaction(() => sync.insert(rows))();
							},
							catch: (cause) => cause as DataError,
						}),
					replace: (owner, rows) =>
						Effect.try({
							try: () => sync.replace(owner, rows),
							catch: (cause) => cause as DataError,
						}),
					read: (owners) =>
						Effect.try({
							try: () => sync.read(owners),
							catch: (cause) => cause as DataError,
						}),
				});
			}),
		),
	);
};

/**
 * `KeptValues` and `BatchKeptValues` over `SqliteAsyncDatabase` (D1, DO,
 * libSQL, and the async SQLite drivers): write statements go into the
 * append's or snapshot's batch, and a load or projector page resolves every
 * reference with one query.
 */
export const layerSqliteAsyncKeptValues = (
	options: SqliteKeptValuesOptions = {},
): Layer.Layer<KeptValues | BatchKeptValues, never, SqliteAsyncDatabase> => {
	const table = tableOf(options.table ?? DEFAULT_KEPT_VALUES_TABLE);

	return Layer.merge(
		Layer.effect(
			KeptValues,
			Effect.map(SqliteAsyncDatabase, (db) =>
				KeptValues.of({
					insert: (rows) =>
						rows.length === 0
							? Effect.void
							: Effect.tryPromise({
									try: () =>
										db.batch(
											insertStatements(table, rows, new Date().toISOString()),
										),
									catch: (cause) =>
										storageError("Failed to write the kept values", cause),
								}).pipe(Effect.asVoid),
					replace: (owner, rows) =>
						Effect.tryPromise({
							try: () =>
								db.batch(
									replaceStatements(
										table,
										owner,
										rows,
										new Date().toISOString(),
									),
								),
							catch: (cause) =>
								storageError(
									`Failed to replace the kept values of ${owner}`,
									cause,
								),
						}).pipe(Effect.asVoid),
					read: (owners) =>
						owners.length === 0
							? Effect.succeed([])
							: Effect.tryPromise({
									try: async () =>
										(
											await db.all<ValueRow>(
												readSql(table),
												JSON.stringify(owners),
											)
										).map(toKeptRow),
									catch: (cause) =>
										storageError("Failed to read the kept values", cause),
								}),
				}),
			),
		),
		Layer.succeed(
			BatchKeptValues,
			BatchKeptValues.of({
				insert: (rows) =>
					Effect.sync(() =>
						insertStatements(table, rows, new Date().toISOString()),
					),
				replace: (owner, rows) =>
					Effect.sync(() =>
						replaceStatements(table, owner, rows, new Date().toISOString()),
					),
			}),
		),
	);
};
