import {
	type BatchStatement,
	type DataError,
	forgottenStream,
	storageError,
	subjectForgotten,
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
	/** The events table the forgetting marker is read from; `events` by default. */
	readonly eventsTable?: string | undefined;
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

const forgottenMarkerSql = (eventsTable: string): string =>
	`SELECT 1 AS forgotten FROM ${eventsTable} WHERE aggregate_type = '${forgottenStream}' AND aggregate_id = ? AND event_type = 'SubjectForgotten' LIMIT 1`;

/** Whether the subject's forgetting marker is in the log: its rows read as erased. */
const isForgottenSync = (
	db: SqliteDatabase,
	sql: string,
	subject: string,
): boolean => {
	try {
		return db.get(sql, subject) != null;
	} catch {
		// No events table yet: nothing is forgotten.
		return false;
	}
};

const refusedSync = (
	rows: ReadonlyArray<KeptRow>,
	isForgotten: (subject: string) => boolean,
): KeptRow | undefined => rows.find((row) => isForgotten(row.subject));

/** Rows of subjects still alive: a forgotten subject's references read as erased. */
const liveOnlySync = (
	rows: ReadonlyArray<KeptRow>,
	isForgotten: (subject: string) => boolean,
): ReadonlyArray<KeptRow> => rows.filter((row) => !isForgotten(row.subject));

/**
 * `KeptValues` and `SyncKeptValues` over `SqliteDatabase`: rows are written
 * inside the append's transaction, and a load or projector page resolves
 * every reference with one query.
 */
export const layerSqliteKeptValues = (
	options: SqliteKeptValuesOptions = {},
): Layer.Layer<KeptValues | SyncKeptValues, never, SqliteDatabase> => {
	const table = tableOf(options.table ?? DEFAULT_KEPT_VALUES_TABLE);
	const eventsTable = options.eventsTable ?? "events";
	const forgottenSql = forgottenMarkerSql(eventsTable);

	const makeSync = (db: SqliteDatabase): SyncKeptValues => ({
		insert: (rows) => {
			if (rows.length === 0) return;

			// An event of a forgotten subject is refused, as its key would be:
			// its references read as erased.
			const refused = refusedSync(rows, (subject) =>
				isForgottenSync(db, forgottenSql, subject),
			);

			if (refused !== undefined) {
				throw subjectForgotten(
					refused.aggregateType,
					refused.aggregateId,
					refused.owner,
				);
			}

			try {
				runAllSync(db, insertStatements(table, rows, new Date().toISOString()));
			} catch (cause) {
				throw storageError("Failed to write the kept values", cause);
			}
		},
		replace: (owner, rows) => {
			// A snapshot of a forgotten subject keeps no rows: what it would
			// hold reads as erased.
			const live = liveOnlySync(rows, (subject) =>
				isForgottenSync(db, forgottenSql, subject),
			);

			try {
				db.transaction(() => {
					runAllSync(
						db,
						replaceStatements(table, owner, live, new Date().toISOString()),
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
	const forgottenSql = forgottenMarkerSql(options.eventsTable ?? "events");

	const isForgotten = (
		db: SqliteAsyncDatabase,
		subject: string,
	): Effect.Effect<boolean, DataError> =>
		Effect.tryPromise({
			try: () => db.get(forgottenSql, subject),
			catch: (cause) =>
				storageError("Failed to read the forgetting marker", cause),
		}).pipe(Effect.map((row) => row != null));

	const refused = (
		db: SqliteAsyncDatabase,
		rows: ReadonlyArray<KeptRow>,
	): Effect.Effect<KeptRow | undefined, DataError> =>
		Effect.gen(function* () {
			for (const row of rows) {
				if (yield* isForgotten(db, row.subject)) return row;
			}

			return undefined;
		});

	const liveOnly = (
		db: SqliteAsyncDatabase,
		rows: ReadonlyArray<KeptRow>,
	): Effect.Effect<ReadonlyArray<KeptRow>, DataError> =>
		Effect.gen(function* () {
			const live: Array<KeptRow> = [];

			for (const row of rows) {
				if (!(yield* isForgotten(db, row.subject))) live.push(row);
			}

			return live;
		});

	return Layer.merge(
		Layer.effect(
			KeptValues,
			Effect.map(SqliteAsyncDatabase, (db) =>
				KeptValues.of({
					insert: (rows) =>
						rows.length === 0
							? Effect.void
							: Effect.gen(function* () {
									const failed = yield* refused(db, rows);

									if (failed !== undefined) {
										return yield* Effect.fail(
											subjectForgotten(
												failed.aggregateType,
												failed.aggregateId,
												failed.owner,
											),
										);
									}

									yield* Effect.tryPromise({
										try: () =>
											db.batch(
												insertStatements(table, rows, new Date().toISOString()),
											),
										catch: (cause) =>
											storageError("Failed to write the kept values", cause),
									});
								}).pipe(Effect.asVoid),
					replace: (owner, rows) =>
						Effect.gen(function* () {
							const live = yield* liveOnly(db, rows);

							yield* Effect.tryPromise({
								try: () =>
									db.batch(
										replaceStatements(
											table,
											owner,
											live,
											new Date().toISOString(),
										),
									),
								catch: (cause) =>
									storageError(
										`Failed to replace the kept values of ${owner}`,
										cause,
									),
							});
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
		Layer.effect(
			BatchKeptValues,
			Effect.map(SqliteAsyncDatabase, (db) =>
				BatchKeptValues.of({
					insert: (rows) =>
						Effect.gen(function* () {
							const failed = yield* refused(db, rows);

							if (failed !== undefined) {
								return yield* Effect.fail(
									subjectForgotten(
										failed.aggregateType,
										failed.aggregateId,
										failed.owner,
									),
								);
							}

							return insertStatements(table, rows, new Date().toISOString());
						}),
					replace: (owner, rows) =>
						Effect.map(liveOnly(db, rows), (live) =>
							replaceStatements(table, owner, live, new Date().toISOString()),
						),
				}),
			),
		),
	);
};
