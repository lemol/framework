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
	eventsTable: string,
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

	// Each insert lands only while no forget marker for its subject stands:
	// a forget committing between the marker read and this batch skips the
	// row instead of writing a value a load would read back.
	const upserts: ReadonlyArray<BatchStatement> = rows.map((row) => ({
		sql: `INSERT INTO ${table} (owner, subject, aggregate_type, aggregate_id, fields, written_at)
			SELECT ?, ?, ?, ?, ?, ? WHERE NOT EXISTS (SELECT 1 FROM ${eventsTable} WHERE ${markerCondition} LIMIT 1)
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
			row.subject,
		],
	}));

	return [remove, ...upserts];
};

/**
 * One row per subject, failing the batch when its forgetting marker stands:
 * a forget committing between the encode and the batch refuses the append
 * whole instead of landing rows a load would read back.
 */
const guardStatements = (
	table: string,
	eventsTable: string,
	subjects: ReadonlyArray<string>,
): ReadonlyArray<BatchStatement> =>
	subjects.map((subject) => ({
		sql: `INSERT INTO ${table} (owner, subject, aggregate_type, aggregate_id, fields, written_at)
			SELECT NULL, NULL, NULL, NULL, NULL, NULL WHERE EXISTS (SELECT 1 FROM ${eventsTable} WHERE ${markerCondition} LIMIT 1)`,
		params: [subject],
	}));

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

const markerCondition = `aggregate_type = '${forgottenStream}' AND aggregate_id = ? AND event_type = 'SubjectForgotten'`;

const forgottenMarkerSql = (eventsTable: string): string =>
	`SELECT 1 AS forgotten FROM ${eventsTable} WHERE ${markerCondition} LIMIT 1`;

/** Whether the subject's forgetting marker is in the log: its rows read as erased. */
const isForgottenSync = (
	db: SqliteDatabase,
	sql: string,
	subject: string,
): boolean => {
	try {
		return db.get(sql, subject) != null;
	} catch (cause) {
		// No events table yet: nothing is forgotten. Any other failure — a
		// wrong table, a missing column — fails closed instead of leaving
		// the refusal off.
		if (cause instanceof Error && /no such table/i.test(cause.message)) {
			return false;
		}

		throw storageError("Failed to read the forgetting marker", cause);
	}
};

/** Each subject once, in row order: one marker read per subject, not per row. */
const distinctSubjects = (
	rows: ReadonlyArray<KeptRow>,
): ReadonlyArray<string> => [...new Set(rows.map((row) => row.subject))];

const refusedSync = (
	rows: ReadonlyArray<KeptRow>,
	isForgotten: (subject: string) => boolean,
): KeptRow | undefined => {
	for (const subject of distinctSubjects(rows)) {
		if (isForgotten(subject)) {
			return rows.find((row) => row.subject === subject);
		}
	}

	return undefined;
};

/** Rows of subjects still alive: a forgotten subject's references read as erased. */
const liveOnlySync = (
	rows: ReadonlyArray<KeptRow>,
	isForgotten: (subject: string) => boolean,
): ReadonlyArray<KeptRow> => {
	const forgotten = new Set<string>();

	for (const subject of distinctSubjects(rows)) {
		if (isForgotten(subject)) forgotten.add(subject);
	}

	return rows.filter((row) => !forgotten.has(row.subject));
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
	const eventsTable = tableOf(options.eventsTable ?? "events");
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
						replaceStatements(
							table,
							eventsTable,
							owner,
							live,
							new Date().toISOString(),
						),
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
	const eventsTable = tableOf(options.eventsTable ?? "events");
	const forgottenSql = forgottenMarkerSql(eventsTable);

	const isForgotten = (
		db: SqliteAsyncDatabase,
		subject: string,
	): Effect.Effect<boolean, DataError> =>
		Effect.tryPromise({
			try: () => db.get(forgottenSql, subject),
			catch: (cause) =>
				storageError("Failed to read the forgetting marker", cause),
		}).pipe(Effect.map((row) => row != null));

	// Each subject once, in row order: one marker read per subject, not per row.
	const refused = (
		db: SqliteAsyncDatabase,
		rows: ReadonlyArray<KeptRow>,
	): Effect.Effect<KeptRow | undefined, DataError> =>
		Effect.gen(function* () {
			for (const subject of distinctSubjects(rows)) {
				if (yield* isForgotten(db, subject)) {
					return rows.find((row) => row.subject === subject);
				}
			}

			return undefined;
		});

	const liveOnly = (
		db: SqliteAsyncDatabase,
		rows: ReadonlyArray<KeptRow>,
	): Effect.Effect<ReadonlyArray<KeptRow>, DataError> =>
		Effect.gen(function* () {
			const forgotten = new Set<string>();

			for (const subject of distinctSubjects(rows)) {
				if (yield* isForgotten(db, subject)) forgotten.add(subject);
			}

			return rows.filter((row) => !forgotten.has(row.subject));
		});

	const failedOf = (row: KeptRow): DataError =>
		subjectForgotten(row.aggregateType, row.aggregateId, row.owner);

	const makeBatch = (db: SqliteAsyncDatabase) => ({
		/**
		 * Guards, then rows: the batch carries the marker check, once per
		 * subject, so a live append pays no round trip for it. A forget
		 * committing before the batch fails it instead of landing rows.
		 */
		insert: (
			rows: ReadonlyArray<KeptRow>,
			guarded: Set<string> = new Set(),
		) => {
			const fresh = distinctSubjects(rows).filter((subject) => {
				if (guarded.has(subject)) return false;

				guarded.add(subject);

				return true;
			});

			return Effect.succeed([
				...guardStatements(table, eventsTable, fresh),
				...insertStatements(table, rows, new Date().toISOString()),
			]);
		},
		replace: (owner: string, rows: ReadonlyArray<KeptRow>) =>
			Effect.map(liveOnly(db, rows), (live) =>
				replaceStatements(
					table,
					eventsTable,
					owner,
					live,
					new Date().toISOString(),
				),
			),
		/**
		 * After a refused batch, says whether a forget marker explains it.
		 * Succeeds when it does not, so the batch failure stands.
		 */
		recheck: (rows: ReadonlyArray<KeptRow>) =>
			Effect.gen(function* () {
				const failed = yield* refused(db, rows);

				if (failed !== undefined) return yield* Effect.fail(failedOf(failed));
			}).pipe(Effect.asVoid),
	});

	return Layer.merge(
		Layer.effect(
			KeptValues,
			Effect.map(SqliteAsyncDatabase, (db) => {
				const batch = makeBatch(db);

				// The batch's own commit: the guards fail it when a forget
				// lands first, and the recheck says so precisely.
				const commit = (
					statements: ReadonlyArray<BatchStatement>,
					rows: ReadonlyArray<KeptRow>,
				) =>
					Effect.tryPromise({
						try: () => db.batch(statements),
						catch: (cause) => cause,
					}).pipe(
						Effect.catch((cause) =>
							Effect.flatMap(batch.recheck(rows), () =>
								Effect.fail(
									storageError("Failed to write the kept values", cause),
								),
							),
						),
					);

				return KeptValues.of({
					insert: (rows) =>
						rows.length === 0
							? Effect.void
							: Effect.flatMap(batch.insert(rows), (statements) =>
									commit(statements, rows),
								).pipe(Effect.asVoid),
					replace: (owner, rows) =>
						Effect.flatMap(batch.replace(owner, rows), (statements) =>
							Effect.tryPromise({
								try: () => db.batch(statements),
								catch: (cause) =>
									storageError(
										`Failed to replace the kept values of ${owner}`,
										cause,
									),
							}),
						).pipe(Effect.asVoid),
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
				});
			}),
		),
		Layer.effect(
			BatchKeptValues,
			Effect.map(SqliteAsyncDatabase, (db) =>
				BatchKeptValues.of(makeBatch(db)),
			),
		),
	);
};
