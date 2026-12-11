import {
	type AccessWhat,
	type DataError,
	markAccessLog,
	type ReadKind,
	storageError,
} from "@lemol/framework/core";
import {
	SqliteAsyncDatabase,
	SqliteDatabase,
} from "@lemol/framework/eventstore-sqlite";
import {
	type AccessLog,
	type AccessLogOptions,
	type AccessQuery,
	type AccessRecord,
	AccessSink,
	layerAccessLog,
} from "@lemol/framework/privacy";
import { Effect, Layer } from "effect";
import { tableOf } from "./schema";

/**
 * The access record on SQLite: who read a subject's protected data, when
 * and why, in a table beside the events, in the same file.
 *
 * @module privacy-sqlite/access
 */

export interface SqliteSubjectAccessOptions {
	/** The access table; `subject_access` by default. */
	readonly table?: string | undefined;
}

const DEFAULT_TABLE = "subject_access";

/**
 * The access table, append-only: triggers refuse every `UPDATE` and
 * `DELETE`, so a record, once written, stays. Nothing prunes it; an
 * operator who must drops the triggers, deletes, and makes them again.
 *
 * It holds ids and codes, and names a subject only by its id: forgetting the
 * subject destroys their key and leaves this table, which is evidence.
 * `at` is epoch millis, so a range reads in order whatever the text.
 */
export const makeSqliteSubjectAccessTableSql = (
	table: string = DEFAULT_TABLE,
): ReadonlyArray<string> => {
	const quoted = tableOf(table);

	return [
		`CREATE TABLE IF NOT EXISTS ${quoted} (
 seq INTEGER PRIMARY KEY AUTOINCREMENT, id TEXT NOT NULL UNIQUE, subject TEXT NOT NULL,
 actor TEXT, purpose TEXT, emergency INTEGER NOT NULL, what TEXT NOT NULL, at INTEGER NOT NULL,
 instance TEXT NOT NULL, kind TEXT NOT NULL)`,
		`CREATE INDEX IF NOT EXISTS ${tableOf(`${table}_by_subject`)} ON ${quoted} (subject, at)`,
		`CREATE INDEX IF NOT EXISTS ${tableOf(`${table}_by_actor`)} ON ${quoted} (actor, at)`,
		`CREATE INDEX IF NOT EXISTS ${tableOf(`${table}_emergency`)} ON ${quoted} (at) WHERE emergency = 1`,
		`CREATE TRIGGER IF NOT EXISTS ${tableOf(`${table}_no_update`)} BEFORE UPDATE ON ${quoted} BEGIN SELECT RAISE(ABORT, 'The access record is append-only'); END`,
		`CREATE TRIGGER IF NOT EXISTS ${tableOf(`${table}_no_delete`)} BEFORE DELETE ON ${quoted} BEGIN SELECT RAISE(ABORT, 'The access record is append-only'); END`,
	];
};

/** Creates the access table if it is missing. Safe to run on every start. */
export const installSqliteSubjectAccess = (
	options: SqliteSubjectAccessOptions = {},
): Effect.Effect<void, DataError, SqliteDatabase> =>
	Effect.flatMap(SqliteDatabase, (db) =>
		Effect.try({
			try: () => {
				for (const statement of makeSqliteSubjectAccessTableSql(
					options.table,
				)) {
					db.exec(statement);
				}
			},
			catch: (error) =>
				storageError("Failed to install the access record", error),
		}),
	);

/** `installSqliteSubjectAccess`, on an asynchronous SQLite: D1 among them. */
export const installSqliteAsyncSubjectAccess = (
	options: SqliteSubjectAccessOptions = {},
): Effect.Effect<void, DataError, SqliteAsyncDatabase> =>
	Effect.flatMap(SqliteAsyncDatabase, (db) =>
		Effect.tryPromise({
			try: async () => {
				for (const statement of makeSqliteSubjectAccessTableSql(
					options.table,
				)) {
					await db.exec(statement);
				}
			},
			catch: (error) =>
				storageError("Failed to install the access record", error),
		}),
	);

interface AccessRow {
	readonly id: string;
	readonly subject: string;
	readonly actor: string | null;
	readonly purpose: string | null;
	readonly emergency: number | bigint;
	readonly what: string;
	readonly at: number | bigint;
	readonly instance: string;
	readonly kind: string;
}

const toRecord = (row: AccessRow): AccessRecord => ({
	id: row.id,
	subject: row.subject,
	actor: row.actor,
	purpose: row.purpose,
	emergency: Number(row.emergency) === 1,
	what: JSON.parse(row.what) as AccessWhat,
	at: new Date(Number(row.at)).toISOString(),
	instance: row.instance,
	kind: row.kind as ReadKind,
});

const insertSql = (table: string): string =>
	`INSERT INTO ${tableOf(table)} (id, subject, actor, purpose, emergency, what, at, instance, kind) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`;

const paramsOf = (record: AccessRecord): ReadonlyArray<unknown> => [
	record.id,
	record.subject,
	record.actor,
	record.purpose,
	record.emergency ? 1 : 0,
	JSON.stringify(record.what),
	Date.parse(record.at),
	record.instance,
	record.kind,
];

const selectOf = (
	table: string,
	query: AccessQuery,
): { readonly sql: string; readonly params: ReadonlyArray<unknown> } => {
	const conditions: Array<string> = [];
	const params: Array<unknown> = [];

	if (query.subject !== undefined) {
		conditions.push("subject = ?");
		params.push(query.subject);
	}

	if (query.actor !== undefined) {
		conditions.push("actor = ?");
		params.push(query.actor);
	}

	if (query.purposes !== undefined) {
		conditions.push(
			query.purposes.length === 0
				? "0"
				: `purpose IN (${query.purposes.map(() => "?").join(", ")})`,
		);
		params.push(...query.purposes);
	}

	if (query.fromMillis !== undefined) {
		conditions.push("at >= ?");
		params.push(query.fromMillis);
	}

	if (query.toMillis !== undefined) {
		conditions.push("at < ?");
		params.push(query.toMillis);
	}

	if (query.emergency !== undefined) {
		conditions.push("emergency = ?");
		params.push(query.emergency ? 1 : 0);
	}

	return {
		sql: `SELECT id, subject, actor, purpose, emergency, what, at, instance, kind FROM ${tableOf(table)}${conditions.length === 0 ? "" : ` WHERE ${conditions.join(" AND ")}`} ORDER BY seq`,
		params,
	};
};

const recordsOf = (
	rows: ReadonlyArray<AccessRow>,
): Effect.Effect<ReadonlyArray<AccessRecord>, DataError> =>
	Effect.try({
		try: () => rows.map(toRecord),
		catch: (error) => storageError("Failed to read the access record", error),
	});

/**
 * The access table as a sink, on a synchronous SQLite. It writes
 * synchronously, so a synchronous load records inside its own transaction.
 */
export const makeSqliteAccessSink = Effect.fnUntraced(function* (
	options: SqliteSubjectAccessOptions = {},
) {
	const db = yield* SqliteDatabase;

	markAccessLog(db);

	const table = options.table ?? DEFAULT_TABLE;
	const insert = insertSql(table);

	return AccessSink.of({
		append: (records) =>
			Effect.try({
				try: () => {
					for (const record of records) db.run(insert, ...paramsOf(record));
				},
				catch: (error) =>
					storageError("Failed to record a read of protected data", error),
			}),
		read: (query) => {
			const select = selectOf(table, query);

			return Effect.try({
				try: () =>
					db.all(select.sql, ...select.params) as ReadonlyArray<AccessRow>,
				catch: (error) =>
					storageError("Failed to read the access record", error),
			}).pipe(Effect.flatMap(recordsOf));
		},
	});
});

/**
 * The access table as a sink, on an asynchronous SQLite. A read there holds
 * no transaction, so a record is written in a batch of its own before the
 * read hands anything back.
 */
export const makeSqliteAsyncAccessSink = Effect.fnUntraced(function* (
	options: SqliteSubjectAccessOptions = {},
) {
	const db = yield* SqliteAsyncDatabase;

	markAccessLog(db);

	const table = options.table ?? DEFAULT_TABLE;
	const insert = insertSql(table);

	return AccessSink.of({
		append: (records) =>
			Effect.tryPromise({
				try: () =>
					db.batch(
						records.map((record) => ({
							sql: insert,
							params: paramsOf(record),
						})),
					),
				catch: (error) =>
					storageError("Failed to record a read of protected data", error),
			}).pipe(Effect.asVoid),
		read: (query) => {
			const select = selectOf(table, query);

			return Effect.tryPromise({
				try: () => db.all<AccessRow>(select.sql, ...select.params),
				catch: (error) =>
					storageError("Failed to read the access record", error),
			}).pipe(Effect.flatMap(recordsOf));
		},
	});
});

export interface SqliteAccessLogOptions
	extends AccessLogOptions, SqliteSubjectAccessOptions {}

/** The access log over the access table of a synchronous SQLite. */
export const layerSqliteAccessLog = (
	options: SqliteAccessLogOptions = {},
): Layer.Layer<AccessLog, never, SqliteDatabase> =>
	layerAccessLog(options).pipe(
		Layer.provide(Layer.effect(AccessSink, makeSqliteAccessSink(options))),
	);

/** The access log over the access table of an asynchronous SQLite. */
export const layerSqliteAsyncAccessLog = (
	options: SqliteAccessLogOptions = {},
): Layer.Layer<AccessLog, never, SqliteAsyncDatabase> =>
	layerAccessLog(options).pipe(
		Layer.provide(Layer.effect(AccessSink, makeSqliteAsyncAccessSink(options))),
	);
