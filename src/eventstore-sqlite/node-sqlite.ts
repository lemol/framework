import * as fs from "node:fs";
import * as path from "node:path";
import { DatabaseSync, type SQLInputValue } from "node:sqlite";
import {
	bindAggregateIdFormatter,
	makeAggregateIdFormatter,
} from "@lemol/framework/core";
import { Context, Effect, Layer } from "effect";
import { rememberSqliteError } from "../core/diagnostics";
import {
	type BatchStatement,
	type BatchStatementResult,
	SqliteAsyncDatabase,
	type SqliteConnectOptions,
	SqliteDatabase,
} from "./index";

const driverAttempt = <A>(run: () => A): A => {
	try {
		return run();
	} catch (error) {
		throw rememberSqliteError(error);
	}
};

/** `node:sqlite` binds neither; SQLite itself has no boolean either. */
const bind = (params: ReadonlyArray<unknown>): Array<SQLInputValue> =>
	params.map((value) =>
		typeof value === "boolean" ? (value ? 1 : 0) : (value as SQLInputValue),
	);

/**
 * A transaction, or a savepoint inside one that is already open — which is
 * what lets a command bus dispatch from within another dispatch.
 */
const transactionOver = (db: DatabaseSync) => {
	let depth = 0;

	return <A>(fn: () => A, mode: "deferred" | "immediate" = "deferred") =>
		(): A => {
			const savepoint = db.isTransaction ? `framework_${depth}` : undefined;

			db.exec(
				savepoint === undefined
					? mode === "immediate"
						? "BEGIN IMMEDIATE"
						: "BEGIN"
					: `SAVEPOINT ${savepoint}`,
			);
			depth += 1;

			try {
				const result = fn();

				db.exec(savepoint === undefined ? "COMMIT" : `RELEASE ${savepoint}`);

				return result;
			} catch (error) {
				// SQLite ends the transaction by itself after some failures.
				if (db.isTransaction) {
					db.exec(
						savepoint === undefined
							? "ROLLBACK"
							: `ROLLBACK TO ${savepoint}; RELEASE ${savepoint}`,
					);
				}

				throw error;
			} finally {
				depth -= 1;
			}
		};
};

/**
 * Integers are read as `bigint`, for the reason the `bun:sqlite` driver gives:
 * as float64 they would have lost their precision before anyone could object.
 */
const reader = (db: DatabaseSync) => (sql: string) => {
	const statement = db.prepare(sql);

	statement.setReadBigInts(true);

	return statement;
};

export function makeNodeSqliteDatabase(db: DatabaseSync): SqliteDatabase {
	const read = reader(db);

	return {
		all: (sql, ...params) =>
			driverAttempt(() => read(sql).all(...bind(params))),
		get: (sql, ...params) =>
			driverAttempt(() => read(sql).get(...bind(params))),
		run: (sql, ...params) => {
			driverAttempt(() => db.prepare(sql).run(...bind(params)));
		},
		transaction: transactionOver(db),
		exec: (sql) => {
			driverAttempt(() => db.exec(sql));
		},
	};
}

export function makeNodeSqliteAsyncDatabase(
	db: DatabaseSync,
): SqliteAsyncDatabase {
	const read = reader(db);
	const transaction = transactionOver(db);

	return {
		all: async <T = unknown>(sql: string, ...params: ReadonlyArray<unknown>) =>
			driverAttempt(() =>
				read(sql).all(...bind(params)),
			) as ReadonlyArray<unknown> as ReadonlyArray<T>,
		get: async <T = unknown>(sql: string, ...params: ReadonlyArray<unknown>) =>
			driverAttempt(() => read(sql).get(...bind(params))) as T | undefined,
		exec: async (sql) => {
			driverAttempt(() => db.exec(sql));
		},
		batch: async (
			statements: ReadonlyArray<BatchStatement>,
		): Promise<ReadonlyArray<BatchStatementResult>> =>
			driverAttempt(() =>
				transaction(() =>
					statements.map((statement) => ({
						affectedRows: Number(
							db.prepare(statement.sql).run(...bind(statement.params ?? []))
								.changes,
						),
					})),
				)(),
			),
	};
}

/** Opens a database the way `initSqliteDb` of the `bun:sqlite` driver does. */
export function initNodeSqliteDb(config: SqliteConnectOptions): DatabaseSync {
	if (config.dbPath !== ":memory:") {
		const dir = path.dirname(config.dbPath);

		if (!fs.existsSync(dir)) {
			fs.mkdirSync(dir, { recursive: true });
		}
	}

	const db = new DatabaseSync(config.dbPath);

	// First statement on the connection, so every lock-taking statement below
	// waits on contention instead of failing with SQLITE_BUSY.
	db.exec(`PRAGMA busy_timeout = ${config.busyTimeoutMs ?? 10_000};`);

	if (config.dbPath !== ":memory:") {
		db.exec("PRAGMA journal_mode = WAL;");
	}

	for (const sql of config.schemaStatements ?? []) {
		driverAttempt(() => db.exec(sql));
	}

	return db;
}

/**
 * SQLite through `node:sqlite`, which Node and Bun both ship: one connection,
 * offered both ways the stores ask for it, and closed with the layer. The
 * `bun:sqlite` driver exports a `layerSqlite` that takes the same options, so
 * changing drivers is changing the module this is imported from.
 */
export const layerSqlite = (
	options: SqliteConnectOptions,
): Layer.Layer<SqliteDatabase | SqliteAsyncDatabase> => {
	// One policy and one key for the store, made once with the layer: every
	// build of it hashes alike, and both ways of reaching it share them.
	const formatId = makeAggregateIdFormatter(options);

	return Layer.effectContext(
		Effect.map(
			Effect.acquireRelease(
				Effect.sync(() => initNodeSqliteDb(options)),
				(db) => Effect.sync(() => db.close()),
			),
			(db) =>
				Context.make(
					SqliteDatabase,
					bindAggregateIdFormatter(makeNodeSqliteDatabase(db), formatId),
				).pipe(
					Context.add(
						SqliteAsyncDatabase,
						bindAggregateIdFormatter(makeNodeSqliteAsyncDatabase(db), formatId),
					),
				),
		),
	);
};
