import { Database } from "bun:sqlite";
import * as fs from "node:fs";
import * as path from "node:path";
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

/** `@types/bun` 1.3.14 omits `Statement.safeIntegers`, which Bun does implement. */
interface SafeIntegerStatement {
	readonly safeIntegers: (enable: boolean) => {
		readonly all: (...params: ReadonlyArray<unknown>) => ReadonlyArray<unknown>;
		readonly get: (...params: ReadonlyArray<unknown>) => unknown;
	};
}

export function makeBunSqliteDatabase(db: Database): SqliteDatabase {
	/**
	 * Money is stored as `bigint` minor units. Without `safeIntegers` the driver
	 * returns float64 `number`s, so precision is already gone by the time any
	 * `BigInt(...)` conversion runs — the read model would silently undo the
	 * reason the domain uses `bigint` at all.
	 */
	const read = (sql: string) =>
		(db.prepare(sql) as unknown as SafeIntegerStatement).safeIntegers(true);

	return {
		all: (sql: string, ...params: ReadonlyArray<unknown>) => {
			return driverAttempt(() => read(sql).all(...params));
		},
		get: (sql: string, ...params: ReadonlyArray<unknown>) => {
			return driverAttempt(() => read(sql).get(...params));
		},
		run: (sql: string, ...params: ReadonlyArray<unknown>) => {
			driverAttempt(() =>
				db.prepare(sql).run(...(params as ReadonlyArray<never>)),
			);
		},
		transaction: <A>(
			fn: () => A,
			mode: "deferred" | "immediate" = "deferred",
		) => {
			const transaction = db.transaction(fn);

			return mode === "immediate" ? transaction.immediate : transaction;
		},
		exec: (sql: string) => {
			driverAttempt(() => db.exec(sql));
		},
	};
}

export function makeBunSqliteAsyncDatabase(db: Database): SqliteAsyncDatabase {
	const read = (sql: string) =>
		(db.prepare(sql) as unknown as SafeIntegerStatement).safeIntegers(true);

	return {
		all: async <T = unknown>(sql: string, ...params: ReadonlyArray<unknown>) =>
			driverAttempt(() => read(sql).all(...params)) as ReadonlyArray<T>,
		get: async <T = unknown>(sql: string, ...params: ReadonlyArray<unknown>) =>
			// `bun:sqlite` answers a missing row with `null`.
			(driverAttempt(() => read(sql).get(...params)) ?? undefined) as
				| T
				| undefined,
		exec: async (sql) => {
			driverAttempt(() => db.exec(sql));
		},
		batch: async (
			statements: ReadonlyArray<BatchStatement>,
		): Promise<ReadonlyArray<BatchStatementResult>> => {
			const run = db.transaction((items: ReadonlyArray<BatchStatement>) =>
				items.map((stmt) => ({
					affectedRows: db
						.prepare(stmt.sql)
						.run(...((stmt.params ?? []) as ReadonlyArray<never>)).changes,
				})),
			);

			return driverAttempt(() => run(statements));
		},
	};
}

export function initSqliteDb(config: SqliteConnectOptions): Database {
	if (config.dbPath !== ":memory:") {
		const dir = path.dirname(config.dbPath);

		if (!fs.existsSync(dir)) {
			fs.mkdirSync(dir, { recursive: true });
		}
	}

	const db = new Database(config.dbPath);

	// First statement on the connection, so every lock-taking statement below
	// waits on contention instead of failing with SQLITE_BUSY
	// ("database is locked").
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
 * SQLite through `bun:sqlite`: one connection, offered both ways the stores
 * ask for it, and closed with the layer. The `node:sqlite` driver exports a
 * `layerSqlite` that takes the same options, so changing drivers is changing
 * the module this is imported from.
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
				Effect.sync(() => initSqliteDb(options)),
				(db) => Effect.sync(() => db.close()),
			),
			(db) =>
				Context.make(
					SqliteDatabase,
					bindAggregateIdFormatter(makeBunSqliteDatabase(db), formatId),
				).pipe(
					Context.add(
						SqliteAsyncDatabase,
						bindAggregateIdFormatter(makeBunSqliteAsyncDatabase(db), formatId),
					),
				),
		),
	);
};
