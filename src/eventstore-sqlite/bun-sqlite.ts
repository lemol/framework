import { Database } from "bun:sqlite";
import * as fs from "node:fs";
import * as path from "node:path";
import type {
	BatchStatement,
	BatchStatementResult,
	SqliteAsyncDatabase,
	SqliteDatabase,
} from "./index";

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
			return read(sql).all(...params);
		},
		get: (sql: string, ...params: ReadonlyArray<unknown>) => {
			return read(sql).get(...params);
		},
		run: (sql: string, ...params: ReadonlyArray<unknown>) => {
			db.prepare(sql).run(...(params as ReadonlyArray<never>));
		},
		transaction: <A>(fn: () => A) => {
			return db.transaction(fn);
		},
		exec: (sql: string) => {
			db.exec(sql);
		},
	};
}

export function makeBunSqliteAsyncDatabase(db: Database): SqliteAsyncDatabase {
	const read = (sql: string) =>
		(db.prepare(sql) as unknown as SafeIntegerStatement).safeIntegers(true);

	return {
		all: async <T = unknown>(sql: string, ...params: ReadonlyArray<unknown>) =>
			read(sql).all(...params) as ReadonlyArray<T>,
		get: async <T = unknown>(sql: string, ...params: ReadonlyArray<unknown>) =>
			read(sql).get(...params) as T | undefined,
		exec: async (sql) => {
			db.exec(sql);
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

			return run(statements);
		},
	};
}

export function initSqliteDb(config: {
	readonly dbPath: string;
	readonly schemaStatements: ReadonlyArray<string>;
	readonly busyTimeoutMs?: number;
}): Database {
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

	for (const sql of config.schemaStatements) {
		db.exec(sql);
	}

	return db;
}
