import {
	bindAggregateIdFormatter,
	makeAggregateIdFormatter,
} from "@lemol/framework/core";
import { Context, Effect, Layer } from "effect";
import initSqlJs, {
	type BindParams,
	type Database,
	type SqlJsConfig,
	type SqlJsStatic,
	type Statement,
} from "sql.js";
import { rememberSqliteError } from "../core/diagnostics";
import {
	type BatchStatement,
	type BatchStatementResult,
	SqliteAsyncDatabase,
	type SqliteConnectOptions,
	SqliteDatabase,
} from "./index";

/**
 * sql.js fails with SQLite's message and, on the error, the name and the
 * number of SQLite's extended result code: what tells a broken unique
 * constraint from a broken primary key, which read alike. What sql.js refuses
 * by itself, such as a value it cannot bind, it throws as a bare string.
 */
const driverAttempt = <A>(run: () => A): A => {
	try {
		return run();
	} catch (error) {
		throw rememberSqliteError(
			typeof error === "string" ? new Error(error) : error,
		);
	}
};

/**
 * sql.js binds a whole number as a 32-bit integer when it fits and as a float
 * when it does not, so one above 32 bits would reach SQLite as a REAL. A
 * `bigint` binds as a 64-bit integer, which is how every safe integer goes.
 * Booleans it binds as 0 and 1 by itself.
 */
const bind = (params: ReadonlyArray<unknown>): BindParams =>
	params.map((value) =>
		typeof value === "number" && Number.isSafeInteger(value)
			? BigInt(value)
			: value,
	) as unknown as BindParams;

/** `@types/sql.js` 1.16.1 omits the config that asks for `bigint`. */
interface BigIntStatement {
	readonly getAsObject: (
		params: null,
		config: { readonly useBigInt: boolean },
	) => Record<string, unknown>;
}

/**
 * Integers are read as `bigint`, for the reason the `bun:sqlite` driver gives:
 * as float64 they would have lost their precision before anyone could object.
 */
const rowOf = (statement: Statement): Record<string, unknown> =>
	(statement as unknown as BigIntStatement).getAsObject(null, {
		useBigInt: true,
	});

/** A statement lives in the WebAssembly memory until it is freed. */
const reading = <A>(
	db: Database,
	sql: string,
	params: ReadonlyArray<unknown>,
	read: (statement: Statement) => A,
): A =>
	driverAttempt(() => {
		const statement = db.prepare(sql);

		try {
			statement.bind(bind(params));

			return read(statement);
		} finally {
			statement.free();
		}
	});

const allRows = (statement: Statement): ReadonlyArray<unknown> => {
	const rows: Array<unknown> = [];

	while (statement.step()) {
		rows.push(rowOf(statement));
	}

	return rows;
};

const firstRow = (statement: Statement): unknown =>
	statement.step() ? rowOf(statement) : undefined;

/**
 * sql.js cannot say whether a transaction is open, so there is no choosing
 * between `BEGIN` and `SAVEPOINT` as the `node:sqlite` driver does: this is
 * always a savepoint. The outermost one opens the transaction and its release
 * commits it; one inside another is what lets a command bus dispatch from
 * within another dispatch. The mode changes nothing here: the database lives
 * in this process's memory behind one connection, and there is no other
 * writer to take the lock ahead of.
 */
const transactionOver = (db: Database) => {
	let depth = 0;

	return <A>(fn: () => A, _mode?: "deferred" | "immediate") =>
		(): A => {
			const savepoint = `framework_${depth}`;

			db.run(`SAVEPOINT ${savepoint}`);
			depth += 1;

			try {
				const result = fn();

				db.run(`RELEASE ${savepoint}`);

				return result;
			} catch (error) {
				try {
					db.run(`ROLLBACK TO ${savepoint}; RELEASE ${savepoint}`);
				} catch (undo) {
					// SQLite ends the transaction by itself after some failures,
					// and the savepoint went with it.
					if (
						!(
							undo instanceof Error &&
							undo.message.startsWith("no such savepoint")
						)
					) {
						throw undo;
					}
				}

				throw error;
			} finally {
				depth -= 1;
			}
		};
};

export function makeSqlJsDatabase(db: Database): SqliteDatabase {
	return {
		all: (sql, ...params) => reading(db, sql, params, allRows),
		get: (sql, ...params) => reading(db, sql, params, firstRow),
		run: (sql, ...params) => {
			driverAttempt(() => db.run(sql, bind(params)));
		},
		transaction: transactionOver(db),
		exec: (sql) => {
			driverAttempt(() => db.run(sql));
		},
	};
}

export function makeSqlJsAsyncDatabase(db: Database): SqliteAsyncDatabase {
	const transaction = transactionOver(db);

	return {
		all: async <T = unknown>(sql: string, ...params: ReadonlyArray<unknown>) =>
			reading(db, sql, params, allRows) as ReadonlyArray<T>,
		get: async <T = unknown>(sql: string, ...params: ReadonlyArray<unknown>) =>
			reading(db, sql, params, firstRow) as T | undefined,
		exec: async (sql) => {
			driverAttempt(() => db.run(sql));
		},
		batch: async (
			statements: ReadonlyArray<BatchStatement>,
		): Promise<ReadonlyArray<BatchStatementResult>> =>
			driverAttempt(() =>
				transaction(() =>
					statements.map((statement) => {
						db.run(statement.sql, bind(statement.params ?? []));

						return { affectedRows: db.getRowsModified() };
					}),
				)(),
			),
	};
}

/**
 * Opens a database the way `initSqliteDb` of the `bun:sqlite` driver does, on
 * a sql.js that is already loaded. The database is in memory and nowhere
 * else, so a file is refused instead of being opened empty and lost with the
 * process. `busyTimeoutMs` has nothing to wait for behind one connection.
 */
export function initSqlJsDb(
	sqlJs: SqlJsStatic,
	config: SqliteConnectOptions,
): Database {
	if (config.dbPath !== ":memory:") {
		throw new Error(
			`sql.js keeps its database in memory and cannot open ${config.dbPath}: pass ":memory:"`,
		);
	}

	const db = new sqlJs.Database();

	for (const sql of config.schemaStatements ?? []) {
		driverAttempt(() => db.run(sql));
	}

	return db;
}

/** What the other drivers' `layerSqlite` take, and where to find sql.js. */
export interface SqlJsConnectOptions extends SqliteConnectOptions {
	/**
	 * What `initSqlJs` takes, to say where the WebAssembly is: `locateFile` or
	 * `wasmBinary`. Bun and Node find the file beside the package by
	 * themselves; a browser has to be told.
	 */
	readonly sqlJs?: SqlJsConfig | undefined;
}

let standard: Promise<SqlJsStatic> | undefined;

const configured = new WeakMap<SqlJsConfig, Promise<SqlJsStatic>>();

/**
 * One WebAssembly instance for each way of finding it, however many
 * databases are opened on it. A load that failed is tried again.
 */
const loadSqlJs = (config: SqlJsConfig | undefined): Promise<SqlJsStatic> => {
	const known = config === undefined ? standard : configured.get(config);

	if (known !== undefined) return known;

	const loading = initSqlJs(config);

	if (config === undefined) {
		standard = loading;
	} else {
		configured.set(config, loading);
	}

	loading.catch(() => {
		if (config === undefined) {
			standard = undefined;
		} else {
			configured.delete(config);
		}
	});

	return loading;
};

/**
 * SQLite compiled to WebAssembly, through sql.js: a database in memory that
 * runs wherever JavaScript does, a browser included. One connection, offered
 * both ways the stores ask for it, and closed with the layer. The
 * `bun:sqlite` and `node:sqlite` drivers export a `layerSqlite` that takes
 * the same options, so changing drivers is changing the module this is
 * imported from.
 */
export const layerSqlite = (
	options: SqlJsConnectOptions,
): Layer.Layer<SqliteDatabase | SqliteAsyncDatabase> => {
	// One policy and one key for the store, made once with the layer: every
	// build of it hashes alike, and both ways of reaching it share them.
	const formatId = makeAggregateIdFormatter(options);

	return Layer.effectContext(
		Effect.map(
			Effect.acquireRelease(
				Effect.map(
					Effect.promise(() => loadSqlJs(options.sqlJs)),
					(sqlJs) => initSqlJsDb(sqlJs, options),
				),
				(db) => Effect.sync(() => db.close()),
			),
			(db) =>
				Context.make(
					SqliteDatabase,
					bindAggregateIdFormatter(makeSqlJsDatabase(db), formatId),
				).pipe(
					Context.add(
						SqliteAsyncDatabase,
						bindAggregateIdFormatter(makeSqlJsAsyncDatabase(db), formatId),
					),
				),
		),
	);
};
