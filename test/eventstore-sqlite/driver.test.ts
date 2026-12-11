import {
	afterAll,
	afterEach,
	beforeEach,
	describe,
	expect,
	it,
} from "bun:test";
import { unlinkSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import {
	layerLibsql,
	makeLibsqlEventStoreSchemaSql,
} from "@lemol/framework/eventstore-libsql";
import {
	SQLiteEventStoreReader,
	SQLiteRepository,
	SqliteAsyncDatabase,
	SqliteDatabase,
	makeEventsTableSql,
	makeSqliteTombstonesTableSql,
	runSqliteTransaction,
	sqliteUniqueViolation,
	uniqueConstraintOf,
} from "@lemol/framework/eventstore-sqlite";
import { layerSqlite as layerSqlJs } from "@lemol/framework/eventstore-sqlite/sql-js";
import { Effect, Result } from "effect";
import {
	type Counter,
	type CounterEvent,
	counted,
	counterConfig,
	metadata,
} from "../support/counter";
import {
	closeDurableObject,
	openDurableObject,
} from "../support/durable-object";
import {
	type SqliteHandle,
	openLibsql,
	sqliteDrivers,
} from "../support/sqlite";

describe.each(sqliteDrivers)("SQLite through %s", (_name, open, layer) => {
	let handle: SqliteHandle;

	beforeEach(() => {
		handle = open();
		handle.db.exec(
			"CREATE TABLE things (id INTEGER PRIMARY KEY, name TEXT UNIQUE, n INTEGER, flag INTEGER)",
		);
		handle.db.exec(makeEventsTableSql());
		handle.db.exec(makeSqliteTombstonesTableSql());
	});

	afterEach(() => handle.close());

	const caught = (run: () => unknown): unknown => {
		try {
			run();
		} catch (error) {
			return error;
		}

		return undefined;
	};

	it("reads integers exactly, as bigint", () => {
		handle.db.run(
			"INSERT INTO things (id, name, n, flag) VALUES (?, ?, ?, ?)",
			1,
			"big",
			9007199254740993n,
			true,
		);

		expect(handle.db.get("SELECT * FROM things WHERE id = ?", 1)).toEqual({
			id: 1n,
			name: "big",
			n: 9007199254740993n,
			flag: 1n,
		});
		expect(handle.db.all("SELECT n FROM things")).toEqual([
			{ n: 9007199254740993n },
		]);
		expect(handle.db.get("SELECT * FROM things WHERE id = 2")).toBeFalsy();
	});

	it("says which unique constraint a statement broke", () => {
		handle.db.run("INSERT INTO things (id, name) VALUES (1, 'one')");

		const unique = caught(() =>
			handle.db.run("INSERT INTO things (id, name) VALUES (2, 'one')"),
		);

		const primaryKey = caught(() =>
			handle.db.run("INSERT INTO things (id, name) VALUES (1, 'other')"),
		);

		expect(uniqueConstraintOf(unique)).toBe("things.name");
		// A primary key is not what the stores mean by a unique constraint.
		expect(primaryKey).toBeDefined();
		expect(uniqueConstraintOf(primaryKey)).toBeUndefined();
		expect(uniqueConstraintOf(sqliteUniqueViolation("t.a, t.b", null))).toBe(
			"t.a, t.b",
		);
	});

	it("undoes a transaction that fails, and only the savepoint of a nested one", () => {
		const outcome = runSqliteTransaction(handle.db, () => {
			handle.db.run("INSERT INTO things (id, name) VALUES (1, 'kept')");

			const inner = runSqliteTransaction(handle.db, () => {
				handle.db.run("INSERT INTO things (id, name) VALUES (2, 'inner')");

				return Result.fail("undo the savepoint" as const);
			});

			expect(Result.isFailure(inner)).toBe(true);

			return Result.succeed("done" as const);
		});

		const lost = runSqliteTransaction(handle.db, () => {
			handle.db.run("INSERT INTO things (id, name) VALUES (3, 'lost')");

			return Result.fail("undo it all" as const);
		});

		const thrown = runSqliteTransaction(handle.db, () => {
			handle.db.run("INSERT INTO things (id, name) VALUES (4, 'four')");
			handle.db.run("INSERT INTO things (id, name) VALUES (5, 'four')");

			return Result.succeed("unreachable" as const);
		});

		expect(Result.isSuccess(outcome)).toBe(true);
		expect(Result.isFailure(lost)).toBe(true);
		expect(Result.isFailure(thrown) && thrown.failure).toMatchObject({
			_tag: "ConstraintViolation",
		});
		expect(handle.db.all("SELECT name FROM things ORDER BY id")).toEqual([
			{ name: "kept" },
		]);
	});

	it("commits a batch whole or not at all", async () => {
		const results = await handle.asyncDb.batch([
			{ sql: "INSERT INTO things (id, name) VALUES (?, ?)", params: [1, "a"] },
			{ sql: "UPDATE things SET n = 1 WHERE name = ?", params: ["nobody"] },
		]);

		expect(results.map((result) => result.affectedRows)).toEqual([1, 0]);

		const failure = await handle.asyncDb
			.batch([
				{ sql: "INSERT INTO things (id, name) VALUES (2, 'b')" },
				{ sql: "INSERT INTO things (id, name) VALUES (3, 'a')" },
			])
			.catch((error: unknown) => error);

		expect(uniqueConstraintOf(failure)).toBe("things.name");
		expect(
			await handle.asyncDb.all("SELECT name FROM things ORDER BY id"),
		).toEqual([{ name: "a" }]);
		expect(await handle.asyncDb.get("SELECT 1 AS n WHERE 1 = 0")).toBeFalsy();
	});

	it("runs the event store, whichever driver is underneath", () => {
		const repository = new SQLiteRepository<string, Counter, CounterEvent>(
			handle.db,
			{ ...counterConfig, tableName: "events" },
		);

		const saved = repository.save(
			"c1",
			0,
			[counted("c1", 2n), counted("c1", 2n ** 60n)],
			metadata,
		);

		const stale = repository.save("c1", 0, [counted("c1", 1n)], metadata);
		const loaded = Result.getOrThrow(repository.load("c1"));

		expect(Result.isSuccess(saved)).toBe(true);
		expect(Result.isFailure(stale) && stale.failure._tag).toBe(
			"ConcurrencyConflict",
		);
		expect(loaded.state.total).toBe(2n + 2n ** 60n);
		expect(loaded.version).toBe(2);
		expect(
			Result.getOrThrow(new SQLiteEventStoreReader(handle.db).readAll(0)).map(
				(event) => event.globalSeq,
			),
		).toEqual([1, 2]);
	});

	it("offers one connection both ways through its layer", async () => {
		const seen = await Effect.runPromise(
			Effect.gen(function* () {
				const db = yield* SqliteDatabase;
				const asyncDb = yield* SqliteAsyncDatabase;

				db.run("INSERT INTO notes (body) VALUES (?)", "written synchronously");

				return yield* Effect.promise(() =>
					asyncDb.all("SELECT body FROM notes"),
				);
			}).pipe(
				Effect.provide(
					layer({
						dbPath: ":memory:",
						schemaStatements: ["CREATE TABLE notes (body TEXT)"],
					}),
				),
			),
		);

		expect(seen).toEqual([{ body: "written synchronously" }]);
	});
});

describe("SQLite through sql.js, where it differs", () => {
	it("binds a whole number above 32 bits as an integer, not as a float", async () => {
		const row = await Effect.runPromise(
			Effect.map(Effect.service(SqliteDatabase), (db) =>
				db.get(
					"SELECT typeof(?) AS wide, ? AS value, typeof(?) AS narrow, typeof(?) AS half",
					2 ** 40,
					2 ** 40,
					7,
					1.5,
				),
			).pipe(Effect.provide(layerSqlJs({ dbPath: ":memory:" }))),
		);

		expect(row).toEqual({
			wide: "integer",
			value: 2n ** 40n,
			narrow: "integer",
			half: "real",
		});
	});

	it("refuses a file, which it would open empty and lose", async () => {
		const failure = await Effect.runPromise(
			Effect.service(SqliteDatabase).pipe(
				Effect.provide(layerSqlJs({ dbPath: "app.db" })),
			),
		).catch((error: unknown) => error);

		expect(String(failure)).toContain("keeps its database in memory");
	});

	it("says what it could not bind as an error, not as a string", () => {
		const [, open] = sqliteDrivers.find(([name]) => name === "sql.js") ?? [];
		const handle = open?.();

		try {
			handle?.db.exec("CREATE TABLE things (name TEXT)");

			let failure: unknown;

			try {
				handle?.db.run("INSERT INTO things (name) VALUES (?)", undefined);
			} catch (error) {
				failure = error;
			}

			expect(failure).toBeInstanceOf(Error);
			expect(handle?.db.all("SELECT name FROM things")).toEqual([]);
		} finally {
			handle?.close();
		}
	});
});

describe("SQLite through Cloudflare Durable Object", () => {
	afterAll(() => closeDurableObject());

	it("binds safe integers and refuses ones DO SQLite would round", async () => {
		const handle = await openDurableObject();
		const result = await handle.call<{
			readonly row: unknown;
			readonly all: ReadonlyArray<unknown>;
			readonly missing: unknown;
			readonly refusedHighName: string;
			readonly refusedHighNumberName: string;
			readonly refusedReadPosSyncGet: string;
		}>("/check/integers");

		expect(result.row).toEqual({
			id: 1,
			name: "fits",
			n: Number.MAX_SAFE_INTEGER,
			flag: 1,
			ratio: 1.5,
		});
		expect(result.all).toEqual([
			{ n: Number.MAX_SAFE_INTEGER },
			{ n: Number.MIN_SAFE_INTEGER },
		]);
		expect(result.missing).toBeNull();
		expect(result.refusedHighName).toBe("RangeError");
		expect(result.refusedHighNumberName).toBe("RangeError");
		expect(result.refusedReadPosSyncGet).toBe("RangeError");
	});

	it("says which unique constraint a statement broke", async () => {
		const handle = await openDurableObject();
		const result = await handle.call<{
			readonly uniqueConstraint: string | null;
			readonly primaryKeyIsError: boolean;
			readonly primaryKeyConstraint: string | null;
			readonly missingTableIsError: boolean;
			readonly missingTableConstraint: string | null;
			readonly trickyColumnConstraint: string | null;
			readonly compoundConstraint: string | null;
			readonly helperConstraint: string | null;
		}>("/check/constraints");

		expect(result.uniqueConstraint).toBe("things.name");
		expect(result.primaryKeyIsError).toBe(true);
		expect(result.primaryKeyConstraint).toBeNull();
		expect(result.missingTableIsError).toBe(true);
		expect(result.missingTableConstraint).toBeNull();
		expect(result.trickyColumnConstraint).toBe(
			"edge.SQLITE_CONSTRAINT_PRIMARYKEY",
		);
		expect(result.compoundConstraint).toBe("pair.a, pair.b");
		expect(result.helperConstraint).toBe("t.a, t.b");
	});

	it("undoes a transaction that fails, and only the savepoint of a nested one", async () => {
		const handle = await openDurableObject();
		const result = await handle.call<{
			readonly outcomeOk: boolean;
			readonly lostFailed: boolean;
			readonly thrownTag: string | null;
			readonly rows: ReadonlyArray<unknown>;
		}>("/check/transactions");

		expect(result.outcomeOk).toBe(true);
		expect(result.lostFailed).toBe(true);
		expect(result.thrownTag).toBe("ConstraintViolation");
		expect(result.rows).toEqual([{ name: "kept" }]);
	});

	it("commits a batch whole or not at all", async () => {
		const handle = await openDurableObject();

		await handle.asyncDb.exec(
			"CREATE TABLE things (id INTEGER PRIMARY KEY, name TEXT UNIQUE, n INTEGER, flag INTEGER)",
		);

		const results = await handle.asyncDb.batch([
			{ sql: "INSERT INTO things (id, name) VALUES (?, ?)", params: [1, "a"] },
			{ sql: "UPDATE things SET n = 1 WHERE name = ?", params: ["nobody"] },
		]);

		expect(results.map((result) => result.affectedRows)).toEqual([1, 0]);

		const failure = await handle.asyncDb
			.batch([
				{ sql: "INSERT INTO things (id, name) VALUES (2, 'b')" },
				{ sql: "INSERT INTO things (id, name) VALUES (3, 'a')" },
			])
			.catch((error: unknown) => error);

		expect(uniqueConstraintOf(failure)).toBe("things.name");
		expect(
			await handle.asyncDb.all("SELECT name FROM things ORDER BY id"),
		).toEqual([{ name: "a" }]);
		expect(await handle.asyncDb.get("SELECT 1 AS n WHERE 1 = 0")).toBeFalsy();
	});

	it("runs the event store inside a Durable Object", async () => {
		const handle = await openDurableObject();
		const result = await handle.call<{
			readonly savedOk: boolean;
			readonly staleTag: string | null;
			readonly total: string;
			readonly version: number;
			readonly seqs: ReadonlyArray<number>;
		}>("/check/repository");

		expect(result.savedOk).toBe(true);
		expect(result.staleTag).toBe("ConcurrencyConflict");
		expect(result.total).toBe((2n + 2n ** 60n).toString());
		expect(result.version).toBe(2);
		expect(result.seqs).toEqual([1, 2]);
	});

	it("offers one storage both ways through its layer", async () => {
		const handle = await openDurableObject();
		const result = await handle.call<{
			readonly seen: ReadonlyArray<unknown>;
		}>("/check/layer");

		expect(result.seen).toEqual([{ body: "written synchronously" }]);
	});
});

describe("libSQL as SqliteAsyncDatabase", () => {
	it("commits a batch whole or not at all, beside the other drivers", async () => {
		const first = await openLibsql();

		await first.db.exec(
			"CREATE TABLE things (id INTEGER PRIMARY KEY, name TEXT UNIQUE, n INTEGER)",
		);

		const results = await first.db.batch([
			{ sql: "INSERT INTO things (id, name) VALUES (?, ?)", params: [1, "a"] },
			{ sql: "UPDATE things SET n = 1 WHERE name = ?", params: ["nobody"] },
		]);

		expect(results.map((result) => result.affectedRows)).toEqual([1, 0]);

		const failure = await first.db
			.batch([
				{ sql: "INSERT INTO things (id, name) VALUES (2, 'b')" },
				{ sql: "INSERT INTO things (id, name) VALUES (3, 'a')" },
			])
			.catch((error: unknown) => error);

		expect(uniqueConstraintOf(failure)).toBe("things.name");
		expect(await first.db.all("SELECT name FROM things ORDER BY id")).toEqual([
			{ name: "a" },
		]);
		expect(await first.db.get("SELECT 1 AS n WHERE 1 = 0")).toBeFalsy();

		first.close();
	});

	it("opens a file through its layer, with the schema installed", async () => {
		const path = join(
			tmpdir(),
			`framework-libsql-driver-${process.pid}-${Math.floor(Math.random() * 1_000_000_000)}.db`,
		);

		try {
			const seen = await Effect.runPromise(
				Effect.gen(function* () {
					const db = yield* SqliteAsyncDatabase;

					yield* Effect.promise(() =>
						db.batch(makeLibsqlEventStoreSchemaSql().map((sql) => ({ sql }))),
					);

					return yield* Effect.promise(() =>
						db.all<{ name: string }>(
							"SELECT name FROM sqlite_master WHERE type = 'table'",
						),
					);
				}).pipe(
					Effect.provide(
						layerLibsql({
							url: `file:${path}`,
							schemaStatements: ["CREATE TABLE notes (body TEXT)"],
						}),
					),
				),
			);

			expect(seen.map((row) => row.name)).toContain("notes");
			expect(seen.map((row) => row.name)).toContain("events");
		} finally {
			try {
				unlinkSync(path);
			} catch {}
		}
	});
});
