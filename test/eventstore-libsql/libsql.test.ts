import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import { unlinkSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import {
	type AggregateModel,
	CommandBus,
	type WorkflowRegistry,
	decideWorkflow,
	statementEventHandler,
} from "@lemol/framework/core";
import {
	installLibsqlEventStore,
	layerLibsql,
	makeLibsqlEventStoreSchemaSql,
} from "@lemol/framework/eventstore-libsql";
import type { AsyncSQLiteRepository } from "@lemol/framework/eventstore-sqlite";
import {
	AsyncSQLiteEventStoreReader,
	SqliteAsyncDatabase,
	makeAsyncSQLiteRepository,
	makeCheckpointStatement,
	uniqueConstraintOf,
} from "@lemol/framework/eventstore-sqlite";
import { runEventStoreContractSuite } from "@lemol/framework/eventstore-sqlite/contract";
import { makeBatchCommandBusLayer } from "@lemol/framework/monolith-sqlite";
import { Context, Effect, Layer, Result, Schema } from "effect";
import {
	type Counter,
	type CounterEvent,
	CounterEventCodec,
	counterConfig,
} from "../support/counter";
import { openLibsql } from "../support/sqlite";

runEventStoreContractSuite("libSQL", async () => {
	const handle = await openLibsql();

	return { db: handle.db, teardown: handle.close };
});

describe("makeLibsqlDatabase", () => {
	let db: SqliteAsyncDatabase;
	let close: () => void;

	beforeEach(async () => {
		({ db, close } = await openLibsql());

		// Over several lines, to read as one statement.
		await db.exec(`CREATE TABLE things (
			id INTEGER PRIMARY KEY,
			name TEXT UNIQUE,
			n INTEGER
		);`);
	});

	afterEach(() => close());

	it("binds a bigint exactly, and reads integers as bigint", async () => {
		await db.batch([
			{
				sql: "INSERT INTO things (id, name, n) VALUES (?, ?, ?)",
				params: [1n, "big", 9007199254740993n],
			},
		]);

		expect(await db.get<object>("SELECT id, n FROM things")).toEqual({
			id: 1n,
			n: 9007199254740993n,
		});
		expect(await db.all("SELECT n FROM things")).toEqual([
			{ n: 9007199254740993n },
		]);
	});

	it("binds a boolean as the integer the other drivers store", async () => {
		await db.batch([
			{
				sql: "INSERT INTO things (id, name, n) VALUES (?, ?, ?)",
				params: [1, "b", true],
			},
		]);

		expect(await db.get<{ n: bigint }>("SELECT n FROM things")).toEqual({
			n: 1n,
		});
	});

	it("answers a missing row with undefined and no rows with an empty list", async () => {
		expect(
			await db.get("SELECT * FROM things WHERE id = ?", 9),
		).toBeUndefined();
		expect(await db.all("SELECT * FROM things")).toEqual([]);
		expect(await db.batch([])).toEqual([]);
	});

	it("says which unique constraint a statement broke, and tells it from a primary key", async () => {
		await db.batch([
			{ sql: "INSERT INTO things (id, name) VALUES (1, 'one')" },
		]);

		const unique = await db
			.batch([{ sql: "INSERT INTO things (id, name) VALUES (2, 'one')" }])
			.catch((error: unknown) => error);

		const primaryKey = await db
			.batch([{ sql: "INSERT INTO things (id, name) VALUES (1, 'other')" }])
			.catch((error: unknown) => error);

		const syntax = await db.all("SELEKT 1").catch((error: unknown) => error);

		expect(uniqueConstraintOf(unique)).toBe("things.name");
		expect(primaryKey).toBeInstanceOf(Error);
		expect(uniqueConstraintOf(primaryKey)).toBeUndefined();
		expect(syntax).toBeInstanceOf(Error);
		expect(uniqueConstraintOf(syntax)).toBeUndefined();
	});

	it("commits a batch whole or not at all, and counts the rows each statement changed", async () => {
		const results = await db.batch([
			{ sql: "INSERT INTO things (id, name) VALUES (?, ?)", params: [1, "a"] },
			{ sql: "UPDATE things SET n = 1 WHERE name = ?", params: ["nobody"] },
			{ sql: "UPDATE things SET n = ? WHERE name = ?", params: [true, "a"] },
		]);

		const failed = await db
			.batch([
				{ sql: "INSERT INTO things (id, name) VALUES (2, 'b')" },
				{ sql: "INSERT INTO things (id, name) VALUES (3, 'a')" },
			])
			.then(
				() => "committed",
				() => "undone",
			);

		expect(results.map((result) => result.affectedRows)).toEqual([1, 0, 1]);
		expect(failed).toBe("undone");
		expect(await db.all("SELECT name, n FROM things ORDER BY id")).toEqual([
			{ name: "a", n: 1n },
		]);
	});
});

const Add = Schema.TaggedStruct("Add", {
	id: Schema.String,
	amount: Schema.BigInt,
});

type Add = Schema.Schema.Type<typeof Add>;

interface Refused {
	readonly _tag: "Refused";
}

describe("the event store on libSQL", () => {
	type Repo = AsyncSQLiteRepository<string, Counter, CounterEvent>;

	const Repo = Context.Service<Repo>("test/libsql/CounterRepository");

	const model: AggregateModel<
		string,
		Counter,
		CounterEvent,
		Refused,
		Add,
		Repo
	> = {
		commands: Add,
		events: CounterEventCodec,
		evolve: counterConfig.evolve,
		decide: (state, command) =>
			state.total + command.amount > 100n
				? Result.fail({ _tag: "Refused" })
				: Result.succeed([
						{ _tag: "Counted", id: command.id, amount: command.amount },
					]),
		repositoryService: Repo,
	};

	const workflows: WorkflowRegistry<Add, Refused, Repo> = {
		Add: decideWorkflow(model, Add, (command) => command.id),
	};

	const app = (url: string) =>
		makeBatchCommandBusLayer<Add, Refused, Repo>({
			workflows,
			// The read model and its checkpoint commit in the batch with the events.
			statementHandlers: [
				statementEventHandler(
					Schema.TaggedStruct("Counted", {
						id: Schema.String,
						amount: Schema.BigInt,
					}),
					"Counted",
					(event) =>
						Effect.succeed([
							{
								sql: "INSERT INTO totals (id, total) VALUES (?, ?) ON CONFLICT (id) DO UPDATE SET total = total + excluded.total",
								params: [event.id, Number(event.amount)],
							},
						]),
				),
			],
			checkpointStatement: () => makeCheckpointStatement("totals"),
		}).pipe(
			Layer.provideMerge(
				Layer.effect(
					Repo,
					makeAsyncSQLiteRepository({ ...counterConfig, tableName: "events" }),
				),
			),
			Layer.provideMerge(
				Layer.effectDiscard(
					installLibsqlEventStore({
						statements: [
							"CREATE TABLE IF NOT EXISTS totals (id TEXT PRIMARY KEY, total INTEGER NOT NULL)",
						],
					}),
				),
			),
			Layer.provideMerge(layerLibsql({ url })),
		);

	it("lists the schema as statements a migration can hold", () => {
		const statements = makeLibsqlEventStoreSchemaSql({
			snapshotTables: ["counter_snapshots"],
			statements: ["CREATE TABLE IF NOT EXISTS extra (id TEXT)"],
		});

		expect(statements).toHaveLength(7);
		expect(statements.every((sql) => sql.includes("IF NOT EXISTS"))).toBe(true);
	});

	/** A file for a layer to open itself, removed after the test. */
	const freshFile = () => {
		const path = join(
			tmpdir(),
			`framework-libsql-layer-${process.pid}-${Math.floor(Math.random() * 1_000_000_000)}.db`,
		);

		return {
			url: `file:${path}`,
			remove: () => {
				try {
					unlinkSync(path);
				} catch {}
			},
		};
	};

	it("dispatches commands, with the read model in the same batch as the events", async () => {
		const handle = freshFile();

		const outcome = await Effect.runPromise(
			Effect.gen(function* () {
				const bus = yield* CommandBus<Add, Refused>();
				const db = yield* SqliteAsyncDatabase;

				yield* bus.dispatch({ _tag: "Add", id: "c1", amount: 40n });
				yield* bus.dispatch({ _tag: "Add", id: "c1", amount: 50n });
				yield* bus.dispatch({ _tag: "Add", id: "c2", amount: 7n });

				const refused = yield* Effect.flip(
					bus.dispatch({ _tag: "Add", id: "c1", amount: 11n }),
				);

				// Installing twice is harmless.
				yield* installLibsqlEventStore();

				return {
					refused: refused._tag,
					loaded: yield* Effect.flatMap(Effect.service(Repo), (repository) =>
						repository.load("c1"),
					),
					log: (yield* new AsyncSQLiteEventStoreReader(db).readAll(0)).map(
						(event) => [event.aggregateId, event.version, event.globalSeq],
					),
					totals: yield* Effect.promise(() =>
						db.all("SELECT id, total FROM totals ORDER BY id"),
					),
					checkpoint: yield* Effect.promise(() =>
						db.get("SELECT global_seq FROM projection_checkpoints"),
					),
				};
			}).pipe(Effect.provide(app(handle.url))),
		);

		handle.remove();

		expect(outcome.refused).toBe("Refused");
		expect(outcome.loaded.state.total).toBe(90n);
		expect(outcome.loaded.version).toBe(2);
		expect(outcome.log).toEqual([
			["c1", 1, 1],
			["c1", 2, 2],
			["c2", 1, 3],
		]);
		expect(outcome.totals).toEqual([
			{ id: "c1", total: 90n },
			{ id: "c2", total: 7n },
		]);
		expect(outcome.checkpoint).toEqual({ global_seq: 3n });
	});

	it("lets one of two writers of the same version through", async () => {
		const handle = freshFile();

		const outcomes = await Effect.runPromise(
			Effect.gen(function* () {
				const bus = yield* CommandBus<Add, Refused>();

				yield* bus.dispatch({ _tag: "Add", id: "c1", amount: 1n });

				const results = yield* Effect.all(
					[2n, 3n].map((amount) =>
						Effect.result(bus.dispatch({ _tag: "Add", id: "c1", amount })),
					),
					{ concurrency: "unbounded" },
				);

				const loaded = yield* Effect.flatMap(
					Effect.service(Repo),
					(repository) => repository.load("c1"),
				);

				return {
					tags: results
						.map((result) =>
							Result.isSuccess(result) ? "ok" : result.failure._tag,
						)
						.toSorted(),
					version: loaded.version,
				};
			}).pipe(Effect.provide(app(handle.url))),
		);

		handle.remove();

		expect(outcomes.tags).toEqual(["ConcurrencyConflict", "ok"]);
		expect(outcomes.version).toBe(2);
	});
});
