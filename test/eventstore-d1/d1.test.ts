import { afterAll, beforeEach, describe, expect, it } from "bun:test";
import {
	type AggregateModel,
	CommandBus,
	type WorkflowRegistry,
	decideWorkflow,
	statementEventHandler,
} from "@lemol/framework/core";
import {
	type D1DatabaseLike,
	installD1EventStore,
	layerD1,
	makeD1Database,
	makeD1EventStoreSchemaSql,
} from "@lemol/framework/eventstore-d1";
import {
	AsyncSQLiteEventStoreReader,
	AsyncSQLiteRepository,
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
import { closeD1, openD1 } from "../support/sqlite";

afterAll(() => closeD1());

runEventStoreContractSuite("Cloudflare D1", async () => ({
	db: makeD1Database(await openD1()),
}));

describe("makeD1Database", () => {
	let d1: D1DatabaseLike;
	let db: SqliteAsyncDatabase;

	beforeEach(async () => {
		d1 = await openD1();
		db = makeD1Database(d1);

		// Over several lines, which D1's own `exec` cannot take.
		await db.exec(`CREATE TABLE things (
			id INTEGER PRIMARY KEY,
			name TEXT UNIQUE,
			n INTEGER
		);`);
	});

	it("binds a bigint that fits, and refuses one D1 would round", async () => {
		await db.batch([
			{
				sql: "INSERT INTO things (id, name, n) VALUES (?, ?, ?)",
				params: [1n, "fits", BigInt(Number.MAX_SAFE_INTEGER)],
			},
		]);

		const refused = await db
			.all("SELECT ? AS n", 9007199254740993n)
			.catch((error: unknown) => error);

		expect(await db.get<object>("SELECT id, n FROM things")).toEqual({
			id: 1,
			n: Number.MAX_SAFE_INTEGER,
		});
		expect(refused).toBeInstanceOf(RangeError);
		// What the stores do for their own columns: exact, as text.
		expect(
			await db.get<object>("SELECT CAST(9007199254740993 AS TEXT) AS n"),
		).toEqual({
			n: "9007199254740993",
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
			{ name: "a", n: 1 },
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

describe("the event store on D1", () => {
	type Repo = AsyncSQLiteRepository<string, Counter, CounterEvent>;

	const Repo = Context.Service<Repo>("test/d1/CounterRepository");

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

	const app = (d1: D1DatabaseLike) =>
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
					installD1EventStore({
						statements: [
							"CREATE TABLE IF NOT EXISTS totals (id TEXT PRIMARY KEY, total INTEGER NOT NULL)",
						],
					}),
				),
			),
			Layer.provideMerge(layerD1(d1)),
		);

	it("lists the schema as statements a migration can hold", () => {
		const statements = makeD1EventStoreSchemaSql({
			snapshotTables: ["counter_snapshots"],
			statements: ["CREATE TABLE IF NOT EXISTS extra (id TEXT)"],
		});

		expect(statements).toHaveLength(7);
		expect(statements.every((sql) => sql.includes("IF NOT EXISTS"))).toBe(true);
	});

	it("dispatches commands, with the read model in the same batch as the events", async () => {
		const d1 = await openD1();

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
				yield* installD1EventStore();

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
			}).pipe(Effect.provide(app(d1))),
		);

		expect(outcome.refused).toBe("Refused");
		expect(outcome.loaded.state.total).toBe(90n);
		expect(outcome.loaded.version).toBe(2);
		expect(outcome.log).toEqual([
			["c1", 1, 1],
			["c1", 2, 2],
			["c2", 1, 3],
		]);
		expect(outcome.totals).toEqual([
			{ id: "c1", total: 90 },
			{ id: "c2", total: 7 },
		]);
		expect(outcome.checkpoint).toEqual({ global_seq: 3 });
	});

	it("lets one of two writers of the same version through", async () => {
		const d1 = await openD1();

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
			}).pipe(Effect.provide(app(d1))),
		);

		expect(outcomes.tags).toEqual(["ConcurrencyConflict", "ok"]);
		expect(outcomes.version).toBe(2);
	});
});
