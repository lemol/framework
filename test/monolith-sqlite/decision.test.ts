import { Database } from "bun:sqlite";
import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import {
	CommandBus,
	type EventListener,
	storageError,
	decideTaggedWorkflow,
} from "@lemol/framework/core";
import {
	SqliteDatabase,
	makeEventTagsTableSql,
	makeSqliteTaggedEventStore,
	type SqliteTaggedEventStore,
} from "@lemol/framework/eventstore-sqlite";
import { makeBunSqliteAsyncDatabase } from "@lemol/framework/eventstore-sqlite/bun-sqlite";
import { makeBunSqliteDatabase } from "@lemol/framework/eventstore-sqlite/bun-sqlite";
import {
	makeBatchCommandBusLayer,
	makeCommandBusLayer,
} from "@lemol/framework/monolith-sqlite";
import { makeSqliteEventStoreSchemaSql } from "@lemol/framework/utils-sqlite";
import { Context, Effect, Layer } from "effect";
import {
	type CampusEvent,
	type ClaimError,
	campusSource,
	ClaimSeat,
	claimSeatWorkflow,
} from "../support/campus";

type CampusStore = SqliteTaggedEventStore<CampusEvent>;

const CampusStore = Context.Service<CampusStore>("CampusStore");

describe("decision dispatch on SQLite", () => {
	let raw: Database;

	beforeEach(() => {
		raw = new Database(":memory:");

		for (const statement of makeSqliteEventStoreSchemaSql()) {
			raw.exec(statement);
		}

		raw.exec(makeEventTagsTableSql());
	});

	afterEach(() => {
		raw.close();
	});

	const setup = async (
		config: {
			readonly transactionalListeners?: ReadonlyArray<
				EventListener<unknown, never>
			>;
			readonly postCommitListeners?: ReadonlyArray<
				EventListener<unknown, never>
			>;
		} = {},
	) => {
		const databaseLayer = Layer.succeed(
			SqliteDatabase,
			makeBunSqliteDatabase(raw),
		);

		const store = await Effect.runPromise(
			Effect.provide(
				makeSqliteTaggedEventStore({ ...campusSource }),
				databaseLayer,
			),
		);

		const busLayer = makeCommandBusLayer<
			ClaimSeat,
			ClaimError,
			CampusStore | SqliteDatabase
		>({
			workflows: { ClaimSeat: claimSeatWorkflow(CampusStore) },
			transactionalListeners: config.transactionalListeners ?? [],
			postCommitListeners: config.postCommitListeners ?? [],
		}).pipe(
			Layer.provideMerge(Layer.succeed(CampusStore, store)),
			Layer.provideMerge(databaseLayer),
		);

		const dispatch = (command: ClaimSeat) =>
			Effect.runPromise(
				Effect.flatMap(
					Effect.service(CommandBus<ClaimSeat, ClaimError>()),
					(bus) => bus.dispatch(command),
				).pipe(Effect.provide(busLayer)),
			);

		return { store, busLayer, dispatch };
	};

	it("commits the decision with its listeners in one transaction", async () => {
		const seen: Array<unknown> = [];
		const { store, dispatch } = await setup({
			transactionalListeners: [
				(events) =>
					Effect.sync(() => {
						seen.push(events);
					}),
			],
			postCommitListeners: [
				(events) =>
					Effect.sync(() => {
						seen.push(`committed:${events.length}`);
					}),
			],
		});

		await Effect.runPromise(
			store.appendIf([
				{
					event: { _tag: "CourseSeats", course: "c1", seats: 5 },
					tags: ["course:c1"],
				},
			]),
		);

		const result = await dispatch({
			_tag: "ClaimSeat",
			course: "c1",
			student: "s1",
		});

		expect(seen).toEqual([
			[{ _tag: "SeatClaimed", course: "c1", student: "s1" }],
			"committed:1",
		]);

		const { events } = await Effect.runPromise(
			store.query({ items: [{ tags: ["course:c1"] }] }),
		);

		expect(events.map(({ event }) => event)).toEqual([
			{ _tag: "CourseSeats", course: "c1", seats: 5 },
			{ _tag: "SeatClaimed", course: "c1", student: "s1" },
		]);
		expect(typeof result).toBe("string");
		expect(result.length).toBeGreaterThan(0);
	});

	it("rolls the append back when a listener refuses", async () => {
		const { store, busLayer } = await setup({
			transactionalListeners: [
				() => Effect.fail(storageError("a listener refuses", undefined)),
			],
		});

		await Effect.runPromise(
			store.appendIf([
				{
					event: { _tag: "CourseSeats", course: "c1", seats: 5 },
					tags: ["course:c1"],
				},
			]),
		);

		const outcome = await Effect.runPromise(
			Effect.result(
				Effect.flatMap(
					Effect.service(CommandBus<ClaimSeat, ClaimError>()),
					(bus) =>
						bus.dispatch({ _tag: "ClaimSeat", course: "c1", student: "s1" }),
				).pipe(Effect.provide(busLayer)),
			),
		);

		expect(outcome._tag).toBe("Failure");

		const { events } = await Effect.runPromise(
			store.query({ items: [{ tags: ["course:c1"] }] }),
		);

		expect(events.map(({ event }) => event)).toEqual([
			{ _tag: "CourseSeats", course: "c1", seats: 5 },
		]);
	});

	it("refuses a decision on the batch bus, which has no transaction", async () => {
		const batchLayer = makeBatchCommandBusLayer<ClaimSeat, ClaimError, never>({
			db: makeBunSqliteAsyncDatabase(raw),
			workflows: { ClaimSeat: claimSeatWorkflow(CampusStore) },
		});

		const bus = await Effect.runPromise(
			Effect.service(CommandBus<ClaimSeat, ClaimError>()).pipe(
				Effect.provide(batchLayer),
			),
		);

		const outcome = await Effect.runPromise(
			Effect.result(
				bus.dispatch({ _tag: "ClaimSeat", course: "c1", student: "s1" }),
			),
		);

		expect(outcome).toMatchObject({
			_tag: "Failure",
			failure: { _tag: "WorkflowInternalError" },
		});
		expect(JSON.stringify(outcome)).toContain("batch");
	});
	it("returns an empty result for a type-only read and empty decision", async () => {
		const db = makeBunSqliteDatabase(raw);
		const store = await Effect.runPromise(
			makeSqliteTaggedEventStore({ ...campusSource }).pipe(
				Effect.provide(Layer.succeed(SqliteDatabase, db)),
			),
		);

		const workflow = decideTaggedWorkflow(
			CampusStore,
			ClaimSeat,
			{
				query: { items: [{ types: ["SeatClaimed"] }] },
				initial: 0,
				evolve: (state: number) => state + 1,
			},
			() => Effect.succeed([]),
		);

		const layer = makeCommandBusLayer<
			ClaimSeat,
			ClaimError,
			CampusStore | SqliteDatabase
		>({ workflows: { ClaimSeat: workflow } }).pipe(
			Layer.provideMerge(Layer.succeed(CampusStore, store)),
			Layer.provideMerge(Layer.succeed(SqliteDatabase, db)),
		);

		const result = await Effect.runPromise(
			Effect.flatMap(
				Effect.service(CommandBus<ClaimSeat, ClaimError>()),
				(bus) =>
					bus.dispatch({ _tag: "ClaimSeat", course: "c1", student: "s1" }),
			).pipe(Effect.provide(layer)),
		);

		expect(result).toBe("");
	});

	it("rejects a store bound to another database before writing", async () => {
		const { store } = await setup();

		await Effect.runPromise(
			store.appendIf([
				{
					event: { _tag: "CourseSeats", course: "c1", seats: 5 },
					tags: ["course:c1"],
				},
			]),
		);
		const other = new Database(":memory:");

		try {
			const layer = makeCommandBusLayer<
				ClaimSeat,
				ClaimError,
				CampusStore | SqliteDatabase
			>({ workflows: { ClaimSeat: claimSeatWorkflow(CampusStore) } }).pipe(
				Layer.provideMerge(Layer.succeed(CampusStore, store)),
				Layer.provideMerge(
					Layer.succeed(SqliteDatabase, makeBunSqliteDatabase(other)),
				),
			);

			const result = await Effect.runPromise(
				Effect.result(
					Effect.flatMap(
						Effect.service(CommandBus<ClaimSeat, ClaimError>()),
						(bus) =>
							bus.dispatch({ _tag: "ClaimSeat", course: "c1", student: "s1" }),
					).pipe(Effect.provide(layer)),
				),
			);

			expect(result._tag).toBe("Failure");
			const { events } = await Effect.runPromise(
				store.query({ items: [{ tags: ["course:c1"] }] }),
			);

			expect(events).toHaveLength(1);
		} finally {
			other.close();
		}
	});
	it("refuses a decision when the bus has no database service", async () => {
		const { store } = await setup();
		const layer = makeCommandBusLayer<ClaimSeat, ClaimError, CampusStore>({
			workflows: { ClaimSeat: claimSeatWorkflow(CampusStore) },
		}).pipe(Layer.provideMerge(Layer.succeed(CampusStore, store)));

		const result = await Effect.runPromise(
			Effect.result(
				Effect.flatMap(
					Effect.service(CommandBus<ClaimSeat, ClaimError>()),
					(bus) =>
						bus.dispatch({ _tag: "ClaimSeat", course: "c1", student: "s1" }),
				).pipe(Effect.provide(layer)),
			),
		);

		expect(result).toMatchObject({
			_tag: "Failure",
			failure: { _tag: "WorkflowInternalError" },
		});
	});
});
