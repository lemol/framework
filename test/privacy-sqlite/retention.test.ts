import { afterAll, describe, expect, it } from "bun:test";
import type { DataError } from "@lemol/framework/core";
import {
	SqliteAsyncDatabase,
	SqliteDatabase,
	makeAsyncSQLiteRepository,
	makeEventTagsTableSql,
	makeEventsTableSql,
	makeSQLiteRepository,
	makeSnapshotsTableSql,
	makeSqliteTombstonesTableSql,
} from "@lemol/framework/eventstore-sqlite";
import { type Erasure, encrypted } from "@lemol/framework/privacy";
import {
	installSqliteAsyncErasure,
	installSqliteAsyncSubjectKeys,
	installSqliteErasure,
	installSqliteSubjectKeys,
	layerSqliteAsyncSubjectKeys,
	layerSqliteSubjectKeys,
	makeSqliteAsyncErasure,
	makeSqliteErasure,
} from "@lemol/framework/privacy-sqlite";
import { Clock, Effect, Layer, Schema } from "effect";
import { TestClock } from "effect/testing";
import {
	type CustomerEvent,
	CustomerState,
	customerSource,
	evolveCustomer,
	initialCustomer,
	metadata,
	registered,
} from "../support/customer";
import { asyncSqliteDrivers, closeD1, sqliteDrivers } from "../support/sqlite";
import { wrapLayer } from "../support/subject-keys-suite";

afterAll(closeD1);

const start = Date.parse("2026-01-01T00:00:00.000Z");

/**
 * The SQLite repositories stamp an event with `occurredAt`, not the clock:
 * both read this, which `advance` moves with the test clock.
 */
let now = start;

const advance = (duration: string) =>
	Effect.gen(function* () {
		yield* TestClock.adjust(duration as "1 day");

		now = yield* Clock.currentTimeMillis;
	});

/** Forgotten thirty days after the customer is deactivated. */
const retainedCustomer = {
	...customerSource,
	protect: encrypted(),
	tableName: "events",
	evolve: evolveCustomer,
	initial: initialCustomer,
	occurredAt: () => new Date(now),
	snapshots: {
		tableName: "snapshots",
		codec: CustomerState,
		schemaVersion: 1,
		every: 2,
	},
	retention: {
		after: "30 days",
		from: { event: "CustomerDeactivated" },
		then: "forget-subject",
	},
} as const;

const OrderPlaced = Schema.TaggedStruct("OrderPlaced", {
	id: Schema.String,
	total: Schema.Number,
});

/** Nothing personal in it: archived a year after its last event. */
const orderSource = {
	aggregateType: "Order",
	events: Schema.toCodecJson(OrderPlaced),
	schemaVersion: 1,
	tableName: "events",
	evolve: (state: number, event: typeof OrderPlaced.Type) =>
		state + event.total,
	initial: () => 0,
	occurredAt: () => new Date(now),
	retention: { after: "1 year", from: "last-event", then: "archive" },
} as const;

const sources = [retainedCustomer, orderSource];

const snapshots = [{ aggregateType: "Customer", table: "snapshots" }] as const;

const schema = [
	makeEventsTableSql(),
	makeSqliteTombstonesTableSql(),
	makeEventTagsTableSql(),
	makeSnapshotsTableSql("snapshots"),
];

const deactivated = (id: string): CustomerEvent => ({
	_tag: "CustomerDeactivated",
	id,
});

const order = (id: string, total: number) => ({
	_tag: "OrderPlaced" as const,
	id,
	total,
});

/** What each test needs of one face of SQLite. */
interface Face {
	readonly run: <A, E>(effect: Effect.Effect<A, E, any>) => Promise<A>;
	readonly close: () => void;
	readonly erasure: Effect.Effect<Erasure, DataError, any>;
	readonly customer: (
		id: string,
		version: number,
		events: ReadonlyArray<CustomerEvent>,
	) => Effect.Effect<void, DataError, any>;
	readonly order: (
		id: string,
		total: number,
	) => Effect.Effect<void, DataError, any>;
	readonly count: (
		sql: string,
		...params: ReadonlyArray<unknown>
	) => Effect.Effect<number, never, any>;
}

const syncFace = async (
	open: () => {
		readonly db: SqliteDatabase;
		readonly close: () => void;
	},
): Promise<Face> => {
	const handle = open();

	for (const statement of schema) handle.db.exec(statement);

	const db = Layer.succeed(SqliteDatabase, handle.db);

	await Effect.runPromise(
		Effect.gen(function* () {
			yield* installSqliteSubjectKeys();
			yield* installSqliteErasure({ sources });
		}).pipe(Effect.provide(db)),
	);

	const layer = layerSqliteSubjectKeys({ cacheFor: "1 hour" }).pipe(
		Layer.provideMerge(Layer.merge(db, wrapLayer)),
	);

	return {
		run: (effect) =>
			Effect.runPromise(
				effect.pipe(Effect.provide(layer)) as Effect.Effect<any, any>,
			),
		close: handle.close,
		erasure: makeSqliteErasure({ sources, snapshots }),
		customer: (id, version, events) =>
			Effect.flatMap(makeSQLiteRepository(retainedCustomer), (customers) =>
				Effect.asVoid(
					Effect.fromResult(customers.save(id, version, events, metadata)),
				),
			),
		order: (id, total) =>
			Effect.flatMap(makeSQLiteRepository(orderSource), (orders) =>
				Effect.asVoid(
					Effect.fromResult(orders.save(id, 0, [order(id, total)], metadata)),
				),
			),
		count: (sql, ...params) =>
			Effect.sync(() =>
				Number(
					(handle.db.get(sql, ...params) as { readonly count: number | bigint })
						.count,
				),
			),
	};
};

const asyncFace = async (
	open: () => Promise<{
		readonly db: SqliteAsyncDatabase;
		readonly close: () => void;
	}>,
): Promise<Face> => {
	const handle = await open();

	await handle.db.batch(schema.map((sql) => ({ sql })));

	const db = Layer.succeed(SqliteAsyncDatabase, handle.db);

	await Effect.runPromise(
		Effect.gen(function* () {
			yield* installSqliteAsyncSubjectKeys();
			yield* installSqliteAsyncErasure({ sources });
		}).pipe(Effect.provide(db)),
	);

	const layer = layerSqliteAsyncSubjectKeys({ cacheFor: "1 hour" }).pipe(
		Layer.provideMerge(Layer.merge(db, wrapLayer)),
	);

	return {
		run: (effect) =>
			Effect.runPromise(
				effect.pipe(Effect.provide(layer)) as Effect.Effect<any, any>,
			),
		close: handle.close,
		erasure: makeSqliteAsyncErasure({ sources, snapshots }),
		customer: (id, version, events) =>
			Effect.flatMap(makeAsyncSQLiteRepository(retainedCustomer), (customers) =>
				Effect.asVoid(customers.save(id, version, events, metadata)),
			),
		order: (id, total) =>
			Effect.flatMap(makeAsyncSQLiteRepository(orderSource), (orders) =>
				Effect.asVoid(orders.save(id, 0, [order(id, total)], metadata)),
			),
		count: (sql, ...params) =>
			Effect.promise(async () =>
				Number(
					(
						await handle.db.get<{ readonly count: number | bigint }>(
							sql,
							...params,
						)
					)?.count ?? 0,
				),
			),
	};
};

const markersOf = (face: Face, subject: string) =>
	face.count(
		"SELECT count(*) AS count FROM events WHERE aggregate_type = '$subject' AND aggregate_id = ?",
		subject,
	);

const unarchivedOf = (face: Face, aggregateId: string) =>
	face.count(
		"SELECT count(*) AS count FROM events WHERE aggregate_type = 'Order' AND aggregate_id = ? AND archived = 0",
		aggregateId,
	);

const onTestClock = <A, E, R>(effect: Effect.Effect<A, E, R>) =>
	Effect.gen(function* () {
		yield* TestClock.setTime(start);

		now = start;

		return yield* effect;
	}).pipe(Effect.provide(TestClock.layer()));

const faces: ReadonlyArray<readonly [string, () => Promise<Face>]> = [
	...sqliteDrivers.map(
		([name, open]) => [`synchronous ${name}`, () => syncFace(open)] as const,
	),
	...asyncSqliteDrivers.map(
		([name, open]) => [`asynchronous ${name}`, () => asyncFace(open)] as const,
	),
];

describe("retention on SQLite", () => {
	for (const [name, makeFace] of faces) {
		it(`erases data past its rule once across three nodes, and leaves data a day short of it, on ${name}`, async () => {
			const face = await makeFace();

			try {
				const result = await face.run(
					onTestClock(
						Effect.gen(function* () {
							yield* face.customer("cus-1", 0, [
								registered("cus-1", "Ada", "ada@example.org"),
								deactivated("cus-1"),
							]);
							yield* face.customer("cus-2", 0, [
								registered("cus-2", "Bob", "bob@example.org"),
							]);
							yield* advance("1 day");
							yield* face.customer("cus-2", 1, [deactivated("cus-2")]);
							yield* advance("29 days");

							const nodes = [
								yield* face.erasure,
								yield* face.erasure,
								yield* face.erasure,
							];

							const runs = yield* Effect.all(
								nodes.map((node) => node.sweepRetention({ batchSize: 1 })),
								{ concurrency: "unbounded" },
							);

							const ada = yield* markersOf(face, "cus-1");
							const bob = yield* markersOf(face, "cus-2");
							const status = yield* nodes[0]!.subjectStatus("cus-2");

							yield* advance("1 day");

							const later = yield* nodes[1]!.sweepRetention();

							return {
								runs,
								ada,
								bob,
								status,
								later,
								bobLater: yield* markersOf(face, "cus-2"),
							};
						}),
					),
				);

				expect(result.runs.flat()).toEqual([
					{
						then: "forget-subject",
						subject: "cus-1",
						aggregate: ["Customer", "cus-1"],
						dueAt: "2026-01-31T00:00:00.000Z",
					},
				]);
				expect(result.ada).toBe(1);
				expect(result.bob).toBe(0);
				expect(result.status).toBe("active");
				expect(
					result.later.map(
						(action) => action.then === "forget-subject" && action.subject,
					),
				).toEqual(["cus-2"]);
				expect(result.bobLater).toBe(1);
			} finally {
				face.close();
			}
		});

		it(`lists exactly what the next run then does, in batches, on ${name}`, async () => {
			const face = await makeFace();

			try {
				const result = await face.run(
					onTestClock(
						Effect.gen(function* () {
							yield* face.customer("cus-1", 0, [
								registered("cus-1", "Ada", "ada@example.org"),
							]);
							yield* face.customer("cus-2", 0, [
								registered("cus-2", "Bob", "bob@example.org"),
							]);
							yield* face.order("o-1", 3);
							yield* advance("10 days");
							yield* face.customer("cus-1", 1, [deactivated("cus-1")]);
							yield* advance("390 days");
							yield* face.customer("cus-3", 0, [
								registered("cus-3", "Cy", "cy@example.org"),
							]);
							yield* face.order("o-2", 5);

							const erasure = yield* face.erasure;

							const later = yield* erasure.retentionDue({
								at: new Date(start + 800 * 86_400_000),
							});

							const due = yield* erasure.retentionDue({ batchSize: 1 });
							const swept = yield* erasure.sweepRetention({ batchSize: 1 });
							const after = yield* erasure.retentionDue();

							return {
								later,
								due,
								swept,
								after,
								o1: yield* unarchivedOf(face, "o-1"),
								o2: yield* unarchivedOf(face, "o-2"),
								markers: [
									yield* markersOf(face, "cus-1"),
									yield* markersOf(face, "cus-2"),
									yield* markersOf(face, "cus-3"),
								],
							};
						}),
					),
				);

				expect(result.due).toEqual([
					{
						then: "forget-subject",
						subject: "cus-1",
						aggregate: ["Customer", "cus-1"],
						dueAt: "2026-02-10T00:00:00.000Z",
					},
					{
						// No closing event yet: counted from its last event.
						then: "forget-subject",
						subject: "cus-2",
						aggregate: ["Customer", "cus-2"],
						dueAt: "2026-01-31T00:00:00.000Z",
					},
					{
						then: "archive",
						aggregate: ["Order", "o-1"],
						dueAt: "2027-01-01T00:00:00.000Z",
					},
				]);
				expect(result.swept).toEqual(result.due);
				expect(result.after).toEqual([]);
				expect(result.o1).toBe(0);
				expect(result.o2).toBe(1);
				expect(result.markers).toEqual([1, 1, 0]);
				expect(
					result.later.map((action) =>
						action.then === "archive" ? action.aggregate[1] : action.subject,
					),
				).toEqual(["cus-1", "cus-2", "cus-3", "o-1", "o-2"]);
			} finally {
				face.close();
			}
		});
	}
});
