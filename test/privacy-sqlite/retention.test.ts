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

/** Kept at least a year from the close, then forgotten after two. */
const keptCustomer = {
	...retainedCustomer,
	retention: {
		keepAtLeast: "1 year",
		after: "2 years",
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
	/** The erasure over the customer whose invoices are kept a year. */
	readonly keptErasure: Effect.Effect<Erasure, DataError, any>;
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
	before: ReadonlyArray<string> = [],
): Promise<Face> => {
	const handle = open();

	for (const statement of [...schema, ...before]) handle.db.exec(statement);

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
		keptErasure: makeSqliteErasure({
			sources: [keptCustomer, orderSource],
			snapshots,
		}),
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
	before: ReadonlyArray<string> = [],
): Promise<Face> => {
	const handle = await open();

	await handle.db.batch([...schema, ...before].map((sql) => ({ sql })));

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
		keptErasure: makeSqliteAsyncErasure({
			sources: [keptCustomer, orderSource],
			snapshots,
		}),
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

const markersOfType = (face: Face, subject: string, eventType: string) =>
	face.count(
		"SELECT count(*) AS count FROM events WHERE aggregate_type = '$subject' AND aggregate_id = ? AND event_type = ?",
		subject,
		eventType,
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

const faces: ReadonlyArray<
	readonly [string, (before?: ReadonlyArray<string>) => Promise<Face>]
> = [
	...sqliteDrivers.map(
		([name, open]) =>
			[
				`synchronous ${name}`,
				(before?: ReadonlyArray<string>) => syncFace(open, before),
			] as const,
	),
	...asyncSqliteDrivers.map(
		([name, open]) =>
			[
				`asynchronous ${name}`,
				(before?: ReadonlyArray<string>) => asyncFace(open, before),
			] as const,
	),
];

/** The ledger as it was made before a request could be deferred. */
const ledgerBeforeDeferral = [
	`CREATE TABLE erasure_requests (
		subject TEXT PRIMARY KEY,
		requested_at TEXT NOT NULL,
		forgotten_at TEXT
	)`,
	"INSERT INTO erasure_requests (subject, requested_at) VALUES ('cus-0', '2025-12-01T00:00:00.000Z')",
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

		it(`defers a forget inside a minimum, restricting the subject, and the sweeper completes it at the date, on ${name}`, async () => {
			const face = await makeFace();
			const request = { reason: "erasure request", actor: "dpo" };

			try {
				const result = await face.run(
					onTestClock(
						Effect.gen(function* () {
							yield* face.customer("cus-1", 0, [
								registered("cus-1", "Ada", "ada@example.org"),
								deactivated("cus-1"),
							]);
							yield* advance("10 days");

							const erasure = yield* face.keptErasure;

							yield* erasure.requestErasure("cus-2");

							const stranger = yield* erasure.forget("cus-9", request);
							const deferred = yield* erasure.forget("cus-1", request);

							yield* advance("1 day");

							const again = yield* erasure.forget("cus-1", request);

							const before = {
								stranger: stranger.status,
								deferred,
								again,
								status: yield* erasure.subjectStatus("cus-1"),
								forgotten: yield* markersOfType(
									face,
									"cus-1",
									"SubjectForgotten",
								),
								restricted: yield* markersOfType(
									face,
									"cus-1",
									"SubjectRestricted",
								),
								ledger: (yield* erasure.erasureRequests()).map((entry) => [
									entry.subject,
									entry.status,
									entry.deferredUntil,
								]),
								open: (yield* erasure.erasureRequests({ status: "open" })).map(
									(entry) => entry.subject,
								),
								waiting: (yield* erasure.erasureRequests({
									status: "deferred",
								})).map((entry) => entry.subject),
								done: (yield* erasure.erasureRequests({ status: "done" })).map(
									(entry) => entry.subject,
								),
								dueNow: yield* erasure.retentionDue(),
								dueThen: yield* erasure.retentionDue({
									at: new Date("2027-01-01T00:00:00.000Z"),
								}),
								sweptEarly: yield* erasure.sweepRetention(),
							};

							yield* TestClock.setTime(Date.parse("2027-01-01T00:00:00.000Z"));

							const swept = yield* erasure.sweepRetention();

							return {
								before,
								swept,
								sweptAgain: yield* erasure.sweepRetention(),
								status: yield* erasure.subjectStatus("cus-1"),
								forgotten: yield* markersOfType(
									face,
									"cus-1",
									"SubjectForgotten",
								),
								entry: (yield* erasure.erasureRequests({
									status: "done",
								})).find((entry) => entry.subject === "cus-1"),
							};
						}),
					),
				);

				const { before } = result;

				expect(before.stranger).toBe("forgotten");
				expect(before.deferred).toEqual({
					status: "deferred",
					subject: "cus-1",
					until: "2027-01-01T00:00:00.000Z",
					restricted: true,
					requestedAt: "2026-01-11T00:00:00.000Z",
					forgottenAt: undefined,
					appended: false,
					snapshotsDeleted: 0,
					tagsDeleted: 0,
				});
				// A second request keeps the first date and restricts no more.
				expect(before.again).toEqual(before.deferred);
				expect(before.status).toBe("restricted");
				expect(before.forgotten).toBe(0);
				expect(before.restricted).toBe(1);
				expect(before.ledger).toEqual([
					["cus-1", "deferred", "2027-01-01T00:00:00.000Z"],
					["cus-2", "open", undefined],
					["cus-9", "done", undefined],
				]);
				expect(before.open).toEqual(["cus-2"]);
				expect(before.waiting).toEqual(["cus-1"]);
				expect(before.done).toEqual(["cus-9"]);
				expect(before.dueNow).toEqual([]);
				expect(before.dueThen).toEqual([
					{
						then: "forget-deferred",
						subject: "cus-1",
						dueAt: "2027-01-01T00:00:00.000Z",
					},
				]);
				expect(before.sweptEarly).toEqual([]);
				expect(result.swept).toEqual(before.dueThen);
				expect(result.sweptAgain).toEqual([]);
				expect(result.status).toBe("forgotten");
				expect(result.forgotten).toBe(1);
				expect(result.entry).toMatchObject({
					status: "done",
					requestedAt: "2026-01-11T00:00:00.000Z",
					deferredUntil: "2027-01-01T00:00:00.000Z",
					forgottenAt: "2027-01-01T00:00:00.000Z",
				});
			} finally {
				face.close();
			}
		});

		it(`brings a ledger made before deferral up, and defers on it, on ${name}`, async () => {
			const face = await makeFace(ledgerBeforeDeferral);

			try {
				const result = await face.run(
					onTestClock(
						Effect.gen(function* () {
							yield* face.customer("cus-1", 0, [
								registered("cus-1", "Ada", "ada@example.org"),
							]);

							const erasure = yield* face.keptErasure;

							const deferred = yield* erasure.forget("cus-1", {
								reason: "erasure request",
								actor: "dpo",
							});

							return {
								deferred: deferred.status,
								ledger: (yield* erasure.erasureRequests()).map((entry) => [
									entry.subject,
									entry.status,
									entry.deferredUntil,
								]),
							};
						}),
					),
				);

				expect(result.deferred).toBe("deferred");
				expect(result.ledger).toEqual([
					["cus-0", "open", undefined],
					["cus-1", "deferred", "2027-01-01T00:00:00.000Z"],
				]);
			} finally {
				face.close();
			}
		});
	}
});
