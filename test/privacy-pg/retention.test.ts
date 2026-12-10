import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import {
	installPgEventStore,
	makePgRepository,
} from "@lemol/framework/eventstore-pg";
import { encrypted } from "@lemol/framework/privacy";
import {
	installPgErasure,
	installPgSubjectKeys,
	layerPgSubjectKeys,
	makePgErasure,
} from "@lemol/framework/privacy-pg";
import { Clock, Effect, Exit, Layer, Schema, Scope } from "effect";
import { SqlClient } from "effect/sql/SqlClient";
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
import {
	type PgDriverName,
	type PgFixture,
	makePgFixture,
	pgAvailable,
	pgDrivers,
} from "../support/pg";
import { wrapLayer } from "../support/subject-keys-suite";

const start = Date.parse("2026-01-01T00:00:00.000Z");

/** Forgotten thirty days after the customer is deactivated. */
const retainedCustomer = {
	...customerSource,
	protect: encrypted(),
	snapshots: { codec: CustomerState, schemaVersion: 1, every: 2 },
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
	retention: { after: "1 year", from: "last-event", then: "archive" },
} as const;

const makeCustomers = makePgRepository({
	...retainedCustomer,
	evolve: evolveCustomer,
	initial: initialCustomer,
});

const makeOrders = makePgRepository({
	...orderSource,
	evolve: (state: number, event: typeof OrderPlaced.Type) =>
		state + event.total,
	initial: () => 0,
});

const deactivated = (id: string): CustomerEvent => ({
	_tag: "CustomerDeactivated",
	id,
});

const sqlClient = Effect.service(SqlClient);

const markerCount = (subject: string) =>
	Effect.flatMap(sqlClient, (sql) =>
		Effect.map(
			sql<{
				readonly count: string;
			}>`SELECT count(*)::text AS count FROM events WHERE aggregate_type = '$subject' AND aggregate_id = ${subject}`,
			(rows) => Number(rows[0]?.count ?? 0),
		),
	);

const markersOfType = (subject: string, eventType: string) =>
	Effect.flatMap(sqlClient, (sql) =>
		Effect.map(
			sql<{
				readonly count: string;
			}>`SELECT count(*)::text AS count FROM events WHERE aggregate_type = '$subject' AND aggregate_id = ${subject} AND event_type = ${eventType}`,
			(rows) => Number(rows[0]?.count ?? 0),
		),
	);

const archivedOf = (aggregateId: string) =>
	Effect.flatMap(sqlClient, (sql) =>
		Effect.map(
			sql<{
				readonly archived: boolean;
			}>`SELECT bool_and(archived) AS archived FROM events WHERE aggregate_type = 'Order' AND aggregate_id = ${aggregateId}`,
			(rows) => rows[0]?.archived === true,
		),
	);

describe.skipIf(!pgAvailable)("retention on Postgres", () => {
	for (const driver of pgDrivers) {
		describe(`through ${driver}`, () => {
			let pg: PgFixture;
			let clockScope: Scope.Closeable;
			let clock: TestClock.TestClock;

			const nodeLayer = () =>
				layerPgSubjectKeys({ cacheFor: "1 hour", notifications: false }).pipe(
					Layer.provideMerge(wrapLayer),
					Layer.provideMerge(Layer.succeed(Clock.Clock, clock)),
				);

			beforeEach(async () => {
				pg = await makePgFixture({ driver: driver as PgDriverName });

				await pg.run(
					Effect.gen(function* () {
						yield* installPgEventStore();
						yield* installPgSubjectKeys();
						yield* installPgErasure({
							sources: [retainedCustomer, orderSource],
						});
					}),
				);

				clockScope = Effect.runSync(Scope.make());
				clock = await Effect.runPromise(
					TestClock.make().pipe(Scope.provide(clockScope)),
				);
				await Effect.runPromise(clock.setTime(start));
			});

			afterEach(async () => {
				await pg.teardown();
				await Effect.runPromise(Scope.close(clockScope, Exit.void));
			});

			it("erases data past its rule once across three nodes, and leaves data a day short of it", async () => {
				const main = await pg.node(nodeLayer());

				await main.run(
					Effect.gen(function* () {
						const customers = yield* makeCustomers;

						yield* customers.save(
							"cus-1",
							0,
							[
								registered("cus-1", "Ada", "ada@example.org"),
								deactivated("cus-1"),
							],
							metadata,
						);
						yield* customers.save(
							"cus-2",
							0,
							[registered("cus-2", "Bob", "bob@example.org")],
							metadata,
						);
						yield* clock.adjust("1 day");
						yield* customers.save("cus-2", 1, [deactivated("cus-2")], metadata);
						yield* clock.adjust("29 days");
					}),
				);

				const nodes = await Promise.all([
					pg.node(nodeLayer()),
					pg.node(nodeLayer()),
					pg.node(nodeLayer()),
				]);

				const runs = await Promise.all(
					nodes.map((node) =>
						node.run(
							Effect.gen(function* () {
								const erasure = yield* makePgErasure({
									sources: [retainedCustomer, orderSource],
								});

								return yield* erasure.sweepRetention({ batchSize: 1 });
							}),
						),
					),
				);

				const after = await main.run(
					Effect.gen(function* () {
						const customers = yield* makeCustomers;
						const erasure = yield* makePgErasure({
							sources: [retainedCustomer, orderSource],
						});

						return {
							ada: yield* markerCount("cus-1"),
							bob: yield* markerCount("cus-2"),
							status: yield* erasure.subjectStatus("cus-2"),
							loaded: (yield* customers.load("cus-2")).state,
							met: yield* erasure.erasureRequests({ status: "met" }),
						};
					}),
				);

				expect(runs.flat()).toEqual([
					{
						then: "forget-subject",
						subject: "cus-1",
						aggregate: ["Customer", "cus-1"],
						dueAt: "2026-01-31T00:00:00.000Z",
					},
				]);
				expect(after.ada).toBe(1);
				expect(after.bob).toBe(0);
				expect(after.status).toBe("active");
				expect(after.loaded).toMatchObject({
					name: "Bob",
					email: "bob@example.org",
				});
				expect(after.met.map((entry) => entry.subject)).toEqual(["cus-1"]);

				// A day on, the second customer's rule is met too.
				const later = await main.run(
					Effect.gen(function* () {
						yield* clock.adjust("1 day");

						const erasure = yield* makePgErasure({
							sources: [retainedCustomer, orderSource],
						});

						const swept = yield* erasure.sweepRetention();

						return { swept, bob: yield* markerCount("cus-2") };
					}),
				);

				expect(
					later.swept.map(
						(action) => action.then === "forget-subject" && action.subject,
					),
				).toEqual(["cus-2"]);
				expect(later.bob).toBe(1);
			});

			it("lists exactly what the next run then does, in batches", async () => {
				const main = await pg.node(nodeLayer());

				const result = await main.run(
					Effect.gen(function* () {
						const customers = yield* makeCustomers;
						const orders = yield* makeOrders;

						yield* customers.save(
							"cus-1",
							0,
							[registered("cus-1", "Ada", "ada@example.org")],
							metadata,
						);
						yield* customers.save(
							"cus-2",
							0,
							[registered("cus-2", "Bob", "bob@example.org")],
							metadata,
						);
						yield* orders.save(
							"o-1",
							0,
							[{ _tag: "OrderPlaced", id: "o-1", total: 3 }],
							metadata,
						);
						yield* clock.adjust("10 days");
						yield* customers.save("cus-1", 1, [deactivated("cus-1")], metadata);
						yield* clock.adjust("390 days");
						yield* customers.save(
							"cus-3",
							0,
							[registered("cus-3", "Cy", "cy@example.org")],
							metadata,
						);
						yield* orders.save(
							"o-2",
							0,
							[{ _tag: "OrderPlaced", id: "o-2", total: 5 }],
							metadata,
						);

						const erasure = yield* makePgErasure({
							sources: [retainedCustomer, orderSource],
						});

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
							o1: yield* archivedOf("o-1"),
							o2: yield* archivedOf("o-2"),
							markers: [
								yield* markerCount("cus-1"),
								yield* markerCount("cus-2"),
								yield* markerCount("cus-3"),
							],
						};
					}),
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
				expect(result.o1).toBe(true);
				expect(result.o2).toBe(false);
				expect(result.markers).toEqual([1, 1, 0]);
				expect(
					result.later.map((action) =>
						action.then === "archive" ? action.aggregate[1] : action.subject,
					),
				).toEqual(["cus-1", "cus-2", "cus-3", "o-1", "o-2"]);
			});

			it("defers a forget inside a minimum, restricting the subject, and the sweeper completes it at the date", async () => {
				const main = await pg.node(nodeLayer());
				const request = { reason: "erasure request", actor: "dpo" };

				const before = await main.run(
					Effect.gen(function* () {
						const customers = yield* makeCustomers;

						yield* customers.save(
							"cus-1",
							0,
							[
								registered("cus-1", "Ada", "ada@example.org"),
								deactivated("cus-1"),
							],
							metadata,
						);
						yield* clock.adjust("10 days");

						const erasure = yield* makePgErasure({
							sources: [keptCustomer, orderSource],
						});

						yield* erasure.requestErasure("cus-2");

						const stranger = yield* erasure.forget("cus-9", request);
						const deferred = yield* erasure.forget("cus-1", request);

						yield* clock.adjust("1 day");

						const again = yield* erasure.forget("cus-1", request);

						return {
							stranger: stranger.status,
							deferred,
							again,
							status: yield* erasure.subjectStatus("cus-1"),
							loaded: (yield* customers.load("cus-1")).state,
							forgotten: yield* markersOfType("cus-1", "SubjectForgotten"),
							restricted: yield* markersOfType("cus-1", "SubjectRestricted"),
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
					}),
				);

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
				expect(before.loaded).toMatchObject({ name: "Ada" });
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

				const after = await main.run(
					Effect.gen(function* () {
						yield* clock.setTime(Date.parse("2027-01-01T00:00:00.000Z"));

						const erasure = yield* makePgErasure({
							sources: [keptCustomer, orderSource],
						});

						const swept = yield* erasure.sweepRetention();

						return {
							swept,
							again: yield* erasure.sweepRetention(),
							status: yield* erasure.subjectStatus("cus-1"),
							forgotten: yield* markersOfType("cus-1", "SubjectForgotten"),
							entry: (yield* erasure.erasureRequests({ status: "done" })).find(
								(entry) => entry.subject === "cus-1",
							),
						};
					}),
				);

				expect(after.swept).toEqual(before.dueThen);
				expect(after.again).toEqual([]);
				expect(after.status).toBe("forgotten");
				expect(after.forgotten).toBe(1);
				expect(after.entry).toMatchObject({
					status: "done",
					requestedAt: "2026-01-11T00:00:00.000Z",
					deferredUntil: "2027-01-01T00:00:00.000Z",
					forgottenAt: "2027-01-01T00:00:00.000Z",
				});
			});

			it("brings a ledger made before deferral up, and defers on it", async () => {
				const main = await pg.node(nodeLayer());

				const result = await main.run(
					Effect.gen(function* () {
						const sql = yield* sqlClient;

						yield* sql`ALTER TABLE erasure_requests DROP COLUMN deferred_until`;
						yield* installPgErasure({ sources: [keptCustomer, orderSource] });

						const customers = yield* makeCustomers;

						yield* customers.save(
							"cus-1",
							0,
							[registered("cus-1", "Ada", "ada@example.org")],
							metadata,
						);

						const erasure = yield* makePgErasure({
							sources: [keptCustomer, orderSource],
						});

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
				);

				expect(result.deferred).toBe("deferred");
				expect(result.ledger).toEqual([
					["cus-1", "deferred", "2027-01-01T00:00:00.000Z"],
				]);
			});
		});
	}
});
