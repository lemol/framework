import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import {
	installPgEventStore,
	makePgRepository,
} from "@lemol/framework/eventstore-pg";
import { installPgEventRewrites } from "@lemol/framework/eventstore-pg/rewrite";
import { SubjectKeys, encrypted } from "@lemol/framework/privacy";
import {
	installPgErasure,
	installPgSubjectKeys,
	layerPgSubjectKeys,
	makePgErasure,
} from "@lemol/framework/privacy-pg";
import { redactPgEvent } from "@lemol/framework/privacy-pg/rewrite";
import { Clock, DateTime, Effect, Exit, Layer, Schema, Scope } from "effect";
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

const sources = [retainedCustomer, orderSource];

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

const count = (query: string, ...params: ReadonlyArray<string>) =>
	Effect.flatMap(sqlClient, (sql) =>
		Effect.map(sql.unsafe<{ readonly count: string }>(query, params), (rows) =>
			Number(rows[0]?.count ?? 0),
		),
	);

const markersOfType = (subject: string, eventType: string) =>
	count(
		"SELECT count(*)::text AS count FROM events WHERE aggregate_type = '$subject' AND aggregate_id = $1 AND event_type = $2",
		subject,
		eventType,
	);

const eventsOf = (aggregateType: string, aggregateId: string) =>
	count(
		"SELECT count(*)::text AS count FROM events WHERE aggregate_type = $1 AND aggregate_id = $2",
		aggregateType,
		aggregateId,
	);

const unarchivedOf = (aggregateId: string) =>
	count(
		"SELECT count(*)::text AS count FROM events WHERE aggregate_type = 'Order' AND aggregate_id = $1 AND NOT archived",
		aggregateId,
	);

const firstEventOf = (aggregateId: string) =>
	Effect.flatMap(sqlClient, (sql) =>
		Effect.map(
			sql<{
				readonly event_id: string;
			}>`SELECT event_id::text AS event_id FROM events WHERE aggregate_type = 'Customer' AND aggregate_id = ${aggregateId} ORDER BY global_seq LIMIT 1`,
			(rows) => rows[0]!.event_id,
		),
	);

/** The failure's tag and what it names, or `ok`. */
const outcome = <A, E>(effect: Effect.Effect<A, E, any>) =>
	Effect.match(effect, {
		onFailure: (error) => {
			const failure = error as {
				readonly _tag: string;
				readonly subject?: string;
				readonly aggregate?: readonly [string, string];
				readonly reason?: string;
			};

			return {
				_tag: failure._tag,
				subject: failure.subject,
				aggregate: failure.aggregate,
				reason: failure.reason,
			};
		},
		onSuccess: () => "ok" as const,
	});

const hold = { reason: "claim 2026-114", actor: "legal-1" };
const request = { reason: "erasure request", actor: "dpo" };

describe.skipIf(!pgAvailable)("retention holds on Postgres", () => {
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
						yield* installPgErasure({ sources });
						yield* installPgEventRewrites();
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

			it("under a hold, forget, the sweeper, tombstone and redact change nothing and answer OnHold; after release the erasure runs", async () => {
				const main = await pg.node(nodeLayer());

				const held = await main.run(
					Effect.gen(function* () {
						const customers = yield* makeCustomers;

						yield* customers.save(
							"cus-2",
							0,
							[
								registered("cus-2", "Bob", "bob@example.org"),
								deactivated("cus-2"),
							],
							metadata,
						);
						yield* clock.adjust("31 days");

						const erasure = yield* makePgErasure({ sources });
						const placed = yield* erasure.placeHold({ subject: "cus-2" }, hold);
						const again = yield* erasure.placeHold({ subject: "cus-2" }, hold);
						const eventId = yield* firstEventOf("cus-2");

						return {
							placed,
							again: again.appended,
							forget: yield* outcome(erasure.forget("cus-2", request)),
							due: yield* erasure.retentionDue(),
							swept: yield* erasure.sweepRetention(),
							tombstone: yield* outcome(customers.tombstone("cus-2")),
							redact: yield* outcome(
								redactPgEvent(eventId, ["name"], {
									...request,
									sources,
								}),
							),
							status: yield* erasure.subjectStatus("cus-2"),
							loaded: (yield* customers.load("cus-2")).state,
							events: yield* eventsOf("Customer", "cus-2"),
							forgotten: yield* markersOfType("cus-2", "SubjectForgotten"),
							placedMarkers: yield* markersOfType("cus-2", "SubjectHoldPlaced"),
							ledger: (yield* erasure.erasureRequests()).map((entry) => [
								entry.subject,
								entry.status,
								entry.heldReason,
							]),
							listed: (yield* erasure.erasureRequests({ status: "held" })).map(
								(entry) => entry.subject,
							),
						};
					}),
				);

				const onHold = {
					_tag: "OnHold",
					subject: "cus-2",
					aggregate: undefined,
					reason: "claim 2026-114",
				};

				expect(held.placed).toMatchObject({
					stream: "cus-2",
					subject: "cus-2",
					reason: "claim 2026-114",
					actor: "legal-1",
					appended: true,
				});
				expect(held.again).toBe(false);
				expect(held.forget).toEqual(onHold);
				expect(held.due).toEqual([]);
				expect(held.swept).toEqual([]);
				expect(held.tombstone).toEqual({
					_tag: "OnHold",
					subject: undefined,
					aggregate: ["Customer", "cus-2"] as const,
					reason: "claim 2026-114",
				});
				expect(held.redact).toEqual({
					_tag: "OnHold",
					subject: undefined,
					aggregate: ["Customer", "cus-2"] as const,
					reason: "claim 2026-114",
				});
				expect(held.status).toBe("active");
				expect(held.loaded).toMatchObject({ name: "Bob" });
				expect(held.events).toBe(2);
				expect(held.forgotten).toBe(0);
				expect(held.placedMarkers).toBe(1);
				expect(held.ledger).toEqual([["cus-2", "held", "claim 2026-114"]]);
				expect(held.listed).toEqual(["cus-2"]);

				const released = await main.run(
					Effect.gen(function* () {
						const erasure = yield* makePgErasure({ sources });
						const lifted = yield* erasure.releaseHold(
							{ subject: "cus-2" },
							hold,
						);

						const liftedAgain = yield* erasure.releaseHold(
							{ subject: "cus-2" },
							hold,
						);

						const ledger = (yield* erasure.erasureRequests()).map((entry) => [
							entry.subject,
							entry.status,
						]);

						const swept = yield* erasure.sweepRetention();

						return {
							lifted: lifted.appended,
							liftedAgain: liftedAgain.appended,
							ledger,
							swept: swept.map((action) =>
								action.then === "archive" ? action.aggregate : action.subject,
							),
							status: yield* erasure.subjectStatus("cus-2"),
							releasedMarkers: yield* markersOfType(
								"cus-2",
								"SubjectHoldReleased",
							),
							done: (yield* erasure.erasureRequests({ status: "done" })).map(
								(entry) => entry.subject,
							),
						};
					}),
				);

				expect(released.lifted).toBe(true);
				expect(released.liftedAgain).toBe(false);
				expect(released.ledger).toEqual([["cus-2", "deferred"]]);
				expect(released.swept).toEqual(["cus-2"]);
				expect(released.status).toBe("forgotten");
				expect(released.releasedMarkers).toBe(1);
				expect(released.done).toEqual(["cus-2"]);
			});

			it("a hold over a deferred request shows held, and after release the sweeper completes it at its date", async () => {
				const main = await pg.node(nodeLayer());

				const result = await main.run(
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

						const erasure = yield* makePgErasure({
							sources: [keptCustomer, orderSource],
						});

						const deferred = yield* erasure.forget("cus-1", request);

						yield* erasure.placeHold({ subject: "cus-1" }, hold);

						const whileHeld = (yield* erasure.erasureRequests()).map(
							(entry) => [entry.subject, entry.status, entry.deferredUntil],
						);

						yield* clock.setTime(Date.parse("2027-01-01T00:00:00.000Z"));

						const sweptHeld = yield* erasure.sweepRetention();

						yield* erasure.releaseHold({ subject: "cus-1" }, hold);

						const afterRelease = (yield* erasure.erasureRequests()).map(
							(entry) => [entry.subject, entry.status],
						);

						const swept = yield* erasure.sweepRetention();

						return {
							deferred: deferred.status,
							whileHeld,
							sweptHeld,
							afterRelease,
							swept,
							status: yield* erasure.subjectStatus("cus-1"),
						};
					}),
				);

				expect(result.deferred).toBe("deferred");
				expect(result.whileHeld).toEqual([
					["cus-1", "held", "2027-01-01T00:00:00.000Z"],
				]);
				expect(result.sweptHeld).toEqual([]);
				expect(result.afterRelease).toEqual([["cus-1", "deferred"]]);
				expect(result.swept).toEqual([
					{
						then: "forget-deferred",
						subject: "cus-1",
						dueAt: "2027-01-01T00:00:00.000Z",
					},
				]);
				expect(result.status).toBe("forgotten");
			});

			it("a hold over an aggregate stops its archive and tombstone, and marks the framework's stream", async () => {
				const main = await pg.node(nodeLayer());

				const result = await main.run(
					Effect.gen(function* () {
						const orders = yield* makeOrders;

						yield* orders.save(
							"o-1",
							0,
							[{ _tag: "OrderPlaced", id: "o-1", total: 3 }],
							metadata,
						);
						yield* clock.adjust("400 days");

						const erasure = yield* makePgErasure({ sources });
						const target = { aggregate: ["Order", "o-1"] as const };
						const placed = yield* erasure.placeHold(target, hold);
						const due = yield* erasure.retentionDue();
						const swept = yield* erasure.sweepRetention();
						const tombstone = yield* outcome(orders.tombstone("o-1"));
						const kept = yield* unarchivedOf("o-1");

						yield* erasure.releaseHold(target, hold);

						return {
							placed,
							due,
							swept,
							tombstone,
							kept,
							marker: yield* markersOfType("o-1", "SubjectHoldPlaced"),
							after: yield* erasure.sweepRetention(),
							archived: yield* unarchivedOf("o-1"),
						};
					}),
				);

				expect(result.placed).toMatchObject({
					stream: "o-1",
					aggregate: ["Order", "o-1"] as const,
					appended: true,
				});
				expect(result.due).toEqual([]);
				expect(result.swept).toEqual([]);
				expect(result.tombstone).toEqual({
					_tag: "OnHold",
					subject: undefined,
					aggregate: ["Order", "o-1"] as const,
					reason: "claim 2026-114",
				});
				expect(result.kept).toBe(1);
				expect(result.marker).toBe(1);
				expect(result.after.map((action) => action.then)).toEqual(["archive"]);
				expect(result.archived).toBe(0);
			});

			it("a key past its end under a hold stays readable and is not swept, and goes after release", async () => {
				const main = await pg.node(nodeLayer());

				const result = await main.run(
					Effect.gen(function* () {
						const keys = yield* SubjectKeys;
						const erasure = yield* makePgErasure({ sources });

						const key = yield* keys.keyFor("cus-5", {
							expiresAt: DateTime.makeUnsafe(start + 86_400_000),
						});

						yield* erasure.placeHold({ subject: "cus-5" }, hold);
						yield* clock.adjust("2 days");

						const swept = yield* keys.sweepExpired();
						const opened = yield* outcome(keys.open(key.keyId, key.version));
						const status = (yield* keys.status("cus-5")).state;

						yield* erasure.releaseHold({ subject: "cus-5" }, hold);

						const after = yield* keys.sweepExpired();

						return {
							swept: swept.destroyed,
							opened,
							status,
							after: after.destroyed,
							finally: (yield* keys.status("cus-5")).state,
						};
					}),
				);

				expect(result.swept).toBe(0);
				expect(result.opened).toBe("ok");
				expect(result.status).not.toBe("destroyed");
				expect(result.after).toBe(1);
				expect(result.finally).toBe("destroyed");
			});

			it("a hold placed racing a forget either stops it or comes after it, never both", async () => {
				for (let round = 0; round < 5; round++) {
					const subject = `cus-race-${round}`;
					const [writer, other] = await Promise.all([
						pg.node(nodeLayer()),
						pg.node(nodeLayer()),
					]);

					await writer.run(
						Effect.gen(function* () {
							const customers = yield* makeCustomers;

							yield* customers.save(
								subject,
								0,
								[registered(subject, "Cy", "cy@example.org")],
								metadata,
							);
						}),
					);

					const [forget, placed] = await Promise.all([
						writer.run(
							Effect.flatMap(makePgErasure({ sources }), (erasure) =>
								outcome(erasure.forget(subject, request)),
							),
						),
						other.run(
							Effect.flatMap(makePgErasure({ sources }), (erasure) =>
								outcome(erasure.placeHold({ subject }, hold)),
							),
						),
					]);

					const after = await writer.run(
						Effect.gen(function* () {
							const erasure = yield* makePgErasure({ sources });

							return {
								status: yield* erasure.subjectStatus(subject),
								holds: yield* markersOfType(subject, "SubjectHoldPlaced"),
								forgotten: yield* markersOfType(subject, "SubjectForgotten"),
							};
						}),
					);

					if (forget === "ok") {
						expect(placed).toMatchObject({ _tag: "SubjectForgotten" });
						expect(after).toEqual({
							status: "forgotten",
							holds: 0,
							forgotten: 1,
						});
					} else {
						expect(forget).toMatchObject({ _tag: "OnHold", subject });
						expect(placed).toBe("ok");
						expect(after).toEqual({ status: "active", holds: 1, forgotten: 0 });
					}
				}
			});
		});
	}
});
