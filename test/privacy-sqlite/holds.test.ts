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
import {
	installSqliteAsyncEventRewrites,
	installSqliteEventRewrites,
} from "@lemol/framework/eventstore-sqlite/rewrite";
import { type Erasure, SubjectKeys, encrypted } from "@lemol/framework/privacy";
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
import {
	redactSqliteAsyncEvent,
	redactSqliteEvent,
} from "@lemol/framework/privacy-sqlite/rewrite";
import { Clock, DateTime, Effect, Layer, Schema } from "effect";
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

/** The repositories stamp an event with `occurredAt`, which this moves. */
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

/** What each test needs of one face of SQLite. */
interface Face {
	readonly run: <A, E>(effect: Effect.Effect<A, E, any>) => Promise<A>;
	readonly close: () => void;
	readonly erasure: Effect.Effect<Erasure, DataError, any>;
	readonly keptErasure: Effect.Effect<Erasure, DataError, any>;
	readonly customer: (
		id: string,
		version: number,
		events: ReadonlyArray<CustomerEvent>,
	) => Effect.Effect<void, DataError, any>;
	readonly order: (id: string) => Effect.Effect<void, DataError, any>;
	/** Tombstones on the synchronous face; the asynchronous one has none. */
	readonly tombstone:
		| ((
				aggregate: "Customer" | "Order",
				id: string,
		  ) => Effect.Effect<void, DataError, any>)
		| undefined;
	readonly redact: (
		eventId: string,
		paths: ReadonlyArray<string>,
	) => Effect.Effect<unknown, DataError, any>;
	readonly count: (
		sql: string,
		...params: ReadonlyArray<unknown>
	) => Effect.Effect<number, never, any>;
	readonly firstEvent: (id: string) => Effect.Effect<string, never, any>;
}

const redactOptions = { reason: "erasure request", actor: "dpo", sources };

const syncFace = async (
	open: () => { readonly db: SqliteDatabase; readonly close: () => void },
): Promise<Face> => {
	const handle = open();

	for (const statement of schema) handle.db.exec(statement);

	const db = Layer.succeed(SqliteDatabase, handle.db);

	await Effect.runPromise(
		Effect.gen(function* () {
			yield* installSqliteSubjectKeys();
			yield* installSqliteErasure({ sources });
			yield* installSqliteEventRewrites();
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
		order: (id) =>
			Effect.flatMap(makeSQLiteRepository(orderSource), (orders) =>
				Effect.asVoid(
					Effect.fromResult(
						orders.save(
							id,
							0,
							[{ _tag: "OrderPlaced", id, total: 3 }],
							metadata,
						),
					),
				),
			),
		tombstone: (aggregate, id) =>
			aggregate === "Customer"
				? Effect.flatMap(makeSQLiteRepository(retainedCustomer), (customers) =>
						Effect.fromResult(customers.tombstone(id)),
					)
				: Effect.flatMap(makeSQLiteRepository(orderSource), (orders) =>
						Effect.fromResult(orders.tombstone(id)),
					),
		redact: (eventId, paths) =>
			redactSqliteEvent(eventId, paths, redactOptions),
		count: (sql, ...params) =>
			Effect.sync(() =>
				Number(
					(handle.db.get(sql, ...params) as { readonly count: number | bigint })
						.count,
				),
			),
		firstEvent: (id) =>
			Effect.sync(
				() =>
					(
						handle.db.get(
							"SELECT event_id FROM events WHERE aggregate_id = ? ORDER BY global_seq LIMIT 1",
							id,
						) as { readonly event_id: string }
					).event_id,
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
			yield* installSqliteAsyncEventRewrites();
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
		order: (id) =>
			Effect.flatMap(makeAsyncSQLiteRepository(orderSource), (orders) =>
				Effect.asVoid(
					orders.save(id, 0, [{ _tag: "OrderPlaced", id, total: 3 }], metadata),
				),
			),
		tombstone: undefined,
		redact: (eventId, paths) =>
			redactSqliteAsyncEvent(eventId, paths, redactOptions),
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
		firstEvent: (id) =>
			Effect.promise(
				async () =>
					(await handle.db.get<{ readonly event_id: string }>(
						"SELECT event_id FROM events WHERE aggregate_id = ? ORDER BY global_seq LIMIT 1",
						id,
					))!.event_id,
			),
	};
};

const markersOfType = (face: Face, subject: string, eventType: string) =>
	face.count(
		"SELECT count(*) AS count FROM events WHERE aggregate_type = '$subject' AND aggregate_id = ? AND event_type = ?",
		subject,
		eventType,
	);

const eventsOf = (face: Face, aggregateType: string, aggregateId: string) =>
	face.count(
		"SELECT count(*) AS count FROM events WHERE aggregate_type = ? AND aggregate_id = ?",
		aggregateType,
		aggregateId,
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

/** The failure's tag and what it names, or `ok`. */
const outcome = <A, E, R>(effect: Effect.Effect<A, E, R>) =>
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

const faces: ReadonlyArray<readonly [string, () => Promise<Face>]> = [
	...sqliteDrivers.map(
		([name, open]) => [`synchronous ${name}`, () => syncFace(open)] as const,
	),
	...asyncSqliteDrivers.map(
		([name, open]) => [`asynchronous ${name}`, () => asyncFace(open)] as const,
	),
];

describe("retention holds on SQLite", () => {
	for (const [name, makeFace] of faces) {
		it(`under a hold, forget, the sweeper, tombstone and redact change nothing and answer OnHold; after release the erasure runs, on ${name}`, async () => {
			const face = await makeFace();

			try {
				const result = await face.run(
					onTestClock(
						Effect.gen(function* () {
							yield* face.customer("cus-2", 0, [
								registered("cus-2", "Bob", "bob@example.org"),
								deactivated("cus-2"),
							]);
							yield* advance("31 days");

							const erasure = yield* face.erasure;
							const placed = yield* erasure.placeHold(
								{ subject: "cus-2" },
								hold,
							);

							const again = yield* erasure.placeHold(
								{ subject: "cus-2" },
								hold,
							);

							const eventId = yield* face.firstEvent("cus-2");

							const held = {
								forget: yield* outcome(erasure.forget("cus-2", request)),
								due: yield* erasure.retentionDue(),
								swept: yield* erasure.sweepRetention(),
								tombstone:
									face.tombstone === undefined
										? undefined
										: yield* outcome(face.tombstone("Customer", "cus-2")),
								redact: yield* outcome(face.redact(eventId, ["name"])),
								status: yield* erasure.subjectStatus("cus-2"),
								events: yield* eventsOf(face, "Customer", "cus-2"),
								forgotten: yield* markersOfType(
									face,
									"cus-2",
									"SubjectForgotten",
								),
								placedMarkers: yield* markersOfType(
									face,
									"cus-2",
									"SubjectHoldPlaced",
								),
								ledger: (yield* erasure.erasureRequests()).map((entry) => [
									entry.subject,
									entry.status,
									entry.heldReason,
								]),
								listed: (yield* erasure.erasureRequests({
									status: "held",
								})).map((entry) => entry.subject),
							};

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
								placed,
								again: again.appended,
								held,
								lifted: lifted.appended,
								liftedAgain: liftedAgain.appended,
								ledger,
								swept: swept.map((action) =>
									action.then === "archive" ? action.aggregate : action.subject,
								),
								status: yield* erasure.subjectStatus("cus-2"),
								released: yield* markersOfType(
									face,
									"cus-2",
									"SubjectHoldReleased",
								),
							};
						}),
					),
				);

				const aggregateHeld = {
					_tag: "OnHold",
					subject: undefined,
					aggregate: ["Customer", "cus-2"] as const,
					reason: "claim 2026-114",
				};

				expect(result.placed).toMatchObject({
					stream: "cus-2",
					subject: "cus-2",
					reason: "claim 2026-114",
					actor: "legal-1",
					appended: true,
				});
				expect(result.again).toBe(false);
				expect(result.held.forget).toEqual({
					_tag: "OnHold",
					subject: "cus-2",
					aggregate: undefined,
					reason: "claim 2026-114",
				});
				expect(result.held.due).toEqual([]);
				expect(result.held.swept).toEqual([]);

				if (result.held.tombstone !== undefined) {
					expect(result.held.tombstone).toEqual(aggregateHeld);
				}

				expect(result.held.redact).toEqual(aggregateHeld);
				expect(result.held.status).toBe("active");
				expect(result.held.events).toBe(2);
				expect(result.held.forgotten).toBe(0);
				expect(result.held.placedMarkers).toBe(1);
				expect(result.held.ledger).toEqual([
					["cus-2", "held", "claim 2026-114"],
				]);
				expect(result.held.listed).toEqual(["cus-2"]);
				expect(result.lifted).toBe(true);
				expect(result.liftedAgain).toBe(false);
				expect(result.ledger).toEqual([["cus-2", "deferred"]]);
				expect(result.swept).toEqual(["cus-2"]);
				expect(result.status).toBe("forgotten");
				expect(result.released).toBe(1);
			} finally {
				face.close();
			}
		});

		it(`a hold over a deferred request shows held, and after release the sweeper completes it at its date, on ${name}`, async () => {
			const face = await makeFace();

			try {
				const result = await face.run(
					onTestClock(
						Effect.gen(function* () {
							yield* face.customer("cus-1", 0, [
								registered("cus-1", "Ada", "ada@example.org"),
								deactivated("cus-1"),
							]);

							const erasure = yield* face.keptErasure;
							const deferred = yield* erasure.forget("cus-1", request);

							yield* erasure.placeHold({ subject: "cus-1" }, hold);

							const whileHeld = (yield* erasure.erasureRequests()).map(
								(entry) => [entry.subject, entry.status, entry.deferredUntil],
							);

							yield* TestClock.setTime(Date.parse("2027-01-01T00:00:00.000Z"));

							const sweptHeld = yield* erasure.sweepRetention();

							yield* erasure.releaseHold({ subject: "cus-1" }, hold);

							const afterRelease = (yield* erasure.erasureRequests()).map(
								(entry) => [entry.subject, entry.status],
							);

							return {
								deferred: deferred.status,
								whileHeld,
								sweptHeld,
								afterRelease,
								swept: yield* erasure.sweepRetention(),
								status: yield* erasure.subjectStatus("cus-1"),
							};
						}),
					),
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
			} finally {
				face.close();
			}
		});

		it(`a hold over an aggregate stops its archive and tombstone, on ${name}`, async () => {
			const face = await makeFace();

			try {
				const result = await face.run(
					onTestClock(
						Effect.gen(function* () {
							yield* face.order("o-1");
							yield* advance("400 days");

							const erasure = yield* face.erasure;
							const target = { aggregate: ["Order", "o-1"] as const };
							const placed = yield* erasure.placeHold(target, hold);
							const due = yield* erasure.retentionDue();
							const swept = yield* erasure.sweepRetention();

							const tombstone =
								face.tombstone === undefined
									? undefined
									: yield* outcome(face.tombstone("Order", "o-1"));

							const kept = yield* unarchivedOf(face, "o-1");

							yield* erasure.releaseHold(target, hold);

							return {
								placed,
								due,
								swept,
								tombstone,
								kept,
								marker: yield* markersOfType(face, "o-1", "SubjectHoldPlaced"),
								after: yield* erasure.sweepRetention(),
								archived: yield* unarchivedOf(face, "o-1"),
							};
						}),
					),
				);

				expect(result.placed).toMatchObject({
					stream: "o-1",
					aggregate: ["Order", "o-1"] as const,
					appended: true,
				});
				expect(result.due).toEqual([]);
				expect(result.swept).toEqual([]);

				if (result.tombstone !== undefined) {
					expect(result.tombstone).toEqual({
						_tag: "OnHold",
						subject: undefined,
						aggregate: ["Order", "o-1"] as const,
						reason: "claim 2026-114",
					});
				}

				expect(result.kept).toBe(1);
				expect(result.marker).toBe(1);
				expect(result.after.map((action) => action.then)).toEqual(["archive"]);
				expect(result.archived).toBe(0);
			} finally {
				face.close();
			}
		});

		it(`a key past its end under a hold stays readable and is not swept, and goes after release, on ${name}`, async () => {
			const face = await makeFace();

			try {
				const result = await face.run(
					onTestClock(
						Effect.gen(function* () {
							const keys = yield* SubjectKeys;
							const erasure = yield* face.erasure;

							const key = yield* keys.keyFor("cus-5", {
								expiresAt: DateTime.makeUnsafe(start + 86_400_000),
							});

							yield* erasure.placeHold({ subject: "cus-5" }, hold);
							yield* advance("2 days");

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
					),
				);

				expect(result.swept).toBe(0);
				expect(result.opened).toBe("ok");
				expect(result.status).not.toBe("destroyed");
				expect(result.after).toBe(1);
				expect(result.finally).toBe("destroyed");
			} finally {
				face.close();
			}
		});

		it(`a hold placed racing a forget either stops it or comes after it, never both, on ${name}`, async () => {
			const face = await makeFace();

			try {
				for (let round = 0; round < 5; round++) {
					const subject = `cus-race-${round}`;

					const result = await face.run(
						onTestClock(
							Effect.gen(function* () {
								yield* face.customer(subject, 0, [
									registered(subject, "Cy", "cy@example.org"),
								]);

								const [one, two] = [yield* face.erasure, yield* face.erasure];

								const [forget, placed] = yield* Effect.all(
									[
										outcome(one.forget(subject, request)),
										outcome(two.placeHold({ subject }, hold)),
									],
									{ concurrency: "unbounded" },
								);

								return {
									forget,
									placed,
									after: {
										status: yield* one.subjectStatus(subject),
										holds: yield* markersOfType(
											face,
											subject,
											"SubjectHoldPlaced",
										),
										forgotten: yield* markersOfType(
											face,
											subject,
											"SubjectForgotten",
										),
									},
								};
							}),
						),
					);

					if (result.forget === "ok") {
						expect(result.placed).toMatchObject({ _tag: "SubjectForgotten" });
						expect(result.after).toEqual({
							status: "forgotten",
							holds: 0,
							forgotten: 1,
						});
					} else {
						expect(result.forget).toMatchObject({ _tag: "OnHold", subject });
						expect(result.placed).toBe("ok");
						expect(result.after).toEqual({
							status: "active",
							holds: 1,
							forgotten: 0,
						});
					}
				}
			} finally {
				face.close();
			}
		});
	}
});
