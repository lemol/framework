import { beforeEach, afterEach, describe, expect, it } from "bun:test";
import {
	type EventSource,
	type PayloadTransform,
	defineProjection,
	isSubjectForgotten,
	on,
} from "@lemol/framework/core";
import {
	installPgEventStore,
	type PgRepository,
	installSchema,
	makePgRepository,
	makePgTaggedEventStore,
} from "@lemol/framework/eventstore-pg";
import {
	PgCommandBus,
	installPgCommandBus,
	makePgCommandBusLayer,
} from "@lemol/framework/monolith-pg";
import {
	installPgSubscriptions,
	makePgProjector,
} from "@lemol/framework/utils-pg";
import { Context, Effect, Layer } from "effect";
import { SqlClient } from "effect/sql/SqlClient";
import {
	type Counter,
	type CounterEvent,
	CounterEventCodec,
	type CounterCommand,
	CounterSnapshot,
	counted,
	counterConfig,
	counterWorkflows,
	metadata,
} from "../support/counter";
import { type PgFixture, makePgFixture, pgAvailable } from "../support/pg";
import {
	forget,
	isEventContext,
	makeSealed,
	sealedTablesSql,
} from "../support/sealed-pg";
import { type SpecEvent, SpecEventCodec } from "../support/tagged-store-suite";

const counterSource: EventSource<CounterEvent> = {
	aggregateType: "Counter",
	events: CounterEventCodec,
	schemaVersion: 1,
};

const TOTALS_SQL = `CREATE TABLE IF NOT EXISTS counter_totals (id text PRIMARY KEY, total numeric NOT NULL)`;

const totalsProjection = (payload: PayloadTransform) =>
	defineProjection({
		name: "counter_totals",
		on: [
			on(
				{ ...counterSource, payload },
				{
					Counted: (event) =>
						Effect.gen(function* () {
							const sql = yield* SqlClient;

							yield* sql`
								INSERT INTO counter_totals (id, total) VALUES (${event.id}, ${event.amount.toString()}::numeric)
								ON CONFLICT (id) DO UPDATE SET total = counter_totals.total + excluded.total
							`;
						}),
				},
			),
		],
		reset: Effect.gen(function* () {
			const sql = yield* SqlClient;

			yield* sql`DELETE FROM counter_totals`;
		}),
	});

const readTotals = Effect.gen(function* () {
	const sql = yield* SqlClient;

	const rows = yield* sql<{ readonly id: string; readonly total: string }>`
		SELECT id, total::text AS total FROM counter_totals ORDER BY id
	`;

	return rows.map((row) => [row.id, row.total] as const);
});

describe.skipIf(!pgAvailable)("payload transforms on Postgres", () => {
	let pg: PgFixture;

	beforeEach(async () => {
		pg = await makePgFixture();
		await pg.run(installPgEventStore());
		await pg.run(installPgSubscriptions());
		await pg.run(installPgCommandBus());
		await pg.run(installSchema([...sealedTablesSql, TOTALS_SQL]));
	});

	afterEach(() => pg.teardown());

	const id = () => `counter-${crypto.randomUUID()}`;

	const sealedRepository = (
		payload: PayloadTransform,
		extra: { readonly every?: number } = {},
	) =>
		makePgRepository<string, Counter, CounterEvent>({
			...counterConfig,
			payload,
			snapshots:
				extra.every === undefined
					? undefined
					: { codec: CounterSnapshot, schemaVersion: 1, every: extra.every },
		});

	it("stores the encoded payload, bound to the event's id, and reads it back", async () => {
		const aggregate = id();

		const result = await pg.run(
			Effect.gen(function* () {
				const sql = yield* SqlClient;
				const { transform, calls } = yield* makeSealed();
				const repo = yield* sealedRepository(transform);

				const stored = yield* repo.append(
					aggregate,
					0,
					[counted(aggregate, 4n), counted(aggregate, 5n)],
					metadata,
				);

				const raw = yield* sql<{ readonly payload: string }>`
					SELECT payload::text AS payload FROM events WHERE aggregate_id = ${aggregate} ORDER BY version
				`;

				const indexed = yield* sql<{ readonly event_id: string }>`
					SELECT event_id::text AS event_id FROM sealed_index WHERE subject = ${aggregate} ORDER BY event_id
				`;

				return {
					stored,
					raw: raw.map((row) => JSON.parse(row.payload)),
					indexed: indexed.map((row) => row.event_id),
					encoded: calls.encoded,
					loaded: yield* repo.load(aggregate),
				};
			}),
		);

		expect(result.loaded.state.total).toBe(9n);
		expect(result.loaded.version).toBe(2);

		for (const payload of result.raw) {
			expect(Object.keys(payload)).toEqual(["sealed"]);
		}

		expect(result.stored.map((event) => event.payload)).toEqual(result.raw);

		expect(result.encoded).toEqual(
			result.stored.map((event) => ({
				kind: "event",
				aggregateType: "Counter",
				aggregateId: aggregate,
				eventType: "Counted",
				schemaVersion: 1,
				eventId: event.eventId,
			})),
		);

		expect(result.indexed).toEqual(
			result.stored.map((event) => event.eventId).toSorted(),
		);
	});

	it("forgets a subject's events and snapshot by deleting its key, and no other", async () => {
		const [forgottenId, keptId] = [id(), id()];

		const result = await pg.run(
			Effect.gen(function* () {
				const sql = yield* SqlClient;
				const { transform } = yield* makeSealed();
				const repo = yield* sealedRepository(transform, { every: 1 });

				for (const aggregate of [forgottenId, keptId]) {
					yield* repo.save(
						aggregate,
						0,
						[counted(aggregate, 1n), counted(aggregate, 2n)],
						metadata,
					);
					// Writes the snapshot.
					yield* repo.load(aggregate);
				}

				const snapshots = yield* sql<{
					readonly aggregate_id: string;
					readonly payload: string;
				}>`SELECT aggregate_id, payload::text AS payload FROM snapshots`;

				const eventsBefore = yield* sql<{ readonly payload: string }>`
					SELECT payload::text AS payload FROM events ORDER BY global_seq
				`;

				yield* forget(forgottenId);

				const eventsAfter = yield* sql<{ readonly payload: string }>`
					SELECT payload::text AS payload FROM events ORDER BY global_seq
				`;

				// Without the snapshot, the events alone are unreadable too.
				const withoutSnapshots = yield* sealedRepository(transform);

				return {
					snapshots: snapshots.map((row) => JSON.parse(row.payload)),
					rewritten:
						JSON.stringify(eventsBefore) !== JSON.stringify(eventsAfter),
					fromSnapshot: yield* Effect.flip(repo.load(forgottenId)),
					fromEvents: yield* Effect.flip(withoutSnapshots.load(forgottenId)),
					kept: yield* repo.load(keptId),
				};
			}),
		);

		expect(result.snapshots).toHaveLength(2);

		for (const payload of result.snapshots) {
			expect(Object.keys(payload)).toEqual(["sealed"]);
		}

		expect(result.rewritten).toBe(false);

		expect(isSubjectForgotten(result.fromSnapshot)).toBe(true);
		expect(result.fromSnapshot).toMatchObject({
			_tag: "SubjectForgotten",
			aggregateType: "Counter",
			aggregateId: forgottenId,
			eventId: undefined,
		});

		expect(result.fromEvents).toMatchObject({
			_tag: "SubjectForgotten",
			aggregateId: forgottenId,
		});
		expect(
			(result.fromEvents as { readonly eventId?: string }).eventId,
		).toBeString();

		expect(result.kept.state.total).toBe(3n);
		expect(result.kept.version).toBe(2);
	});

	it("runs the upcasters on the decoded payload, given the version it was written at", async () => {
		const aggregate = id();

		const result = await pg.run(
			Effect.gen(function* () {
				const { transform, calls } = yield* makeSealed();
				const old = yield* sealedRepository(transform);

				yield* old.save(aggregate, 0, [counted(aggregate, 3n)], metadata);

				const current = yield* makePgRepository<string, Counter, CounterEvent>({
					...counterConfig,
					schemaVersion: 2,
					payload: transform,
					upcasters: {
						Counted: {
							1: (payload) => {
								const { amount, ...rest } = payload as {
									readonly amount: string;
								};

								return { ...rest, amount: `${amount}0` };
							},
						},
					},
				});

				const loaded = yield* current.load(aggregate);

				return { loaded, decoded: calls.decoded };
			}),
		);

		expect(result.loaded.state.total).toBe(30n);
		expect(result.decoded.map((context) => context.schemaVersion)).toEqual([1]);
	});

	it("commits what the transform writes with the events, and nothing of a failed append", async () => {
		const [aggregate, refused, rolledBack] = [id(), id(), id()];

		const result = await pg.run(
			Effect.gen(function* () {
				const sql = yield* SqlClient;
				const { transform } = yield* makeSealed({ failFor: refused });
				const repo = yield* sealedRepository(transform);

				yield* repo.save(aggregate, 0, [counted(aggregate, 1n)], metadata);

				// A stale writer: its rows go with its events.
				const stale = yield* Effect.flip(
					repo.save(
						aggregate,
						0,
						[counted(aggregate, 5n), counted(aggregate, 6n)],
						metadata,
					),
				);

				// The transform itself fails, after writing its rows.
				const failed = yield* Effect.flip(
					repo.save(refused, 0, [counted(refused, 1n)], metadata),
				);

				// The caller's transaction rolls back after the append.
				yield* sql
					.withTransaction(
						Effect.andThen(
							repo.save(rolledBack, 0, [counted(rolledBack, 1n)], metadata),
							Effect.fail("abandon" as const),
						),
					)
					.pipe(Effect.flip);

				const count = (table: "sealed_index" | "subject_keys" | "events") =>
					Effect.map(
						table === "events"
							? sql<{ readonly n: string }>`
									SELECT count(*)::text AS n FROM events
									WHERE aggregate_id IN (${aggregate}, ${refused}, ${rolledBack})
									GROUP BY aggregate_id ORDER BY aggregate_id
								`
							: sql<{ readonly n: string }>`
									SELECT count(*)::text AS n FROM ${sql(table)}
									WHERE subject IN (${aggregate}, ${refused}, ${rolledBack})
									GROUP BY subject ORDER BY subject
								`,
						(rows) => rows.map((row) => Number(row.n)),
					);

				return {
					stale,
					failed,
					index: yield* count("sealed_index"),
					keys: yield* count("subject_keys"),
					events: yield* count("events"),
					loaded: yield* repo.load(aggregate),
				};
			}),
		);

		expect(result.stale._tag).toBe("ConcurrencyConflict");
		expect(result.failed).toMatchObject({
			_tag: "StorageError",
			message: `Refused to seal ${refused}`,
		});
		// Only the first aggregate's one event left anything behind.
		expect(result.index).toEqual([1]);
		expect(result.keys).toEqual([1]);
		expect(result.events).toEqual([1]);
		expect(result.loaded.state.total).toBe(1n);
	});

	it("decodes a load of five hundred events with one decodeMany", async () => {
		const aggregate = id();

		const result = await pg.run(
			Effect.gen(function* () {
				const { transform, calls } = yield* makeSealed();
				const repo = yield* sealedRepository(transform);

				yield* repo.save(
					aggregate,
					0,
					Array.from({ length: 500 }, () => counted(aggregate, 1n)),
					metadata,
				);

				const loaded = yield* repo.load(aggregate);

				return { loaded, decodeMany: calls.decodeMany, decode: calls.decode };
			}),
		);

		expect(result.loaded.state.total).toBe(500n);
		expect(result.loaded.version).toBe(500);
		expect(result.decodeMany).toEqual([500]);
		expect(result.decode).toBe(0);
	});

	it("decodes each event on its own without decodeMany", async () => {
		const aggregate = id();

		const result = await pg.run(
			Effect.gen(function* () {
				const { transform, calls } = yield* makeSealed({ perEvent: true });
				const repo = yield* sealedRepository(transform);

				yield* repo.save(
					aggregate,
					0,
					[
						counted(aggregate, 1n),
						counted(aggregate, 2n),
						counted(aggregate, 3n),
					],
					metadata,
				);

				return { loaded: yield* repo.load(aggregate), decode: calls.decode };
			}),
		);

		expect(result.loaded.state.total).toBe(6n);
		expect(result.decode).toBe(3);
	});

	it("leaves a forgotten subject out of a rebuilt read model, decoding each page at once", async () => {
		const [forgottenId, keptId] = ["counter-a", "counter-b"];

		const result = await pg.run(
			Effect.gen(function* () {
				const { transform, calls } = yield* makeSealed();
				const repo = yield* sealedRepository(transform);

				for (const aggregate of [forgottenId, keptId]) {
					yield* repo.save(
						aggregate,
						0,
						[counted(aggregate, 1n), counted(aggregate, 2n)],
						metadata,
					);
				}

				const projector = yield* makePgProjector(totalsProjection(transform), {
					batchSize: 100,
				});

				yield* projector.catchUp;

				const before = yield* readTotals;

				yield* forget(forgottenId);
				calls.decodeMany.length = 0;
				calls.decode = 0;

				const rebuilt = yield* projector.rebuild;

				return {
					before,
					rebuilt,
					after: yield* readTotals,
					decodeMany: [...calls.decodeMany],
					decode: calls.decode,
				};
			}),
		);

		expect(result.before).toEqual([
			[forgottenId, "3"],
			[keptId, "3"],
		]);
		expect(result.after).toEqual([[keptId, "3"]]);
		// One page of four events, decoded together.
		expect(result.decodeMany).toEqual([4]);
		expect(result.decode).toBe(0);
	});

	it("decodes what a bus projects inline, once per dispatch", async () => {
		const Repository =
			Context.Service<PgRepository<string, Counter, CounterEvent>>(
				"SealedRepository",
			);

		const Bus = PgCommandBus<CounterCommand>();

		const result = await pg.run(
			Effect.gen(function* () {
				const { transform, calls } = yield* makeSealed();

				const app = makePgCommandBusLayer({
					workflows: counterWorkflows(Repository),
					projections: [totalsProjection(transform)],
				}).pipe(
					Layer.provideMerge(
						Layer.effect(Repository, sealedRepository(transform)),
					),
				);

				return yield* Effect.gen(function* () {
					const bus = yield* Effect.service(Bus);

					yield* bus.dispatch({ _tag: "Increment", id: "kept", amount: 2n });
					yield* bus.dispatch({ _tag: "Increment", id: "gone", amount: 3n });

					yield* bus.dispatch({ _tag: "Increment", id: "kept", amount: 1n });

					return {
						decodedInline: [...calls.decodeMany],
						totals: yield* readTotals,
					};
				}).pipe(Effect.provide(app));
			}),
		);

		// One decodeMany per dispatch's projection; the third also loads the
		// counter's one earlier event, with one of its own.
		expect(result.decodedInline).toEqual([1, 1, 1, 1]);
		expect(result.totals).toEqual([
			["gone", "3"],
			["kept", "3"],
		]);
	});

	it("seals tagged events and skips a forgotten one in a query", async () => {
		const result = await pg.run(
			Effect.gen(function* () {
				const sql = yield* SqlClient;
				const { transform, calls } = yield* makeSealed();

				const store = yield* makePgTaggedEventStore<SpecEvent>({
					aggregateType: "Spec",
					events: SpecEventCodec,
					schemaVersion: 1,
					payload: transform,
				});

				const appended = yield* store.appendIf([
					{ event: { _tag: "A", n: 1 }, tags: ["t"] },
					{ event: { _tag: "A", n: 2 }, tags: ["t"] },
				]);

				const raw = yield* sql<{ readonly payload: string }>`
					SELECT payload::text AS payload FROM events WHERE aggregate_type = 'Spec'
				`;

				// A tagged event is its own stream: its id is the subject here.
				yield* forget(appended[0]!.stored.eventId);
				calls.decodeMany.length = 0;

				const read = yield* store.query({ items: [{ tags: ["t"] }] });

				return {
					appended,
					raw: raw.map((row) => JSON.parse(row.payload)),
					read: read.events.map((each) => each.event),
					decodeMany: [...calls.decodeMany],
					encoded: calls.encoded.filter(isEventContext),
				};
			}),
		);

		for (const payload of result.raw) {
			expect(Object.keys(payload)).toEqual(["sealed"]);
		}

		expect(result.appended.map((each) => each.event)).toEqual([
			{ _tag: "A", n: 1 },
			{ _tag: "A", n: 2 },
		]);
		expect(result.encoded.map((context) => context.eventId)).toEqual(
			result.appended.map((each) => each.stored.eventId),
		);
		expect(result.read).toEqual([{ _tag: "A", n: 2 }]);
		expect(result.decodeMany).toEqual([2]);
	});

	it("rolls back a tagged append's transform rows when its condition fails", async () => {
		const result = await pg.run(
			Effect.gen(function* () {
				const sql = yield* SqlClient;
				const { transform } = yield* makeSealed();

				const store = yield* makePgTaggedEventStore<SpecEvent>({
					aggregateType: "Spec",
					events: SpecEventCodec,
					schemaVersion: 1,
					payload: transform,
				});

				yield* store.appendIf([{ event: { _tag: "A", n: 1 }, tags: ["t"] }]);

				const refused = yield* Effect.flip(
					store.appendIf([{ event: { _tag: "A", n: 2 }, tags: ["t"] }], {
						failIfEventsMatch: { items: [{ tags: ["t"] }] },
					}),
				);

				const [row] = yield* sql<{ readonly n: string }>`
					SELECT count(*)::text AS n FROM sealed_index
				`;

				return { refused, indexed: Number(row?.n) };
			}),
		);

		expect(result.refused._tag).toBe("AppendConditionFailed");
		expect(result.indexed).toBe(1);
	});

	it("changes nothing for a store without a transform", async () => {
		const aggregate = id();

		const raw = await pg.run(
			Effect.gen(function* () {
				const sql = yield* SqlClient;
				const repo = yield* makePgRepository<string, Counter, CounterEvent>(
					counterConfig,
				);

				yield* repo.save(aggregate, 0, [counted(aggregate, 7n)], metadata);

				const rows = yield* sql<{ readonly payload: string }>`
					SELECT payload::text AS payload FROM events WHERE aggregate_id = ${aggregate}
				`;

				return rows.map((row) => JSON.parse(row.payload));
			}),
		);

		expect(raw).toEqual([{ _tag: "Counted", id: aggregate, amount: "7" }]);
	});
});
