import { afterAll, afterEach, beforeAll, describe, expect, it } from "bun:test";
import {
	defineProjection,
	eventHandler,
	isAppendConditionFailed,
	on,
} from "@lemol/framework/core";
import {
	installPgEventStore,
	makePgEventStoreReader,
	makePgTaggedEventStore,
	type PgTaggedEventStore,
} from "@lemol/framework/eventstore-pg";
import {
	PgCommandBus,
	type PgCommandBusConfig,
	type PgDispatchOptions,
	installPgCommandBus,
	makePgCommandBusLayer,
} from "@lemol/framework/monolith-pg";
import { Context, Deferred, Effect, Layer, Schedule } from "effect";
import { SqlClient } from "effect/sql/SqlClient";
import {
	type CampusEvent,
	type ClaimError,
	type ClaimSeat,
	SeatClaimed,
	type Seats,
	campusSource,
	chooseSeat,
	claimSeatWorkflow,
	seatsFor,
} from "../support/campus";
import { type PgFixture, makePgFixture, pgAvailable } from "../support/pg";

type CampusStore = PgTaggedEventStore<CampusEvent>;

const CampusStore = Context.Service<CampusStore>("CampusStore");

const CampusStoreLive = Layer.effect(
	CampusStore,
	makePgTaggedEventStore({ ...campusSource }),
);

type Services = CampusStore | SqlClient;

const Bus = PgCommandBus<ClaimSeat, ClaimError>();

const SEATS_TABLE_SQL =
	"CREATE TABLE IF NOT EXISTS seat_counts (course TEXT PRIMARY KEY, taken INTEGER NOT NULL)";

const seatCounts = defineProjection({
	name: "seat_counts",
	on: [
		on(campusSource, {
			SeatClaimed: (event) =>
				Effect.flatMap(
					Effect.service(SqlClient),
					(sql) =>
						sql`INSERT INTO seat_counts (course, taken) VALUES (${event.course}, 1)
						ON CONFLICT (course) DO UPDATE SET taken = seat_counts.taken + 1`,
				),
		}),
	],
	reset: Effect.flatMap(
		Effect.service(SqlClient),
		(sql) => sql`TRUNCATE seat_counts`,
	),
});

describe.skipIf(!pgAvailable)("decision dispatch on Postgres", () => {
	let pg: PgFixture;
	let probe: CampusStore;

	beforeAll(async () => {
		pg = await makePgFixture();
		await pg.run(installPgEventStore());
		await pg.run(installPgCommandBus());
		await pg.run(
			Effect.flatMap(Effect.service(SqlClient), (sql) =>
				sql.unsafe(SEATS_TABLE_SQL),
			),
		);
		probe = await pg.run(makePgTaggedEventStore({ ...campusSource }));
	});

	afterEach(() => pg.closeNodes());

	afterAll(() => pg.teardown());

	const busNode = (
		choose: typeof chooseSeat,
		config: {
			readonly conflictRetry?: Schedule.Schedule<unknown> | undefined;
			readonly handlers?:
				| PgCommandBusConfig<ClaimSeat, ClaimError, Services>["eventHandlers"]
				| undefined;
		} = {},
	) =>
		pg.node(
			makePgCommandBusLayer<ClaimSeat, ClaimError, Services>({
				workflows: { ClaimSeat: claimSeatWorkflow(CampusStore, choose) },
				projections: [seatCounts],
				eventHandlers: config.handlers,
				conflictRetry: config.conflictRetry,
			}).pipe(Layer.provideMerge(CampusStoreLive)),
		);

	const dispatch = (command: ClaimSeat, options?: PgDispatchOptions) =>
		Effect.flatMap(Effect.service(Bus), (bus) =>
			bus.dispatch(command, options),
		);

	const course = (name: string) => `${name}-${crypto.randomUUID()}`;

	const seedCourse = (id: string, seats: number) =>
		pg.run(
			probe.appendIf([
				{
					event: { _tag: "CourseSeats", course: id, seats },
					tags: [`course:${id}`],
				},
			]),
		);

	const claimsOf = (id: string) =>
		pg.run(
			Effect.gen(function* () {
				const reader = yield* makePgEventStoreReader();
				const { events } = yield* reader.query(seatsFor(id));

				return events.filter((event) => event.eventType === "SeatClaimed");
			}),
		);

	it("commits on the retry after losing one race", async () => {
		const id = course("c1");

		await seedCourse(id, 2);

		const readDone = await Effect.runPromise(Deferred.make<void>());
		const racerDone = await Effect.runPromise(Deferred.make<void>());

		let calls = 0;
		const taken: number[] = [];

		const racing = (state: Seats, command: ClaimSeat) =>
			Effect.gen(function* () {
				calls += 1;
				taken.push(state.taken);

				if (calls === 1) {
					yield* Deferred.succeed(readDone, undefined);
					yield* Deferred.await(racerDone);
				}

				return yield* chooseSeat(state, command);
			});

		const node = await busNode(racing, {
			conflictRetry: Schedule.recurs(5),
		});

		const dispatched = node.run(
			dispatch({ _tag: "ClaimSeat", course: id, student: "s1" }),
		);

		const raced = (async () => {
			await Effect.runPromise(Deferred.await(readDone));
			await pg.run(
				probe.appendIf([
					{
						event: { _tag: "SeatClaimed", course: id, student: "s9" },
						tags: [`course:${id}`, "student:s9"],
					},
				]),
			);
			await Effect.runPromise(Deferred.succeed(racerDone, undefined));
		})();

		const [result] = await Promise.all([dispatched, raced]);

		expect(calls).toBe(2);
		expect(taken).toEqual([0, 1]);

		const claims = await claimsOf(id);

		expect(
			claims.map((event) => (event.payload as { student: string }).student),
		).toEqual(["s9", "s1"]);
		const winner = claims.find(
			(event) => (event.payload as { student: string }).student === "s1",
		)?.eventId;

		expect(result).toBe(winner ?? "");
	});

	it("fails after the schedule when every retry loses", async () => {
		const id = course("c2");

		// Room for every attempt's read, so each one appends and loses again
		// rather than refusing on a full course.
		await seedCourse(id, 4);

		const rounds = await Effect.runPromise(
			Effect.all(
				[0, 1, 2].map(() =>
					Effect.all({
						read: Deferred.make<void>(),
						done: Deferred.make<void>(),
					}),
				),
			),
		);

		let calls = 0;

		const alwaysRacing = (state: Seats, command: ClaimSeat) =>
			Effect.gen(function* () {
				const round = rounds[calls];

				calls += 1;

				if (round !== undefined) {
					yield* Deferred.succeed(round.read, undefined);
					yield* Deferred.await(round.done);
				}

				return yield* chooseSeat(state, command);
			});

		const node = await busNode(alwaysRacing, {
			conflictRetry: Schedule.recurs(2),
		});

		const dispatched = node.run(
			Effect.flip(dispatch({ _tag: "ClaimSeat", course: id, student: "s1" })),
		);

		const raced = (async () => {
			for (const [index, round] of rounds.entries()) {
				await Effect.runPromise(Deferred.await(round.read));
				await pg.run(
					probe.appendIf([
						{
							event: { _tag: "SeatClaimed", course: id, student: `r${index}` },
							tags: [`course:${id}`, `student:r${index}`],
						},
					]),
				);
				await Effect.runPromise(Deferred.succeed(round.done, undefined));
			}
		})();

		const [error] = await Promise.all([dispatched, raced]);

		expect(isAppendConditionFailed(error)).toBe(true);
		expect(calls).toBe(3);

		const claims = await claimsOf(id);

		expect(
			claims.map((event) => (event.payload as { student: string }).student),
		).toEqual(["r0", "r1", "r2"]);
	});

	it("projects and notifies in the dispatch's transaction", async () => {
		const seen: Array<string> = [];

		const node = await busNode(chooseSeat, {
			handlers: [
				eventHandler(SeatClaimed, "SeatClaimed", (event) =>
					Effect.gen(function* () {
						const sql = yield* SqlClient;

						const rows = yield* sql<{ readonly taken: number }>`
							SELECT taken FROM seat_counts WHERE course = ${event.course}
						`.pipe(Effect.orDie);

						seen.push(`in-tx:${rows[0]?.taken}`);

						return () =>
							Effect.sync(() => {
								seen.push("after-commit");
							});
					}),
				),
			],
		});

		const id = course("c3");

		await seedCourse(id, 5);
		seen.length = 0;

		await node.run(
			dispatch(
				{ _tag: "ClaimSeat", course: id, student: "s1" },
				{ actor: "teller", correlationId: "req-1" },
			),
		);

		expect(seen).toEqual(["in-tx:1", "after-commit"]);

		const rows = await node.run(
			Effect.flatMap(
				Effect.service(SqlClient),
				(sql) =>
					sql<{
						readonly taken: number;
					}>`SELECT taken FROM seat_counts WHERE course = ${id}`,
			),
		);

		expect(rows).toEqual([{ taken: 1 }]);

		const claims = await claimsOf(id);

		expect(claims).toHaveLength(1);
		expect(claims[0]?.metadata).toEqual({
			correlationId: "req-1",
			causationId: "ClaimSeat",
			actor: "teller",
		});
	});

	it("applies a keyed decision once and answers repeats with the first result", async () => {
		let committed = 0;
		let decisions = 0;
		let queries = 0;
		const countedStore = Layer.effect(
			CampusStore,
			makePgTaggedEventStore({ ...campusSource }).pipe(
				Effect.map((store) => ({
					...store,
					query: (...args: Parameters<typeof store.query>) => {
						queries += 1;

						return store.query(...args);
					},
				})),
			),
		);

		const node = await pg.node(
			makePgCommandBusLayer<ClaimSeat, ClaimError, Services>({
				workflows: {
					ClaimSeat: claimSeatWorkflow(CampusStore, (state, command) => {
						decisions += 1;

						return chooseSeat(state, command);
					}),
				},
				postCommitListeners: [
					() =>
						Effect.sync(() => {
							committed += 1;
						}),
				],
				conflictRetry: Schedule.recurs(5),
			}).pipe(Layer.provideMerge(countedStore)),
		);

		const id = course("c4");
		const key = `key-${crypto.randomUUID()}`;

		await seedCourse(id, 5);

		const result = await node.run(
			Effect.gen(function* () {
				const first = yield* dispatch(
					{ _tag: "ClaimSeat", course: id, student: "s1" },
					{ idempotencyKey: key },
				);

				const repeat = yield* dispatch(
					{ _tag: "ClaimSeat", course: id, student: "s1" },
					{ idempotencyKey: key },
				);

				return { first, repeat };
			}),
		);

		expect(result.repeat).toBe(result.first);

		const claims = await claimsOf(id);

		expect(claims).toHaveLength(1);
		expect(result.first).toBe(claims[0]?.eventId ?? "");
		expect(committed).toBe(1);
		expect(decisions).toBe(1);
		expect(queries).toBe(1);
	});
	it("rejects a store bound to another client before writing", async () => {
		const id = course("different-client");

		await seedCourse(id, 5);
		const node = await pg.node(
			makePgCommandBusLayer<ClaimSeat, ClaimError, Services>({
				workflows: { ClaimSeat: claimSeatWorkflow(CampusStore) },
			}).pipe(Layer.provideMerge(Layer.succeed(CampusStore, probe))),
		);

		const result = await node.run(
			Effect.result(dispatch({ _tag: "ClaimSeat", course: id, student: "s1" })),
		);

		expect(result._tag).toBe("Failure");
		expect(await claimsOf(id)).toHaveLength(0);
	});

	it("rolls projection and event back when a handler fails", async () => {
		const id = course("rollback");

		await seedCourse(id, 5);
		const node = await busNode(chooseSeat, {
			handlers: [
				eventHandler(SeatClaimed, "SeatClaimed", () => Effect.die("refused")),
			],
		});

		const result = await node.run(
			Effect.exit(dispatch({ _tag: "ClaimSeat", course: id, student: "s1" })),
		);

		expect(result._tag).toBe("Failure");
		expect(await claimsOf(id)).toHaveLength(0);
		const rows = await pg.run(
			Effect.flatMap(
				Effect.service(SqlClient),
				(sql) => sql`SELECT * FROM seat_counts WHERE course = ${id}`,
			),
		);

		expect(rows).toHaveLength(0);
	});
});
