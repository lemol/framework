import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import {
	type PgStoredEvent,
	comparePositions,
	installPgEventStore,
	installSchema,
	makePgEventStoreReader,
	makePgRepository,
	startPosition,
} from "@lemol/framework/eventstore-pg";
import {
	type PgSubscriptionConfig,
	installPgSubscriptions,
	layerPgSubscription,
	makePgSubscription,
} from "@lemol/framework/utils-pg";
import { Effect, Layer, Schedule } from "effect";
import { SqlClient } from "effect/sql/SqlClient";
import {
	type Counter,
	type CounterEvent,
	counted,
	counterConfig,
	metadata,
} from "../support/counter";
import {
	type PgFixture,
	listening,
	makePgFixture,
	pgAvailable,
} from "../support/pg";

describe.skipIf(!pgAvailable)("makePgSubscription", () => {
	let pg: PgFixture;

	beforeAll(async () => {
		pg = await makePgFixture();
		await pg.run(installPgEventStore());
		await pg.run(installPgSubscriptions());
		// The primary key makes handling an event twice a loud failure.
		await pg.run(
			installSchema([
				`CREATE TABLE handled (
					subscription TEXT NOT NULL,
					event_id UUID NOT NULL,
					aggregate_id TEXT NOT NULL,
					amount TEXT NOT NULL,
					n BIGINT GENERATED ALWAYS AS IDENTITY,
					PRIMARY KEY (subscription, event_id)
				)`,
			]),
		);
	});

	afterAll(() => pg.teardown());

	/** A subscription over an aggregate type of its own, recording what it handles. */
	const scenario = (
		overrides: Partial<PgSubscriptionConfig<unknown, SqlClient>> = {},
	) => {
		const aggregateType = `Counter-${crypto.randomUUID()}`;
		const name = `sub-${crypto.randomUUID()}`;

		const record = (event: PgStoredEvent) =>
			Effect.flatMap(
				Effect.service(SqlClient),
				(sql) =>
					sql`INSERT INTO handled (subscription, event_id, aggregate_id, amount) VALUES (${name}, ${event.eventId}::text::uuid, ${event.aggregateId}, ${(event.payload as { amount: string }).amount})`,
			);

		const config: PgSubscriptionConfig<unknown, SqlClient> = {
			name,
			filter: { aggregateTypes: [aggregateType] },
			handle: record,
			...overrides,
		};

		return {
			name,
			config,
			record,
			repository: makePgRepository<string, Counter, CounterEvent>({
				...counterConfig,
				aggregateType,
			}),
			handled: Effect.flatMap(
				Effect.service(SqlClient),
				(sql) =>
					sql<{
						aggregate_id: string;
						amount: string;
					}>`SELECT aggregate_id, amount FROM handled WHERE subscription = ${name} ORDER BY n`,
			),
		};
	};

	const write = (
		repository: ReturnType<typeof scenario>["repository"],
		count: number,
		aggregates = 1,
	) =>
		Effect.gen(function* () {
			const repo = yield* repository;

			for (let n = 0; n < count; n++) {
				const aggregate = `a${n % aggregates}`;

				yield* repo.save(
					aggregate,
					Math.floor(n / aggregates),
					[counted(aggregate, BigInt(n + 1))],
					metadata,
				);
			}
		});

	const eventually = <A, E, R>(
		effect: Effect.Effect<A, E, R>,
		done: (value: A) => boolean,
	) =>
		effect.pipe(
			Effect.flatMap((value) =>
				done(value) ? Effect.succeed(value) : Effect.fail("not yet" as const),
			),
			Effect.retry(Schedule.spaced("10 millis")),
			Effect.timeout("8 seconds"),
		);

	it("handles each event once, in order, a batch per transaction", async () => {
		const { config, repository, handled } = scenario({ batchSize: 4 });

		await pg.run(
			Effect.gen(function* () {
				const subscription = yield* makePgSubscription(config);

				expect(yield* subscription.step()).toEqual({ status: "idle" });

				yield* write(repository, 10);

				// A batch can come up short while some other transaction in the
				// database is still open, so count events rather than batches.
				const target = yield* (yield* makePgEventStoreReader()).tip;
				const sizes: number[] = [];

				while (comparePositions(yield* subscription.position, target) < 0) {
					const outcome = yield* subscription.step();

					if (outcome.status === "processed") sizes.push(outcome.events);
				}

				expect(sizes.reduce((sum, size) => sum + size, 0)).toBe(10);
				expect(Math.max(...sizes)).toBe(4);
				expect(yield* subscription.step()).toEqual({ status: "idle" });

				const rows = yield* handled;

				expect(rows.map((row) => row.amount)).toEqual(
					Array.from({ length: 10 }, (_, n) => String(n + 1)),
				);
			}),
		);
	});

	it("rolls a failed batch back whole and offers it again", async () => {
		let fail = true;

		const { config, repository, handled, record } = scenario();

		await pg.run(
			Effect.gen(function* () {
				const subscription = yield* makePgSubscription({
					...config,
					handle: (event) =>
						Effect.andThen(record(event), () =>
							fail && event.version === 3
								? Effect.fail("boom" as const)
								: Effect.void,
						),
				});

				yield* write(repository, 5);

				const failed = yield* Effect.result(subscription.catchUp);

				expect(failed._tag).toBe("Failure");
				// The two events handled before the failure were not kept.
				expect(yield* handled).toEqual([]);
				expect(yield* subscription.position).toEqual(startPosition);

				fail = false;

				expect(yield* subscription.catchUp).toBe(5);
				expect(yield* handled).toHaveLength(5);
			}),
		);
	});

	it("steps over events its filter rejects without rescanning them", async () => {
		const { config, repository } = scenario();
		const other = scenario();

		await pg.run(
			Effect.gen(function* () {
				const subscription = yield* makePgSubscription(config);

				yield* write(other.repository, 5);

				expect(yield* subscription.catchUp).toBe(0);
				// The checkpoint moved past the rejected events to the horizon, so
				// the next look finds nothing ahead and takes no lock.
				expect((yield* subscription.position).transactionId).toBeGreaterThan(
					0n,
				);
				expect(yield* subscription.step()).toEqual({ status: "idle" });

				yield* write(repository, 1);

				expect(yield* subscription.catchUp).toBe(1);
			}),
		);
	});

	it("starts at the end of the log when asked to", async () => {
		const { config, repository, handled } = scenario({ startFrom: "end" });

		await pg.run(
			Effect.gen(function* () {
				yield* write(repository, 3);

				const subscription = yield* makePgSubscription(config);

				expect(yield* subscription.catchUp).toBe(0);

				const repo = yield* repository;

				yield* repo.save("late", 0, [counted("late", 99n)], metadata);

				expect(yield* subscription.catchUp).toBe(1);
				expect((yield* handled).map((row) => row.amount)).toEqual(["99"]);
			}),
		);
	});

	it("shares one subscription between competing nodes without repeats or gaps", async () => {
		const { config, repository, handled } = scenario({ batchSize: 7 });
		const first = await pg.node(Layer.empty);
		const second = await pg.node(Layer.empty);
		const third = await pg.node(Layer.empty);

		await pg.run(write(repository, 120, 6));

		const drain = Effect.flatMap(
			makePgSubscription(config),
			(subscription) => subscription.catchUp,
		);

		const counts = await Promise.all([
			first.run(drain),
			second.run(drain),
			third.run(drain),
		]);

		expect(counts.reduce((sum, count) => sum + count, 0)).toBe(120);

		const rows = await pg.run(handled);

		expect(rows).toHaveLength(120);

		// Whoever handled them, each aggregate's events arrived in order.
		for (let aggregate = 0; aggregate < 6; aggregate++) {
			const amounts = rows
				.filter((row) => row.aggregate_id === `a${aggregate}`)
				.map((row) => Number(row.amount));

			expect(amounts).toEqual(amounts.toSorted((a, b) => a - b));
			expect(amounts).toHaveLength(20);
		}
	});

	it("follows the log by polling when nothing is listening", async () => {
		const { config, repository, handled } = scenario();

		const node = await pg.node(
			layerPgSubscription(config, { pollInterval: "15 millis" }),
		);

		await pg.run(write(repository, 3));

		const rows = await node.run(
			eventually(handled, (rows) => rows.length === 3),
		);

		expect(rows.map((row) => row.amount)).toEqual(["1", "2", "3"]);
	});

	it("wakes on a notification long before its polling interval", async () => {
		const { config, repository, handled } = scenario();

		const node = await pg.node(
			layerPgSubscription(config, { pollInterval: "1 minute" }).pipe(
				Layer.provideMerge(listening),
			),
		);

		// Let the first, empty pass finish so the runner is truly waiting.
		await node.run(Effect.sleep("200 millis"));
		await pg.run(write(repository, 2));

		const rows = await node.run(
			eventually(handled, (rows) => rows.length === 2),
		);

		expect(rows).toHaveLength(2);
	});

	it("retries a failing event until it passes, keeping order", async () => {
		let failuresLeft = 3;

		const { config, repository, handled, record } = scenario({ batchSize: 4 });

		const node = await pg.node(
			layerPgSubscription<unknown, SqlClient>(
				{
					...config,
					handle: (event) => {
						if (event.version === 2 && failuresLeft > 0) {
							failuresLeft -= 1;

							return Effect.fail("transient" as const);
						}

						return record(event);
					},
				},
				{
					pollInterval: "10 millis",
					retrySchedule: Schedule.spaced("5 millis"),
				},
			),
		);

		await pg.run(write(repository, 6));

		const rows = await node.run(
			eventually(handled, (rows) => rows.length === 6).pipe(
				Effect.provide(Layer.empty),
			),
		);

		expect(failuresLeft).toBe(0);
		expect(rows.map((row) => row.amount)).toEqual([
			"1",
			"2",
			"3",
			"4",
			"5",
			"6",
		]);
	});

	it("parks an event that keeps failing, moves on, and can retry it later", async () => {
		let poisoned = true;
		let attempts = 0;

		const { config, repository, handled, record } = scenario({ batchSize: 4 });

		const poisonAware: PgSubscriptionConfig<unknown, SqlClient> = {
			...config,
			handle: (event) => {
				if (event.version === 3 && poisoned) {
					attempts += 1;

					return Effect.fail(new Error("cannot handle version 3"));
				}

				return record(event);
			},
		};

		const node = await pg.node(
			layerPgSubscription(poisonAware, {
				pollInterval: "10 millis",
				retrySchedule: Schedule.spaced("2 millis"),
				deadLetterAfter: 3,
			}),
		);

		await pg.run(write(repository, 6));

		const rows = await node.run(
			eventually(handled, (rows) => rows.length === 5),
		);

		expect(rows.map((row) => row.amount)).toEqual(["1", "2", "4", "5", "6"]);
		// One failure in the batch, then three alone before it was parked.
		expect(attempts).toBe(4);

		await pg.run(
			Effect.gen(function* () {
				const subscription = yield* makePgSubscription(poisonAware);
				const parked = yield* subscription.deadLetters;

				expect(parked).toHaveLength(1);
				expect(parked[0]).toMatchObject({ attempts: 3 });
				expect(parked[0]?.error).toContain("cannot handle version 3");

				const eventId = parked[0]?.eventId ?? "";

				// Still poisoned: the retry fails and the letter stays.
				expect(
					(yield* Effect.result(subscription.retryDeadLetter(eventId)))._tag,
				).toBe("Failure");
				expect(yield* subscription.deadLetters).toHaveLength(1);

				poisoned = false;

				expect(yield* subscription.retryDeadLetter(eventId)).toBe(true);
				expect(yield* subscription.deadLetters).toEqual([]);
				expect(yield* subscription.retryDeadLetter(eventId)).toBe(false);
				expect((yield* handled).map((row) => row.amount)).toContain("3");
			}),
		);
	});

	it("replays from the start after a reset, with the cleanup in the same transaction", async () => {
		const { config, repository, handled, name } = scenario();

		await pg.run(
			Effect.gen(function* () {
				const sql = yield* SqlClient;
				const subscription = yield* makePgSubscription(config);

				yield* write(repository, 4);

				expect(yield* subscription.catchUp).toBe(4);

				yield* subscription.reset(
					sql`DELETE FROM handled WHERE subscription = ${name}`,
				);

				expect(yield* handled).toEqual([]);
				expect(yield* subscription.position).toEqual(startPosition);
				expect(yield* subscription.catchUp).toBe(4);
				expect(yield* handled).toHaveLength(4);
			}),
		);
	});
});
