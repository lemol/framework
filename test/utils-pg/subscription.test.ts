import { afterAll, afterEach, beforeAll, describe, expect, it } from "bun:test";
import { Spans, defineProjection, on } from "@lemol/framework/core";
import {
	layerPartitionedProjector,
	makePartitionedProjector,
} from "@lemol/framework/distributed-pg";
import {
	type EventPartition,
	type PgStoredEvent,
	comparePositions,
	installPgEventStore,
	installSchema,
	makePgArchiveMigrationSql,
	makePgCheckpoints,
	makePgCheckpointsTableSql,
	makePgEventStoreReader,
	makePgEventsNotifySql,
	makePgProjectionVersionsTableSql,
	makePgRepository,
	makePgSnapshotsTableSql,
	startPosition,
} from "@lemol/framework/eventstore-pg";
import {
	type PgSubscriptionConfig,
	installPgSubscriptions,
	isSubscriptionPaused,
	isSubscriptionRemoved,
	layerPgSubscription,
	listPgSubscriptions,
	makePgParkedAggregatesTableSql,
	makePgProjector,
	makePgSubscription,
} from "@lemol/framework/utils-pg";
import { Deferred, Duration, Effect, Fiber, Layer, Schedule } from "effect";
import { SqlClient } from "effect/sql/SqlClient";
import {
	type Counter,
	type CounterEvent,
	CounterEventCodec,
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
import { makeTelemetry } from "../support/telemetry";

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
			aggregateType,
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

	it("skips an archived aggregate while load still returns it", async () => {
		const { config, repository, handled } = scenario();

		await pg.run(
			Effect.gen(function* () {
				const subscription = yield* makePgSubscription(config);
				const repo = yield* repository;

				yield* write(repository, 2, 2);
				yield* repo.archive("a0");

				const loaded = yield* repo.load("a0");

				expect(loaded.state.total).toBe(1n);
				expect(yield* subscription.catchUp).toBe(1);
				expect((yield* handled).map((row) => row.aggregate_id)).toEqual(["a1"]);
				expect(yield* subscription.catchUp).toBe(0);
			}),
		);
	});

	it("reads archived events when the filter opts in", async () => {
		const { aggregateType, config, repository, handled } = scenario();

		const opted: typeof config = {
			...config,
			filter: { aggregateTypes: [aggregateType], includeArchived: true },
		};

		await pg.run(
			Effect.gen(function* () {
				const subscription = yield* makePgSubscription(opted);
				const repo = yield* repository;

				yield* write(repository, 2, 2);

				// Both archived, so nothing live is ahead: the probe has to ask
				// with the filter, or the backlog reads as done and idle.
				yield* repo.archive("a0");
				yield* repo.archive("a1");

				// Behind counts the archived events too: they are owed, not gone.
				const before = yield* listPgSubscriptions();

				expect(
					before.find((status) => status.name === opted.name)?.behind,
				).toBe(2);
				expect(yield* subscription.catchUp).toBe(2);
				expect((yield* handled).map((row) => row.aggregate_id)).toEqual([
					"a0",
					"a1",
				]);
				expect(yield* subscription.step()).toEqual({ status: "idle" });

				const after = yield* listPgSubscriptions();

				expect(after.find((status) => status.name === opted.name)?.behind).toBe(
					0,
				);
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

	it("skips archived entries on retry by default, and replays them when asked", async () => {
		const { config, repository, handled, name } = scenario();

		await pg.run(
			Effect.gen(function* () {
				const sql = yield* SqlClient;
				const repo = yield* repository;

				yield* repo.save("a0", 0, [counted("a0", 1n)], metadata);
				yield* repo.save("a0", 1, [counted("a0", 2n)], metadata);
				yield* repo.save("a1", 0, [counted("a1", 10n)], metadata);
				yield* repo.save("a1", 1, [counted("a1", 20n)], metadata);

				// The checkpoint advances without recording anything, so the
				// retries below are the only handlers the read model sees.
				const voided = yield* makePgSubscription({
					...config,
					handle: () => Effect.void,
				});

				expect(yield* voided.catchUp).toBe(4);

				const subscription = yield* makePgSubscription(config);
				const reader = yield* makePgEventStoreReader();
				const all = yield* reader.readAll(startPosition, {
					filter: config.filter,
				});

				const dead = all.events.find(
					(event) => event.aggregateId === "a0" && event.version === 2,
				);

				const waiting = all.events.find(
					(event) => event.aggregateId === "a1" && event.version === 1,
				);

				if (dead === undefined || waiting === undefined) {
					return yield* Effect.die(new Error("The seeded events are missing"));
				}

				yield* sql`INSERT INTO subscription_dead_letters (subscription, event_id, transaction_id, global_seq, error, attempts) VALUES (${name}, ${dead.eventId}::text::uuid, ${dead.transactionId.toString()}::text::xid8, ${dead.globalSeq}, 'boom', 3)`;
				yield* sql`INSERT INTO subscription_parked_aggregates (subscription, aggregate_type, aggregate_id, version, event_id, error, attempts) VALUES (${name}, ${waiting.aggregateType}, 'a1', 1, ${waiting.eventId}::text::uuid, 'boom', 1)`;

				const parkedBefore = yield* subscription.parked;

				expect(parkedBefore).toHaveLength(1);
				expect(parkedBefore[0]).toMatchObject({
					aggregateId: "a1",
					waiting: 2,
				});

				yield* repo.archive("a0");
				yield* repo.archive("a1");

				// The waiting count owes archived events nothing.
				const parkedAfter = yield* subscription.parked;

				expect(parkedAfter).toHaveLength(1);
				expect(parkedAfter[0]).toMatchObject({
					aggregateId: "a1",
					waiting: 0,
				});

				// With the default filter both retries skip the archived
				// entries, leaving them parked.
				expect(yield* subscription.retryDeadLetter(dead.eventId)).toBe(false);
				expect(yield* subscription.deadLetters).toHaveLength(1);
				expect(
					yield* subscription.retryParked(waiting.aggregateType, "a1"),
				).toBe(false);
				expect(yield* subscription.parked).toHaveLength(1);

				// The skipped retries handled nothing at all.
				expect(yield* handled).toEqual([]);

				// Asked for archived events, both retries handle them.
				const opted = yield* makePgSubscription({
					...config,
					filter: { ...config.filter, includeArchived: true },
				});

				expect(yield* opted.retryDeadLetter(dead.eventId)).toBe(true);
				expect(yield* opted.deadLetters).toEqual([]);
				expect(yield* opted.retryParked(waiting.aggregateType, "a1")).toBe(
					true,
				);
				expect(yield* opted.parked).toEqual([]);
				expect((yield* handled).map((row) => row.amount)).toEqual([
					"2",
					"10",
					"20",
				]);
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

	describe("with its gate shut", () => {
		const lagWhileShut = async (closedBefore: boolean) => {
			const telemetry = makeTelemetry();
			const { config, repository, name } = scenario();

			await pg.run(
				Effect.gen(function* () {
					const shut = { ...config, gate: Effect.succeed(false) };

					yield* write(repository, 2);

					// Shut since go-live, its checkpoint stopped there: measured
					// from it, the lag would be the time since.
					if (closedBefore) {
						yield* (yield* makePgSubscription(shut)).step();
					}

					yield* Effect.sleep("50 millis");

					// As on a restart: a run that has yet to find the gate shut.
					const subscription = yield* makePgSubscription(shut);

					const running = yield* Effect.forkChild(
						subscription.run({
							pollInterval: "10 millis",
							sampleInterval: "10 millis",
						}),
					);

					yield* Effect.sleep("100 millis");
					yield* Fiber.interrupt(running);
				}).pipe(Effect.provide(telemetry.layer)),
			);

			return telemetry.value("framework_subscription_lag_seconds", {
				subscription: name,
			});
		};

		it("owes nothing on a restart once its checkpoint is marked closed", async () => {
			expect(await lagWhileShut(true)).toBe(0);
		});

		it("is not behind when asked, as its status says", async () => {
			const telemetry = makeTelemetry();
			const { config, repository, name } = scenario();

			const result = await pg.run(
				Effect.gen(function* () {
					const subscription = yield* makePgSubscription({
						...config,
						gate: Effect.succeed(false),
					});

					yield* write(repository, 2);
					yield* subscription.step();
					yield* Effect.sleep("50 millis");

					return {
						lag: yield* subscription.lag,
						status: yield* subscription.status,
					};
				}).pipe(Effect.provide(telemetry.layer)),
			);

			expect(result.status).toMatchObject({ closed: true, behind: 0 });
			expect(result.lag).toEqual({ behind: Duration.zero, settled: true });
			expect(
				telemetry.value("framework_subscription_lag_seconds", {
					subscription: name,
				}),
			).toBe(0);
		});

		it("owes nothing once it finds the gate shut, whatever it measured before", async () => {
			expect(await lagWhileShut(false)).toBe(0);
		});
	});

	describe("once its checkpoint is removed", () => {
		it("fails a waiting catch-up promptly, naming the subscription", async () => {
			const { config, repository, name } = scenario();

			const result = await pg.run(
				Effect.gen(function* () {
					const sql = yield* SqlClient;
					const checkpoints = yield* makePgCheckpoints();
					const subscription = yield* makePgSubscription(config);
					const locked = yield* Deferred.make<void>();
					const release = yield* Deferred.make<void>();

					yield* write(repository, 2);

					// Another consumer mid-batch, as far as the catch-up can tell,
					// until the row goes as `retire` takes it: under its lock.
					const holder = yield* Effect.forkChild(
						sql.withTransaction(
							Effect.gen(function* () {
								yield* checkpoints.claimWaiting(name);
								yield* Deferred.succeed(locked, undefined);
								yield* Deferred.await(release);
								yield* checkpoints.remove(name);
							}),
						),
					);

					yield* Deferred.await(locked);

					const waiting = yield* Effect.forkChild(
						Effect.flip(subscription.catchUp),
					);

					yield* Effect.sleep("100 millis");
					yield* Deferred.succeed(release, undefined);
					yield* Fiber.join(holder);

					return yield* Fiber.join(waiting).pipe(Effect.timeout("2 seconds"));
				}),
			);

			expect(isSubscriptionRemoved(result)).toBe(true);
			expect(result).toMatchObject({ subscription: name });
		});

		it("makes a running subscription wait, saying so once, without writing a new checkpoint", async () => {
			const telemetry = makeTelemetry();
			const { config, repository, handled, name } = scenario();

			const result = await pg.run(
				Effect.gen(function* () {
					const checkpoints = yield* makePgCheckpoints();
					const subscription = yield* makePgSubscription(config);
					const repo = yield* repository;

					const running = yield* Effect.forkChild(
						subscription.run({ pollInterval: "10 millis" }),
					);

					yield* write(repository, 2);
					yield* eventually(handled, (rows) => rows.length === 2);

					const position = yield* subscription.position;

					yield* checkpoints.remove(name);
					yield* repo.save("a0", 2, [counted("a0", 3n)], metadata);
					yield* Effect.sleep("300 millis");

					const whileGone = {
						checkpoint: yield* checkpoints.inspect(name),
						handled: (yield* handled).length,
					};

					// Put back where it was, it goes on from there.
					yield* checkpoints.ensure(name, position);
					yield* eventually(handled, (rows) => rows.length === 3);
					yield* Fiber.interrupt(running);

					return whileGone;
				}).pipe(Effect.provide(telemetry.layer)),
			);

			expect(result.checkpoint).toBeUndefined();
			expect(result.handled).toBe(2);
			expect(
				telemetry.logs.filter((log) => log.message.includes("no checkpoint")),
			).toHaveLength(1);
			expect(
				telemetry.logs.filter((log) =>
					log.message.includes("has its checkpoint again"),
				),
			).toHaveLength(1);
			// Measured from the start of the log, the gauge would say days.
			expect(
				telemetry.value("framework_subscription_lag_seconds", {
					subscription: name,
				}),
			).toBeLessThan(60);
		});

		it("refuses to retry a dead letter, putting nothing into the read model", async () => {
			const { config, name } = scenario();

			const refused = await pg.run(
				Effect.gen(function* () {
					const subscription = yield* makePgSubscription(config);
					const checkpoints = yield* makePgCheckpoints();

					yield* checkpoints.remove(name);

					return yield* Effect.flip(
						subscription.retryDeadLetter(crypto.randomUUID()),
					);
				}),
			);

			expect(isSubscriptionRemoved(refused)).toBe(true);
		});

		it("measures no lag, and leaves the gauge where it was", async () => {
			const telemetry = makeTelemetry();
			const { config, repository, name } = scenario();

			const result = await pg.run(
				Effect.gen(function* () {
					const subscription = yield* makePgSubscription(config);
					const checkpoints = yield* makePgCheckpoints();

					yield* write(repository, 2);
					yield* subscription.catchUp;

					// Caught up: nothing is owed, and the gauge says so.
					const caughtUp = yield* subscription.lag;

					// Old enough that a lag measured from the start shows.
					yield* Effect.sleep("50 millis");
					yield* checkpoints.remove(name);

					return {
						caughtUp,
						lag: yield* Effect.flip(subscription.lag),
					};
				}).pipe(Effect.provide(telemetry.layer)),
			);

			expect(Duration.isZero(result.caughtUp.behind)).toBe(true);
			expect(isSubscriptionRemoved(result.lag)).toBe(true);
			expect(
				telemetry.value("framework_subscription_lag_seconds", {
					subscription: name,
				}),
			).toBe(0);
		});

		it("reports no position and nothing parked, rather than the start of the log", async () => {
			const { config, repository, name } = scenario();

			const result = await pg.run(
				Effect.gen(function* () {
					const subscription = yield* makePgSubscription(config);
					const checkpoints = yield* makePgCheckpoints();

					yield* write(repository, 2);
					yield* subscription.catchUp;
					yield* checkpoints.remove(name);

					return {
						position: yield* Effect.flip(subscription.position),
						parked: yield* Effect.flip(subscription.parked),
						status: yield* Effect.flip(subscription.status),
						checkpoint: yield* checkpoints.inspect(name),
					};
				}),
			);

			expect(isSubscriptionRemoved(result.position)).toBe(true);
			expect(isSubscriptionRemoved(result.parked)).toBe(true);
			expect(isSubscriptionRemoved(result.status)).toBe(true);
			expect(result.checkpoint).toBeUndefined();
		});
	});

	describe("parking an aggregate", () => {
		// Each test starts nodes of its own: their pools would add up.
		afterEach(() => pg.closeNodes());

		const parkingRun = {
			pollInterval: "10 millis",
			retrySchedule: Schedule.spaced("2 millis"),
			deadLetterAfter: 2,
			park: "aggregate",
		} as const;

		/**
		 * Counters a0, a1 and a2, three events each, whose handler fails for a0
		 * at the versions in `poison`. Once a0 is parked at version 2, a0 and a1
		 * each get one more event: a1's is handled, a0's waits with the others.
		 */
		const parkA0 = async (
			lanes: ReadonlyArray<EventPartition | undefined> = [undefined],
		) => {
			const poison = new Set([2]);
			const base = scenario({ batchSize: 4 });

			const config: PgSubscriptionConfig<unknown, SqlClient> = {
				...base.config,
				handle: (event) =>
					event.aggregateId === "a0" && poison.has(event.version)
						? Effect.fail(
								new Error(`cannot handle a0 at version ${event.version}`),
							)
						: base.record(event),
			};

			const laneConfigs = lanes.map(
				(partition): PgSubscriptionConfig<unknown, SqlClient> => ({
					...config,
					filter: { ...config.filter, partition },
				}),
			);

			const amountsOf = (aggregate: string) =>
				Effect.map(base.handled, (rows) =>
					rows
						.filter((row) => row.aggregate_id === aggregate)
						.map((row) => Number(row.amount)),
				);

			const parkedIn = Effect.map(
				Effect.forEach(laneConfigs, (lane) =>
					Effect.flatMap(
						makePgSubscription(lane),
						(subscription) => subscription.parked,
					),
				),
				(lists) => lists.flat(),
			);

			const node = await pg.node(
				laneConfigs.reduce<Layer.Layer<never, unknown, SqlClient>>(
					(layer, lane) =>
						Layer.merge(layer, layerPgSubscription(lane, parkingRun)),
					Layer.empty,
				),
			);

			await pg.run(write(base.repository, 9, 3));
			await node.run(eventually(parkedIn, (parked) => parked.length === 1));

			await pg.run(
				Effect.gen(function* () {
					const repo = yield* base.repository;

					yield* repo.save("a0", 3, [counted("a0", 10n)], metadata);
					yield* repo.save("a1", 3, [counted("a1", 11n)], metadata);
				}),
			);

			await node.run(
				eventually(
					Effect.all([amountsOf("a1"), parkedIn]),
					([a1, parked]) => a1.length === 4 && parked[0]?.waiting === 3,
				),
			);

			return { ...base, config, laneConfigs, poison, amountsOf, node };
		};

		it("sets a failing aggregate's events aside and lets every other aggregate go on", async () => {
			const { config, aggregateType, amountsOf } = await parkA0();

			const result = await pg.run(
				Effect.gen(function* () {
					const subscription = yield* makePgSubscription(config);

					return {
						a0: yield* amountsOf("a0"),
						a1: yield* amountsOf("a1"),
						a2: yield* amountsOf("a2"),
						parked: yield* subscription.parked,
						deadLetters: yield* subscription.deadLetters,
						status: yield* subscription.status,
						step: yield* subscription.catchUp,
					};
				}),
			);

			// a0's first event was handled before the one that failed.
			expect(result.a0).toEqual([1]);
			expect(result.a1).toEqual([2, 5, 8, 11]);
			expect(result.a2).toEqual([3, 6, 9]);
			expect(result.parked).toHaveLength(1);
			expect(result.parked[0]).toMatchObject({
				aggregateType,
				aggregateId: "a0",
				version: 2,
				attempts: 2,
				waiting: 3,
			});
			expect(result.parked[0]?.error).toContain(
				"cannot handle a0 at version 2",
			);
			// The event that failed waits with its aggregate, not as a dead letter.
			expect(result.deadLetters).toEqual([]);
			expect(result.status).toMatchObject({
				behind: 0,
				deadLetters: 0,
				parkedAggregates: 1,
			});
			// A catch-up steps over a parked aggregate without trying it.
			expect(result.step).toBe(0);
		});

		it("applies the waiting events once, in order, when retried after a fix", async () => {
			const { config, aggregateType, amountsOf, poison, node, repository } =
				await parkA0();

			poison.clear();

			const result = await pg.run(
				Effect.gen(function* () {
					const subscription = yield* makePgSubscription(config);

					return {
						retried: yield* subscription.retryParked(aggregateType, "a0"),
						again: yield* subscription.retryParked(aggregateType, "a0"),
						parked: yield* subscription.parked,
						a0: yield* amountsOf("a0"),
					};
				}),
			);

			expect(result).toEqual({
				retried: true,
				again: false,
				parked: [],
				a0: [1, 4, 7, 10],
			});

			// Unparked, its next event is handled like any other.
			await pg.run(
				Effect.flatMap(repository, (repo) =>
					repo.save("a0", 4, [counted("a0", 12n)], metadata),
				),
			);

			expect(
				await node.run(eventually(amountsOf("a0"), (a0) => a0.length === 5)),
			).toEqual([1, 4, 7, 10, 12]);
		});

		it("leaves the read model untouched and the aggregate parked when a retry fails", async () => {
			const { config, aggregateType, amountsOf, poison } = await parkA0();

			// Version 2 now passes, version 3 still fails.
			poison.clear();
			poison.add(3);

			const result = await pg.run(
				Effect.gen(function* () {
					const subscription = yield* makePgSubscription(config);
					const before = yield* subscription.parked;

					return {
						retry: yield* Effect.result(
							subscription.retryParked(aggregateType, "a0"),
						),
						before,
						after: yield* subscription.parked,
						a0: yield* amountsOf("a0"),
					};
				}),
			);

			expect(result.retry._tag).toBe("Failure");
			expect(result.a0).toEqual([1]);
			expect(result.after).toEqual(result.before);
		});

		it("applies the waiting events once when two instances retry at once", async () => {
			const { config, aggregateType, amountsOf, poison } = await parkA0();
			const first = await pg.node(Layer.empty);
			const second = await pg.node(Layer.empty);

			poison.clear();

			const retry = Effect.flatMap(makePgSubscription(config), (subscription) =>
				subscription.retryParked(aggregateType, "a0"),
			);

			const results = await Promise.all([first.run(retry), second.run(retry)]);

			expect(results.toSorted()).toEqual([false, true]);
			expect(await pg.run(amountsOf("a0"))).toEqual([1, 4, 7, 10]);
		});

		it("parks an aggregate in the lane that owns it", async () => {
			const { laneConfigs, aggregateType, amountsOf, poison } = await parkA0([
				{ index: 0, count: 2 },
				{ index: 1, count: 2 },
			]);

			poison.clear();

			const result = await pg.run(
				Effect.gen(function* () {
					const lanes = yield* Effect.forEach(laneConfigs, makePgSubscription);
					const parked = yield* Effect.forEach(lanes, (lane) => lane.parked);
					const owner = parked.findIndex((list) => list.length === 1);
					const [owning, other] = [lanes[owner], lanes[1 - owner]] as const;

					if (owning === undefined || other === undefined) {
						return yield* Effect.die("one lane parks a0");
					}

					return {
						parked: parked.map((list) => list.length).toSorted(),
						elsewhere: yield* other.retryParked(aggregateType, "a0"),
						owner: yield* owning.retryParked(aggregateType, "a0"),
						a0: yield* amountsOf("a0"),
						a2: yield* amountsOf("a2"),
					};
				}),
			);

			expect(result).toEqual({
				parked: [0, 1],
				elsewhere: false,
				owner: true,
				a0: [1, 4, 7, 10],
				a2: [3, 6, 9],
			});
		});

		it("forgets what it parked on a reset", async () => {
			const { config, name, poison, handled, node } = await parkA0();

			poison.clear();

			const parked = await pg.run(
				Effect.gen(function* () {
					const sql = yield* SqlClient;
					const subscription = yield* makePgSubscription(config);

					yield* subscription.reset(
						sql`DELETE FROM handled WHERE subscription = ${name}`,
					);

					return yield* subscription.parked;
				}),
			);

			expect(parked).toEqual([]);

			const rows = await node.run(
				eventually(handled, (rows) => rows.length === 11),
			);

			expect(rows.filter((row) => row.aggregate_id === "a0")).toHaveLength(4);
		});

		it("catches up while paused when all that is left belongs to a parked aggregate", async () => {
			const { config, repository } = await parkA0();

			const result = await pg.run(
				Effect.gen(function* () {
					const subscription = yield* makePgSubscription(config);
					const repo = yield* repository;

					yield* subscription.pause;
					yield* repo.save("a0", 4, [counted("a0", 12n)], metadata);

					const parkedOnly = yield* subscription.catchUp;

					yield* repo.save("a1", 4, [counted("a1", 13n)], metadata);

					const owed = yield* Effect.flip(subscription.catchUp);

					yield* subscription.resume;

					return { parkedOnly, owed };
				}),
			);

			expect(result.parkedOnly).toBe(0);
			expect(isSubscriptionPaused(result.owed)).toBe(true);
		});

		it("catches up while paused past a full page of parked events", async () => {
			const base = scenario({ batchSize: 2 });
			const poison = new Set([2]);

			const config: PgSubscriptionConfig<unknown, SqlClient> = {
				...base.config,
				handle: (event) =>
					event.aggregateId === "a0" && poison.has(event.version)
						? Effect.fail(
								new Error(`cannot handle a0 at version ${event.version}`),
							)
						: base.record(event),
			};

			const node = await pg.node(layerPgSubscription(config, parkingRun));

			await pg.run(write(base.repository, 4, 1));

			await node.run(
				eventually(
					Effect.flatMap(
						makePgSubscription(config),
						(subscription) => subscription.parked,
					),
					(parked) => parked.length === 1,
				),
			);

			await pg.closeNodes();

			const result = await pg.run(
				Effect.gen(function* () {
					const repo = yield* base.repository;

					for (let version = 4; version < 14; version++) {
						yield* repo.save(
							"a0",
							version,
							[counted("a0", BigInt(version + 1))],
							metadata,
						);
					}

					const subscription = yield* makePgSubscription(config);

					yield* subscription.pause;

					return yield* subscription.catchUp;
				}),
			);

			expect(result).toBe(0);
		});

		it("catches up to a saved target while paused when only later events are owed", async () => {
			const base = scenario({ batchSize: 2 });
			const poison = new Set([2]);

			const config: PgSubscriptionConfig<unknown, SqlClient> = {
				...base.config,
				handle: (event) =>
					event.aggregateId === "a0" && poison.has(event.version)
						? Effect.fail(
								new Error(`cannot handle a0 at version ${event.version}`),
							)
						: base.record(event),
			};

			const node = await pg.node(layerPgSubscription(config, parkingRun));

			await pg.run(write(base.repository, 4, 1));

			await node.run(
				eventually(
					Effect.flatMap(
						makePgSubscription(config),
						(subscription) => subscription.parked,
					),
					(parked) => parked.length === 1,
				),
			);

			await pg.closeNodes();

			const result = await pg.run(
				Effect.gen(function* () {
					const repo = yield* base.repository;

					for (let version = 4; version < 14; version++) {
						yield* repo.save(
							"a0",
							version,
							[counted("a0", BigInt(version + 1))],
							metadata,
						);
					}

					const subscription = yield* makePgSubscription(config);

					yield* subscription.pause;

					const saved = yield* (yield* makePgEventStoreReader()).tip;

					yield* repo.save("a1", 0, [counted("a1", 100n)], metadata);

					const latest = yield* (yield* makePgEventStoreReader()).tip;

					return {
						saved: yield* subscription.catchUpTo(saved),
						latest: yield* Effect.flip(subscription.catchUpTo(latest)),
					};
				}),
			);

			expect(result.saved).toBe(0);
			expect(isSubscriptionPaused(result.latest)).toBe(true);
		});

		it("polls a parked backlog with one bounded look while paused", async () => {
			const base = scenario({ batchSize: 2 });
			const poison = new Set([2]);

			const config: PgSubscriptionConfig<unknown, SqlClient> = {
				...base.config,
				handle: (event) =>
					event.aggregateId === "a0" && poison.has(event.version)
						? Effect.fail(
								new Error(`cannot handle a0 at version ${event.version}`),
							)
						: base.record(event),
			};

			const node = await pg.node(layerPgSubscription(config, parkingRun));

			await pg.run(write(base.repository, 4, 1));

			await node.run(
				eventually(
					Effect.flatMap(
						makePgSubscription(config),
						(subscription) => subscription.parked,
					),
					(parked) => parked.length === 1,
				),
			);

			await pg.closeNodes();

			const telemetry = makeTelemetry();

			const result = await pg.run(
				Effect.gen(function* () {
					const repo = yield* base.repository;

					for (let version = 4; version < 14; version++) {
						yield* repo.save(
							"a0",
							version,
							[counted("a0", BigInt(version + 1))],
							metadata,
						);
					}

					const subscription = yield* makePgSubscription(config);

					yield* subscription.pause;

					const before = telemetry.named(Spans.readAll).length;
					const first = yield* subscription.step();
					const between = telemetry.named(Spans.readAll).length;
					const second = yield* subscription.step();
					const after = telemetry.named(Spans.readAll).length;

					return { first, second, before, between, after };
				}).pipe(Effect.provide(telemetry.layer)),
			);

			expect(result.first).toEqual({ status: "paused" });
			expect(result.second).toEqual({ status: "paused" });
			expect(result.between - result.before).toBe(1);
			expect(result.after - result.between).toBe(1);
		});

		it("refuses a retry once the checkpoint is gone, and keeps what was parked", async () => {
			const { config, name, aggregateType } = await parkA0();

			const result = await pg.run(
				Effect.gen(function* () {
					const subscription = yield* makePgSubscription(config);
					const checkpoints = yield* makePgCheckpoints();

					yield* checkpoints.remove(name);

					const refused = yield* Effect.flip(
						subscription.retryParked(aggregateType, "a0"),
					);

					// `parked` counts what waits up to the checkpoint, so it is
					// refused too: the row itself is still there.
					const parked = yield* (yield* SqlClient)<{
						readonly aggregate_id: string;
					}>`SELECT aggregate_id FROM subscription_parked_aggregates WHERE subscription = ${name}`;

					return {
						refused,
						listed: yield* Effect.flip(subscription.parked),
						parked,
					};
				}),
			);

			expect(isSubscriptionRemoved(result.refused)).toBe(true);
			expect(isSubscriptionRemoved(result.listed)).toBe(true);
			expect(result.parked).toEqual([{ aggregate_id: "a0" }]);
		});

		it("is refused where it is made without its table, having written nothing", async () => {
			const { config, name } = scenario();

			const result = await pg.run(
				Effect.gen(function* () {
					const refused = yield* Effect.flip(
						makePgSubscription({
							...config,
							parkedAggregatesTable: "no_such_table",
						}),
					);

					return {
						refused,
						checkpoint: yield* (yield* makePgCheckpoints()).inspect(name),
					};
				}),
			);

			expect(result.refused.message).toContain("installPgSubscriptions");
			expect(result.checkpoint).toBeUndefined();
		});

		it("retries a partitioned projector's parked aggregate in its own lane, whatever the others do", async () => {
			const poison = new Set([2]);
			const { aggregateType, record, repository, handled } = scenario();

			const projection = defineProjection({
				name: `parking-${crypto.randomUUID()}`,
				on: [
					on(
						{ aggregateType, events: CounterEventCodec, schemaVersion: 1 },
						{
							Counted: (_, stored) =>
								stored.aggregateId === "a0" && poison.has(stored.version)
									? Effect.fail(new Error("cannot handle a0"))
									: record(stored as PgStoredEvent),
						},
					),
				],
			});

			const options = { partitions: 2 } as const;

			const node = await pg.node(
				layerPartitionedProjector(projection, { ...options, ...parkingRun }),
			);

			// A node builds its runtime, and starts the projector, on first use.
			await node.run(Effect.void);
			await pg.run(write(repository, 9, 3));

			const result = await pg.run(
				Effect.gen(function* () {
					const projector = yield* makePartitionedProjector(
						projection,
						options,
					);

					// Parked, with versions 2 and 3 both set aside: a retry applies
					// what waits up to the checkpoint, and the lane the rest.
					yield* eventually(
						projector.parked,
						(parked) => parked.length === 1 && parked[0]?.waiting === 2,
					);

					const lanes = yield* Effect.forEach(
						projector.partitions,
						(lane) => lane.parked,
					);

					const other =
						projector.partitions[
							lanes.findIndex((parked) => parked.length === 0)
						];

					// A paused lane, and not the owner: the retry never asks it.
					yield* other?.pause ?? Effect.die("one lane parks nothing");

					poison.clear();

					return {
						retried: yield* projector.retryParked(aggregateType, "a0"),
						missing: yield* projector.retryParked(aggregateType, "a9"),
						parked: yield* projector.parked,
						a0: (yield* handled)
							.filter((row) => row.aggregate_id === "a0")
							.map((row) => Number(row.amount)),
					};
				}),
			);

			expect(result).toEqual({
				retried: true,
				missing: false,
				parked: [],
				a0: [1, 4, 7],
			});
		}, 20_000);
	});
});

describe.skipIf(!pgAvailable)("upgrading a 0.3.0 store", () => {
	const fixtures: Array<PgFixture> = [];

	/**
	 * A store as 0.3.0 installed it, plus the dead letters from
	 * `makePgDeadLettersTableSql`: what an application that writes its own
	 * migrations had. The events, its trigger, the snapshots and the dead
	 * letters are unchanged since; the checkpoints are written out as 0.3.0
	 * made them, with a consumer that had read up to somewhere.
	 */
	const store030 = async () => {
		const pg = await makePgFixture();

		fixtures.push(pg);

		await pg.run(
			installSchema([
				// The events table as 0.3.0 made it: no `archived` flag and
				// no live index, so the archive migration is what adds them.
				`CREATE TABLE IF NOT EXISTS "events" (
    global_seq BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    transaction_id XID8 NOT NULL DEFAULT pg_current_xact_id(),
    event_id UUID NOT NULL,
    aggregate_type TEXT NOT NULL,
    aggregate_id TEXT NOT NULL,
    version INTEGER NOT NULL CHECK (version > 0),
    event_type TEXT NOT NULL,
    schema_version INTEGER NOT NULL,
    payload JSONB NOT NULL,
    metadata JSONB NOT NULL,
    occurred_at TIMESTAMPTZ NOT NULL,
    recorded_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT "events_event_id_key" UNIQUE (event_id),
    CONSTRAINT "events_stream_version_key" UNIQUE (aggregate_type, aggregate_id, version)
  )`,
				`CREATE INDEX IF NOT EXISTS "events_position_idx" ON "events" (transaction_id, global_seq)`,
				...makePgEventsNotifySql(),
				...makePgSnapshotsTableSql(),
				`CREATE TABLE IF NOT EXISTS "subscription_checkpoints" (
    name TEXT PRIMARY KEY,
    transaction_id XID8 NOT NULL DEFAULT '0',
    global_seq BIGINT NOT NULL DEFAULT 0,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
  )`,
				`INSERT INTO subscription_checkpoints (name) VALUES ('before')`,
				`CREATE TABLE IF NOT EXISTS "subscription_dead_letters" (
    subscription TEXT NOT NULL,
    event_id UUID NOT NULL,
    transaction_id XID8 NOT NULL,
    global_seq BIGINT NOT NULL,
    error TEXT NOT NULL,
    attempts INTEGER NOT NULL,
    parked_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (subscription, event_id)
  )`,
			]),
		);

		return pg;
	};

	afterAll(() => Promise.all(fixtures.map((pg) => pg.teardown())));

	const checkpointNames = Effect.flatMap(Effect.service(SqlClient), (sql) =>
		Effect.map(
			sql<{
				readonly name: string;
			}>`SELECT name FROM subscription_checkpoints ORDER BY name`,
			(rows) => rows.map((row) => row.name),
		),
	);

	/** Records what it handles in `seen`, by version and aggregate. */
	const counterProjection = (
		aggregateType: string,
		version: number,
		seen: Array<string>,
	) =>
		defineProjection({
			name: `projection-${aggregateType}`,
			version,
			on: [
				on(
					{ aggregateType, events: CounterEventCodec, schemaVersion: 1 },
					{
						Counted: (_, stored) =>
							Effect.sync(() => seen.push(`v${version} ${stored.aggregateId}`)),
					},
				),
			],
		});

	/**
	 * A subscription, a projector, a second version of a projection and the
	 * listing, each handling or listing one event of a fresh aggregate type.
	 */
	const consumers = Effect.gen(function* () {
		const aggregateType = `Counter-${crypto.randomUUID()}`;
		const seen: Array<string> = [];

		const repository = yield* makePgRepository<string, Counter, CounterEvent>({
			...counterConfig,
			aggregateType,
		});

		yield* repository.save("a0", 0, [counted("a0", 1n)], metadata);

		const subscription = yield* makePgSubscription({
			name: `sub-${aggregateType}`,
			filter: { aggregateTypes: [aggregateType] },
			handle: (event) =>
				Effect.sync(() => seen.push(`subscription ${event.aggregateId}`)),
		});

		const first = yield* makePgProjector(
			counterProjection(aggregateType, 1, seen),
		);

		const second = yield* makePgProjector(
			counterProjection(aggregateType, 2, seen),
		);

		yield* subscription.catchUp;
		yield* first.catchUp;
		yield* second.catchUp;

		return {
			seen,
			listed: (yield* listPgSubscriptions()).map((status) => status.name),
		};
	});

	it("refuses a subscription, a projector and the listing, naming the table and what makes it, having written nothing", async () => {
		const pg = await store030();
		const name = `sub-${crypto.randomUUID()}`;

		const result = await pg.run(
			Effect.gen(function* () {
				return {
					refused: [
						yield* Effect.flip(
							makePgSubscription({ name, handle: () => Effect.void }),
						),
						yield* Effect.flip(makePgProjector(counterProjection(name, 1, []))),
						yield* Effect.flip(listPgSubscriptions()),
					],
					checkpoints: yield* checkpointNames,
				};
			}),
		);

		// Everything the upgrade needs, not only this table: with it alone the
		// next failure is a checkpoint column.
		for (const error of result.refused) {
			expect(error.message).toContain("subscription_parked_aggregates");
			expect(error.message).toContain("installPgEventStore");
			expect(error.message).toContain("installPgSubscriptions");
			expect(error.message).toContain("makePgCheckpointsTableSql");
			expect(error.message).toContain("makePgProjectionVersionsTableSql");
			expect(error.message).toContain("makePgParkedAggregatesTableSql");
		}

		expect(result.checkpoints).toEqual(["before"]);
	});

	it("runs every consumer once the README's migrations are added", async () => {
		const pg = await store030();

		// "Upgrading past 0.3.0": the migrations consumers need, one per
		// function; the one for tags serves only tagged events.
		await pg.run(installSchema(makePgArchiveMigrationSql()));
		await pg.run(installSchema(makePgCheckpointsTableSql()));
		await pg.run(installSchema(makePgProjectionVersionsTableSql()));
		await pg.run(installSchema(makePgParkedAggregatesTableSql()));

		const result = await pg.run(consumers);

		expect(result.seen.toSorted()).toEqual([
			"subscription a0",
			"v1 a0",
			"v2 a0",
		]);
		expect(result.listed).toContain("before");
		expect(result.listed).toHaveLength(4);
	});

	it("runs every consumer once installPgEventStore and installPgSubscriptions have run", async () => {
		const pg = await store030();

		await pg.run(installPgEventStore());
		await pg.run(installPgSubscriptions());

		const result = await pg.run(consumers);

		expect(result.seen.toSorted()).toEqual([
			"subscription a0",
			"v1 a0",
			"v2 a0",
		]);
		expect(result.listed).toContain("before");
		expect(result.listed).toHaveLength(4);
	});
});
