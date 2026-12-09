import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import {
	type PgStoredEvent,
	installPgEventStore,
	installSchema,
	makePgCheckpoints,
	makePgRepository,
} from "@lemol/framework/eventstore-pg";
import {
	type PgSubscriptionConfig,
	installPgSubscriptions,
	isSubscriptionPaused,
	isSubscriptionRemoved,
	layerPgSubscription,
	listPgSubscriptions,
	makePgSubscription,
	partitionName,
} from "@lemol/framework/utils-pg";
import { Deferred, Effect, Fiber, Layer, Schedule } from "effect";
import { SqlClient } from "effect/sql/SqlClient";
import {
	type Counter,
	type CounterEvent,
	counted,
	counterConfig,
	metadata,
} from "../support/counter";
import { eventually } from "../support/eventually";
import { type PgFixture, makePgFixture, pgAvailable } from "../support/pg";

describe.skipIf(!pgAvailable)("a subscription's pause and status", () => {
	let pg: PgFixture;

	beforeAll(async () => {
		pg = await makePgFixture();
		await pg.run(installPgEventStore());
		await pg.run(installPgSubscriptions());
		await pg.run(
			installSchema([
				`CREATE TABLE handled (
					subscription TEXT NOT NULL,
					event_id UUID NOT NULL,
					amount TEXT NOT NULL,
					n BIGINT GENERATED ALWAYS AS IDENTITY,
					PRIMARY KEY (subscription, event_id)
				)`,
			]),
		);
	});

	afterAll(() => pg.teardown());

	const scenario = (
		overrides: Partial<PgSubscriptionConfig<unknown, SqlClient>> = {},
	) => {
		const aggregateType = `Counter-${crypto.randomUUID()}`;
		const name = `sub-${crypto.randomUUID()}`;

		const record = (event: PgStoredEvent) =>
			Effect.flatMap(
				Effect.service(SqlClient),
				(sql) =>
					sql`INSERT INTO handled (subscription, event_id, amount) VALUES (${name}, ${event.eventId}::text::uuid, ${(event.payload as { amount: string }).amount})`,
			);

		const repository = makePgRepository<string, Counter, CounterEvent>({
			...counterConfig,
			aggregateType,
		});

		let written = 0;

		return {
			name,
			record,
			/** A node running the subscription, started: a runtime builds on first use. */
			worker: async (layer: Layer.Layer<never, unknown, SqlClient>) => {
				const node = await pg.node(layer);

				await node.run(Effect.void);

				return node;
			},
			config: {
				name,
				filter: { aggregateTypes: [aggregateType] },
				handle: record,
				...overrides,
			} satisfies PgSubscriptionConfig<unknown, SqlClient>,
			/** Appends `count` more events to one aggregate. */
			write: (count: number) =>
				Effect.gen(function* () {
					const repo = yield* repository;

					for (let n = 0; n < count; n++) {
						written += 1;
						yield* repo.save(
							"a",
							written - 1,
							[counted("a", BigInt(written))],
							metadata,
						);
					}
				}),
			handled: Effect.flatMap(Effect.service(SqlClient), (sql) =>
				Effect.map(
					sql<{
						amount: string;
					}>`SELECT amount FROM handled WHERE subscription = ${name} ORDER BY n`,
					(rows) => rows.map((row) => row.amount),
				),
			),
		};
	};

	it("is paused from one instance and stops another's run, then resumes where it stood", async () => {
		const { config, write, handled, worker: start } = scenario();

		const worker = await start(
			layerPgSubscription(config, { pollInterval: "10 millis" }),
		);

		await pg.run(write(3));
		expect(
			await pg.run(eventually(handled, (rows) => rows.length === 3)),
		).toEqual(["1", "2", "3"]);

		await pg.run(
			Effect.gen(function* () {
				const operator = yield* makePgSubscription(config);
				const before = yield* operator.position;

				yield* operator.pause;
				yield* write(3);
				// Long enough for the worker to have looked many times over.
				yield* Effect.sleep("300 millis");

				expect(yield* handled).toEqual(["1", "2", "3"]);

				const status = yield* eventually(
					operator.status,
					(status) => status.behind === 3,
				);

				expect(status).toMatchObject({
					name: config.name,
					paused: true,
					behind: 3,
					failures: 0,
					lastError: undefined,
					deadLetters: 0,
					parkedAggregates: 0,
				});
				expect(status.position).toEqual(before);

				// Every way in is closed, not only `run`.
				expect(yield* operator.step()).toEqual({ status: "paused" });
				expect(yield* operator.drain).toBe(0);

				const caughtUp = yield* Effect.result(operator.catchUp);

				expect(caughtUp._tag).toBe("Failure");
				expect(
					caughtUp._tag === "Failure" && isSubscriptionPaused(caughtUp.failure),
				).toBe(true);

				yield* operator.resume;
			}),
		);

		expect(
			await pg.run(eventually(handled, (rows) => rows.length === 6)),
		).toEqual(["1", "2", "3", "4", "5", "6"]);
		expect(
			await pg.run(
				Effect.flatMap(makePgSubscription(config), (each) => each.status),
			),
		).toMatchObject({ paused: false, behind: 0 });

		await worker.dispose();
	});

	it("reports a failing handler's attempts and error, and clears them once it passes", async () => {
		let failing = true;

		const { config, write, handled, record, worker: start } = scenario();

		const worker = await start(
			layerPgSubscription<unknown, SqlClient>(
				{
					...config,
					handle: (event) =>
						event.version === 2 && failing
							? Effect.fail(new Error("the ledger is closed"))
							: record(event),
				},
				{
					pollInterval: "10 millis",
					retrySchedule: Schedule.spaced("5 millis"),
				},
			),
		);

		await pg.run(write(3));

		await pg.run(
			Effect.gen(function* () {
				// Another instance sees what the worker went through.
				const operator = yield* makePgSubscription(config);

				const failed = yield* eventually(
					operator.status,
					(status) => status.failures >= 3,
				);

				expect(failed.failures).toBeGreaterThanOrEqual(3);
				expect(failed.lastError).toContain("the ledger is closed");
				expect(failed.behind).toBeGreaterThanOrEqual(2);
				expect(failed.paused).toBe(false);

				failing = false;

				yield* eventually(handled, (rows) => rows.length === 3);

				expect(yield* operator.status).toMatchObject({
					failures: 0,
					lastError: undefined,
					behind: 0,
				});
			}),
		);

		await worker.dispose();
	});

	it("counts the events it parked", async () => {
		const { config, write, record, worker: start } = scenario();

		const worker = await start(
			layerPgSubscription<unknown, SqlClient>(
				{
					...config,
					handle: (event) =>
						event.version === 1
							? Effect.fail(new Error("poison"))
							: record(event),
				},
				{
					pollInterval: "10 millis",
					retrySchedule: Schedule.spaced("2 millis"),
					deadLetterAfter: 2,
				},
			),
		);

		await pg.run(write(2));

		const status = await pg.run(
			Effect.flatMap(makePgSubscription(config), (operator) =>
				eventually(
					operator.status,
					(status) => status.deadLetters === 1 && status.behind === 0,
				),
			),
		);

		expect(status).toMatchObject({
			deadLetters: 1,
			behind: 0,
			failures: 0,
			lastError: undefined,
		});

		await worker.dispose();
	});

	it("lists every checkpoint, each partition its own", async () => {
		const { config, write } = scenario();
		const other = scenario();

		const statuses = await pg.run(
			Effect.gen(function* () {
				// Making a subscription creates its checkpoint, and keeps its filter.
				yield* Effect.forEach(
					[0, 1],
					(index) =>
						makePgSubscription({
							...config,
							filter: { ...config.filter, partition: { index, count: 2 } },
						}),
					{ discard: true },
				);

				const single = yield* makePgSubscription(other.config);

				yield* write(4);
				yield* other.write(2);
				yield* single.pause;

				return yield* eventually(listPgSubscriptions(), (all) =>
					all.some((each) => each.name === other.name && each.behind === 2),
				);
			}),
		);

		const names = statuses.map((each) => each.name);

		expect(names).toContain(partitionName(config.name, 0, 2));
		expect(names).toContain(partitionName(config.name, 1, 2));
		expect(names).toContain(other.name);

		// Each counts by its own filter, kept with its checkpoint. One
		// aggregate: its four events fall in one lane, none in the other.
		const lanes = statuses
			.filter((each) => each.name.startsWith(`${config.name}#`))
			.map((each) => each.behind)
			.toSorted();

		expect(lanes).toEqual([0, 4]);
		expect(statuses.find((each) => each.name === other.name)).toMatchObject({
			paused: true,
			behind: 2,
			failures: 0,
			deadLetters: 0,
			parkedAggregates: 0,
		});
	});

	it("catches up while paused when nothing it takes is left to handle", async () => {
		const { config, write } = scenario();
		const unrelated = scenario();

		const caughtUp = await pg.run(
			Effect.gen(function* () {
				const subscription = yield* makePgSubscription(config);

				yield* write(2);
				yield* subscription.catchUp;
				yield* subscription.pause;

				// Only events its filter rejects arrive: it owes nothing.
				yield* unrelated.write(3);

				return yield* subscription.catchUp;
			}),
		);

		expect(caughtUp).toBe(0);
	});

	it("waits out a held-back horizon when catching up while paused and owing nothing", async () => {
		const { config, write } = scenario();
		const unrelated = scenario();

		const result = await pg.run(
			Effect.gen(function* () {
				const sql = yield* SqlClient;
				const subscription = yield* makePgSubscription(config);

				yield* write(2);
				yield* subscription.catchUp;
				yield* subscription.pause;

				const started = yield* Deferred.make<void>();
				const release = yield* Deferred.make<void>();

				// An open transaction with an xid holds the reader's horizon behind
				// anything committed after it.
				const holder = yield* Effect.forkChild(
					sql.withTransaction(
						Effect.gen(function* () {
							yield* sql`SELECT pg_current_xact_id()::text`;
							yield* Deferred.succeed(started, undefined);
							yield* Deferred.await(release);
						}),
					),
				);

				yield* Deferred.await(started);
				yield* unrelated.write(3);

				const waiting = yield* Effect.forkChild(subscription.catchUp);

				yield* Effect.sleep("100 millis");

				const waited = waiting.pollUnsafe() === undefined;

				yield* Deferred.succeed(release, undefined);
				yield* Fiber.join(holder);

				return {
					waited,
					caughtUp: yield* Fiber.join(waiting).pipe(
						Effect.timeout("2 seconds"),
					),
				};
			}),
		);

		expect(result).toEqual({ waited: true, caughtUp: 0 });
	});

	it("reports a shut gate as closed rather than behind, paused or not", async () => {
		const { config, write, name } = scenario({ gate: Effect.succeed(false) });

		const [status, listed] = await pg.run(
			Effect.gen(function* () {
				const subscription = yield* makePgSubscription(config);

				yield* write(3);

				expect(yield* subscription.step()).toEqual({ status: "closed" });
				expect(yield* subscription.catchUp).toBe(0);

				// Paused too, as an operator might a version gone live: what it
				// would have handled is fed elsewhere, so a catch-up still returns.
				yield* subscription.pause;

				expect(yield* subscription.catchUp).toBe(0);

				return [
					yield* subscription.status,
					(yield* listPgSubscriptions()).find((each) => each.name === name),
				] as const;
			}),
		);

		expect(status).toMatchObject({ closed: true, behind: 0 });
		expect(listed).toMatchObject({ closed: true, behind: 0 });
	});

	it("forgets a failure once a consumer gets through, even with nothing to move", async () => {
		const { config, name } = scenario();

		const status = await pg.run(
			Effect.gen(function* () {
				const subscription = yield* makePgSubscription(config);
				const checkpoints = yield* makePgCheckpoints();

				yield* subscription.catchUp;

				// A dropped connection, say, while nothing was waiting.
				yield* checkpoints.recordFailure(name, "Connection terminated");

				expect(yield* subscription.status).toMatchObject({ failures: 1 });
				expect(yield* subscription.step()).toEqual({ status: "idle" });

				return yield* subscription.status;
			}),
		);

		expect(status).toMatchObject({ failures: 0, lastError: undefined });
	});

	it("will not pause or resume a checkpoint that is gone, nor bring it back", async () => {
		const { config, name } = scenario();

		const outcome = await pg.run(
			Effect.gen(function* () {
				const subscription = yield* makePgSubscription(config);
				const checkpoints = yield* makePgCheckpoints();

				yield* checkpoints.remove(name);

				return {
					paused: yield* Effect.flip(subscription.pause),
					resumed: yield* Effect.flip(subscription.resume),
					isPaused: yield* Effect.flip(subscription.isPaused),
					row: yield* checkpoints.inspect(name),
				};
			}),
		);

		expect(isSubscriptionRemoved(outcome.paused)).toBe(true);
		expect(isSubscriptionRemoved(outcome.resumed)).toBe(true);
		expect(isSubscriptionRemoved(outcome.isPaused)).toBe(true);
		expect(outcome.paused).toMatchObject({ subscription: name });
		expect(outcome.row).toBeUndefined();
	});

	it("refuses to retry a dead letter while paused", async () => {
		let poisoned = true;

		const { config, write, record, worker: start } = scenario();

		const poisonAware: PgSubscriptionConfig<unknown, SqlClient> = {
			...config,
			handle: (event) =>
				event.version === 1 && poisoned
					? Effect.fail(new Error("poison"))
					: record(event),
		};

		const worker = await start(
			layerPgSubscription(poisonAware, {
				pollInterval: "10 millis",
				retrySchedule: Schedule.spaced("2 millis"),
				deadLetterAfter: 2,
			}),
		);

		await pg.run(write(2));

		const outcome = await pg.run(
			Effect.gen(function* () {
				const subscription = yield* makePgSubscription(poisonAware);

				const [letter] = yield* eventually(
					subscription.deadLetters,
					(letters) => letters.length === 1,
				);

				const eventId = letter?.eventId ?? "";

				poisoned = false;
				yield* subscription.pause;

				const refused = yield* Effect.flip(
					subscription.retryDeadLetter(eventId),
				);

				const stillParked = (yield* subscription.deadLetters).length;

				yield* subscription.resume;

				return {
					refused,
					stillParked,
					retried: yield* subscription.retryDeadLetter(eventId),
				};
			}),
		);

		expect(isSubscriptionPaused(outcome.refused)).toBe(true);
		expect(outcome.stillParked).toBe(1);
		expect(outcome.retried).toBe(true);

		await worker.dispose();
	});
});

describe.skipIf(!pgAvailable)("installing over a 0.3.0 schema", () => {
	let pg: PgFixture;

	beforeAll(async () => {
		pg = await makePgFixture();
	});

	afterAll(() => pg.teardown());

	it("adds the new columns from every instance at once and keeps the checkpoints", async () => {
		// The checkpoints table as 0.3.0 created it.
		await pg.run(
			installSchema([
				`CREATE TABLE subscription_checkpoints (
    name TEXT PRIMARY KEY,
    transaction_id XID8 NOT NULL DEFAULT '0',
    global_seq BIGINT NOT NULL DEFAULT 0,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
  )`,
				`INSERT INTO subscription_checkpoints (name, transaction_id, global_seq) VALUES ('ledger', '812', 42)`,
			]),
		);

		const nodes = await Promise.all([0, 1, 2].map(() => pg.node(Layer.empty)));

		await Promise.all(
			nodes.map((node) =>
				node.run(
					Effect.andThen(installPgEventStore(), installPgSubscriptions()),
				),
			),
		);

		const statuses = await pg.run(
			Effect.gen(function* () {
				const checkpoints = yield* makePgCheckpoints();

				expect(yield* checkpoints.read("ledger")).toEqual({
					transactionId: 812n,
					globalSeq: 42,
				});

				return yield* listPgSubscriptions();
			}),
		);

		expect(statuses).toEqual([
			expect.objectContaining({
				name: "ledger",
				position: { transactionId: 812n, globalSeq: 42 },
				paused: false,
				failures: 0,
				lastError: undefined,
				deadLetters: 0,
				parkedAggregates: 0,
			}),
		]);
	});
});
