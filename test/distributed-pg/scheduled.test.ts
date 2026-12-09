import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import {
	installPgQueues,
	layerCommandWorkers,
	layerPgQueues,
	makeCommandQueue,
} from "@lemol/framework/distributed-pg";
import {
	installPgEventStore,
	installSchema,
} from "@lemol/framework/eventstore-pg";
import {
	PgCommandBus,
	installPgCommandBus,
	makePgCommandBusLayer,
} from "@lemol/framework/monolith-pg";
import { installPgSubscriptions } from "@lemol/framework/utils-pg";
import { Clock, Effect, Exit, Latch, Layer, Schedule, Scope } from "effect";
import * as PersistedQueue from "effect/persistence/PersistedQueue";
import { SqlClient } from "effect/sql/SqlClient";
import { TestClock } from "effect/testing";
import {
	AccountCommand,
	type AccountError,
	type AccountRepository,
	AccountRepositoryLive,
	BALANCES_TABLE_SQL,
	accountWorkflows,
	balancesProjection,
	readBalances,
} from "../support/account";
import { type PgFixture, makePgFixture, pgAvailable } from "../support/pg";

const Bus = PgCommandBus<AccountCommand, AccountError>();

const queueOptions = {
	commands: AccountCommand,
	retrySchedule: Schedule.spaced("10 millis"),
};

const commands = makeCommandQueue(queueOptions);

/**
 * Waits for `done(value)` while driving `clock` in small steps so pollers
 * sleeping on `TestClock` wake up after Postgres I/O completes.
 */
const waitWithClock = <A, E, R>(
	clock: TestClock.TestClock,
	read: Effect.Effect<A, E, R>,
	done: (value: A) => boolean,
) =>
	Effect.gen(function* () {
		for (let i = 0; i < 400; i++) {
			const value = yield* read;

			if (done(value)) return value;

			yield* clock.adjust("20 millis");
			yield* clock.withLive(Effect.sleep("10 millis"));
		}

		return yield* Effect.fail("timed out waiting for condition" as const);
	});

/** Runs a few poll cycles on `clock` and lets Postgres I/O settle. */
const settleWithClock = (clock: TestClock.TestClock, rounds = 5) =>
	Effect.gen(function* () {
		for (let i = 0; i < rounds; i++) {
			yield* clock.adjust("20 millis");
			yield* clock.withLive(Effect.sleep("15 millis"));
		}
	});

describe.skipIf(!pgAvailable)("distributed-pg scheduled commands", () => {
	let pg: PgFixture;
	let clockScope: Scope.Closeable;
	let clock: TestClock.TestClock;

	const makeWriteSide = () => {
		const SharedClock = Layer.succeed(Clock.Clock, clock);

		const Queues = Layer.orDie(layerPgQueues({ pollInterval: "20 millis" }));

		return makePgCommandBusLayer<
			AccountCommand,
			AccountError,
			AccountRepository
		>({
			workflows: accountWorkflows,
			projections: [balancesProjection],
			conflictRetry: Schedule.spaced("2 millis"),
		}).pipe(
			Layer.provideMerge(AccountRepositoryLive),
			Layer.provideMerge(Queues),
			Layer.provideMerge(SharedClock),
		);
	};

	beforeEach(async () => {
		pg = await makePgFixture();
		await pg.run(installPgEventStore());
		await pg.run(installPgCommandBus());
		await pg.run(installPgSubscriptions());
		await pg.run(installSchema([BALANCES_TABLE_SQL]));

		clockScope = Effect.runSync(Scope.make());
		clock = await Effect.runPromise(
			TestClock.make().pipe(Scope.provide(clockScope)),
		);
		await Effect.runPromise(clock.setTime(Date.parse("2026-01-01T00:00:00Z")));
	});

	afterEach(async () => {
		await pg.teardown();
		await Effect.runPromise(Scope.close(clockScope, Exit.void));
	});

	it("dispatches a due command once across three nodes, and not before it is due", async () => {
		const working = layerCommandWorkers(queueOptions, Bus, {
			concurrency: 2,
		}).pipe(Layer.provideMerge(makeWriteSide()));

		const first = await pg.node(working);
		const second = await pg.node(working);
		const third = await pg.node(working);

		// Boot all three runtimes so every node's relay and workers are live.
		await Promise.all([
			first.run(Effect.void),
			second.run(Effect.void),
			third.run(Effect.void),
		]);

		const result = await first.run(
			Effect.gen(function* () {
				const queue = yield* commands;
				const bus = yield* Effect.service(Bus);

				yield* bus.dispatch({ _tag: "OpenAccount", id: "acc-0", owner: "O" });

				const now = yield* Clock.currentTimeMillis;

				yield* queue.enqueue(
					{ _tag: "Deposit", id: "acc-0", amount: 10n },
					{ id: "due-30m", deliverAt: new Date(now + 30 * 60_000) },
				);
				yield* queue.enqueue(
					{ _tag: "Deposit", id: "acc-0", amount: 50n },
					{ id: "due-60m", deliverAt: new Date(now + 60 * 60_000) },
				);

				// Not yet due at 29 minutes: neither command runs.
				yield* clock.adjust("29 minutes");
				yield* settleWithClock(clock);

				const beforeDue = yield* readBalances(["acc-0"]);

				// Cross 30 minutes: due-30m runs once across the three nodes; due-60m waits.
				yield* clock.adjust("1 minute");

				const afterFirst = yield* waitWithClock(
					clock,
					readBalances(["acc-0"]),
					(rows) => rows[0]?.balance === 10n,
				);

				// Give all three nodes extra rounds to verify no duplicate dispatch and due-60m stays pending.
				yield* clock.adjust("10 minutes");
				yield* settleWithClock(clock);

				const settled = yield* readBalances(["acc-0"]);

				return { beforeDue, afterFirst, settled };
			}),
		);

		// Touch second and third so all three nodes stay live through the check.
		const fromSecond = await second.run(readBalances(["acc-0"]));
		const fromThird = await third.run(readBalances(["acc-0"]));

		expect(result.beforeDue).toEqual([
			{ id: "acc-0", owner: "O", balance: 0n, events: 1 },
		]);
		expect(result.afterFirst).toEqual([
			{ id: "acc-0", owner: "O", balance: 10n, events: 2 },
		]);
		expect(result.settled).toEqual([
			{ id: "acc-0", owner: "O", balance: 10n, events: 2 },
		]);
		expect(fromSecond).toEqual(result.settled);
		expect(fromThird).toEqual(result.settled);
	});

	it("commits a scheduled enqueue with the caller's transaction, and rolls back with it", async () => {
		const working = layerCommandWorkers(queueOptions, Bus).pipe(
			Layer.provideMerge(makeWriteSide()),
		);

		const node = await pg.node(working);

		const balances = await node.run(
			Effect.gen(function* () {
				const sql = yield* SqlClient;
				const queue = yield* commands;
				const bus = yield* Effect.service(Bus);

				yield* bus.dispatch({ _tag: "OpenAccount", id: "acc-0", owner: "O" });

				const now = yield* Clock.currentTimeMillis;
				const deliverAt = new Date(now + 60_000);

				yield* sql
					.withTransaction(
						Effect.andThen(
							queue.enqueue(
								{ _tag: "Deposit", id: "acc-0", amount: 99n },
								{ id: "rolled-back", deliverAt },
							),
							Effect.fail("abort" as const),
						),
					)
					.pipe(Effect.ignore);

				yield* sql.withTransaction(
					queue.enqueue(
						{ _tag: "Deposit", id: "acc-0", amount: 7n },
						{ id: "committed", deliverAt },
					),
				);

				const scheduledBeforeDue = yield* sql<{
					readonly id: string;
					readonly state: string;
				}>`SELECT id, state FROM effect_queue_scheduled ORDER BY id`;

				const queuedBeforeDue = yield* sql<{
					readonly id: string;
				}>`SELECT id FROM effect_queue`;

				yield* clock.adjust("1 minute");

				const after = yield* waitWithClock(
					clock,
					readBalances(["acc-0"]),
					(rows) => rows[0]?.balance === 7n,
				);

				yield* settleWithClock(clock);

				return {
					scheduledBeforeDue,
					queuedBeforeDue,
					after,
					settled: yield* readBalances(["acc-0"]),
				};
			}),
		);

		expect(balances.scheduledBeforeDue).toEqual([
			{ id: "committed", state: "pending" },
		]);
		expect(balances.queuedBeforeDue).toEqual([]);
		expect(balances.after).toEqual([
			{ id: "acc-0", owner: "O", balance: 7n, events: 2 },
		]);
		expect(balances.settled).toEqual(balances.after);
	});

	it("never runs a cancelled command, and cancel reports whether it removed anything", async () => {
		const node = await pg.node(makeWriteSide());

		const result = await node.run(
			Effect.gen(function* () {
				const queue = yield* commands;
				const bus = yield* Effect.service(Bus);

				yield* bus.dispatch({ _tag: "OpenAccount", id: "acc-0", owner: "O" });

				const now = yield* Clock.currentTimeMillis;

				yield* queue.enqueue(
					{ _tag: "Deposit", id: "acc-0", amount: 10n },
					{ id: "to-cancel", deliverAt: new Date(now + 10 * 60_000) },
				);
				yield* queue.enqueue(
					{ _tag: "Deposit", id: "acc-0", amount: 5n },
					{ id: "already-due", deliverAt: new Date(now + 5 * 60_000) },
				);

				const cancelMissing = yield* queue.cancel("does-not-exist");
				const cancelBeforeDue = yield* queue.cancel("to-cancel");
				const cancelTwice = yield* queue.cancel("to-cancel");

				// Advance to when already-due is due: cancel refuses to withdraw a due command.
				yield* clock.adjust("5 minutes");

				const cancelWhenDue = yield* queue.cancel("already-due");

				// Start a worker and advance past both deliverAt times.
				yield* Effect.forkScoped(queue.work(bus));
				yield* clock.adjust("10 minutes");

				const afterDue = yield* waitWithClock(
					clock,
					readBalances(["acc-0"]),
					(rows) => rows[0]?.balance === 5n,
				);

				yield* settleWithClock(clock);

				const cancelAfterMove = yield* queue.cancel("already-due");
				const settled = yield* readBalances(["acc-0"]);

				return {
					cancelMissing,
					cancelBeforeDue,
					cancelTwice,
					cancelWhenDue,
					cancelAfterMove,
					afterDue,
					settled,
				};
			}).pipe(Effect.scoped),
		);

		expect(result.cancelMissing).toBe(false);
		expect(result.cancelBeforeDue).toBe(true);
		expect(result.cancelTwice).toBe(false);
		expect(result.cancelWhenDue).toBe(false);
		expect(result.cancelAfterMove).toBe(false);
		expect(result.afterDue).toEqual([
			{ id: "acc-0", owner: "O", balance: 5n, events: 2 },
		]);
		expect(result.settled).toEqual(result.afterDue);
	});

	it("leaves a command for another node when a relay is interrupted before committing", async () => {
		const movedLatch = Latch.makeUnsafe(false);

		// Node A's store executes the real offer inside the relay's transaction,
		// signals that the command was moved, and parks before commit until interrupted.
		const StallBeforeCommit = Layer.effect(
			PersistedQueue.PersistedQueueStore,
			Effect.map(PersistedQueue.PersistedQueueStore, (store) =>
				PersistedQueue.PersistedQueueStore.of({
					...store,
					offer: (opts) =>
						store
							.offer(opts)
							.pipe(
								Effect.andThen(Effect.sync(() => movedLatch.openUnsafe())),
								Effect.andThen(Effect.never),
							),
				}),
			),
		);

		const SharedClock = Layer.succeed(Clock.Clock, clock);
		const BaseQueues = Layer.orDie(
			layerPgQueues({ pollInterval: "20 millis" }),
		);

		const nodeALayer = layerCommandWorkers(queueOptions, Bus).pipe(
			Layer.provideMerge(
				makePgCommandBusLayer<AccountCommand, AccountError, AccountRepository>({
					workflows: accountWorkflows,
					projections: [balancesProjection],
				}),
			),
			Layer.provideMerge(AccountRepositoryLive),
			Layer.provideMerge(Layer.provideMerge(StallBeforeCommit, BaseQueues)),
			Layer.provideMerge(SharedClock),
		);

		const nodeBLayer = layerCommandWorkers(queueOptions, Bus).pipe(
			Layer.provideMerge(makeWriteSide()),
		);

		// Enqueue the scheduled command before starting the workers.
		const setup = await pg.node(makeWriteSide());

		await setup.run(
			Effect.gen(function* () {
				const queue = yield* commands;
				const bus = yield* Effect.service(Bus);

				yield* bus.dispatch({ _tag: "OpenAccount", id: "acc-0", owner: "O" });

				const now = yield* Clock.currentTimeMillis;

				yield* queue.enqueue(
					{ _tag: "Deposit", id: "acc-0", amount: 15n },
					{ id: "handoff", deliverAt: new Date(now) },
				);
			}),
		);

		// Start Node A first so it locks and moves the row, then stalls before commit.
		const nodeA = await pg.node(nodeALayer);

		await nodeA.run(Effect.void);

		await Effect.runPromise(
			clock.withLive(movedLatch.await.pipe(Effect.timeout("5 seconds"))),
		);

		// Node B starts while Node A holds the uncommitted lock on "handoff".
		// Enqueue a second due row after Node A's batch was taken: with SKIP
		// LOCKED, Node B skips the locked row and dispatches "second" before
		// Node A is disposed.
		await setup.run(
			Effect.gen(function* () {
				const queue = yield* commands;
				const now = yield* Clock.currentTimeMillis;

				yield* queue.enqueue(
					{ _tag: "Deposit", id: "acc-0", amount: 5n },
					{ id: "second", deliverAt: new Date(now + 1000) },
				);
			}),
		);

		await Effect.runPromise(clock.adjust("2 seconds"));

		const nodeB = await pg.node(nodeBLayer);

		await nodeB.run(Effect.void);

		const whileLocked = await nodeB.run(
			waitWithClock(
				clock,
				readBalances(["acc-0"]),
				(rows) => rows[0]?.balance === 5n,
			),
		);

		// Interrupt Node A (disposing its runtime rolls back its open transaction).
		await nodeA.dispose();

		// Node B now picks up the rolled-back row, commits it, and dispatches it once.
		const afterHandoff = await nodeB.run(
			waitWithClock(
				clock,
				readBalances(["acc-0"]),
				(rows) => rows[0]?.balance === 20n,
			),
		);

		await nodeB.run(settleWithClock(clock));

		const settled = await nodeB.run(readBalances(["acc-0"]));

		expect(whileLocked).toEqual([
			{ id: "acc-0", owner: "O", balance: 5n, events: 2 },
		]);
		expect(afterHandoff).toEqual([
			{ id: "acc-0", owner: "O", balance: 20n, events: 3 },
		]);
		expect(settled).toEqual(afterHandoff);
	});

	it("does not schedule an id again after it was moved or cancelled", async () => {
		const working = layerCommandWorkers(queueOptions, Bus).pipe(
			Layer.provideMerge(makeWriteSide()),
		);

		const node = await pg.node(working);

		const result = await node.run(
			Effect.gen(function* () {
				const sql = yield* SqlClient;
				const queue = yield* commands;
				const bus = yield* Effect.service(Bus);

				yield* bus.dispatch({ _tag: "OpenAccount", id: "acc-0", owner: "O" });

				const now = yield* Clock.currentTimeMillis;

				yield* queue.enqueue(
					{ _tag: "Deposit", id: "acc-0", amount: 10n },
					{ id: "moved-id", deliverAt: new Date(now + 60_000) },
				);
				yield* queue.enqueue(
					{ _tag: "Deposit", id: "acc-0", amount: 20n },
					{ id: "cancelled-id", deliverAt: new Date(now + 60_000) },
				);

				yield* queue.cancel("cancelled-id");

				yield* clock.adjust("1 minute");

				yield* waitWithClock(
					clock,
					readBalances(["acc-0"]),
					(rows) => rows[0]?.balance === 10n,
				);

				const later = new Date((yield* Clock.currentTimeMillis) + 60_000);

				// Re-enqueueing both ids with new payloads and deliverAt must be a no-op.
				yield* queue.enqueue(
					{ _tag: "Deposit", id: "acc-0", amount: 99n },
					{ id: "moved-id", deliverAt: later },
				);
				yield* queue.enqueue(
					{ _tag: "Deposit", id: "acc-0", amount: 77n },
					{ id: "cancelled-id", deliverAt: later },
				);

				yield* clock.adjust("2 minutes");
				yield* settleWithClock(clock);

				const rows = yield* sql<{
					readonly id: string;
					readonly state: string;
				}>`SELECT id, state FROM effect_queue_scheduled ORDER BY id`;

				return { rows, balances: yield* readBalances(["acc-0"]) };
			}),
		);

		expect(result.rows).toEqual([
			{ id: "cancelled-id", state: "cancelled" },
			{ id: "moved-id", state: "moved" },
		]);
		expect(result.balances).toEqual([
			{ id: "acc-0", owner: "O", balance: 10n, events: 2 },
		]);
	});

	it("shares one id namespace across scheduled, cancelled, and immediate enqueues", async () => {
		const node = await pg.node(makeWriteSide());

		const result = await node.run(
			Effect.gen(function* () {
				const sql = yield* SqlClient;
				const queue = yield* commands;
				const bus = yield* Effect.service(Bus);

				yield* bus.dispatch({ _tag: "OpenAccount", id: "acc-0", owner: "O" });

				const now = yield* Clock.currentTimeMillis;
				const later = new Date(now + 10 * 60_000);

				// 1. Schedule, cancel, then immediate enqueue: must not resurrect.
				yield* queue.enqueue(
					{ _tag: "Deposit", id: "acc-0", amount: 11n },
					{ id: "cancel-then-now", deliverAt: later },
				);

				const cancelledFirst = yield* queue.cancel("cancel-then-now");

				yield* queue.enqueue(
					{ _tag: "Deposit", id: "acc-0", amount: 11n },
					{ id: "cancel-then-now" },
				);

				// 2. Immediate enqueue, then schedule, then cancel: cancel must report false.
				yield* queue.enqueue(
					{ _tag: "Deposit", id: "acc-0", amount: 7n },
					{ id: "now-then-sched" },
				);
				yield* queue.enqueue(
					{ _tag: "Deposit", id: "acc-0", amount: 70n },
					{ id: "now-then-sched", deliverAt: later },
				);

				const cancelledImmediate = yield* queue.cancel("now-then-sched");

				// 3. Pending scheduled, then immediate enqueue: must wait until due.
				yield* queue.enqueue(
					{ _tag: "Deposit", id: "acc-0", amount: 3n },
					{ id: "pending-then-now", deliverAt: later },
				);
				yield* queue.enqueue(
					{ _tag: "Deposit", id: "acc-0", amount: 30n },
					{ id: "pending-then-now" },
				);

				const queuedBeforeWork = yield* sql<{ readonly id: string }>`
					SELECT id FROM effect_queue ORDER BY id
				`;

				yield* Effect.forkScoped(queue.work(bus));

				const afterImmediate = yield* waitWithClock(
					clock,
					readBalances(["acc-0"]),
					(rows) => rows[0]?.balance === 7n,
				);

				yield* settleWithClock(clock);

				const beforeDue = yield* readBalances(["acc-0"]);

				yield* clock.adjust("10 minutes");

				const afterDue = yield* waitWithClock(
					clock,
					readBalances(["acc-0"]),
					(rows) => rows[0]?.balance === 10n,
				);

				yield* settleWithClock(clock);

				return {
					cancelledFirst,
					cancelledImmediate,
					queuedBeforeWork,
					afterImmediate,
					beforeDue,
					afterDue,
					settled: yield* readBalances(["acc-0"]),
				};
			}).pipe(Effect.scoped),
		);

		expect(result.cancelledFirst).toBe(true);
		expect(result.cancelledImmediate).toBe(false);
		expect(result.queuedBeforeWork).toEqual([{ id: "now-then-sched" }]);
		expect(result.afterImmediate).toEqual([
			{ id: "acc-0", owner: "O", balance: 7n, events: 2 },
		]);
		expect(result.beforeDue).toEqual(result.afterImmediate);
		expect(result.afterDue).toEqual([
			{ id: "acc-0", owner: "O", balance: 10n, events: 3 },
		]);
		expect(result.settled).toEqual(result.afterDue);
	});

	it("installs again without waiting for an in-flight scheduled enqueue", async () => {
		const holder = await pg.node(makeWriteSide());
		const inserted = Promise.withResolvers<void>();
		const release = Promise.withResolvers<void>();

		// Hold an uncommitted scheduled enqueue open on the schedule table.
		const open = holder.run(
			Effect.gen(function* () {
				const sql = yield* SqlClient;
				const queue = yield* commands;
				const now = yield* Clock.currentTimeMillis;

				yield* sql.withTransaction(
					Effect.gen(function* () {
						yield* queue.enqueue(
							{ _tag: "Deposit", id: "acc-0", amount: 1n },
							{ id: "in-flight", deliverAt: new Date(now + 60_000) },
						);
						inserted.resolve();
						yield* Effect.promise(() => release.promise);
					}),
				);
			}),
		);

		await inserted.promise;

		try {
			await pg.run(
				Effect.gen(function* () {
					const sql = yield* SqlClient;

					yield* sql.withTransaction(
						Effect.andThen(
							sql`SET LOCAL lock_timeout = '1s'`,
							installPgQueues(),
						),
					);
				}),
			);
		} finally {
			release.resolve();
			await open;
		}
	});

	it("rejects an id longer than 255 characters and an invalid deliverAt at schedule time", async () => {
		const working = layerCommandWorkers(queueOptions, Bus).pipe(
			Layer.provideMerge(makeWriteSide()),
		);

		const node = await pg.node(working);

		const result = await node.run(
			Effect.gen(function* () {
				const queue = yield* commands;
				const bus = yield* Effect.service(Bus);

				yield* bus.dispatch({ _tag: "OpenAccount", id: "acc-0", owner: "O" });

				const now = yield* Clock.currentTimeMillis;

				const longIdError = yield* queue
					.enqueue(
						{ _tag: "Deposit", id: "acc-0", amount: 99n },
						{ id: "x".repeat(256), deliverAt: new Date(now) },
					)
					.pipe(Effect.flip);

				const invalidDateError = yield* queue
					.enqueue(
						{ _tag: "Deposit", id: "acc-0", amount: 99n },
						{ id: "bad-date", deliverAt: new Date(Number.NaN) },
					)
					.pipe(Effect.flip);

				// A valid due command is not blocked behind the rejected ones.
				yield* queue.enqueue(
					{ _tag: "Deposit", id: "acc-0", amount: 8n },
					{ id: "valid-due", deliverAt: new Date(now) },
				);

				const balances = yield* waitWithClock(
					clock,
					readBalances(["acc-0"]),
					(rows) => rows[0]?.balance === 8n,
				);

				return {
					longIdTag: longIdError._tag,
					invalidDateTag: invalidDateError._tag,
					balances,
				};
			}),
		);

		expect(result.longIdTag).toBe("StorageError");
		expect(result.invalidDateTag).toBe("StorageError");
		expect(result.balances).toEqual([
			{ id: "acc-0", owner: "O", balance: 8n, events: 2 },
		]);
	});
});
