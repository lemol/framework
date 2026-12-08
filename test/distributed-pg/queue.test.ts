import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import { CommandBus } from "@lemol/framework/core";
import {
	layerCommandWorkers,
	layerPgQueues,
	makeCommandQueue,
	makeOutbox,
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
import { Effect, Layer, Schedule, Schema } from "effect";
import { SqlClient } from "effect/sql/SqlClient";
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

const Queues = Layer.orDie(layerPgQueues({ pollInterval: "20 millis" }));

const WriteSide = makePgCommandBusLayer<
	AccountCommand,
	AccountError,
	AccountRepository
>({
	workflows: accountWorkflows,
	projections: [balancesProjection],
	// Workers on several nodes meet on the same accounts.
	conflictRetry: Schedule.spaced("2 millis"),
}).pipe(Layer.provideMerge(AccountRepositoryLive), Layer.provideMerge(Queues));

const commands = makeCommandQueue({
	commands: AccountCommand,
	retrySchedule: Schedule.spaced("10 millis"),
});

const eventually = <A, E, R>(
	read: Effect.Effect<A, E, R>,
	done: (value: A) => boolean,
) =>
	read.pipe(
		Effect.flatMap((value) =>
			done(value) ? Effect.succeed(value) : Effect.fail("not yet" as const),
		),
		Effect.retry(Schedule.spaced("10 millis")),
		Effect.timeout("8 seconds"),
	);

describe.skipIf(!pgAvailable)("distributed-pg queues", () => {
	let pg: PgFixture;

	beforeEach(async () => {
		pg = await makePgFixture();
		await pg.run(installPgEventStore());
		await pg.run(installPgCommandBus());
		await pg.run(installPgSubscriptions());
		await pg.run(installSchema([BALANCES_TABLE_SQL]));
	});

	afterEach(() => pg.teardown());

	describe("makeOutbox", () => {
		const Note = Schema.Struct({ text: Schema.String, amount: Schema.BigInt });

		const notes = makeOutbox({
			name: "notes",
			schema: Note,
			retrySchedule: Schedule.spaced("5 millis"),
		});

		it("publishes with the transaction it is called in, and not without it", async () => {
			const node = await pg.node(Queues);

			const delivered = await node.run(
				Effect.gen(function* () {
					const sql = yield* SqlClient;
					const outbox = yield* notes;
					const seen: Array<string> = [];

					yield* sql
						.withTransaction(
							Effect.andThen(
								outbox.publish({ text: "rolled back", amount: 1n }),
								Effect.fail("abort" as const),
							),
						)
						.pipe(Effect.ignore);

					yield* sql.withTransaction(
						outbox.publish({ text: "committed", amount: 2n }),
					);

					// The same id twice is one message.
					yield* outbox.publish({ text: "once", amount: 3n }, { id: "n-1" });
					yield* outbox.publish({ text: "once", amount: 3n }, { id: "n-1" });

					yield* Effect.forkScoped(
						outbox.relay((note) =>
							Effect.sync(() => seen.push(`${note.text}:${note.amount}`)),
						),
					);

					yield* eventually(
						Effect.sync(() => seen.length),
						(count) => count >= 2,
					);
					yield* Effect.sleep("100 millis");

					return seen;
				}).pipe(Effect.scoped),
			);

			expect(delivered.toSorted()).toEqual(["committed:2", "once:3"]);
		});

		it("delivers again after a failure, and once across competing relays", async () => {
			const first = await pg.node(Queues);
			const second = await pg.node(Queues);
			const deliveries: Array<string> = [];
			const failedOnce = new Set<string>();

			const relaying = Effect.gen(function* () {
				const outbox = yield* notes;

				yield* Effect.forkScoped(
					outbox.relay(
						(note, info) =>
							Effect.suspend(() => {
								if (note.amount % 5n === 0n && !failedOnce.has(info.id)) {
									failedOnce.add(info.id);

									return Effect.fail("flaky" as const);
								}

								deliveries.push(note.text);

								return Effect.void;
							}),
						{ concurrency: 3 },
					),
				);

				yield* Effect.never;
			}).pipe(Effect.scoped);

			void first.run(relaying).catch(() => undefined);
			void second.run(relaying).catch(() => undefined);

			await pg.node(Queues).then((producer) =>
				producer.run(
					Effect.gen(function* () {
						const outbox = yield* notes;

						yield* Effect.forEach(
							Array.from({ length: 40 }, (_, n) => n),
							(n) => outbox.publish({ text: `note-${n}`, amount: BigInt(n) }),
							{ concurrency: 4 },
						);

						yield* eventually(
							Effect.sync(() => deliveries.length),
							(count) => count >= 40,
						);
						yield* Effect.sleep("150 millis");
					}),
				),
			);

			expect(deliveries.toSorted()).toEqual(
				Array.from({ length: 40 }, (_, n) => `note-${n}`).toSorted(),
			);
			expect(failedOnce.size).toBe(8);
		});
	});

	describe("makeCommandQueue", () => {
		const ids = ["acc-0", "acc-1", "acc-2", "acc-3"];

		it("dispatches each queued command once, on whichever node takes it", async () => {
			const working = layerCommandWorkers({ commands: AccountCommand }, Bus, {
				concurrency: 2,
			}).pipe(Layer.provideMerge(WriteSide));

			const first = await pg.node(working);
			const second = await pg.node(working);

			const balances = await first.run(
				Effect.gen(function* () {
					const queue = yield* commands;

					yield* Effect.forEach(ids, (id) =>
						queue.enqueue({ _tag: "OpenAccount", id, owner: id }, { id }),
					);
					yield* eventually(readBalances(ids), (rows) => rows.length === 4);

					// Both nodes enqueue the same forty deposits under the same ids.
					const deposits = Array.from({ length: 40 }, (_, n) => n);

					yield* Effect.forEach(
						[...deposits, ...deposits],
						(n) =>
							queue.enqueue(
								{ _tag: "Deposit", id: ids[n % 4] ?? "", amount: 1n },
								{ id: `deposit-${n}`, actor: "tester" },
							),
						{ concurrency: 4 },
					);

					return yield* eventually(
						readBalances(ids),
						(rows) => rows.reduce((sum, row) => sum + row.balance, 0n) >= 40n,
					);
				}),
			);

			await second.run(Effect.sleep("150 millis"));

			const settled = await second.run(readBalances(ids));

			expect(balances.map((row) => row.balance)).toEqual([10n, 10n, 10n, 10n]);
			expect(settled.map((row) => row.events)).toEqual([11, 11, 11, 11]);
		});

		it("does not repeat a command that was dispatched before its delivery was confirmed", async () => {
			const node = await pg.node(WriteSide);

			const balances = await node.run(
				Effect.gen(function* () {
					const queue = yield* commands;
					const bus = yield* Effect.service(Bus);

					yield* bus.dispatch({ _tag: "OpenAccount", id: "acc-0", owner: "O" });

					const id = yield* queue.enqueue({
						_tag: "Deposit",
						id: "acc-0",
						amount: 7n,
					});

					// What a worker that died between commit and acknowledgement did.
					yield* bus.dispatch(
						{ _tag: "Deposit", id: "acc-0", amount: 7n },
						{ idempotencyKey: queue.idempotencyKey(id) },
					);

					yield* Effect.forkScoped(queue.work(bus));

					const sql = yield* SqlClient;

					yield* eventually(
						sql<{
							state: string;
						}>`SELECT state FROM effect_queue WHERE id = ${id}`,
						(rows) => rows[0]?.state === "completed",
					);

					return yield* readBalances(["acc-0"]);
				}).pipe(Effect.scoped),
			);

			expect(balances).toEqual([
				{ id: "acc-0", owner: "O", balance: 7n, events: 2 },
			]);
		});

		it("hands a refused command to onRejected and carries on", async () => {
			const node = await pg.node(WriteSide);
			const rejected: Array<string> = [];

			const result = await node.run(
				Effect.gen(function* () {
					const queue = yield* commands;
					const bus = yield* Effect.service(Bus);
					const sql = yield* SqlClient;

					yield* queue.enqueue({
						_tag: "OpenAccount",
						id: "acc-0",
						owner: "O",
					});
					yield* queue.enqueue(
						{ _tag: "Withdraw", id: "acc-0", amount: 5n },
						{ id: "too-much" },
					);
					yield* queue.enqueue(
						{ _tag: "Deposit", id: "acc-0", amount: 3n },
						{ id: "fine" },
					);

					yield* Effect.forkScoped(
						queue.work(bus, {
							onRejected: (command, error, info) =>
								Effect.sync(() =>
									rejected.push(`${info.id}:${command._tag}:${error._tag}`),
								),
						}),
					);

					const rows = yield* eventually(
						sql<{
							id: string;
							state: string;
						}>`SELECT id, state FROM effect_queue ORDER BY sequence`,
						(all) => all.every((row) => row.state === "completed"),
					);

					return { rows, balances: yield* readBalances(["acc-0"]) };
				}).pipe(Effect.scoped),
			);

			expect(result.rows).toHaveLength(3);
			expect(rejected).toEqual(["too-much:Withdraw:InsufficientFunds"]);
			expect(result.balances[0]?.balance).toBe(3n);
		});

		it("keeps its idempotency keys apart from a caller's own", async () => {
			const node = await pg.node(WriteSide);

			const balances = await node.run(
				Effect.gen(function* () {
					const queue = yield* commands;
					const bus = yield* Effect.service(Bus);

					// One request id, used for a direct dispatch and for a queued one.
					yield* bus.dispatch(
						{ _tag: "OpenAccount", id: "acc-0", owner: "O" },
						{ idempotencyKey: "request-1" },
					);
					yield* queue.enqueue(
						{ _tag: "Deposit", id: "acc-0", amount: 9n },
						{ id: "request-1" },
					);

					yield* Effect.forkScoped(queue.work(bus));

					return yield* eventually(
						readBalances(["acc-0"]),
						(rows) => rows[0]?.balance === 9n,
					);
				}).pipe(Effect.scoped),
			);

			expect(balances[0]?.events).toBe(2);
		});

		it("reports a command that ran out of attempts, and sets it aside as failed", async () => {
			const node = await pg.node(WriteSide);
			const rejected: Array<string> = [];

			const state = await node.run(
				Effect.gen(function* () {
					const sql = yield* SqlClient;
					const bus = yield* Effect.service(Bus);

					const queue = yield* makeCommandQueue({
						name: "impatient",
						commands: AccountCommand,
						maxAttempts: 2,
						retrySchedule: Schedule.spaced("10 millis"),
					});

					yield* queue.enqueue(
						{ _tag: "Deposit", id: "nobody", amount: 1n },
						{ id: "doomed" },
					);

					yield* Effect.forkScoped(
						queue.work(bus, {
							// Treat even a refusal as worth another attempt.
							retryWhen: () => true,
							onRejected: (_command, error, info) =>
								Effect.sync(() =>
									rejected.push(`${info.id}:${info.attempts}:${error._tag}`),
								),
						}),
					);

					const rows = yield* eventually(
						sql<{
							state: string;
						}>`SELECT state FROM effect_queue WHERE queue_name = 'impatient'`,
						(all) => all[0]?.state === "failed",
					);

					return rows[0]?.state;
				}).pipe(Effect.scoped),
			);

			expect(state).toBe("failed");
			expect(rejected).toEqual(["doomed:2:AccountNotOpen"]);
		});

		it("stands in for the command bus, deferring what it is given", async () => {
			const Deferred = CommandBus<AccountCommand>("DeferredCommands");

			const node = await pg.node(
				Layer.effect(
					Deferred,
					Effect.map(commands, (queue) => queue.bus),
				).pipe(
					Layer.provideMerge(
						layerCommandWorkers({ commands: AccountCommand }, Bus),
					),
					Layer.provideMerge(WriteSide),
				),
			);

			const balances = await node.run(
				Effect.gen(function* () {
					const deferred = yield* Effect.service(Deferred);

					yield* deferred.dispatch({
						_tag: "OpenAccount",
						id: "a",
						owner: "A",
					});
					yield* deferred.dispatch({ _tag: "Deposit", id: "a", amount: 4n });

					return yield* eventually(
						readBalances(["a"]),
						(rows) => rows[0]?.balance === 4n,
					);
				}),
			);

			expect(balances).toEqual([
				{ id: "a", owner: "A", balance: 4n, events: 2 },
			]);
		});
	});
});
