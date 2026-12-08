import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import {
	layerCommandWorkers,
	layerPartitionedProjector,
	layerPgQueues,
	layerProcessManager,
	makeCommandQueue,
	makePartitionedProjector,
	makeProcessManager,
	react,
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
import { Effect, Layer, Schedule } from "effect";
import { SqlClient } from "effect/sql/SqlClient";
import {
	AccountCommand,
	type AccountError,
	type AccountEvent,
	type AccountRepository,
	AccountRepositoryLive,
	BALANCES_TABLE_SQL,
	accountSource,
	accountWorkflows,
	balancesProjection,
	readBalances,
} from "../support/account";
import {
	type PgFixture,
	listening,
	makePgFixture,
	pgAvailable,
} from "../support/pg";

const Bus = PgCommandBus<AccountCommand, AccountError>();

const WriteSide = makePgCommandBusLayer<
	AccountCommand,
	AccountError,
	AccountRepository
>({
	workflows: accountWorkflows,
	conflictRetry: Schedule.spaced("2 millis"),
}).pipe(
	Layer.provideMerge(AccountRepositoryLive),
	Layer.provideMerge(Layer.orDie(layerPgQueues({ pollInterval: "20 millis" }))),
	Layer.provideMerge(listening),
);

const queueOptions = { commands: AccountCommand };

const commands = makeCommandQueue(queueOptions);

/** Every new account gets a welcome bonus; a large deposit earns a little more. */
const welcome = {
	name: "welcome",
	on: [
		react(accountSource, {
			AccountOpened: (event): ReadonlyArray<AccountCommand> => [
				{ _tag: "Deposit", id: event.id, amount: 10n },
			],
			Deposited: (event): ReadonlyArray<AccountCommand> =>
				event.amount >= 100n
					? [{ _tag: "Deposit", id: event.id, amount: 1n }]
					: [],
		}),
	],
};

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

const ids = (count: number) =>
	Array.from({ length: count }, (_, n) => `acc-${n}`);

describe.skipIf(!pgAvailable)("distributed-pg processes", () => {
	let pg: PgFixture;

	beforeEach(async () => {
		pg = await makePgFixture();
		await pg.run(installPgEventStore());
		await pg.run(installPgCommandBus());
		await pg.run(installPgSubscriptions());
		await pg.run(installSchema([BALANCES_TABLE_SQL]));
	});

	afterEach(() => pg.teardown());

	const dispatch = (command: AccountCommand) =>
		Effect.flatMap(Effect.service(Bus), (bus) => bus.dispatch(command));

	describe("makeProcessManager", () => {
		it("answers each event with its commands once, even when rewound", async () => {
			const node = await pg.node(WriteSide);

			const result = await node.run(
				Effect.gen(function* () {
					const sql = yield* SqlClient;
					const queue = yield* commands;
					const manager = yield* makeProcessManager({ ...welcome, queue });

					yield* dispatch({ _tag: "OpenAccount", id: "acc-0", owner: "O" });
					yield* dispatch({ _tag: "Deposit", id: "acc-0", amount: 500n });
					yield* dispatch({ _tag: "Deposit", id: "acc-0", amount: 5n });

					const handled = yield* manager.catchUp;

					// Rewinding replays the same events into the same command ids.
					yield* manager.reset();

					const replayed = yield* manager.catchUp;

					const queued = yield* sql<{
						id: string;
						element: string;
					}>`SELECT id, element FROM effect_queue ORDER BY sequence`;

					const opened = yield* sql<{
						event_id: string;
						correlation: string;
					}>`SELECT event_id::text AS event_id, metadata->>'correlationId' AS correlation FROM events WHERE event_type = 'AccountOpened'`;

					return { handled, replayed, queued, opened: opened[0] };
				}),
			);

			expect(result.handled).toBe(3);
			expect(result.replayed).toBe(3);
			expect(result.queued).toHaveLength(2);

			const bonus = JSON.parse(result.queued[0]?.element ?? "{}");

			expect(result.queued[0]?.id).toBe(
				`welcome:${result.opened?.event_id}:0.0`,
			);
			expect(bonus).toMatchObject({
				command: { _tag: "Deposit", id: "acc-0", amount: "10" },
				correlationId: result.opened?.correlation,
				causationId: result.opened?.event_id,
			});
		});

		it("does not enqueue when the batch that decided it fails", async () => {
			const node = await pg.node(WriteSide);

			const result = await node.run(
				Effect.gen(function* () {
					const sql = yield* SqlClient;
					const queue = yield* commands;

					const manager = yield* makeProcessManager({
						name: "fragile",
						queue,
						on: [
							react<AccountEvent, AccountCommand, { readonly _tag: "Broken" }>(
								accountSource,
								{
									AccountOpened: (event): ReadonlyArray<AccountCommand> => [
										{ _tag: "Deposit", id: event.id, amount: 10n },
									],
									Deposited: () => Effect.fail({ _tag: "Broken" } as const),
								},
							),
						],
					});

					yield* dispatch({ _tag: "OpenAccount", id: "acc-0", owner: "O" });
					yield* dispatch({ _tag: "Deposit", id: "acc-0", amount: 1n });

					const outcome = yield* Effect.result(manager.catchUp);

					return {
						outcome,
						queued: yield* sql`SELECT id FROM effect_queue`,
					};
				}),
			);

			expect(result.outcome._tag).toBe("Failure");
			expect(result.queued).toEqual([]);
		});

		it("runs a process to completion across nodes", async () => {
			const app = Layer.mergeAll(
				layerProcessManager(
					{ ...welcome, queue: commands, batchSize: 5 },
					{ pollInterval: "25 millis" },
				),
				layerCommandWorkers(queueOptions, Bus, { concurrency: 2 }),
				layerPartitionedProjector(balancesProjection, {
					partitions: 3,
					pollInterval: "25 millis",
				}),
			).pipe(Layer.provideMerge(WriteSide));

			const first = await pg.node(app);
			const second = await pg.node(app);
			const accounts = ids(24);

			const open = (subset: ReadonlyArray<string>) =>
				Effect.forEach(
					subset,
					(id) => dispatch({ _tag: "OpenAccount", id, owner: id }),
					{ concurrency: 4 },
				);

			await Promise.all([
				first.run(open(accounts.slice(0, 12))),
				second.run(open(accounts.slice(12))),
			]);

			await first.run(dispatch({ _tag: "Deposit", id: "acc-0", amount: 100n }));

			const balances = await second.run(
				eventually(
					readBalances(accounts),
					(rows) =>
						rows.length === 24 &&
						rows.reduce((sum, row) => sum + row.balance, 0n) >= 341n,
				),
			);

			await first.run(Effect.sleep("200 millis"));

			const settled = await first.run(readBalances(accounts));

			expect(settled).toEqual(balances);
			expect(settled[0]).toMatchObject({ balance: 111n, events: 4 });
			expect(settled.slice(1).every((row) => row.balance === 10n)).toBe(true);
			expect(settled.slice(1).every((row) => row.events === 2)).toBe(true);
		});
	});

	describe("makePartitionedProjector", () => {
		it("rebuilds every partition under one lock", async () => {
			const node = await pg.node(WriteSide);

			const result = await node.run(
				Effect.gen(function* () {
					const sql = yield* SqlClient;

					const projector = yield* makePartitionedProjector(
						balancesProjection,
						{ partitions: 4 },
					);

					yield* Effect.forEach(ids(10), (id) =>
						Effect.andThen(
							dispatch({ _tag: "OpenAccount", id, owner: id }),
							dispatch({ _tag: "Deposit", id, amount: 3n }),
						),
					);

					const first = yield* projector.catchUp;

					yield* sql`UPDATE account_balances SET balance = 0`;

					const rebuilt = yield* projector.rebuild;

					const checkpoints = yield* sql<{
						name: string;
					}>`SELECT name FROM subscription_checkpoints ORDER BY name`;

					return {
						first,
						rebuilt,
						checkpoints: checkpoints.map((row) => row.name),
						balances: yield* readBalances(ids(10)),
					};
				}),
			);

			expect(result.first).toBe(20);
			expect(result.rebuilt).toBe(20);
			expect(result.checkpoints).toEqual([
				"account_balances#0/4",
				"account_balances#1/4",
				"account_balances#2/4",
				"account_balances#3/4",
			]);
			expect(result.balances).toHaveLength(10);
			expect(result.balances.every((row) => row.balance === 3n)).toBe(true);
			expect(result.balances.every((row) => row.events === 2)).toBe(true);
		});
	});
});
