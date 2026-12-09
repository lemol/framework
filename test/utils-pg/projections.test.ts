import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import { makePartitionedProjector } from "@lemol/framework/distributed-pg";
import {
	installPgEventStore,
	installSchema,
	makePgCheckpoints,
} from "@lemol/framework/eventstore-pg";
import {
	PgCommandBus,
	installPgCommandBus,
	makePgCommandBusLayer,
} from "@lemol/framework/monolith-pg";
import {
	installPgSubscriptions,
	isSubscriptionPaused,
	isSubscriptionRemoved,
	layerPgProjector,
	makePgProjector,
} from "@lemol/framework/utils-pg";
import { Effect, Layer, Schedule } from "effect";
import { SqlClient } from "effect/sql/SqlClient";
import {
	type AccountCommand,
	type AccountError,
	AccountRepository,
	AccountRepositoryLive,
	BALANCES_TABLE_SQL,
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

/** A bus with no inline projections: the read model is kept behind a checkpoint. */
const WriteSide = makePgCommandBusLayer<
	AccountCommand,
	AccountError,
	AccountRepository
>({ workflows: accountWorkflows }).pipe(
	Layer.provideMerge(AccountRepositoryLive),
);

describe.skipIf(!pgAvailable)("makePgProjector", () => {
	let pg: PgFixture;

	// Each test gets a database of its own: projections read the whole log.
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

	const seed = (accounts: number, deposits: number) =>
		Effect.gen(function* () {
			for (let a = 0; a < accounts; a++) {
				yield* dispatch({
					_tag: "OpenAccount",
					id: `acc-${a}`,
					owner: `O${a}`,
				});

				for (let d = 1; d <= deposits; d++) {
					yield* dispatch({
						_tag: "Deposit",
						id: `acc-${a}`,
						amount: BigInt(d),
					});
				}
			}
		});

	const ids = (accounts: number) =>
		Array.from({ length: accounts }, (_, a) => `acc-${a}`);

	it("fails with a data error for an invalid projection version", async () => {
		const error = await pg.run(
			Effect.flip(makePgProjector({ ...balancesProjection, version: 0 })),
		);

		expect(error._tag).toBe("StorageError");
		expect(error.message).toBe(
			"Invalid version 0 for projection account_balances",
		);
	});

	it("builds a read model from the log, exactly once however often it runs", async () => {
		const node = await pg.node(WriteSide);

		const result = await node.run(
			Effect.gen(function* () {
				const projector = yield* makePgProjector(balancesProjection, {
					batchSize: 5,
				});

				yield* seed(3, 4);

				expect(yield* readBalances(ids(3))).toEqual([]);

				const first = yield* projector.catchUp;
				const again = yield* projector.catchUp;

				yield* dispatch({ _tag: "Withdraw", id: "acc-0", amount: 3n });

				const more = yield* projector.catchUp;

				return { first, again, more, balances: yield* readBalances(ids(3)) };
			}),
		);

		expect(result.first).toBe(15);
		expect(result.again).toBe(0);
		expect(result.more).toBe(1);
		expect(result.balances).toEqual([
			{ id: "acc-0", owner: "O0", balance: 7n, events: 6 },
			{ id: "acc-1", owner: "O1", balance: 10n, events: 5 },
			{ id: "acc-2", owner: "O2", balance: 10n, events: 5 },
		]);
	});

	it("rebuilds a damaged read model from the log", async () => {
		const node = await pg.node(WriteSide);

		const result = await node.run(
			Effect.gen(function* () {
				const sql = yield* SqlClient;
				const projector = yield* makePgProjector(balancesProjection);

				yield* seed(2, 3);
				yield* projector.catchUp;
				yield* sql`UPDATE account_balances SET balance = 0, owner = 'corrupted'`;

				const replayed = yield* projector.rebuild;

				return { replayed, balances: yield* readBalances(ids(2)) };
			}),
		);

		expect(result.replayed).toBe(8);
		expect(result.balances).toEqual([
			{ id: "acc-0", owner: "O0", balance: 6n, events: 4 },
			{ id: "acc-1", owner: "O1", balance: 6n, events: 4 },
		]);
	});

	it("catch-up and rebuild skip an archived aggregate while load still returns it", async () => {
		const node = await pg.node(WriteSide);

		const result = await node.run(
			Effect.gen(function* () {
				const projector = yield* makePgProjector(balancesProjection);
				const repository = yield* Effect.service(AccountRepository);

				yield* seed(2, 3);
				yield* repository.archive("acc-0");

				const loaded = yield* repository.load("acc-0");

				yield* projector.catchUp;

				const rows = yield* readBalances(ids(2));
				const replayed = yield* projector.rebuild;
				const afterRebuild = yield* readBalances(ids(2));

				return { loaded, rows, replayed, afterRebuild };
			}),
		);

		expect(result.loaded.state.balance).toBe(6n);
		expect(result.rows.map((row) => row.id)).toEqual(["acc-1"]);
		expect(result.afterRebuild.map((row) => row.id)).toEqual(["acc-1"]);
	});

	it("catch-up and rebuild replay archived events when asked", async () => {
		const node = await pg.node(WriteSide);

		const result = await node.run(
			Effect.gen(function* () {
				const projector = yield* makePgProjector(balancesProjection, {
					includeArchived: true,
				});

				const repository = yield* Effect.service(AccountRepository);

				yield* seed(2, 3);

				// Both archived, so nothing live is ahead: catch-up has to ask
				// with the filter, or the backlog reads as done and idle.
				yield* repository.archive("acc-0");
				yield* repository.archive("acc-1");

				const loaded = yield* repository.load("acc-0");
				const caughtUp = yield* projector.catchUp;
				const rows = yield* readBalances(ids(2));
				const replayed = yield* projector.rebuild;
				const afterRebuild = yield* readBalances(ids(2));

				return { loaded, caughtUp, rows, replayed, afterRebuild };
			}),
		);

		expect(result.loaded.state.balance).toBe(6n);
		expect(result.caughtUp).toBe(8);
		expect(result.rows.map((row) => row.id)).toEqual(["acc-0", "acc-1"]);
		expect(result.replayed).toBe(8);
		expect(result.afterRebuild.map((row) => row.id)).toEqual([
			"acc-0",
			"acc-1",
		]);
	});

	it("refuses to rebuild while paused, before anything is emptied", async () => {
		const node = await pg.node(WriteSide);

		const result = await node.run(
			Effect.gen(function* () {
				const projector = yield* makePgProjector(balancesProjection);

				const partitioned = yield* makePartitionedProjector(
					balancesProjection,
					{ name: "balances_lanes", partitions: 3 },
				);

				yield* seed(2, 3);
				yield* projector.catchUp;
				yield* projector.pause;

				const refused = yield* Effect.flip(projector.rebuild);
				const position = yield* projector.position;

				yield* projector.resume;

				// One lane paused is enough to refuse the whole model.
				yield* Effect.forEach(
					partitioned.partitions.slice(1, 2),
					(lane) => lane.pause,
					{ discard: true },
				);

				const lanes = yield* Effect.flip(partitioned.rebuild);

				// Every lane, in one transaction, both ways.
				yield* partitioned.pause;

				const allPaused = yield* Effect.forEach(
					partitioned.partitions,
					(lane) => lane.isPaused,
				);

				yield* partitioned.resume;

				const nonePaused = yield* Effect.forEach(
					partitioned.partitions,
					(lane) => lane.isPaused,
				);

				return {
					refused,
					lanes,
					allPaused,
					nonePaused,
					position,
					after: yield* projector.position,
					balances: yield* readBalances(ids(2)),
				};
			}),
		);

		expect(isSubscriptionPaused(result.refused)).toBe(true);
		expect(isSubscriptionPaused(result.lanes)).toBe(true);
		expect(result.allPaused).toEqual([true, true, true]);
		expect(result.nonePaused).toEqual([false, false, false]);
		expect(result.after).toEqual(result.position);
		expect(result.balances).toHaveLength(2);
	});

	it("pauses no lane of a partitioned model when one lane's checkpoint is gone", async () => {
		const node = await pg.node(WriteSide);

		const result = await node.run(
			Effect.gen(function* () {
				const checkpoints = yield* makePgCheckpoints();

				const partitioned = yield* makePartitionedProjector(
					balancesProjection,
					{ name: "balances_lanes", partitions: 3 },
				);

				const gone = partitioned.partitions[1]!;

				yield* checkpoints.remove(gone.name);

				const paused = yield* Effect.flip(partitioned.pause);
				const resumed = yield* Effect.flip(partitioned.resume);

				return {
					paused,
					resumed,
					gone: gone.name,
					others: yield* Effect.forEach(
						[partitioned.partitions[0]!, partitioned.partitions[2]!],
						(lane) => lane.isPaused,
					),
					row: yield* checkpoints.inspect(gone.name),
				};
			}),
		);

		expect(isSubscriptionRemoved(result.paused)).toBe(true);
		expect(result.paused).toMatchObject({ subscription: result.gone });
		expect(isSubscriptionRemoved(result.resumed)).toBe(true);
		expect(result.others).toEqual([false, false]);
		expect(result.row).toBeUndefined();
	});

	it("splits one read model across partitions that advance independently", async () => {
		const node = await pg.node(WriteSide);

		const result = await node.run(
			Effect.gen(function* () {
				yield* seed(12, 3);

				const partitions = yield* Effect.forEach([0, 1, 2], (index) =>
					// One name for all three: each lane keeps a checkpoint of its own.
					makePgProjector(balancesProjection, {
						partition: { count: 3, index },
					}),
				);

				const handled = yield* Effect.forEach(
					partitions,
					(projector) => projector.catchUp,
					{ concurrency: "unbounded" },
				);

				return {
					handled,
					names: partitions.map((projector) => projector.name),
					balances: yield* readBalances(ids(12)),
				};
			}),
		);

		expect(result.names).toEqual([
			"account_balances#0/3",
			"account_balances#1/3",
			"account_balances#2/3",
		]);
		expect(result.handled.reduce((sum, count) => sum + count, 0)).toBe(48);
		expect(result.handled.every((count) => count > 0)).toBe(true);
		expect(result.balances).toHaveLength(12);
		expect(result.balances.every((row) => row.balance === 6n)).toBe(true);
		expect(result.balances.every((row) => row.events === 4)).toBe(true);
	});

	it("stays correct with projectors on several nodes while commands keep arriving", async () => {
		const projecting = layerPgProjector(balancesProjection, {
			batchSize: 3,
			pollInterval: "25 millis",
		}).pipe(Layer.provideMerge(listening), Layer.provideMerge(WriteSide));

		const first = await pg.node(projecting);
		const second = await pg.node(projecting);

		await first.run(
			Effect.forEach(ids(4), (id) =>
				dispatch({ _tag: "OpenAccount", id, owner: id }),
			),
		);

		const deposits = (offset: number) =>
			Effect.forEach(
				Array.from({ length: 40 }, (_, n) => n),
				(n) =>
					dispatch({
						_tag: "Deposit",
						id: `acc-${(n + offset) % 4}`,
						amount: 1n,
					}).pipe(
						Effect.retry({
							while: (error) => error._tag === "ConcurrencyConflict",
							schedule: Schedule.spaced("1 millis"),
						}),
					),
				{ concurrency: 4 },
			);

		await Promise.all([first.run(deposits(0)), second.run(deposits(1))]);

		const balances = await first.run(
			readBalances(ids(4)).pipe(
				Effect.flatMap((rows) =>
					rows.reduce((sum, row) => sum + row.balance, 0n) === 80n
						? Effect.succeed(rows)
						: Effect.fail("not yet" as const),
				),
				Effect.retry(Schedule.spaced("10 millis")),
				Effect.timeout("8 seconds"),
			),
		);

		// Every deposit applied once: the per-account event counts add up too.
		expect(balances.map((row) => row.balance)).toEqual([20n, 20n, 20n, 20n]);
		expect(balances.map((row) => row.events)).toEqual([21, 21, 21, 21]);
	});
});
