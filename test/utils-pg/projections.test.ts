import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import {
	installPgEventStore,
	installSchema,
} from "@lemol/framework/eventstore-pg";
import {
	PgCommandBus,
	installPgCommandBus,
	makePgCommandBusLayer,
} from "@lemol/framework/monolith-pg";
import {
	installPgSubscriptions,
	layerPgProjector,
	makePgProjector,
} from "@lemol/framework/utils-pg";
import { Effect, Layer, Schedule } from "effect";
import { SqlClient } from "effect/sql/SqlClient";
import {
	type AccountCommand,
	type AccountError,
	type AccountRepository,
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
