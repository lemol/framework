import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import { makePartitionedProjector } from "@lemol/framework/distributed-pg";
import {
	installPgEventStore,
	installSchema,
	isProjectionVersionBusy,
	makePgProjectionVersions,
	makePgProjectionVersionsTableSql,
} from "@lemol/framework/eventstore-pg";
import {
	PgCommandBus,
	installPgCommandBus,
	makePgCommandBusLayer,
} from "@lemol/framework/monolith-pg";
import {
	installPgSubscriptions,
	isSubscriptionRemoved,
	makePgProjector,
	makePgSubscription,
} from "@lemol/framework/utils-pg";
import { Deferred, Duration, Effect, Fiber, Layer, Schedule } from "effect";
import { SqlClient } from "effect/sql/SqlClient";
import {
	type AccountCommand,
	type AccountError,
	type AccountRepository,
	AccountRepositoryLive,
	accountWorkflows,
	balancesProjectionOf,
	balancesTableSql,
	readAllBalances,
} from "../support/account";
import { type PgFixture, makePgFixture, pgAvailable } from "../support/pg";
import { makeTelemetry } from "../support/telemetry";

const Bus = PgCommandBus<AccountCommand, AccountError>();

/** Version 1, live and read, and version 2, the same shape in tables of its own. */
const LIVE = "account_balances";
const NEXT = "account_balances_v2";
const THIRD = "account_balances_v3";
const live = balancesProjectionOf(LIVE);
const next = balancesProjectionOf(NEXT, 2);

const busLayer = (
	projections: ReadonlyArray<typeof live>,
	projectionVersionsTable?: string,
) =>
	makePgCommandBusLayer<AccountCommand, AccountError, AccountRepository>({
		workflows: accountWorkflows,
		projections,
		conflictRetry: Schedule.spaced("1 millis"),
		projectionVersionsTable,
	}).pipe(Layer.provideMerge(AccountRepositoryLive));

describe.skipIf(!pgAvailable)("a projection's versions", () => {
	let pg: PgFixture;

	beforeEach(async () => {
		pg = await makePgFixture();
		await pg.run(installPgEventStore());
		await pg.run(installPgCommandBus());
		await pg.run(installPgSubscriptions());
		await pg.run(
			installSchema([
				balancesTableSql(LIVE),
				balancesTableSql(NEXT),
				balancesTableSql(THIRD),
				"CREATE TABLE IF NOT EXISTS notes (note TEXT NOT NULL)",
			]),
		);
	});

	afterEach(() => pg.teardown());

	const dispatch = (command: AccountCommand) =>
		Effect.flatMap(Effect.service(Bus), (bus) => bus.dispatch(command));

	const ACCOUNTS = 4;

	const open = Effect.forEach(
		Array.from({ length: ACCOUNTS }, (_, a) => a),
		(a) =>
			Effect.andThen(
				dispatch({ _tag: "OpenAccount", id: `acc-${a}`, owner: `O${a}` }),
				dispatch({ _tag: "Deposit", id: `acc-${a}`, amount: 10n }),
			),
		{ discard: true },
	);

	const deposits = (count: number, offset = 0) =>
		Effect.forEach(
			Array.from({ length: count }, (_, n) => n),
			(n) =>
				dispatch({
					_tag: "Deposit",
					id: `acc-${(n + offset) % ACCOUNTS}`,
					amount: 1n,
				}),
			{ concurrency: 2, discard: true },
		);

	const names = (query: string) =>
		Effect.flatMap(Effect.service(SqlClient), (sql) =>
			Effect.map(sql.unsafe<{ readonly name: string }>(query), (rows) =>
				rows.map((row) => row.name),
			),
		);

	it("builds and rebuilds a new version beside the live one, which answers every read meanwhile", async () => {
		const node = await pg.node(busLayer([live]));

		const result = await node.run(
			Effect.gen(function* () {
				yield* open;

				const projector = yield* makePgProjector(next, { batchSize: 2 });
				let reads = 0;
				let short = 0;
				let shrank = 0;
				let total = 0n;

				// Reads the live version for as long as the new one is built and
				// rebuilt. Only deposits arrive, so its total never goes down.
				const reader = yield* Effect.forkChild(
					Effect.forever(
						Effect.map(readAllBalances(LIVE), (rows) => {
							const sum = rows.reduce((all, row) => all + row.balance, 0n);

							reads += 1;

							if (rows.length < ACCOUNTS) short += 1;

							if (sum < total) shrank += 1;

							total = sum;
						}),
					),
				);

				const writer = yield* Effect.forkChild(deposits(40));
				const handled = yield* projector.catchUp;
				// Empties the new version, and only that, and replays it.
				const rebuilt = yield* projector.rebuild;

				yield* Fiber.join(writer);
				yield* projector.catchUp;
				yield* Fiber.interrupt(reader);

				return {
					name: projector.name,
					version: projector.version,
					handled,
					rebuilt,
					reads,
					short,
					shrank,
					live: yield* readAllBalances(LIVE),
					built: yield* readAllBalances(NEXT),
				};
			}),
		);

		expect(result.name).toBe("account_balances@2");
		expect(result.version).toBe(2);
		expect(result.handled).toBeGreaterThanOrEqual(ACCOUNTS * 2);
		expect(result.rebuilt).toBeGreaterThanOrEqual(ACCOUNTS * 2);
		expect(result.reads).toBeGreaterThan(0);
		expect(result.short).toBe(0);
		expect(result.shrank).toBe(0);
		expect(result.live.reduce((sum, row) => sum + row.balance, 0n)).toBe(80n);
		expect(result.built).toEqual(result.live);
	});

	it("hands an inline version to the bus with nothing missed and nothing applied twice", async () => {
		const both = busLayer([live, next]);
		const first = await pg.node(both);
		const second = await pg.node(both);

		await first.run(open);

		// Listed, but still building: the bus leaves it to its projector.
		const skipped = await first.run(readAllBalances(NEXT));

		const handover = { running: true };

		const [handled] = await Promise.all([
			first.run(
				Effect.gen(function* () {
					const projector = yield* makePartitionedProjector(next, {
						partitions: 3,
						batchSize: 2,
					});

					return yield* projector.goLive;
				}).pipe(
					Effect.ensuring(
						Effect.sync(() => {
							handover.running = false;
						}),
					),
				),
			),
			first.run(deposits(30)),
			second.run(deposits(30, 1)),
			// Writers that know nothing of the projection go on throughout.
			second.run(
				Effect.gen(function* () {
					const sql = yield* SqlClient;

					while (handover.running) {
						yield* sql`INSERT INTO notes (note) VALUES ('unrelated')`;
					}
				}),
			),
		]);

		// Live: the bus applies it in the dispatch, as it does the first version.
		await second.run(deposits(4));

		const result = await first.run(
			Effect.gen(function* () {
				const projector = yield* makePgProjector(next);
				const inline = yield* (yield* makePgProjectionVersions()).isInline(
					"account_balances@2",
				);

				return {
					inline,
					after: yield* projector.catchUp,
					step: yield* projector.step(),
					live: yield* readAllBalances(LIVE),
					built: yield* readAllBalances(NEXT),
				};
			}),
		);

		expect(skipped).toEqual([]);
		expect(handled).toBeGreaterThanOrEqual(ACCOUNTS * 2);
		expect(result.inline).toBe(true);
		// The projector stopped by itself: the bus feeds the version now.
		expect(result.after).toBe(0);
		expect(result.step.status).toBe("closed");
		expect(result.live.reduce((sum, row) => sum + row.balance, 0n)).toBe(104n);
		expect(result.live.reduce((sum, row) => sum + row.events, 0)).toBe(72);
		expect(result.built).toEqual(result.live);
	});

	it("makes a dispatch that has written fail, and one that has not wait, while a version goes live", async () => {
		const node = await pg.node(busLayer([live, next]));

		const result = await node.run(
			Effect.gen(function* () {
				const sql = yield* SqlClient;
				const versions = yield* makePgProjectionVersions();
				const projector = yield* makePgProjector(next);

				yield* open;

				const locked = yield* Deferred.make<void>();
				const release = yield* Deferred.make<void>();

				// What `goLive` holds while it finishes catching up.
				const holder = yield* Effect.forkChild(
					sql.withTransaction(
						Effect.gen(function* () {
							yield* versions.lockExclusive("account_balances@2");
							yield* Deferred.succeed(locked, undefined);
							yield* Deferred.await(release);
						}),
					),
				);

				yield* Deferred.await(locked);

				// Joining a transaction that has written: it would hold the log
				// back for as long as it waited.
				const refused = yield* sql.withTransaction(
					Effect.gen(function* () {
						yield* sql`INSERT INTO notes (note) VALUES ('first')`;

						return yield* Effect.flip(
							dispatch({ _tag: "Deposit", id: "acc-0", amount: 1n }),
						);
					}),
				);

				let done = false;

				const waiting = yield* Effect.forkChild(
					Effect.andThen(
						dispatch({ _tag: "Deposit", id: "acc-1", amount: 1n }),
						Effect.sync(() => {
							done = true;
						}),
					),
				);

				yield* Effect.sleep("150 millis");

				const waited = !done;

				yield* Deferred.succeed(release, undefined);
				yield* Fiber.join(holder);
				yield* Fiber.join(waiting);

				const goneLive = yield* projector.goLive;
				const rebuild = yield* Effect.flip(projector.rebuild);

				// Partitioned, through each lane's reset.
				const partitioned = yield* Effect.flip(
					Effect.flatMap(
						makePartitionedProjector(next, { partitions: 2 }),
						(each) => each.rebuild,
					),
				);

				const first = yield* Effect.flip(
					Effect.flatMap(makePgProjector(live), (each) => each.goLive),
				);

				return {
					refused,
					waited,
					done,
					goneLive,
					rebuild,
					partitioned,
					first,
					live: yield* readAllBalances(LIVE),
					built: yield* readAllBalances(NEXT),
				};
			}),
		);

		expect(result.refused).toMatchObject({ _tag: "StorageError" });
		expect(String((result.refused as { message?: unknown }).message)).toContain(
			"going live",
		);
		expect(result.waited).toBe(true);
		expect(result.done).toBe(true);
		expect(result.goneLive).toBe(ACCOUNTS * 2 + 1);
		expect(result.rebuild.message).toContain("cannot be rebuilt");
		expect(result.partitioned.message).toContain("cannot be rebuilt");
		expect(result.first.message).toContain("only a later version goes live");
		expect(result.built).toEqual(result.live);
	});

	it("retires an old version with nothing of it left behind, partitions and all", async () => {
		const node = await pg.node(busLayer([]));

		const result = await node.run(
			Effect.gen(function* () {
				const sql = yield* SqlClient;

				yield* open;

				const old = yield* makePartitionedProjector(live, { partitions: 3 });
				const built = yield* makePartitionedProjector(next, { partitions: 3 });

				yield* old.catchUp;
				yield* built.catchUp;

				// A dead letter and a parked aggregate in one lane of each version.
				for (const lane of ["account_balances#1/3", "account_balances@2#1/3"]) {
					yield* sql`
						INSERT INTO subscription_dead_letters (subscription, event_id, transaction_id, global_seq, error, attempts)
						SELECT ${lane}, event_id, transaction_id, global_seq, 'failed', 3 FROM events LIMIT 1
					`;
					yield* sql`
						INSERT INTO subscription_parked_aggregates (subscription, aggregate_type, aggregate_id, version, event_id, error, attempts)
						SELECT ${lane}, aggregate_type, aggregate_id, version, event_id, 'failed', 3 FROM events LIMIT 1
					`;
				}

				const before = yield* names(
					"SELECT name FROM subscription_checkpoints ORDER BY name",
				);

				const newer = yield* Effect.flip(built.retire(3));
				const invalid = yield* Effect.flip(built.retire(0));

				yield* built.retire(1);

				// Not behind by the whole log, nor merely running: gone.
				const retired = {
					status: yield* Effect.flip(old.status),
					lane: yield* Effect.flip(old.partitions[1]!.status),
					parked: yield* Effect.flip(old.parked),
				};

				const own = yield* Effect.flip(built.retire(2));
				const afterFirst = yield* names(
					"SELECT name FROM subscription_checkpoints ORDER BY name",
				);

				// A third version retires the second the same way.
				const third = yield* makePartitionedProjector(
					balancesProjectionOf(THIRD, 3),
					{ partitions: 2 },
				);

				yield* third.catchUp;
				yield* third.retire(2);

				return {
					before,
					retired,
					own,
					newer,
					invalid,
					afterFirst,
					checkpoints: yield* names(
						"SELECT name FROM subscription_checkpoints ORDER BY name",
					),
					deadLetters: yield* names(
						"SELECT subscription AS name FROM subscription_dead_letters ORDER BY subscription",
					),
					parkedAggregates: yield* names(
						"SELECT subscription AS name FROM subscription_parked_aggregates ORDER BY subscription",
					),
					versions: yield* names(
						"SELECT name FROM projection_versions ORDER BY name",
					),
				};
			}),
		);

		expect(result.before).toHaveLength(6);
		expect(isSubscriptionRemoved(result.retired.status)).toBe(true);
		expect(result.retired.lane).toMatchObject({
			subscription: "account_balances#1/3",
		});
		expect(isSubscriptionRemoved(result.retired.lane)).toBe(true);
		expect(isSubscriptionRemoved(result.retired.parked)).toBe(true);
		expect(result.afterFirst).toEqual([
			"account_balances@2#0/3",
			"account_balances@2#1/3",
			"account_balances@2#2/3",
		]);
		expect(result.checkpoints).toEqual([
			"account_balances@3#0/2",
			"account_balances@3#1/2",
		]);
		expect(result.deadLetters).toEqual([]);
		expect(result.parkedAggregates).toEqual([]);
		expect(result.versions).toEqual(["account_balances@3"]);
		expect(result.own.message).toContain("cannot retire its own version");
		expect(result.newer.message).toContain("which is newer");
		expect(result.invalid.message).toContain("positive integer");
	});

	it("will not rebuild a retired version, plain or partitioned, nor bring it back", async () => {
		const node = await pg.node(busLayer([]));

		const result = await node.run(
			Effect.gen(function* () {
				const sql = yield* SqlClient;

				yield* open;

				// Version 1 twice over, in tables of its own: plain and in lanes.
				const plain = yield* makePgProjector(live);
				const lanes = yield* makePartitionedProjector(
					balancesProjectionOf(THIRD),
					{ partitions: 2 },
				);

				const built = yield* makePgProjector(next);

				yield* plain.catchUp;
				yield* lanes.catchUp;
				yield* built.catchUp;

				// A mark a replay would wash out.
				yield* sql`UPDATE ${sql(LIVE)} SET owner = 'kept'`;
				yield* sql`UPDATE ${sql(THIRD)} SET owner = 'kept'`;

				yield* built.retire(1);

				return {
					plain: yield* Effect.flip(plain.rebuild),
					lanes: yield* Effect.flip(lanes.rebuild),
					checkpoints: yield* names(
						"SELECT name FROM subscription_checkpoints ORDER BY name",
					),
					live: yield* readAllBalances(LIVE),
					third: yield* readAllBalances(THIRD),
				};
			}),
		);

		expect(isSubscriptionRemoved(result.plain)).toBe(true);
		expect(result.plain).toMatchObject({ subscription: "account_balances" });
		expect(isSubscriptionRemoved(result.lanes)).toBe(true);
		expect(result.lanes).toMatchObject({
			subscription: "account_balances#0/2",
		});
		expect(result.checkpoints).toEqual(["account_balances@2"]);

		for (const rows of [result.live, result.third]) {
			expect(rows).toHaveLength(ACCOUNTS);
			expect(rows.every((row) => row.owner === "kept")).toBe(true);
		}
	});

	it("will not make a lane's checkpoint again going live, removed or retired", async () => {
		const node = await pg.node(busLayer([]));

		const result = await node.run(
			Effect.gen(function* () {
				const sql = yield* SqlClient;
				const versions = yield* makePgProjectionVersions();

				const positions = Effect.map(
					sql<{
						readonly name: string;
						readonly global_seq: string;
					}>`SELECT name, global_seq::text FROM subscription_checkpoints ORDER BY name`,
					(rows) => rows.map((row) => `${row.name} ${row.global_seq}`),
				);

				yield* open;

				const lanes = yield* makePartitionedProjector(next, { partitions: 3 });

				yield* lanes.catchUp;

				// Every lane is behind, so one that stepped would show it.
				yield* deposits(8);
				yield* sql`DELETE FROM subscription_checkpoints WHERE name = 'account_balances@2#1/3'`;

				const before = yield* positions;
				const removed = yield* Effect.flip(lanes.goLive);
				const afterRemoved = yield* positions;
				const inline = yield* versions.isInline("account_balances@2");

				const third = yield* makePartitionedProjector(
					balancesProjectionOf(THIRD, 3),
					{ partitions: 2 },
				);

				yield* third.catchUp;
				yield* third.retire(2);

				return {
					before,
					removed,
					afterRemoved,
					inline,
					retired: yield* Effect.flip(lanes.goLive),
					checkpoints: yield* names(
						"SELECT name FROM subscription_checkpoints ORDER BY name",
					),
				};
			}),
		);

		expect(isSubscriptionRemoved(result.removed)).toBe(true);
		expect(result.removed).toMatchObject({
			subscription: "account_balances@2#1/3",
		});
		expect(result.afterRemoved).toEqual(result.before);
		expect(
			result.afterRemoved.some((each) =>
				each.startsWith("account_balances@2#1/3"),
			),
		).toBe(false);
		expect(result.inline).toBe(false);
		expect(isSubscriptionRemoved(result.retired)).toBe(true);
		expect(result.retired).toMatchObject({
			subscription: "account_balances@2#0/3",
		});
		expect(result.checkpoints).toEqual([
			"account_balances@3#0/2",
			"account_balances@3#1/2",
		]);
	});

	it("waits for a dispatch that skipped the version, and applies it in every one after", async () => {
		const node = await pg.node(busLayer([live, next]));

		const result = await node.run(
			Effect.gen(function* () {
				const sql = yield* SqlClient;
				const versions = yield* makePgProjectionVersions();
				const projector = yield* makePgProjector(next);

				yield* open;

				const admitted = yield* Deferred.make<void>();
				const release = yield* Deferred.make<void>();

				// A dispatch that has decided to skip the version, and has yet to
				// write and commit: what `goLive` has to wait for.
				const skipping = yield* Effect.forkChild(
					sql.withTransaction(
						Effect.gen(function* () {
							yield* versions.admit("account_balances@2");
							yield* Deferred.succeed(admitted, undefined);
							yield* Deferred.await(release);
							yield* dispatch({ _tag: "Deposit", id: "acc-0", amount: 5n });
						}),
					),
				);

				yield* Deferred.await(admitted);

				let handedOver = false;
				let applied = false;

				const going = yield* Effect.forkChild(
					Effect.andThen(
						projector.goLive,
						Effect.sync(() => {
							handedOver = true;
						}),
					),
				);

				yield* Effect.sleep("150 millis");

				// Queued behind `goLive`, before it has written anything.
				const after = yield* Effect.forkChild(
					Effect.andThen(
						dispatch({ _tag: "Deposit", id: "acc-1", amount: 7n }),
						Effect.sync(() => {
							applied = true;
						}),
					),
				);

				yield* Effect.sleep("150 millis");

				const waited = !handedOver && !applied;

				yield* Deferred.succeed(release, undefined);
				yield* Fiber.join(skipping);
				yield* Fiber.join(going);
				yield* Fiber.join(after);

				return {
					waited,
					live: yield* readAllBalances(LIVE),
					built: yield* readAllBalances(NEXT),
				};
			}),
		);

		expect(result.waited).toBe(true);
		expect(result.live.reduce((sum, row) => sum + row.balance, 0n)).toBe(52n);
		expect(result.built).toEqual(result.live);
	});

	it("hands over a projector whose checkpoint has a name of its own", async () => {
		const node = await pg.node(busLayer([live, next]));

		const result = await node.run(
			Effect.gen(function* () {
				yield* open;

				const projector = yield* makePgProjector(next, {
					name: "balances_projector",
				});

				yield* projector.goLive;
				yield* deposits(4);

				return {
					name: projector.name,
					live: yield* readAllBalances(LIVE),
					built: yield* readAllBalances(NEXT),
				};
			}),
		);

		expect(result.name).toBe("balances_projector@2");
		expect(result.live.reduce((sum, row) => sum + row.balance, 0n)).toBe(44n);
		expect(result.built).toEqual(result.live);
	});

	it("counts what going live handled once, the locked part after it commits", async () => {
		const node = await pg.node(busLayer([live, next]));
		const telemetry = makeTelemetry();

		const result = await node.run(
			Effect.gen(function* () {
				const sql = yield* SqlClient;
				const versions = yield* makePgProjectionVersions();
				const projector = yield* makePgProjector(next);

				yield* open;

				const admitted = yield* Deferred.make<void>();
				const release = yield* Deferred.make<void>();

				// A dispatch that has decided to skip the version: `goLive` waits
				// for it under the lock, and then handles its event there.
				const skipping = yield* Effect.forkChild(
					sql.withTransaction(
						Effect.gen(function* () {
							yield* versions.admit("account_balances@2");
							yield* Deferred.succeed(admitted, undefined);
							yield* Deferred.await(release);
							yield* dispatch({ _tag: "Deposit", id: "acc-0", amount: 5n });
						}),
					),
				);

				yield* Deferred.await(admitted);

				const going = yield* Effect.forkChild(projector.goLive);

				yield* Effect.sleep("150 millis");

				// Everything but the waiting dispatch's event, before the lock.
				const unlocked = telemetry.value(
					"framework_subscription_events_handled",
					{ subscription: projector.name },
				);

				yield* Deferred.succeed(release, undefined);
				yield* Fiber.join(skipping);

				return {
					name: projector.name,
					unlocked,
					handled: yield* Fiber.join(going),
				};
			}).pipe(Effect.provide(telemetry.layer)),
		);

		expect(result.unlocked).toBe(2 * ACCOUNTS);
		expect(result.handled).toBe(2 * ACCOUNTS + 1);
		expect(
			telemetry.value("framework_subscription_events_handled", {
				subscription: result.name,
			}),
		).toBe(result.handled);
	});

	it("turns away a stricter transaction whose snapshot predates going live, rather than skip", async () => {
		const node = await pg.node(busLayer([live, next]));

		const result = await node.run(
			Effect.gen(function* () {
				const sql = yield* SqlClient;
				const projector = yield* makePgProjector(next);

				yield* open;

				const snapshot = yield* Deferred.make<void>();
				const release = yield* Deferred.make<void>();

				const repeatable = yield* Effect.forkChild(
					sql.withTransaction(
						Effect.gen(function* () {
							yield* sql`SET TRANSACTION ISOLATION LEVEL REPEATABLE READ`;
							yield* sql`SELECT 1`;
							yield* Deferred.succeed(snapshot, undefined);
							yield* Deferred.await(release);

							return yield* Effect.flip(
								dispatch({ _tag: "Deposit", id: "acc-0", amount: 1n }),
							);
						}),
					),
				);

				yield* Deferred.await(snapshot);
				yield* projector.goLive;
				yield* Deferred.succeed(release, undefined);

				return {
					refused: yield* Fiber.join(repeatable),
					live: yield* readAllBalances(LIVE),
					built: yield* readAllBalances(NEXT),
				};
			}),
		);

		expect(isProjectionVersionBusy(result.refused)).toBe(true);
		expect(result.built).toEqual(result.live);
	});

	it("lets a consumer wait out a version going live instead of parking an event", async () => {
		const node = await pg.node(busLayer([live, next]));
		const telemetry = makeTelemetry();

		const result = await node.run(
			Effect.gen(function* () {
				const sql = yield* SqlClient;
				const versions = yield* makePgProjectionVersions();

				yield* makePgProjector(next);
				yield* open;

				// A handler that dispatches through the bus admits the version
				// after its batch has claimed the checkpoint, and so has written.
				const consumer = yield* makePgSubscription({
					name: "dispatcher",
					handle: () => versions.admit("account_balances@2"),
				});

				const locked = yield* Deferred.make<void>();

				const holder = yield* Effect.forkChild(
					sql.withTransaction(
						Effect.gen(function* () {
							yield* versions.lockExclusive("account_balances@2");
							yield* Deferred.succeed(locked, undefined);
							yield* Effect.sleep("300 millis");
						}),
					),
				);

				yield* Deferred.await(locked);

				const running = yield* Effect.forkChild(
					consumer.run({ deadLetterAfter: 1, pollInterval: "10 millis" }),
				);

				yield* Fiber.join(holder);
				yield* consumer.catchUp;
				yield* Fiber.interrupt(running);

				return {
					deadLetters: yield* consumer.deadLetters,
					behind: Duration.toMillis((yield* consumer.lag).behind),
				};
			}).pipe(Effect.provide(telemetry.layer)),
		);

		// Every event handled, none of them given up on.
		expect(result.deadLetters).toEqual([]);
		expect(result.behind).toBe(0);
		// Turned away while it went live, which is no batch that failed.
		expect(
			telemetry.value("framework_subscription_batches_failed", {
				subscription: "dispatcher",
			}),
		).toBe(0);
	});

	it("refuses to go live with dead letters, parked aggregates, or inside another transaction", async () => {
		const node = await pg.node(busLayer([live, next]));

		const result = await node.run(
			Effect.gen(function* () {
				const sql = yield* SqlClient;
				const projector = yield* makePgProjector(next);

				yield* open;
				yield* sql`
					INSERT INTO subscription_dead_letters (subscription, event_id, transaction_id, global_seq, error, attempts)
					SELECT 'account_balances@2', event_id, transaction_id, global_seq, 'failed', 3 FROM events LIMIT 1
				`;

				const parked = yield* Effect.flip(projector.goLive);

				yield* sql`DELETE FROM subscription_dead_letters`;
				yield* sql`
					INSERT INTO subscription_parked_aggregates (subscription, aggregate_type, aggregate_id, version, event_id, error, attempts)
					SELECT 'account_balances@2', aggregate_type, aggregate_id, version, event_id, 'failed', 3 FROM events LIMIT 1
				`;

				const aggregate = yield* Effect.flip(projector.goLive);

				yield* sql`DELETE FROM subscription_parked_aggregates`;

				const nested = yield* Effect.flip(
					sql.withTransaction(projector.goLive),
				);

				return {
					parked,
					aggregate,
					nested,
					handed: yield* projector.goLive,
				};
			}),
		);

		expect(result.parked.message).toContain("1 dead letters");
		expect(result.aggregate.message).toContain("1 parked aggregates");
		expect(result.nested.message).toContain("transaction of its own");
		expect(result.handed).toBe(ACCOUNTS * 2);
	});

	it("hands over through a versions table whose name has capitals", async () => {
		const table = "ProjectionVersions";

		await pg.run(installSchema(makePgProjectionVersionsTableSql(table)));

		const node = await pg.node(busLayer([live, next], table));

		const result = await node.run(
			Effect.gen(function* () {
				yield* open;

				const projector = yield* makePgProjector(next, {
					projectionVersionsTable: table,
				});

				yield* deposits(4);
				yield* projector.goLive;
				yield* deposits(4);

				return {
					live: yield* readAllBalances(LIVE),
					built: yield* readAllBalances(NEXT),
				};
			}),
		);

		expect(result.live.reduce((sum, row) => sum + row.balance, 0n)).toBe(48n);
		expect(result.built).toEqual(result.live);
	});
});
