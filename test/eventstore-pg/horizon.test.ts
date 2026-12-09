import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import {
	comparePositions,
	installPgEventStore,
	makePgEventStoreReader,
	makePgRepository,
} from "@lemol/framework/eventstore-pg";
import {
	installPgSubscriptions,
	makePgSubscription,
} from "@lemol/framework/utils-pg";
import { Deferred, Duration, Effect, Fiber } from "effect";
import { SqlClient } from "effect/sql/SqlClient";
import { counted, counterConfig, metadata } from "../support/counter";
import { eventually } from "../support/eventually";
import { type PgFixture, makePgFixture, pgAvailable } from "../support/pg";
import { makeTelemetry } from "../support/telemetry";

interface Holder {
	readonly pid: number;
	readonly transactionId: bigint;
	/** Ends the transaction, committing it. */
	readonly release: Effect.Effect<void>;
}

/**
 * Opens a transaction on a connection of its own, writes in it — which is
 * what gives it an id — and leaves it open until released.
 */
const holdTransactionWith = (application: string) =>
	Effect.gen(function* () {
		const sql = yield* SqlClient;
		const started = yield* Deferred.make<{ pid: number; xid: string }>();
		const release = yield* Deferred.make<void>();

		const fiber = yield* Effect.forkChild(
			sql.withTransaction(
				Effect.gen(function* () {
					yield* sql`SELECT set_config('application_name', ${application}, true)`;

					const rows = yield* sql<{ pid: number; xid: string }>`
						SELECT pg_backend_pid() AS pid, pg_current_xact_id()::text AS xid
					`;

					yield* Deferred.succeed(started, rows[0]!);
					yield* Deferred.await(release);
				}),
			),
		);

		const { pid, xid } = yield* Deferred.await(started);

		return {
			pid: Number(pid),
			transactionId: BigInt(xid),
			release: Effect.andThen(
				Deferred.succeed(release, undefined),
				Effect.orDie(Fiber.join(fiber)),
			),
		} satisfies Holder;
	});

const holdTransaction = holdTransactionWith("horizon-holder");

/**
 * Wraps `SqlClient` so `afterLagQuery` runs right after any statement that
 * selects the first unhandled transaction id (`first_tx`).
 */
const interceptLagQuery = (
	client: SqlClient,
	afterLagQuery: Effect.Effect<void>,
): SqlClient =>
	new Proxy(client, {
		apply(target, thisArg, args) {
			const result = Reflect.apply(target, thisArg, args);
			const first = args[0];

			if (
				Array.isArray(first) &&
				first.join(" ").includes("first_tx") &&
				Effect.isEffect(result)
			) {
				return Effect.tap(
					result as Effect.Effect<unknown>,
					() => afterLagQuery,
				);
			}

			return result;
		},
		get(target, prop) {
			if (prop === "withoutTransforms") {
				return () =>
					interceptLagQuery(target.withoutTransforms(), afterLagQuery);
			}

			return Reflect.get(target, prop, target);
		},
	});

describe.skipIf(!pgAvailable)("what holds the log back", () => {
	let pg: PgFixture;

	beforeAll(async () => {
		pg = await makePgFixture();
		await pg.run(installPgEventStore());
		await pg.run(installPgSubscriptions());
	});

	afterAll(() => pg.teardown());

	it("names the open transaction that has written, and its age, until it ends", async () => {
		const telemetry = makeTelemetry();

		const seen = await pg.run(
			Effect.gen(function* () {
				const reader = yield* makePgEventStoreReader();
				const holder = yield* holdTransaction;

				const blocker = yield* eventually(
					reader.horizonBlocker,
					(found) => found?.pid === holder.pid,
				);

				const gaugeWhileOpen = telemetry.value("framework_horizon_age_seconds");

				yield* holder.release;

				// Not nothing, necessarily: another session may be writing.
				const after = yield* eventually(
					reader.horizonBlocker,
					(found) => found?.pid !== holder.pid,
				);

				return {
					holder,
					blocker,
					gaugeWhileOpen,
					after,
					gaugeAfter: telemetry.value("framework_horizon_age_seconds"),
				};
			}).pipe(Effect.provide(telemetry.layer)),
		);

		expect(seen.blocker).toMatchObject({
			pid: seen.holder.pid,
			transactionId: seen.holder.transactionId,
			state: "idle in transaction",
			application: "horizon-holder",
		});
		expect(Duration.toMillis(seen.blocker!.age)).toBeGreaterThan(0);
		expect(seen.gaugeWhileOpen).toBeGreaterThan(0);
		expect(seen.after?.pid).not.toBe(seen.holder.pid);
		expect(seen.gaugeAfter).toBe(
			seen.after === undefined ? 0 : Duration.toMillis(seen.after.age) / 1000,
		);
	});

	it("measures a subscription's lag behind an open transaction, and warns about it", async () => {
		const telemetry = makeTelemetry();
		const aggregateType = `Counter-${crypto.randomUUID()}`;
		const name = `lag-${crypto.randomUUID()}`;

		const gauge = () =>
			telemetry.value("framework_subscription_lag_seconds", {
				subscription: name,
			});

		const seen = await pg.run(
			Effect.scoped(
				Effect.gen(function* () {
					const repository = yield* makePgRepository({
						...counterConfig,
						aggregateType,
					});

					const subscription = yield* makePgSubscription({
						name,
						filter: { aggregateTypes: [aggregateType] },
						handle: () => Effect.void,
					});

					yield* repository.append("a", 0, [counted("a", 1n)], metadata);
					yield* subscription.catchUp;

					const before = yield* subscription.lag;
					const holder = yield* holdTransaction;

					// Committed after the open transaction started writing, so held back.
					yield* repository.append("a", 1, [counted("a", 2n)], metadata);

					const behind = yield* eventually(
						subscription.lag,
						(lag) => !lag.settled && Duration.toMillis(lag.behind) > 0,
					);

					const gaugeBehind = gauge();
					const held = yield* subscription.step();

					yield* Effect.forkScoped(
						subscription.run({
							pollInterval: "20 millis",
							sampleInterval: "20 millis",
							unsettledWarningAfter: "100 millis",
						}),
					);

					yield* eventually(
						Effect.sync(() => telemetry.logs),
						(logs) =>
							logs.some((log) => log.message.includes(`pid ${holder.pid}`)),
					);

					yield* holder.release;

					const caughtUp = yield* eventually(
						subscription.lag,
						(lag) => Duration.toMillis(lag.behind) === 0,
					);

					return {
						before,
						behind,
						gaugeBehind,
						held,
						holder,
						caughtUp,
						gaugeAfter: gauge(),
					};
				}),
			).pipe(Effect.provide(telemetry.layer)),
		);

		expect(Duration.toMillis(seen.before.behind)).toBe(0);
		expect(seen.behind.settled).toBe(false);
		expect(seen.gaugeBehind).toBeGreaterThan(0);
		expect(seen.held).toEqual({ status: "idle" });
		expect(Duration.toMillis(seen.caughtUp.behind)).toBe(0);
		expect(seen.gaugeAfter).toBe(0);

		const warning = telemetry.logs.find((log) =>
			log.message.includes(`pid ${seen.holder.pid}`),
		);

		expect(warning?.level).toBe("Warn");
		expect(warning?.message).toContain(`Subscription ${name}`);
		expect(warning?.message).toContain(
			`transaction ${seen.holder.transactionId}`,
		);
		expect(warning?.message).toContain("application horizon-holder");
		expect(warning?.message).toContain("idle in transaction");
	});

	it("stays settled and does not warn when behind on committed events while an unrelated transaction is open", async () => {
		const telemetry = makeTelemetry();
		const aggregateType = `Counter-${crypto.randomUUID()}`;
		const otherType = `Other-${crypto.randomUUID()}`;
		const name = `slow-${crypto.randomUUID()}`;

		const seen = await pg.run(
			Effect.scoped(
				Effect.gen(function* () {
					const repository = yield* makePgRepository({
						...counterConfig,
						aggregateType,
					});

					const otherRepository = yield* makePgRepository({
						...counterConfig,
						aggregateType: otherType,
					});

					let handled = 0;

					const subscription = yield* makePgSubscription({
						name,
						filter: { aggregateTypes: [aggregateType] },
						batchSize: 1,
						handle: () =>
							Effect.sleep("40 millis").pipe(
								Effect.tap(() =>
									Effect.sync(() => {
										handled += 1;
									}),
								),
							),
					});

					yield* repository.append("a", 0, [counted("a", 1n)], metadata);
					yield* subscription.catchUp;
					handled = 0;

					for (let version = 1; version <= 6; version += 1) {
						yield* repository.append(
							"a",
							version,
							[counted("a", 1n)],
							metadata,
						);
					}

					const reader = yield* makePgEventStoreReader();
					const written = yield* reader.tip;

					yield* eventually(
						reader.horizon,
						(horizon) => comparePositions(horizon, written) >= 0,
					);

					const holder = yield* holdTransaction;

					return yield* Effect.gen(function* () {
						// Commit something unrelated after the open transaction so
						// pg_current_snapshot()'s xmin and xmax diverge.
						yield* otherRepository.append("b", 0, [counted("b", 1n)], metadata);

						const behind = yield* eventually(
							subscription.lag,
							(lag) => Duration.toMillis(lag.behind) > 0,
						);

						yield* Effect.forkScoped(
							subscription.run({
								pollInterval: "20 millis",
								sampleInterval: "20 millis",
								unsettledWarningAfter: "60 millis",
							}),
						);

						const caughtUp = yield* eventually(
							subscription.lag,
							(lag) => handled === 6 && Duration.toMillis(lag.behind) === 0,
						);

						return { behind, caughtUp, holder };
					}).pipe(Effect.ensuring(holder.release));
				}),
			).pipe(Effect.provide(telemetry.layer)),
		);

		expect(seen.behind.settled).toBe(true);
		expect(seen.caughtUp.settled).toBe(true);
		expect(telemetry.logs.filter((log) => log.level === "Warn")).toEqual([]);
	});

	it("does not name a newer transaction when the original blocker commits mid-sample", async () => {
		const telemetry = makeTelemetry();
		const aggregateType = `Counter-${crypto.randomUUID()}`;
		const name = `swap-${crypto.randomUUID()}`;

		const seen = await pg.run(
			Effect.scoped(
				Effect.gen(function* () {
					const rawSql = yield* SqlClient;

					const repository = yield* makePgRepository({
						...counterConfig,
						aggregateType,
					});

					const swapped = yield* Deferred.make<Holder>();
					let running = false;
					let samples = 0;
					let holder: Holder | undefined;
					let replacement: Holder | undefined;

					const wrappedSql = interceptLagQuery(
						rawSql,
						Effect.gen(function* () {
							if (!running) return;

							samples += 1;

							if (samples !== 2 || holder === undefined) return;

							replacement = yield* holdTransactionWith("newer-writer").pipe(
								Effect.provideService(SqlClient, rawSql),
							);

							yield* holder.release;
							holder = undefined;

							yield* Deferred.succeed(swapped, replacement);
						}),
					);

					const subscription = yield* makePgSubscription({
						name,
						filter: { aggregateTypes: [aggregateType] },
						handle: () => Effect.void,
					}).pipe(Effect.provideService(SqlClient, wrappedSql));

					yield* repository.append("a", 0, [counted("a", 1n)], metadata);
					yield* subscription.catchUp;

					holder = yield* holdTransaction;

					return yield* Effect.gen(function* () {
						yield* repository.append("a", 1, [counted("a", 2n)], metadata);

						yield* eventually(
							subscription.lag,
							(lag) => !lag.settled && Duration.toMillis(lag.behind) > 0,
						);

						running = true;

						yield* Effect.forkScoped(
							subscription.run({
								pollInterval: "20 millis",
								sampleInterval: "80 millis",
								unsettledWarningAfter: "60 millis",
							}),
						);

						const newer = yield* Deferred.await(swapped);

						// Let at least one more sample run while the newer transaction is open.
						yield* eventually(
							subscription.lag,
							(lag) => lag.settled && Duration.toMillis(lag.behind) === 0,
						);

						return { newer };
					}).pipe(
						Effect.ensuring(
							Effect.gen(function* () {
								if (holder !== undefined) yield* holder.release;

								if (replacement !== undefined) yield* replacement.release;
							}),
						),
					);
				}),
			).pipe(Effect.provide(telemetry.layer)),
		);

		const warnings = telemetry.logs.filter((log) => log.level === "Warn");

		for (const warning of warnings) {
			expect(warning.message).not.toContain(
				`transaction ${seen.newer.transactionId}`,
			);
			expect(warning.message).not.toContain(`pid ${seen.newer.pid}`);
			expect(warning.message).not.toContain("newer-writer");
		}
	});
});
