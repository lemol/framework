import {
	afterAll,
	afterEach,
	beforeEach,
	describe,
	expect,
	it,
} from "bun:test";
import {
	type DataError,
	type RewriteEventsOptions,
	type RewriteResult,
	type StoredEvent,
	defineProjection,
	on,
} from "@lemol/framework/core";
import {
	SqliteAsyncDatabase,
	SqliteDatabase,
	makeAsyncSQLiteRepository,
	makeSQLiteRepository,
} from "@lemol/framework/eventstore-sqlite";
import {
	installSqliteAsyncEventRewrites,
	installSqliteEventRewrites,
	rewriteSqliteAsyncEvents,
	rewriteSqliteEvents,
} from "@lemol/framework/eventstore-sqlite/rewrite";
import { hashPayload } from "@lemol/framework/integrity";
import {
	installSqliteAsyncLogSealer,
	installSqliteLogSealer,
	makeSqliteAsyncLogVerifier,
	makeSqliteBatchLogSealer,
	makeSqliteLogSealer,
	makeSqliteLogVerifier,
} from "@lemol/framework/integrity-sqlite";
import { makeSqliteEventStoreSchemaSql } from "@lemol/framework/utils-sqlite";
import { Effect, Exit, Layer, Result, type Schema } from "effect";
import {
	type CounterEvent,
	CounterEventCodec,
	CounterSnapshot,
	counted,
	counterConfig,
	metadata,
} from "../support/counter";
import { asyncSqliteDrivers, closeD1, sqliteDrivers } from "../support/sqlite";

afterAll(closeD1);

const SNAPSHOTS = "counter_snapshots";

interface Row {
	readonly global_seq: number;
	readonly event_id: string;
	readonly aggregate_type: string;
	readonly aggregate_id: string;
	readonly version: number;
	readonly event_type: string;
	readonly schema_version: number;
	readonly payload: string;
	readonly metadata: string;
	readonly occurred_at: string;
	readonly archived: number;
}

interface RecordRow {
	readonly event_id: string;
	readonly rewritten_at: string;
	readonly reason: string;
	readonly actor: string;
	readonly payload_hash_before: string;
	readonly payload_hash_after: string;
}

/** What a test needs of one database, whichever way it is reached. */
interface Fixture {
	readonly exec: (
		sql: string,
		...params: ReadonlyArray<unknown>
	) => Promise<void>;
	readonly all: <T>(
		sql: string,
		...params: ReadonlyArray<unknown>
	) => Promise<ReadonlyArray<T>>;
	readonly save: (
		id: string,
		version: number,
		events: ReadonlyArray<CounterEvent>,
	) => Promise<void>;
	readonly total: (id: string) => Promise<bigint>;
	readonly rewrite: <E>(
		options: RewriteEventsOptions<E>,
	) => Promise<Exit.Exit<RewriteResult, E | DataError>>;
	readonly seal: () => Promise<void>;
	readonly verify: () => Promise<unknown>;
	readonly close: () => void;
}

const syncFixture =
	(open: (typeof sqliteDrivers)[number][1]) => async (): Promise<Fixture> => {
		const handle = open();
		const layer = Layer.succeed(SqliteDatabase, handle.db);

		const run = <A, E>(effect: Effect.Effect<A, E, SqliteDatabase>) =>
			Effect.runPromise(Effect.provide(effect, layer));

		for (const statement of makeSqliteEventStoreSchemaSql({
			snapshotTables: [SNAPSHOTS],
		})) {
			handle.db.exec(statement);
		}

		await run(installSqliteEventRewrites());
		await run(installSqliteLogSealer());

		const counters = await run(
			makeSQLiteRepository({
				...counterConfig,
				tableName: "events",
				snapshots: {
					tableName: SNAPSHOTS,
					codec: CounterSnapshot,
					schemaVersion: 1,
					every: 1,
				},
			}),
		);

		const ok = <A, E>(result: Result.Result<A, E>): A => {
			if (Result.isFailure(result)) throw result.failure;

			return result.success;
		};

		return {
			exec: async (sql, ...params) => handle.db.run(sql, ...params),
			all: async <T>(sql: string, ...params: ReadonlyArray<unknown>) =>
				handle.db.all(sql, ...params) as ReadonlyArray<T>,
			save: async (id, version, events) => {
				ok(counters.save(id, version, events, metadata));
			},
			total: async (id) => ok(counters.load(id)).state.total,
			rewrite: (options) =>
				Effect.runPromiseExit(
					Effect.provide(rewriteSqliteEvents(options), layer),
				),
			seal: () =>
				run(
					Effect.flatMap(makeSqliteLogSealer(), (sealer) => sealer.sealNow),
				).then(() => undefined),
			verify: () =>
				run(
					Effect.flatMap(makeSqliteLogVerifier(), (each) => each.verifyLog()),
				),
			close: handle.close,
		};
	};

const asyncFixture =
	(open: (typeof asyncSqliteDrivers)[number][1]) =>
	async (): Promise<Fixture> => {
		const handle = await open();
		const db = handle.db;
		const layer = Layer.succeed(SqliteAsyncDatabase, db);

		const run = <A, E>(effect: Effect.Effect<A, E, SqliteAsyncDatabase>) =>
			Effect.runPromise(Effect.provide(effect, layer));

		await db.batch(
			makeSqliteEventStoreSchemaSql({ snapshotTables: [SNAPSHOTS] }).map(
				(sql) => ({ sql }),
			),
		);
		await run(installSqliteAsyncEventRewrites());
		await run(installSqliteAsyncLogSealer());

		const counters = await run(
			makeAsyncSQLiteRepository({
				...counterConfig,
				tableName: "events",
				snapshots: {
					tableName: SNAPSHOTS,
					codec: CounterSnapshot,
					schemaVersion: 1,
					every: 1,
				},
			}),
		);

		return {
			exec: async (sql, ...params) => {
				await db.batch([{ sql, params }]);
			},
			all: (sql, ...params) => db.all(sql, ...params),
			save: (id, version, events) =>
				Effect.runPromise(counters.save(id, version, events, metadata)),
			total: async (id) =>
				(await Effect.runPromise(counters.load(id))).state.total,
			rewrite: (options) =>
				Effect.runPromiseExit(
					Effect.provide(rewriteSqliteAsyncEvents(options), layer),
				),
			seal: () =>
				run(
					Effect.flatMap(
						makeSqliteBatchLogSealer(),
						(sealer) => sealer.sealNow,
					),
				).then(() => undefined),
			verify: () =>
				run(
					Effect.flatMap(makeSqliteAsyncLogVerifier(), (each) =>
						each.verifyLog(),
					),
				),
			close: handle.close,
		};
	};

const fixtures: ReadonlyArray<readonly [string, () => Promise<Fixture>]> = [
	...sqliteDrivers.map(
		([name, open]) => [`${name}, synchronous`, syncFixture(open)] as const,
	),
	...asyncSqliteDrivers.map(
		([name, open]) => [`${name}, asynchronous`, asyncFixture(open)] as const,
	),
];

const succeeded = <A, E>(exit: Exit.Exit<A, E>): A => {
	if (Exit.isFailure(exit)) throw new Error(String(exit.cause));

	return exit.value;
};

/** Every Counted payload's amount set to `amount`; anything else left. */
const amountTo =
	(amount: string) =>
	(event: StoredEvent): Schema.Json | undefined =>
		event.eventType === "Counted"
			? { ...(event.payload as Record<string, Schema.Json>), amount }
			: undefined;

const counterTotals = defineProjection({
	name: "counter_totals",
	on: [
		on(
			{ ...counterConfig, events: CounterEventCodec },
			{
				Counted: () => Effect.void,
			},
		),
	],
});

const counterResets = defineProjection({
	name: "counter_resets",
	version: 2,
	on: [
		on(
			{ ...counterConfig, events: CounterEventCodec },
			{
				Reset: () => Effect.void,
			},
		),
	],
});

const unrelated = defineProjection({
	name: "unrelated",
	on: [
		on(
			{ ...counterConfig, aggregateType: "Other", events: CounterEventCodec },
			{ Counted: () => Effect.void },
		),
	],
});

for (const [name, open] of fixtures) {
	describe(`rewriteEvents on ${name}`, () => {
		let fx: Fixture;

		beforeEach(async () => {
			fx = await open();
		});

		afterEach(() => fx.close());

		const rows = () =>
			fx.all<Row>(
				"SELECT CAST(global_seq AS INTEGER) AS global_seq, event_id, aggregate_type, aggregate_id, version, event_type, schema_version, payload, metadata, occurred_at, archived FROM events ORDER BY global_seq",
			);

		const records = () =>
			fx.all<RecordRow>(
				"SELECT * FROM event_rewrites ORDER BY rewritten_at, event_id",
			);

		const writeThree = async () => {
			await fx.save("c-1", 0, [
				counted("c-1", 1n),
				counted("c-1", 2n),
				{ _tag: "Reset", id: "c-1" },
			]);
			await fx.save("c-2", 0, [counted("c-2", 5n), counted("c-2", 6n)]);
			await fx.save("c-3", 0, [counted("c-3", 9n)]);
		};

		it("changes the payload and nothing else", async () => {
			await writeThree();

			const before = await rows();

			const result = succeeded(
				await fx.rewrite({
					select: {
						aggregate: { aggregateType: "Counter", aggregateId: "c-2" },
					},
					transform: amountTo("7"),
					reason: "test",
					actor: "ops-1",
				}),
			);

			const after = await rows();

			expect(result.rewritten).toBe(2);
			expect(after).toHaveLength(before.length);

			for (const [index, row] of after.entries()) {
				const old = before[index] as Row;

				expect({ ...row, payload: "" }).toEqual({ ...old, payload: "" });

				if (row.aggregate_id === "c-2") {
					expect(JSON.parse(row.payload)).toEqual({
						...JSON.parse(old.payload),
						amount: "7",
					});
				} else {
					expect(row.payload).toBe(old.payload);
				}
			}

			expect(await fx.total("c-2")).toBe(14n);
			expect(await fx.total("c-3")).toBe(9n);
		});

		it("selects by event ids, by event type and by source", async () => {
			await writeThree();

			const ids = (await rows()).map((row) => row.event_id);

			const byIds = succeeded(
				await fx.rewrite({
					select: { eventIds: [ids[1] as string, ids[4] as string] },
					transform: amountTo("100"),
					reason: "ids",
					actor: "ops-1",
				}),
			);

			expect(byIds.rewritten).toBe(2);

			const byType = succeeded(
				await fx.rewrite({
					select: { eventType: "Reset", aggregateType: "Counter" },
					transform: (event) => ({ ...(event.payload as object), id: "c-x" }),
					reason: "type",
					actor: "ops-1",
				}),
			);

			expect(byType.rewritten).toBe(1);

			const bySource = succeeded(
				await fx.rewrite({
					select: { source: { aggregateType: "Counter" } },
					transform: amountTo("100"),
					reason: "source",
					actor: "ops-1",
				}),
			);

			// Two already held "100": an answer equal to the stored payload leaves it.
			expect(bySource.rewritten).toBe(3);
			expect((await records()).map((each) => each.reason).toSorted()).toEqual([
				"ids",
				"ids",
				"source",
				"source",
				"source",
				"type",
			]);

			const none = succeeded(
				await fx.rewrite({
					select: { source: { aggregateType: "Nobody" } },
					transform: amountTo("1"),
					reason: "nothing",
					actor: "ops-1",
				}),
			);

			expect(none).toEqual({ rewritten: 0, stale: [] });
		});

		it("records each change with both hashes and no payload, and the verifier reads it as a rewrite", async () => {
			await writeThree();
			await fx.seal();

			const before = await rows();

			succeeded(
				await fx.rewrite({
					select: { source: { aggregateType: "Counter" } },
					transform: amountTo("secret-redacted"),
					reason: "card number in a note",
					actor: "dpo-2",
				}),
			);

			const after = await rows();
			const recorded = await records();

			const changed = after.filter(
				(row, index) => row.payload !== before[index]?.payload,
			);

			expect(changed).toHaveLength(5);
			expect(recorded.map((each) => each.event_id).toSorted()).toEqual(
				changed.map((each) => each.event_id).toSorted(),
			);

			for (const record of recorded) {
				const old = before.find((row) => row.event_id === record.event_id);
				const now = after.find((row) => row.event_id === record.event_id);

				expect(record).toMatchObject({
					reason: "card number in a note",
					actor: "dpo-2",
					payload_hash_before: hashPayload(JSON.parse(old?.payload ?? "")),
					payload_hash_after: hashPayload(JSON.parse(now?.payload ?? "")),
				});
				expect(Number.isNaN(Date.parse(record.rewritten_at))).toBe(false);
				expect(JSON.stringify(record)).not.toContain("secret-redacted");
				expect(JSON.stringify(record)).not.toContain('"amount"');
			}

			expect(await fx.verify()).toMatchObject({
				status: "sound",
				verifiedEvents: 6,
			});

			const report = (await fx.verify()) as {
				readonly rewritten: ReadonlyArray<{ readonly eventId: string }>;
			};

			expect(report.rewritten.map((each) => each.eventId).toSorted()).toEqual(
				changed.map((each) => each.event_id).toSorted(),
			);
		});

		it("deletes the touched aggregates' snapshots, moves no checkpoint and names the stale projections", async () => {
			await writeThree();
			await fx.total("c-1");
			await fx.total("c-2");
			await fx.total("c-3");
			await fx.exec(
				"INSERT INTO projection_checkpoints (name, global_seq) VALUES ('counter_totals', 3), ('counter_resets@2', 6)",
			);

			const snapshotsBefore = await fx.all<{ readonly aggregate_id: string }>(
				`SELECT aggregate_id FROM ${SNAPSHOTS} ORDER BY aggregate_id`,
			);

			expect(snapshotsBefore.map((row) => row.aggregate_id)).toEqual([
				"c-1",
				"c-2",
				"c-3",
			]);

			const result = succeeded(
				await fx.rewrite({
					select: { eventIds: [(await rows())[3]?.event_id as string] },
					transform: amountTo("50"),
					reason: "test",
					actor: "ops-1",
					projections: [counterTotals, counterResets, unrelated],
					snapshots: { Counter: SNAPSHOTS },
				}),
			);

			expect(result).toEqual({ rewritten: 1, stale: ["counter_totals"] });

			const snapshotsAfter = await fx.all<{ readonly aggregate_id: string }>(
				`SELECT aggregate_id FROM ${SNAPSHOTS} ORDER BY aggregate_id`,
			);

			expect(snapshotsAfter.map((row) => row.aggregate_id)).toEqual([
				"c-1",
				"c-3",
			]);
			expect(
				await fx.all<{ readonly name: string; readonly global_seq: string }>(
					"SELECT name, CAST(global_seq AS TEXT) AS global_seq FROM projection_checkpoints ORDER BY name",
				),
			).toEqual([
				{ name: "counter_resets@2", global_seq: "6" },
				{ name: "counter_totals", global_seq: "3" },
			]);
			expect(await fx.total("c-2")).toBe(56n);

			const resets = succeeded(
				await fx.rewrite({
					select: { eventType: "Reset" },
					transform: (event) => ({ ...(event.payload as object), id: "r" }),
					reason: "test",
					actor: "ops-1",
					projections: [counterTotals, counterResets, unrelated],
				}),
			);

			expect(resets).toEqual({ rewritten: 1, stale: ["counter_resets@2"] });
		});

		it("stopped halfway and started again, finishes and rewrites no event twice", async () => {
			for (let n = 1; n <= 10; n++) {
				await fx.save(`c-${n}`, 0, [counted(`c-${n}`, BigInt(n))]);
			}

			let calls = 0;

			const failing = await fx.rewrite({
				select: { source: { aggregateType: "Counter" } },
				transform: (event) => {
					calls += 1;

					return calls === 8
						? Effect.fail("stopped" as const)
						: Effect.succeed(amountTo("0")(event));
				},
				reason: "zero",
				actor: "ops-1",
				batchSize: 3,
			});

			expect(Exit.isFailure(failing)).toBe(true);
			expect(await records()).toHaveLength(6);

			const seen: Array<string> = [];

			const resumed = succeeded(
				await fx.rewrite({
					select: { source: { aggregateType: "Counter" } },
					transform: (event) => {
						seen.push(event.eventId);

						return amountTo("0")(event);
					},
					reason: "zero",
					actor: "ops-1",
					batchSize: 3,
				}),
			);

			const all = await rows();
			const recorded = await records();

			expect(seen).toEqual(all.slice(6).map((row) => row.event_id));
			expect(resumed.rewritten).toBe(10);
			expect(recorded).toHaveLength(10);
			expect(new Set(recorded.map((each) => each.event_id)).size).toBe(10);
			expect(all.every((row) => JSON.parse(row.payload).amount === "0")).toBe(
				true,
			);

			// Started again once it has finished, it has nothing left to read.
			const again = succeeded(
				await fx.rewrite({
					select: { source: { aggregateType: "Counter" } },
					transform: () => {
						throw new Error("read again");
					},
					reason: "zero",
					actor: "ops-1",
				}),
			);

			expect(again.rewritten).toBe(10);
		});

		it("does not overwrite a payload changed between its read and its write", async () => {
			await fx.save("c-1", 0, [counted("c-1", 1n), counted("c-1", 2n)]);

			const [first] = await rows();
			let meddled = false;

			const result = succeeded(
				await fx.rewrite({
					select: {
						aggregate: { aggregateType: "Counter", aggregateId: "c-1" },
					},
					transform: (event) =>
						Effect.promise(async () => {
							if (!meddled) {
								meddled = true;
								await fx.exec(
									"UPDATE events SET payload = ? WHERE event_id = ?",
									JSON.stringify({ _tag: "Counted", id: "c-1", amount: "40" }),
									first?.event_id,
								);
							}

							const payload = event.payload as Record<string, Schema.Json>;

							return { ...payload, amount: `${String(payload.amount)}0` };
						}),
					reason: "times ten",
					actor: "ops-1",
				}),
			);

			const after = await rows();
			const recorded = await records();

			expect(result.rewritten).toBe(2);
			expect(JSON.parse(after[0]?.payload ?? "").amount).toBe("400");
			expect(JSON.parse(after[1]?.payload ?? "").amount).toBe("20");
			expect(
				recorded.find((each) => each.event_id === first?.event_id),
			).toMatchObject({
				payload_hash_before: hashPayload({
					_tag: "Counted",
					id: "c-1",
					amount: "40",
				}),
			});
		});

		it("lets dispatches go on while it runs, none failing or waiting past a bound", async () => {
			for (let n = 1; n <= 20; n++) {
				await fx.save(`c-${n}`, 0, [counted(`c-${n}`, 1n)]);
			}

			const waits: Array<number> = [];

			const writer = Effect.gen(function* () {
				for (let n = 1; n <= 20; n++) {
					const started = performance.now();

					yield* Effect.promise(() =>
						fx.save(`w-${n}`, 0, [counted(`w-${n}`, 1n)]),
					);
					waits.push(performance.now() - started);
					yield* Effect.yieldNow;
				}
			});

			const rewriting = Effect.promise(() =>
				fx.rewrite({
					select: { source: { aggregateType: "Counter" } },
					transform: (event) =>
						Effect.as(Effect.yieldNow, amountTo("2")(event)),
					reason: "while running",
					actor: "ops-1",
					batchSize: 2,
				}),
			);

			const [exit] = await Effect.runPromise(
				Effect.all([rewriting, writer], { concurrency: "unbounded" }),
			);

			expect(succeeded(exit).rewritten).toBeGreaterThanOrEqual(20);
			expect(waits).toHaveLength(20);
			expect(Math.max(...waits)).toBeLessThan(2_000);

			for (let n = 1; n <= 20; n++) {
				expect(await fx.total(`w-${n}`)).toBeGreaterThanOrEqual(1n);
			}
		});
	});
}
