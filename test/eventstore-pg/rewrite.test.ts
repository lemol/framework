import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import { type StoredEvent, defineProjection, on } from "@lemol/framework/core";
import {
	installPgEventStore,
	makePgRepository,
} from "@lemol/framework/eventstore-pg";
import {
	type PgRewriteEventsOptions,
	installPgEventRewrites,
	rewritePgEvents,
} from "@lemol/framework/eventstore-pg/rewrite";
import { hashPayload, hmacSeal } from "@lemol/framework/integrity";
import {
	installPgLogSealer,
	makePgLogSealer,
	verifyPgLog,
} from "@lemol/framework/integrity-pg";
import { Effect, Exit, Layer, Redacted, type Schema } from "effect";
import { SqlClient } from "effect/sql/SqlClient";
import {
	type CounterEvent,
	CounterEventCodec,
	CounterSnapshot,
	counted,
	counterConfig,
	metadata,
} from "../support/counter";
import {
	type PgFixture,
	makePgFixture,
	pgAvailable,
	pgDrivers,
} from "../support/pg";

const key = hmacSeal(Redacted.make("seal-key-1"));

const counters = makePgRepository({
	...counterConfig,
	snapshots: { codec: CounterSnapshot, schemaVersion: 1, every: 1 },
});

interface Row {
	readonly global_seq: string;
	readonly transaction_text: string;
	readonly event_id: string;
	readonly aggregate_type: string;
	readonly aggregate_id: string;
	readonly version: number;
	readonly event_type: string;
	readonly schema_version: number;
	readonly payload: string;
	readonly metadata: string;
	readonly occurred_at: string;
	readonly recorded_at: string;
	readonly archived: boolean;
}

interface RecordRow {
	readonly event_id: string;
	readonly rewritten_at: string;
	readonly reason: string;
	readonly actor: string;
	readonly payload_hash_before: string;
	readonly payload_hash_after: string;
}

const sql = Effect.service(SqlClient);

const rows = Effect.flatMap(
	sql,
	(sql) =>
		sql<Row>`
		SELECT global_seq::text AS global_seq, transaction_id::text AS transaction_text,
			event_id::text AS event_id, aggregate_type, aggregate_id, version, event_type,
			schema_version, payload::text AS payload, metadata::text AS metadata,
			occurred_at::text AS occurred_at, recorded_at::text AS recorded_at, archived
		FROM events ORDER BY events.global_seq
	`,
);

const records = Effect.flatMap(
	sql,
	(sql) =>
		sql<RecordRow>`
		SELECT event_id::text AS event_id, rewritten_at::text AS rewritten_at, reason,
			actor, payload_hash_before, payload_hash_after
		FROM event_rewrites ORDER BY rewritten_at, event_id
	`,
);

const save = (
	id: string,
	version: number,
	events: ReadonlyArray<CounterEvent>,
) =>
	Effect.flatMap(counters, (repository) =>
		Effect.asVoid(repository.save(id, version, events, metadata)),
	);

const total = (id: string) =>
	Effect.flatMap(counters, (repository) =>
		Effect.map(repository.load(id), (loaded) => loaded.state.total),
	);

const writeThree = Effect.gen(function* () {
	yield* save("c-1", 0, [
		counted("c-1", 1n),
		counted("c-1", 2n),
		{ _tag: "Reset", id: "c-1" },
	]);
	yield* save("c-2", 0, [counted("c-2", 5n), counted("c-2", 6n)]);
	yield* save("c-3", 0, [counted("c-3", 9n)]);
});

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
			{ Counted: () => Effect.void },
		),
	],
});

const counterResets = defineProjection({
	name: "counter_resets",
	version: 2,
	on: [
		on(
			{ ...counterConfig, events: CounterEventCodec },
			{ Reset: () => Effect.void },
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

const rewrite = <E = never, R = never>(options: PgRewriteEventsOptions<E, R>) =>
	Effect.exit(rewritePgEvents(options));

const succeeded = <A, E>(exit: Exit.Exit<A, E>): A => {
	if (Exit.isFailure(exit)) throw new Error(String(exit.cause));

	return exit.value;
};

describe.skipIf(!pgAvailable).each([...pgDrivers])(
	"rewriteEvents on Postgres through %s",
	(driver) => {
		let pg: PgFixture;

		beforeEach(async () => {
			pg = await makePgFixture({ driver });
			await pg.run(installPgEventStore());
			await pg.run(installPgEventRewrites());
			await pg.run(installPgLogSealer());
		});

		afterEach(() => pg.teardown());

		it("installs the rewrite tables idempotently", async () => {
			await pg.run(installPgEventRewrites());

			expect(await pg.run(records)).toEqual([]);
		});

		it("changes the payload and nothing else", async () => {
			const out = await pg.run(
				Effect.gen(function* () {
					yield* writeThree;

					const before = yield* rows;

					const result = succeeded(
						yield* rewrite({
							select: {
								aggregate: { aggregateType: "Counter", aggregateId: "c-2" },
							},
							transform: amountTo("7"),
							reason: "test",
							actor: "ops-1",
						}),
					);

					const after = yield* rows;

					return {
						before,
						after,
						result,
						c2: yield* total("c-2"),
						c3: yield* total("c-3"),
					};
				}),
			);

			expect(out.result.rewritten).toBe(2);
			expect(out.after).toHaveLength(out.before.length);

			for (const [index, row] of out.after.entries()) {
				const old = out.before[index] as Row;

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

			expect(out.c2).toBe(14n);
			expect(out.c3).toBe(9n);
		});

		it("selects by event ids, by event type and by source", async () => {
			const out = await pg.run(
				Effect.gen(function* () {
					yield* writeThree;

					const ids = (yield* rows).map((row) => row.event_id);

					const byIds = succeeded(
						yield* rewrite({
							select: { eventIds: [ids[1] as string, ids[4] as string] },
							transform: amountTo("100"),
							reason: "ids",
							actor: "ops-1",
						}),
					);

					const byType = succeeded(
						yield* rewrite({
							select: { eventType: "Reset", aggregateType: "Counter" },
							transform: (event) => ({
								...(event.payload as object),
								id: "c-x",
							}),
							reason: "type",
							actor: "ops-1",
						}),
					);

					const bySource = succeeded(
						yield* rewrite({
							select: { source: { aggregateType: "Counter" } },
							transform: amountTo("100"),
							reason: "source",
							actor: "ops-1",
						}),
					);

					const none = succeeded(
						yield* rewrite({
							select: { source: { aggregateType: "Nobody" } },
							transform: amountTo("1"),
							reason: "nothing",
							actor: "ops-1",
						}),
					);

					return { byIds, byType, bySource, none, recorded: yield* records };
				}),
			);

			expect(out.byIds.rewritten).toBe(2);
			expect(out.byType.rewritten).toBe(1);
			// Two already held "100": an answer equal to the stored payload leaves it.
			expect(out.bySource.rewritten).toBe(3);
			expect(out.recorded.map((each) => each.reason).toSorted()).toEqual([
				"ids",
				"ids",
				"source",
				"source",
				"source",
				"type",
			]);
			expect(out.none).toEqual({ rewritten: 0, stale: [] });
		});

		it("reads events selected by id in log order, batch by batch, past the ninth", async () => {
			const out = await pg.run(
				Effect.gen(function* () {
					for (let n = 1; n <= 12; n++) {
						yield* save(`c-${n}`, 0, [counted(`c-${n}`, 1n)]);
					}

					const ids = (yield* rows).map((row) => row.event_id);

					const result = succeeded(
						yield* rewrite({
							select: { eventIds: [...ids, "not-an-id"].toReversed() },
							transform: amountTo("3"),
							reason: "ids",
							actor: "ops-1",
							batchSize: 2,
						}),
					);

					return { result, all: yield* rows };
				}),
			);

			expect(out.result.rewritten).toBe(12);
			expect(
				out.all.every((row) => JSON.parse(row.payload).amount === "3"),
			).toBe(true);
		});

		it("records each change with both hashes and no payload, and verifyLog reads it as a rewrite", async () => {
			const out = await pg.run(
				Effect.gen(function* () {
					yield* writeThree;

					const sealer = yield* makePgLogSealer({ every: 3, sign: key });

					yield* sealer.catchUp;

					const before = yield* rows;

					succeeded(
						yield* rewrite({
							select: { source: { aggregateType: "Counter" } },
							transform: amountTo("secret-redacted"),
							reason: "card number in a note",
							actor: "dpo-2",
						}),
					);

					const after = yield* rows;
					const recorded = yield* records;
					const pending = yield* verifyPgLog({ verifier: key });

					yield* sealer.sealNow;

					const sealed = yield* verifyPgLog({ verifier: key });

					return { before, after, recorded, pending, sealed };
				}),
			);

			const changed = out.after.filter(
				(row, index) => row.payload !== out.before[index]?.payload,
			);

			expect(changed).toHaveLength(5);
			expect(out.recorded.map((each) => each.event_id).toSorted()).toEqual(
				changed.map((each) => each.event_id).toSorted(),
			);

			for (const record of out.recorded) {
				const old = out.before.find((row) => row.event_id === record.event_id);
				const now = out.after.find((row) => row.event_id === record.event_id);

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

			for (const report of [out.pending, out.sealed]) {
				expect(report).toMatchObject({ status: "sound", verifiedEvents: 6 });
				expect(report.rewritten.map((each) => each.eventId).toSorted()).toEqual(
					changed.map((each) => each.event_id).toSorted(),
				);
			}

			expect(out.sealed.rewritten.every((each) => each.sealed)).toBe(true);
		});

		it("deletes the touched aggregates' snapshots, moves no checkpoint and names the stale projections", async () => {
			const out = await pg.run(
				Effect.gen(function* () {
					const sql = yield* SqlClient;

					yield* writeThree;
					yield* total("c-1");
					yield* total("c-2");
					yield* total("c-3");
					yield* sql`
						INSERT INTO subscription_checkpoints (name, transaction_id, global_seq)
						VALUES ('counter_totals', '5', 3), ('counter_resets@2', '9', 6)
					`;

					const snapshots = sql<{ readonly aggregate_id: string }>`
						SELECT aggregate_id FROM snapshots ORDER BY aggregate_id
					`;

					const checkpoints = sql`
						SELECT name, transaction_id::text AS transaction_id, global_seq::text AS global_seq,
							updated_at::text AS updated_at
						FROM subscription_checkpoints ORDER BY name
					`;

					const snapshotsBefore = yield* snapshots;
					const checkpointsBefore = yield* checkpoints;

					const result = succeeded(
						yield* rewrite({
							select: { eventIds: [(yield* rows)[3]?.event_id as string] },
							transform: amountTo("50"),
							reason: "test",
							actor: "ops-1",
							projections: [counterTotals, counterResets, unrelated],
							snapshots: { Counter: "snapshots" },
						}),
					);

					const snapshotsAfter = yield* snapshots;
					const checkpointsAfter = yield* checkpoints;
					const c2 = yield* total("c-2");

					const resets = succeeded(
						yield* rewrite({
							select: { eventType: "Reset" },
							transform: (event) => ({ ...(event.payload as object), id: "r" }),
							reason: "test",
							actor: "ops-1",
							projections: [counterTotals, counterResets, unrelated],
						}),
					);

					return {
						snapshotsBefore,
						snapshotsAfter,
						checkpointsBefore,
						checkpointsAfter,
						result,
						c2,
						resets,
					};
				}),
			);

			expect(out.snapshotsBefore.map((row) => row.aggregate_id)).toEqual([
				"c-1",
				"c-2",
				"c-3",
			]);
			expect(out.result).toEqual({ rewritten: 1, stale: ["counter_totals"] });
			expect(out.snapshotsAfter.map((row) => row.aggregate_id)).toEqual([
				"c-1",
				"c-3",
			]);
			expect(out.checkpointsAfter).toEqual(out.checkpointsBefore);
			expect(out.c2).toBe(56n);
			expect(out.resets).toEqual({ rewritten: 1, stale: ["counter_resets@2"] });
		});

		it("stopped halfway and started again, finishes and rewrites no event twice", async () => {
			const out = await pg.run(
				Effect.gen(function* () {
					for (let n = 1; n <= 10; n++) {
						yield* save(`c-${n}`, 0, [counted(`c-${n}`, BigInt(n))]);
					}

					let calls = 0;

					const failing = yield* rewrite({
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

					const recordedAtStop = (yield* records).length;
					const seen: Array<string> = [];

					const resumed = succeeded(
						yield* rewrite({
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

					const all = yield* rows;
					const recorded = yield* records;

					// Started again once it has finished, it has nothing left to read.
					const again = succeeded(
						yield* rewrite({
							select: { source: { aggregateType: "Counter" } },
							transform: () => {
								throw new Error("read again");
							},
							reason: "zero",
							actor: "ops-1",
						}),
					);

					return {
						failing,
						recordedAtStop,
						seen,
						resumed,
						all,
						recorded,
						again,
					};
				}),
			);

			expect(Exit.isFailure(out.failing)).toBe(true);
			expect(out.recordedAtStop).toBe(6);
			expect(out.seen).toEqual(out.all.slice(6).map((row) => row.event_id));
			expect(out.resumed.rewritten).toBe(10);
			expect(out.recorded).toHaveLength(10);
			expect(new Set(out.recorded.map((each) => each.event_id)).size).toBe(10);
			expect(
				out.all.every((row) => JSON.parse(row.payload).amount === "0"),
			).toBe(true);
			expect(out.again.rewritten).toBe(10);
		});

		it("started twice at once, rewrites each event once", async () => {
			const out = await pg.run(
				Effect.gen(function* () {
					for (let n = 1; n <= 12; n++) {
						yield* save(`c-${n}`, 0, [counted(`c-${n}`, BigInt(n))]);
					}

					const start = rewrite({
						select: { source: { aggregateType: "Counter" } },
						transform: (event) =>
							Effect.as(Effect.sleep("2 millis"), {
								...(event.payload as Record<string, Schema.Json>),
								amount: `${String((event.payload as { amount: string }).amount)}0`,
							}),
						reason: "times ten",
						actor: "ops-1",
						batchSize: 2,
					});

					const [first, second] = yield* Effect.all([start, start], {
						concurrency: "unbounded",
					});

					return {
						first: succeeded(first),
						second: succeeded(second),
						all: yield* rows,
						recorded: yield* records,
					};
				}),
			);

			expect(out.recorded).toHaveLength(12);
			expect(new Set(out.recorded.map((each) => each.event_id)).size).toBe(12);
			expect(out.all.map((row) => JSON.parse(row.payload).amount)).toEqual(
				Array.from({ length: 12 }, (_, index) => `${index + 1}0`),
			);
			expect(out.first.rewritten).toBe(12);
			expect(out.second.rewritten).toBe(12);
		});

		it("holds the batch's events, so a change made beside it waits and the record has what it read", async () => {
			// Another pool on the schema: a connection outside the batch's.
			const other = await pg.node(Layer.empty);

			const out = await pg.run(
				Effect.gen(function* () {
					yield* save("c-1", 0, [counted("c-1", 1n), counted("c-1", 2n)]);

					const [first] = yield* rows;
					let meddling: Promise<void> | undefined;
					let whileHeld: "waiting" | "landed" | undefined;

					const result = succeeded(
						yield* rewrite({
							select: {
								aggregate: { aggregateType: "Counter", aggregateId: "c-1" },
							},
							transform: (event) =>
								Effect.gen(function* () {
									const started = meddling === undefined;

									meddling ??= other.run(
										Effect.flatMap(
											sql,
											(sql) => sql`
												UPDATE events SET payload = ${JSON.stringify({ _tag: "Counted", id: "c-1", amount: "40" })}::text::jsonb
												WHERE event_id = ${first?.event_id as string}::uuid
											`,
										).pipe(Effect.asVoid),
									);

									// Inside the batch: the change beside it must still be
									// waiting, not committed between the read and the write.
									if (started) {
										const pending = meddling;

										whileHeld = yield* Effect.promise(() =>
											Promise.race([
												pending.then(() => "landed" as const),
												new Promise<"waiting">((resolve) =>
													setTimeout(() => resolve("waiting"), 300),
												),
											]),
										);
									}

									const payload = event.payload as Record<string, Schema.Json>;

									return { ...payload, amount: `${String(payload.amount)}0` };
								}),
							reason: "times ten",
							actor: "ops-1",
						}),
					);

					yield* Effect.promise(() => meddling ?? Promise.resolve());

					return {
						first,
						result,
						whileHeld,
						after: yield* rows,
						recorded: yield* records,
					};
				}),
			);

			expect(out.result.rewritten).toBe(2);
			expect(out.whileHeld).toBe("waiting");
			// The change beside it waited for the batch, and landed after it.
			expect(JSON.parse(out.after[0]?.payload ?? "").amount).toBe("40");
			expect(JSON.parse(out.after[1]?.payload ?? "").amount).toBe("20");
			expect(
				out.recorded.find((each) => each.event_id === out.first?.event_id),
			).toMatchObject({
				payload_hash_before: hashPayload(JSON.parse(out.first?.payload ?? "")),
				payload_hash_after: hashPayload({
					_tag: "Counted",
					id: "c-1",
					amount: "10",
				}),
			});
		});

		it("lets dispatches go on while it runs, none failing or waiting past a bound", async () => {
			const out = await pg.run(
				Effect.gen(function* () {
					for (let n = 1; n <= 20; n++) {
						yield* save(`c-${n}`, 0, [counted(`c-${n}`, 1n)]);
					}

					const waits: Array<number> = [];

					// New aggregates, and the ones being rewritten.
					const writer = Effect.gen(function* () {
						for (let n = 1; n <= 20; n++) {
							const started = performance.now();

							yield* save(`w-${n}`, 0, [counted(`w-${n}`, 1n)]);
							yield* save(`c-${n}`, 1, [counted(`c-${n}`, 1n)]);
							waits.push(performance.now() - started);
						}
					});

					const rewriting = rewrite({
						select: { source: { aggregateType: "Counter" } },
						transform: (event) =>
							Effect.as(Effect.sleep("3 millis"), amountTo("2")(event)),
						reason: "while running",
						actor: "ops-1",
						batchSize: 2,
					});

					const [exit] = yield* Effect.all([rewriting, writer], {
						concurrency: "unbounded",
					});

					const totals: Array<bigint> = [];

					for (let n = 1; n <= 20; n++) {
						totals.push(yield* total(`w-${n}`));
						totals.push(yield* total(`c-${n}`));
					}

					return { result: succeeded(exit), waits, totals };
				}),
			);

			expect(out.result.rewritten).toBeGreaterThanOrEqual(20);
			expect(out.waits).toHaveLength(20);
			expect(Math.max(...out.waits)).toBeLessThan(2_000);
			expect(out.totals.every((each) => each >= 1n)).toBe(true);
		});
	},
);
