import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import {
	type EventPosition,
	type PgEventStoreReader,
	type PgStoredEvent,
	type ReadOptions,
	comparePositions,
	installPgEventStore,
	makePgCheckpoints,
	makePgEventStoreReader,
	makePgRepository,
	startPosition,
} from "@lemol/framework/eventstore-pg";
import { Deferred, Effect, Fiber } from "effect";
import { SqlClient } from "effect/sql/SqlClient";
import {
	type Counter,
	type CounterEvent,
	counted,
	counterConfig,
	metadata,
} from "../support/counter";
import { type PgFixture, makePgFixture, pgAvailable } from "../support/pg";

describe.skipIf(!pgAvailable)("PgEventStoreReader", () => {
	let pg: PgFixture;

	beforeAll(async () => {
		pg = await makePgFixture();
		await pg.run(installPgEventStore());
	});

	afterAll(() => pg.teardown());

	/** A repository on an aggregate type of its own, so a test reads only its events. */
	const isolated = () => {
		const aggregateType = `Counter-${crypto.randomUUID()}`;

		return {
			aggregateType,
			filter: { aggregateTypes: [aggregateType] },
			repository: makePgRepository<string, Counter, CounterEvent>({
				...counterConfig,
				aggregateType,
			}),
		};
	};

	const amounts = (events: ReadonlyArray<PgStoredEvent>) =>
		events.map((event) => (event.payload as { amount: string }).amount);

	/**
	 * Pages from `after` until everything committed so far has been read. An
	 * unrelated transaction elsewhere in the database can hold the horizon back
	 * for a moment, so a single read is not guaranteed to return it all.
	 */
	const collect = (
		reader: PgEventStoreReader,
		after: EventPosition,
		options: ReadOptions,
	) =>
		Effect.gen(function* () {
			const target = yield* reader.tip;
			const events: PgStoredEvent[] = [];
			let position = after;
			let largest = 0;

			while (comparePositions(position, target) < 0) {
				const batch = yield* reader.readAll(position, options);

				expect(comparePositions(batch.next, position)).toBeGreaterThanOrEqual(
					0,
				);
				events.push(...batch.events);
				largest = Math.max(largest, batch.events.length);
				position = batch.next;

				if (batch.events.length === 0) yield* Effect.sleep("5 millis");
			}

			return { events, position, largest };
		}).pipe(Effect.timeout("8 seconds"));

	it("reads the log in order and pages through it without loss or repeats", async () => {
		const { repository, filter } = isolated();

		const seen = await pg.run(
			Effect.gen(function* () {
				const repo = yield* repository;
				const reader = yield* makePgEventStoreReader();

				for (let n = 1; n <= 7; n++) {
					yield* repo.save(
						`c${n % 3}`,
						Math.floor((n - 1) / 3),
						[counted(`c${n % 3}`, BigInt(n))],
						metadata,
					);
				}

				const read = yield* collect(reader, startPosition, {
					limit: 3,
					filter,
				});

				expect(read.largest).toBe(3);

				// Caught up means the cursor sits at the horizon: nothing more yet.
				const again = yield* reader.readAll(read.position, {
					limit: 3,
					filter,
				});

				expect(again.events).toEqual([]);

				return amounts(read.events);
			}),
		);

		expect(seen).toEqual(["1", "2", "3", "4", "5", "6", "7"]);
	});

	it("holds back a committed event while an older transaction is still writing", async () => {
		const { repository, filter } = isolated();

		await pg.run(
			Effect.gen(function* () {
				const sql = yield* SqlClient;
				const repo = yield* repository;
				const reader = yield* makePgEventStoreReader();
				const written = yield* Deferred.make<void>();
				const release = yield* Deferred.make<void>();

				// The slow writer takes the lower sequence number first…
				const slow = yield* Effect.forkChild(
					sql.withTransaction(
						Effect.gen(function* () {
							yield* repo.save("slow", 0, [counted("slow", 1n)], metadata);
							yield* Deferred.succeed(written, undefined);
							yield* Deferred.await(release);
						}),
					),
				);

				yield* Deferred.await(written);
				// …and the fast one commits a higher number while it is still open.
				yield* repo.save("fast", 0, [counted("fast", 2n)], metadata);

				// A cursor on the sequence alone would take the fast event here and
				// then never see the slow one.
				const early = yield* reader.readAll(startPosition, { filter });

				expect(early.events).toEqual([]);
				expect(early.caughtUp).toBe(true);

				yield* Deferred.succeed(release, undefined);
				yield* Fiber.join(slow);

				const late = yield* collect(reader, early.next, { filter });

				expect(amounts(late.events)).toEqual(["1", "2"]);
			}),
		);
	});

	it("orders by transaction first, so a late insert in an old transaction is not skipped", async () => {
		const { repository, filter } = isolated();

		await pg.run(
			Effect.gen(function* () {
				const sql = yield* SqlClient;
				const repo = yield* repository;
				const reader = yield* makePgEventStoreReader();
				const started = yield* Deferred.make<void>();
				const proceed = yield* Deferred.make<void>();

				// The old transaction exists before the young one, but inserts after
				// it: its event gets the higher sequence and the lower transaction.
				const old = yield* Effect.forkChild(
					sql.withTransaction(
						Effect.gen(function* () {
							yield* sql`SELECT pg_current_xact_id()::text`;
							yield* Deferred.succeed(started, undefined);
							yield* Deferred.await(proceed);
							yield* repo.save("old", 0, [counted("old", 1n)], metadata);
						}),
					),
				);

				yield* Deferred.await(started);
				yield* repo.save("young", 0, [counted("young", 2n)], metadata);

				const early = yield* reader.readAll(startPosition, { filter });

				expect(early.events).toEqual([]);

				yield* Deferred.succeed(proceed, undefined);
				yield* Fiber.join(old);

				// One at a time, to cross the boundary between the two transactions.
				const late = yield* collect(reader, early.next, { limit: 1, filter });

				expect(amounts(late.events)).toEqual(["1", "2"]);
				expect(late.events[0]?.globalSeq).toBeGreaterThan(
					late.events[1]?.globalSeq ?? 0,
				);
			}),
		);
	});

	it("orders transaction ids as numbers, across a change in their number of digits", async () => {
		const { aggregateType, filter } = isolated();

		await pg.run(
			Effect.gen(function* () {
				const sql = yield* SqlClient;
				const reader = yield* makePgEventStoreReader();

				// Long finished transactions, written here out of order: as text,
				// 1000 sorts before 997.
				for (const xid of [1002, 999, 1000, 997, 1001, 998]) {
					yield* sql`
						INSERT INTO events (transaction_id, event_id, aggregate_type, aggregate_id, version, event_type, schema_version, payload, metadata, occurred_at)
						VALUES (${String(xid)}::text::xid8, gen_random_uuid(), ${aggregateType}, ${`x${xid}`}, 1, 'Counted', 1, ${JSON.stringify({ _tag: "Counted", id: `x${xid}`, amount: String(xid) })}::text::jsonb, '{}'::jsonb, now())
					`;
				}

				const read = yield* collect(reader, startPosition, {
					limit: 2,
					filter,
				});

				expect(amounts(read.events)).toEqual([
					"997",
					"998",
					"999",
					"1000",
					"1001",
					"1002",
				]);
			}),
		);
	});

	it("filters by event type and splits aggregates across partitions exactly once", async () => {
		const { repository, filter, aggregateType } = isolated();

		await pg.run(
			Effect.gen(function* () {
				const repo = yield* repository;
				const reader = yield* makePgEventStoreReader();

				for (let n = 0; n < 20; n++) {
					yield* repo.save(
						`p${n}`,
						0,
						[counted(`p${n}`, 1n), { _tag: "Reset", id: `p${n}` }],
						metadata,
					);
				}

				const resets = yield* collect(reader, startPosition, {
					filter: { ...filter, eventTypes: ["Reset"] },
				});

				expect(resets.events).toHaveLength(20);
				expect(new Set(resets.events.map((e) => e.eventType))).toEqual(
					new Set(["Reset"]),
				);

				const partitions = yield* Effect.forEach([0, 1, 2], (index) =>
					collect(reader, startPosition, {
						filter: { ...filter, partition: { count: 3, index } },
					}),
				);

				const owners = new Map<string, Set<number>>();

				for (const [index, batch] of partitions.entries()) {
					expect(batch.events.length).toBeGreaterThan(0);

					for (const event of batch.events) {
						expect(event.aggregateType).toBe(aggregateType);
						owners.set(
							event.aggregateId,
							(owners.get(event.aggregateId) ?? new Set()).add(index),
						);
					}
				}

				// Every aggregate lands in one partition, with both of its events.
				expect(owners.size).toBe(20);
				expect([...owners.values()].every((set) => set.size === 1)).toBe(true);
				expect(
					partitions.reduce((sum, batch) => sum + batch.events.length, 0),
				).toBe(40);
			}),
		);
	});

	it("reports the horizon as a position past everything final", async () => {
		const { repository, filter } = isolated();

		await pg.run(
			Effect.gen(function* () {
				const repo = yield* repository;
				const reader = yield* makePgEventStoreReader();

				yield* repo.save("before", 0, [counted("before", 1n)], metadata);

				const horizon = yield* reader.horizon;

				yield* repo.save("after", 0, [counted("after", 2n)], metadata);

				const read = yield* collect(reader, horizon, { filter });

				// What was committed but not yet final when the horizon was taken
				// still lies beyond it; what comes after always does.
				expect([["2"], ["1", "2"]]).toContainEqual(amounts(read.events));
			}),
		);
	});

	describe("checkpoints", () => {
		it("start at the beginning, remember a position and never move on ensure", async () => {
			await pg.run(
				Effect.gen(function* () {
					const checkpoints = yield* makePgCheckpoints();
					const name = `cp-${crypto.randomUUID()}`;
					const position = { transactionId: 2n ** 40n, globalSeq: 12 };

					expect(yield* checkpoints.read(name)).toEqual(startPosition);

					yield* checkpoints.ensure(name);
					yield* checkpoints.write(name, position);
					yield* checkpoints.ensure(name, { transactionId: 1n, globalSeq: 1 });

					expect(yield* checkpoints.read(name)).toEqual(position);

					yield* checkpoints.remove(name);

					expect(yield* checkpoints.read(name)).toEqual(startPosition);
				}),
			);
		});

		it("grant a claim to one transaction at a time", async () => {
			await pg.run(
				Effect.gen(function* () {
					const sql = yield* SqlClient;
					const checkpoints = yield* makePgCheckpoints();
					const name = `cp-${crypto.randomUUID()}`;
					const claimed = yield* Deferred.make<void>();
					const release = yield* Deferred.make<void>();

					yield* checkpoints.ensure(name);

					const holder = yield* Effect.forkChild(
						sql.withTransaction(
							Effect.gen(function* () {
								expect(yield* checkpoints.claim(name)).toEqual(startPosition);
								yield* Deferred.succeed(claimed, undefined);
								yield* Deferred.await(release);
							}),
						),
					);

					yield* Deferred.await(claimed);

					const contender = yield* sql.withTransaction(checkpoints.claim(name));

					expect(contender).toBeUndefined();

					yield* Deferred.succeed(release, undefined);
					yield* Fiber.join(holder);

					const next = yield* sql.withTransaction(checkpoints.claim(name));

					expect(next).toEqual(startPosition);
				}),
			);
		});
	});

	describe("schema", () => {
		it("installs idempotently, even when several nodes start at once", async () => {
			await pg.run(
				Effect.forEach(
					Array.from({ length: 6 }),
					() =>
						installPgEventStore({
							eventsTable: "race_events",
							snapshotsTable: "race_snapshots",
							checkpointsTable: "race_checkpoints",
						}),
					{ concurrency: "unbounded" },
				),
			);

			const tables = await pg.run(
				Effect.gen(function* () {
					const sql = yield* SqlClient;

					return yield* sql<{ table_name: string }>`
						SELECT table_name FROM information_schema.tables
						WHERE table_schema = ${pg.schema} AND table_name LIKE 'race_%'
						ORDER BY table_name
					`;
				}),
			);

			expect(tables.map((row) => row.table_name)).toEqual([
				"race_checkpoints",
				"race_events",
				"race_events_personal_tags",
				"race_events_tag_locks",
				"race_events_tags",
				"race_events_tombstones",
				"race_snapshots",
			]);
		});
	});
});
