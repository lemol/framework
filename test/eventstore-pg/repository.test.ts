import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import {
	installPgEventStore,
	makePgEventStoreReader,
	makePgRepository,
} from "@lemol/framework/eventstore-pg";
import { Deferred, Effect, Fiber, Schema } from "effect";
import { SqlClient } from "effect/sql/SqlClient";
import {
	type Counter,
	type CounterEvent,
	CounterSnapshot,
	counted,
	counterConfig,
	metadata,
} from "../support/counter";
import { type PgFixture, makePgFixture, pgAvailable } from "../support/pg";

describe.skipIf(!pgAvailable)("PgRepository", () => {
	let pg: PgFixture;

	beforeAll(async () => {
		pg = await makePgFixture();
		await pg.run(installPgEventStore());
	});

	afterAll(() => pg.teardown());

	const repository = makePgRepository<string, Counter, CounterEvent>(
		counterConfig,
	);

	const id = () => `counter-${crypto.randomUUID()}`;

	it("rebuilds an aggregate from the events it saved", async () => {
		const aggregate = id();

		const loaded = await pg.run(
			Effect.gen(function* () {
				const repo = yield* repository;

				yield* repo.save(aggregate, 0, [counted(aggregate, 10n)], metadata);
				yield* repo.save(
					aggregate,
					1,
					[counted(aggregate, 25n), counted(aggregate, 2n ** 60n)],
					metadata,
				);

				return yield* repo.load(aggregate);
			}),
		);

		expect(loaded.version).toBe(3);
		expect(loaded.state.total).toBe(35n + 2n ** 60n);
	});

	it("loads an aggregate with no events as its initial state", async () => {
		const loaded = await pg.run(
			Effect.flatMap(repository, (repo) => repo.load("nobody")),
		);

		expect(loaded).toEqual({
			id: "nobody",
			version: 0,
			state: { id: "nobody", total: 0n },
		});
	});

	it("returns what it stored, with positions, metadata and timestamps", async () => {
		const aggregate = id();
		const at = new Date("2024-03-04T05:06:07.000Z");

		const stored = await pg.run(
			Effect.gen(function* () {
				const repo = yield* makePgRepository<string, Counter, CounterEvent>({
					...counterConfig,
					occurredAt: () => at,
				});

				return yield* repo.append(
					aggregate,
					0,
					[counted(aggregate, 1n), counted(aggregate, 2n)],
					metadata,
				);
			}),
		);

		expect(stored.map((event) => event.version)).toEqual([1, 2]);
		expect(stored[0]?.globalSeq).toBeLessThan(stored[1]?.globalSeq ?? 0);
		expect(stored[0]?.transactionId).toBe(stored[1]?.transactionId);
		expect(stored[0]?.payload).toEqual({
			_tag: "Counted",
			id: aggregate,
			amount: "1",
		});

		const read = await pg.run(
			Effect.flatMap(makePgEventStoreReader(), (reader) =>
				reader.readStream("Counter", aggregate),
			),
		);

		expect(read).toHaveLength(2);
		expect(read[0]).toEqual(stored[0]!);
		expect(read[0]?.metadata).toEqual({ ...metadata });
		expect(read[0]?.occurredAt).toEqual(at);
		expect(read[0]?.eventType).toBe("Counted");
		expect(read[0]?.schemaVersion).toBe(1);
	});

	it("rejects a stale writer and writes none of its events", async () => {
		const aggregate = id();

		const stale = await pg.run(
			Effect.gen(function* () {
				const repo = yield* repository;

				yield* repo.save(aggregate, 0, [counted(aggregate, 1n)], metadata);

				return yield* Effect.result(
					repo.save(
						aggregate,
						0,
						[counted(aggregate, 5n), counted(aggregate, 6n)],
						metadata,
					),
				);
			}),
		);

		expect(stale._tag).toBe("Failure");

		if (stale._tag === "Failure") {
			expect(stale.failure).toMatchObject({
				_tag: "ConcurrencyConflict",
				aggregateId: aggregate,
				expectedVersion: 0,
			});
		}

		const loaded = await pg.run(
			Effect.flatMap(repository, (repo) => repo.load(aggregate)),
		);

		expect(loaded.version).toBe(1);
		expect(loaded.state.total).toBe(1n);
	});

	it("rejects a writer that expects a version the stream has not reached", async () => {
		const aggregate = id();

		const ahead = await pg.run(
			Effect.gen(function* () {
				const repo = yield* repository;

				yield* repo.save(aggregate, 0, [counted(aggregate, 1n)], metadata);

				return yield* Effect.result(
					repo.save(aggregate, 4, [counted(aggregate, 5n)], metadata),
				);
			}),
		);

		expect(ahead._tag).toBe("Failure");

		if (ahead._tag === "Failure") {
			expect(ahead.failure._tag).toBe("ConcurrencyConflict");
		}

		const loaded = await pg.run(
			Effect.flatMap(repository, (repo) => repo.load(aggregate)),
		);

		expect(loaded.version).toBe(1);
	});

	it("lets exactly one of many concurrent writers win a version", async () => {
		const aggregate = id();

		const results = await pg.run(
			Effect.gen(function* () {
				const repo = yield* repository;

				return yield* Effect.forEach(
					Array.from({ length: 12 }, (_, n) => BigInt(n + 1)),
					(amount) =>
						Effect.result(
							repo.save(aggregate, 0, [counted(aggregate, amount)], metadata),
						),
					{ concurrency: "unbounded" },
				);
			}),
		);

		const won = results.filter((result) => result._tag === "Success");
		const lost = results.filter((result) => result._tag === "Failure");

		expect(won).toHaveLength(1);
		expect(lost).toHaveLength(11);

		for (const result of lost) {
			if (result._tag === "Failure") {
				expect(result.failure._tag).toBe("ConcurrencyConflict");
			}
		}

		const loaded = await pg.run(
			Effect.flatMap(repository, (repo) => repo.load(aggregate)),
		);

		expect(loaded.version).toBe(1);
	});

	it("rolls its events back with the transaction that wrote them", async () => {
		const aggregate = id();

		const outcome = await pg.run(
			Effect.gen(function* () {
				const sql = yield* SqlClient;
				const repo = yield* repository;

				return yield* Effect.result(
					sql.withTransaction(
						Effect.gen(function* () {
							yield* repo.save(
								aggregate,
								0,
								[counted(aggregate, 1n)],
								metadata,
							);

							return yield* Effect.fail("rejected" as const);
						}),
					),
				);
			}),
		);

		expect(outcome._tag).toBe("Failure");

		const loaded = await pg.run(
			Effect.flatMap(repository, (repo) => repo.load(aggregate)),
		);

		expect(loaded.version).toBe(0);
	});

	it("confines a conflict to a savepoint when the caller asks for one", async () => {
		const aggregate = id();

		const loaded = await pg.run(
			Effect.gen(function* () {
				const sql = yield* SqlClient;
				const repo = yield* repository;

				yield* repo.save(aggregate, 0, [counted(aggregate, 1n)], metadata);

				yield* sql.withTransaction(
					Effect.gen(function* () {
						const conflict = yield* Effect.result(
							sql.withTransaction(
								repo.save(aggregate, 0, [counted(aggregate, 9n)], metadata),
							),
						);

						expect(conflict._tag).toBe("Failure");

						// The outer transaction is still usable.
						yield* repo.save(aggregate, 1, [counted(aggregate, 2n)], metadata);
					}),
				);

				return yield* repo.load(aggregate);
			}),
		);

		expect(loaded.version).toBe(2);
		expect(loaded.state.total).toBe(3n);
	});

	it("refuses to append from an older transaction onto a newer one's events", async () => {
		const aggregate = id();

		const result = await pg.run(
			Effect.gen(function* () {
				const sql = yield* SqlClient;
				const repo = yield* repository;
				const reader = yield* makePgEventStoreReader();
				const started = yield* Deferred.make<void>();
				const proceed = yield* Deferred.make<void>();

				// The older transaction has its id before the newer one writes, as
				// a dispatch has once it claimed an idempotency key. It then loads
				// what the newer one committed; writing on top of it would put
				// version 2 ahead of version 1 in the log.
				const older = yield* Effect.forkChild(
					sql
						.withTransaction(
							Effect.gen(function* () {
								yield* sql`SELECT pg_current_xact_id()::text`;
								yield* Deferred.succeed(started, undefined);
								yield* Deferred.await(proceed);

								const loaded = yield* repo.load(aggregate);

								yield* repo.save(
									aggregate,
									loaded.version,
									[counted(aggregate, 2n)],
									metadata,
								);
							}),
						)
						.pipe(Effect.result),
				);

				yield* Deferred.await(started).pipe(Effect.timeout("3 seconds"));
				yield* repo.save(aggregate, 0, [counted(aggregate, 1n)], metadata);
				yield* Deferred.succeed(proceed, undefined);

				const outcome = yield* Fiber.join(older);

				// A new transaction is newer than everything it loads.
				yield* repo.save(aggregate, 1, [counted(aggregate, 2n)], metadata);

				return {
					outcome,
					stream: yield* reader.readStream("Counter", aggregate),
				};
			}),
		);

		expect(result.outcome._tag).toBe("Failure");

		if (result.outcome._tag === "Failure") {
			expect(result.outcome.failure).toMatchObject({
				_tag: "ConcurrencyConflict",
			});
		}

		expect(result.stream.map((event) => event.version)).toEqual([1, 2]);
		expect(result.stream[0]?.transactionId).toBeLessThan(
			result.stream[1]?.transactionId ?? 0n,
		);
	});

	it("refuses a log copied into a cluster whose transaction counter is behind it", async () => {
		const restored = await makePgFixture();

		try {
			await restored.run(installPgEventStore());

			const outcome = await restored.run(
				Effect.gen(function* () {
					const sql = yield* SqlClient;

					// What pg_dump and restore leave behind: rows from another
					// cluster's future.
					yield* sql`
						INSERT INTO events (transaction_id, event_id, aggregate_type, aggregate_id, version, event_type, schema_version, payload, metadata, occurred_at)
						VALUES ('9000000000000'::xid8, gen_random_uuid(), 'Counter', 'restored', 1, 'Counted', 1, '{}'::jsonb, '{}'::jsonb, now())
					`;

					return yield* Effect.result(installPgEventStore());
				}),
			);

			expect(outcome._tag).toBe("Failure");

			if (outcome._tag === "Failure") {
				expect(outcome.failure._tag).toBe("StorageError");
				expect(outcome.failure.message).toContain("9000000000000");
			}
		} finally {
			await restored.teardown();
		}
	});

	it("fails to encode before anything is written", async () => {
		const aggregate = id();

		const outcome = await pg.run(
			Effect.gen(function* () {
				const repo = yield* repository;

				return yield* Effect.result(
					repo.save(
						aggregate,
						0,
						[
							counted(aggregate, 1n),
							{ _tag: "Counted", id: aggregate, amount: "no" as never },
						],
						metadata,
					),
				);
			}),
		);

		expect(outcome._tag).toBe("Failure");

		if (outcome._tag === "Failure") {
			expect(outcome.failure._tag).toBe("SerializationError");
		}

		const loaded = await pg.run(
			Effect.flatMap(repository, (repo) => repo.load(aggregate)),
		);

		expect(loaded.version).toBe(0);
	});

	describe("snapshots", () => {
		const snapshotting = (schemaVersion = 1) =>
			makePgRepository<string, Counter, CounterEvent>({
				...counterConfig,
				snapshots: { codec: CounterSnapshot, schemaVersion, every: 2 },
			});

		const snapshotOf = (aggregate: string) =>
			Effect.gen(function* () {
				const sql = yield* SqlClient;

				return yield* sql<{
					version: number;
					schema_version: number;
					payload: unknown;
				}>`SELECT version, schema_version, payload FROM snapshots WHERE aggregate_id = ${aggregate}`;
			});

		it("writes one once a load replays enough events, and loads from it", async () => {
			const aggregate = id();

			const rows = await pg.run(
				Effect.gen(function* () {
					const repo = yield* snapshotting();

					yield* repo.save(
						aggregate,
						0,
						[counted(aggregate, 1n), counted(aggregate, 2n)],
						metadata,
					);
					yield* repo.load(aggregate);

					return yield* snapshotOf(aggregate);
				}),
			);

			expect(rows).toEqual([
				{
					version: 2,
					schema_version: 1,
					payload: { id: aggregate, total: "3" },
				},
			]);

			// Proof the snapshot is what a load starts from: with the events it
			// covers gone, the state survives.
			const loaded = await pg.run(
				Effect.gen(function* () {
					const sql = yield* SqlClient;
					const repo = yield* snapshotting();

					yield* sql`DELETE FROM events WHERE aggregate_id = ${aggregate}`;
					yield* sql`
						INSERT INTO events (event_id, aggregate_type, aggregate_id, version, event_type, schema_version, payload, metadata, occurred_at)
						VALUES (gen_random_uuid(), 'Counter', ${aggregate}, 3, 'Counted', 1, ${JSON.stringify({ _tag: "Counted", id: aggregate, amount: "4" })}::text::jsonb, '{}'::jsonb, now())
					`;

					return yield* repo.load(aggregate);
				}),
			);

			expect(loaded.version).toBe(3);
			expect(loaded.state.total).toBe(7n);
		});

		it("ignores a snapshot written under another schema version", async () => {
			const aggregate = id();

			const loaded = await pg.run(
				Effect.gen(function* () {
					const sql = yield* SqlClient;
					const old = yield* snapshotting(1);
					const current = yield* snapshotting(2);

					yield* old.save(
						aggregate,
						0,
						[counted(aggregate, 1n), counted(aggregate, 2n)],
						metadata,
					);
					yield* old.load(aggregate);
					// Corrupt the old snapshot: if it were read, the total would show it.
					yield* sql`UPDATE snapshots SET payload = ${JSON.stringify({ id: aggregate, total: "999" })}::text::jsonb WHERE aggregate_id = ${aggregate}`;

					return yield* current.load(aggregate);
				}),
			);

			expect(loaded.state.total).toBe(3n);

			const rows = await pg.run(snapshotOf(aggregate));

			expect(rows[0]?.schema_version).toBe(2);
		});
	});

	describe("upcasting", () => {
		it("upgrades stored payloads to the current schema version on load", async () => {
			const aggregate = id();

			const Named = Schema.TaggedStruct("Counted", {
				id: Schema.String,
				amount: Schema.BigInt,
				note: Schema.String,
			});

			type Named = Schema.Schema.Type<typeof Named>;

			const loaded = await pg.run(
				Effect.gen(function* () {
					const v1 = yield* repository;

					yield* v1.save(aggregate, 0, [counted(aggregate, 4n)], metadata);

					const v2 = yield* makePgRepository<
						string,
						ReadonlyArray<string>,
						Named
					>({
						aggregateType: "Counter",
						events: Schema.toCodecJson(Named),
						schemaVersion: 2,
						upcasters: {
							Counted: {
								1: (payload) => ({ ...(payload as object), note: "upcast" }),
							},
						},
						evolve: (state, event) => [...state, event.note],
						initial: () => [],
					});

					return yield* v2.load(aggregate);
				}),
			);

			expect(loaded.state).toEqual(["upcast"]);
		});

		it("fails loudly when an upcaster step is missing", async () => {
			const aggregate = id();

			const outcome = await pg.run(
				Effect.gen(function* () {
					const v1 = yield* repository;

					yield* v1.save(aggregate, 0, [counted(aggregate, 4n)], metadata);

					const v3 = yield* makePgRepository<string, Counter, CounterEvent>({
						...counterConfig,
						schemaVersion: 3,
					});

					return yield* Effect.result(v3.load(aggregate));
				}),
			);

			expect(outcome._tag).toBe("Failure");

			if (outcome._tag === "Failure") {
				expect(outcome.failure._tag).toBe("SerializationError");
			}
		});
	});
});
