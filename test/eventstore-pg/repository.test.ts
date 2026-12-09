import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import {
	installPgEventStore,
	installSchema,
	makePgArchiveMigrationSql,
	makePgCheckpoints,
	makePgEventStoreReader,
	makePgRepository,
	startPosition,
} from "@lemol/framework/eventstore-pg";
import { Deferred, Effect, Fiber, Schedule, Schema } from "effect";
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

	describe("archive", () => {
		it("keeps load working while readers skip the archived aggregate", async () => {
			const first = id();
			const second = id();

			const outcome = await pg.run(
				Effect.gen(function* () {
					const repo = yield* repository;
					const reader = yield* makePgEventStoreReader();

					yield* repo.save(
						first,
						0,
						[counted(first, 1n), counted(first, 2n)],
						metadata,
					);
					yield* repo.save(second, 0, [counted(second, 10n)], metadata);
					yield* repo.archive(first);

					const loaded = yield* repo.load(first);
					const live = yield* reader.readAll(startPosition);
					const all = yield* reader.readAll(startPosition, {
						filter: { includeArchived: true },
					});

					return { loaded, live, all };
				}),
			);

			expect(outcome.loaded.version).toBe(2);
			expect(outcome.loaded.state.total).toBe(3n);

			// The table is shared with the file's other tests, so only the
			// test's own aggregates count.
			const own = (events: typeof outcome.live.events) =>
				events
					.filter(
						(event) =>
							event.aggregateId === first || event.aggregateId === second,
					)
					.map((event) => event.aggregateId);

			expect(own(outcome.live.events)).toEqual([second]);
			expect(own(outcome.all.events)).toEqual([first, first, second]);
		});

		it("leaves the log's order and every checkpoint untouched", async () => {
			const first = id();

			const positions = await pg.run(
				Effect.gen(function* () {
					const repo = yield* repository;
					const reader = yield* makePgEventStoreReader();

					yield* repo.save(first, 0, [counted(first, 1n)], metadata);

					const before = yield* reader.readAll(startPosition, {
						filter: { includeArchived: true },
					});

					yield* repo.archive(first);

					const after = yield* reader.readAll(startPosition, {
						filter: { includeArchived: true },
					});

					const batch = yield* reader.readAll(startPosition);

					return { before, after, batch };
				}),
			);

			const ownPositions = (events: typeof positions.after.events) =>
				events
					.filter((event) => event.aggregateId === first)
					.map((event) => [event.transactionId, event.globalSeq]);

			expect(ownPositions(positions.after.events)).toEqual(
				ownPositions(positions.before.events),
			);
			expect(
				positions.batch.events.filter((event) => event.aggregateId === first),
			).toHaveLength(0);
			expect(positions.batch.caughtUp).toBe(true);
		});

		it("leaves the log's order and every checkpoint untouched across archive and tombstone", async () => {
			const archived = id();
			const deleted = id();
			const kept = id();
			const checkpoint = `ckpt-${crypto.randomUUID()}`;

			const outcome = await pg.run(
				Effect.gen(function* () {
					const repo = yield* repository;
					const reader = yield* makePgEventStoreReader();
					const checkpoints = yield* makePgCheckpoints();

					yield* repo.save(
						archived,
						0,
						[counted(archived, 1n), counted(archived, 2n)],
						metadata,
					);
					yield* repo.save(deleted, 0, [counted(deleted, 10n)], metadata);
					yield* repo.save(kept, 0, [counted(kept, 100n)], metadata);

					yield* checkpoints.ensure(checkpoint);

					const tip = yield* reader.tip;

					yield* checkpoints.write(checkpoint, tip);

					const before = yield* reader.readAll(startPosition, {
						filter: { includeArchived: true },
					});

					yield* repo.archive(archived);
					yield* repo.tombstone(deleted);

					const live = yield* reader.readAll(startPosition);
					const all = yield* reader.readAll(startPosition, {
						filter: { includeArchived: true },
					});

					const stored = yield* checkpoints.read(checkpoint);

					return { before, live, all, stored, tip };
				}),
			);

			const positions = (events: typeof outcome.before.events) =>
				events
					.filter(
						(event) =>
							event.aggregateId === archived || event.aggregateId === kept,
					)
					.map((event) => [
						event.aggregateId,
						event.transactionId,
						event.globalSeq,
					]);

			// The archived and the surviving aggregate sit at the same
			// positions; only the tombstoned aggregate is gone.
			expect(positions(outcome.all.events)).toEqual(
				positions(outcome.before.events),
			);
			expect(
				outcome.all.events.filter((event) => event.aggregateId === deleted),
			).toHaveLength(0);
			expect(
				outcome.live.events
					.filter(
						(event) =>
							event.aggregateId === archived ||
							event.aggregateId === deleted ||
							event.aggregateId === kept,
					)
					.map((event) => event.aggregateId),
			).toEqual([kept]);
			expect(
				outcome.live.events.filter((event) => event.aggregateId === kept),
			).toHaveLength(1);

			// The checkpoint still points where it did.
			expect(outcome.stored).toEqual(outcome.tip);
		});
	});

	describe("tombstone", () => {
		it("deletes events and snapshot, refuses load and append, spares others", async () => {
			const first = id();
			const second = id();

			const outcome = await pg.run(
				Effect.gen(function* () {
					const sql = yield* SqlClient;
					const repo = yield* makePgRepository<string, Counter, CounterEvent>({
						...counterConfig,
						snapshots: { codec: CounterSnapshot, schemaVersion: 1, every: 1 },
					});

					yield* repo.save(
						first,
						0,
						[counted(first, 1n), counted(first, 2n)],
						metadata,
					);
					yield* repo.save(second, 0, [counted(second, 10n)], metadata);
					yield* repo.load(first);

					const snapshotsBefore = yield* sql<{
						aggregate_id: string;
					}>`SELECT aggregate_id FROM snapshots`;

					yield* repo.tombstone(first);

					const loaded = yield* Effect.result(repo.load(first));
					const refused = yield* Effect.result(
						repo.save(first, 2, [counted(first, 99n)], metadata),
					);

					const other = yield* repo.load(second);

					const snapshotsAfter = yield* sql<{
						aggregate_id: string;
					}>`SELECT aggregate_id FROM snapshots WHERE aggregate_id = ${first}`;

					const reader = yield* makePgEventStoreReader();
					const live = yield* reader.readAll(startPosition);

					return {
						snapshotsBefore,
						loaded,
						refused,
						other,
						snapshotsAfter,
						live,
					};
				}),
			);

			expect(outcome.snapshotsBefore.length).toBeGreaterThan(0);
			expect(outcome.loaded._tag).toBe("Failure");

			if (outcome.loaded._tag === "Failure") {
				expect(outcome.loaded.failure._tag).toBe("StreamDeleted");

				if (outcome.loaded.failure._tag === "StreamDeleted") {
					expect(outcome.loaded.failure.aggregateId).toBe(first);
				}
			}

			expect(outcome.refused._tag).toBe("Failure");

			if (outcome.refused._tag === "Failure") {
				expect(outcome.refused.failure._tag).toBe("StreamDeleted");
			}

			expect(outcome.other.version).toBe(1);
			expect(outcome.other.state.total).toBe(10n);
			expect(outcome.snapshotsAfter).toHaveLength(0);
			expect(
				outcome.live.events
					.filter(
						(event) =>
							event.aggregateId === first || event.aggregateId === second,
					)
					.map((event) => event.aggregateId),
			).toEqual([second]);
		});

		it("is idempotent, and archive of a tombstoned id fails", async () => {
			const aggregate = id();

			const archived = await pg.run(
				Effect.gen(function* () {
					const repo = yield* repository;

					yield* repo.save(aggregate, 0, [counted(aggregate, 1n)], metadata);
					yield* repo.tombstone(aggregate);
					yield* repo.tombstone(aggregate);

					return yield* Effect.result(repo.archive(aggregate));
				}),
			);

			expect(archived._tag).toBe("Failure");

			if (archived._tag === "Failure") {
				expect(archived.failure._tag).toBe("StreamDeleted");
			}
		});

		it("refuses to recreate a tombstoned id from version 0", async () => {
			const aggregate = id();

			const outcome = await pg.run(
				Effect.gen(function* () {
					const repo = yield* repository;

					yield* repo.save(aggregate, 0, [counted(aggregate, 1n)], metadata);
					yield* repo.tombstone(aggregate);

					return yield* Effect.result(
						repo.save(aggregate, 0, [counted(aggregate, 2n)], metadata),
					);
				}),
			);

			expect(outcome._tag).toBe("Failure");

			if (outcome._tag === "Failure") {
				expect(outcome.failure._tag).toBe("StreamDeleted");
			}
		});

		it("refuses an empty save to a tombstoned id", async () => {
			const aggregate = id();

			const outcome = await pg.run(
				Effect.gen(function* () {
					const repo = yield* repository;

					yield* repo.save(aggregate, 0, [counted(aggregate, 1n)], metadata);

					const liveEmpty = yield* Effect.result(
						repo.save(aggregate, 1, [], metadata),
					);

					yield* repo.tombstone(aggregate);

					const deadEmpty = yield* Effect.result(
						repo.save(aggregate, 1, [], metadata),
					);

					return { liveEmpty, deadEmpty };
				}),
			);

			expect(outcome.liveEmpty._tag).toBe("Success");
			expect(outcome.deadEmpty._tag).toBe("Failure");

			if (outcome.deadEmpty._tag === "Failure") {
				expect(outcome.deadEmpty.failure._tag).toBe("StreamDeleted");
			}
		});

		it("leaves no event behind when a save races a tombstone", async () => {
			for (let round = 0; round < 10; round++) {
				const aggregate = id();

				const outcome = await pg.run(
					Effect.gen(function* () {
						const repo = yield* repository;
						const reader = yield* makePgEventStoreReader();

						yield* repo.save(aggregate, 0, [counted(aggregate, 1n)], metadata);

						const go = yield* Deferred.make<void>();

						const saver = Deferred.await(go).pipe(
							Effect.andThen(
								Effect.result(
									repo.save(aggregate, 1, [counted(aggregate, 2n)], metadata),
								),
							),
						);

						const stoner = Deferred.await(go).pipe(
							Effect.andThen(Effect.result(repo.tombstone(aggregate))),
						);

						const saverFiber = yield* Effect.forkChild(saver);
						const stonerFiber = yield* Effect.forkChild(stoner);

						yield* Deferred.succeed(go, undefined);

						const saved = yield* Fiber.join(saverFiber);
						const tombstoned = yield* Fiber.join(stonerFiber);
						const loaded = yield* Effect.result(repo.load(aggregate));
						const live = yield* reader.readAll(startPosition);

						return { saved, tombstoned, loaded, live };
					}),
				);

				// The tombstone always lands; the save either landed first and
				// was deleted with the rest, or waited and was refused.
				expect(outcome.tombstoned._tag).toBe("Success");
				expect(outcome.loaded._tag).toBe("Failure");

				if (outcome.saved._tag === "Failure") {
					expect(outcome.saved.failure._tag).toBe("StreamDeleted");
				}

				if (outcome.loaded._tag === "Failure") {
					expect(outcome.loaded.failure._tag).toBe("StreamDeleted");
				}

				expect(
					outcome.live.events.filter(
						(event) => event.aggregateId === aggregate,
					),
				).toHaveLength(0);
			}
		});

		it("shares one lock between qualified and unqualified names of one table", async () => {
			for (let round = 0; round < 10; round++) {
				const aggregate = id();

				const outcome = await pg.run(
					Effect.gen(function* () {
						const plain = yield* repository;
						const qualified = yield* makePgRepository<
							string,
							Counter,
							CounterEvent
						>({
							...counterConfig,
							tableName: `${pg.schema}.events`,
						});

						const reader = yield* makePgEventStoreReader();

						yield* plain.save(aggregate, 0, [counted(aggregate, 1n)], metadata);

						const go = yield* Deferred.make<void>();

						const saver = Deferred.await(go).pipe(
							Effect.andThen(
								Effect.result(
									plain.save(aggregate, 1, [counted(aggregate, 2n)], metadata),
								),
							),
						);

						const stoner = Deferred.await(go).pipe(
							Effect.andThen(Effect.result(qualified.tombstone(aggregate))),
						);

						const saverFiber = yield* Effect.forkChild(saver);
						const stonerFiber = yield* Effect.forkChild(stoner);

						yield* Deferred.succeed(go, undefined);

						const saved = yield* Fiber.join(saverFiber);
						const tombstoned = yield* Fiber.join(stonerFiber);
						const loaded = yield* Effect.result(plain.load(aggregate));
						const live = yield* reader.readAll(startPosition);

						return { saved, tombstoned, loaded, live };
					}),
				);

				// One lock, whatever the spelling: the save either landed first
				// and was deleted with the rest, or waited and was refused.
				expect(outcome.tombstoned._tag).toBe("Success");
				expect(outcome.loaded._tag).toBe("Failure");

				if (outcome.saved._tag === "Failure") {
					expect(outcome.saved.failure._tag).toBe("StreamDeleted");
				}

				if (outcome.loaded._tag === "Failure") {
					expect(outcome.loaded.failure._tag).toBe("StreamDeleted");
				}

				expect(
					outcome.live.events.filter(
						(event) => event.aggregateId === aggregate,
					),
				).toHaveLength(0);
			}
		});

		it("shares one lock across sessions with different search_path", async () => {
			const aggregate = id();

			const outcome = await pg.run(
				Effect.gen(function* () {
					const sql = yield* SqlClient;
					const plain = yield* repository;
					const qualified = yield* makePgRepository<
						string,
						Counter,
						CounterEvent
					>({
						...counterConfig,
						tableName: `${pg.schema}.events`,
						snapshots: {
							tableName: `${pg.schema}.snapshots`,
							codec: CounterSnapshot,
							schemaVersion: 1,
							every: 1,
						},
					});

					const reader = yield* makePgEventStoreReader();

					yield* plain.save(aggregate, 0, [counted(aggregate, 1n)], metadata);

					const saved = yield* Deferred.make<void>();
					const proceed = yield* Deferred.make<void>();

					// Holds a save uncommitted with the schema in its
					// search_path.
					const holder = yield* Effect.forkChild(
						sql.withTransaction(
							Effect.gen(function* () {
								yield* plain.save(
									aggregate,
									1,
									[counted(aggregate, 2n)],
									metadata,
								);
								yield* Deferred.succeed(saved, undefined);
								yield* Deferred.await(proceed);
							}),
						),
					);

					yield* Deferred.await(saved);

					// A second session without the schema in its path names
					// the same tables qualified. One OID key means this parks
					// on the holder's lock; split keys would let it commit
					// straight through, leaving its marker beside the save.
					const finished = yield* Deferred.make<void>();

					const stoner = yield* Effect.forkChild(
						Effect.result(
							sql.withTransaction(
								Effect.gen(function* () {
									yield* sql`SET LOCAL search_path TO public`;

									return yield* qualified.tombstone(aggregate);
								}),
							),
						).pipe(Effect.ensuring(Deferred.succeed(finished, undefined))),
					);

					yield* Effect.retry(
						Effect.gen(function* () {
							if (yield* Deferred.isDone(finished)) {
								return yield* Effect.void;
							}

							const rows = yield* sql<{ readonly waiting: string }>`
								SELECT count(*)::text AS waiting FROM pg_locks
								WHERE locktype = 'advisory'
									AND NOT granted
									AND pid <> pg_backend_pid()
							`;

							return yield* rows[0]?.waiting !== "0"
								? Effect.void
								: Effect.fail("not yet" as const);
						}),
						Schedule.spaced("10 millis"),
					).pipe(Effect.timeout("8 seconds"));

					yield* Deferred.succeed(proceed, undefined);

					const tombstoned = yield* Fiber.join(stoner);

					yield* Fiber.join(holder);

					const loaded = yield* Effect.result(plain.load(aggregate));
					const live = yield* reader.readAll(startPosition);

					return { tombstoned, loaded, live };
				}),
			);

			// The tombstone always lands; the save landed first and was
			// deleted with the rest. Split keys would leave its row beside
			// the marker instead.
			expect(outcome.tombstoned._tag).toBe("Success");
			expect(outcome.loaded._tag).toBe("Failure");

			if (outcome.loaded._tag === "Failure") {
				expect(outcome.loaded.failure._tag).toBe("StreamDeleted");
			}

			expect(
				outcome.live.events.filter((event) => event.aggregateId === aggregate),
			).toHaveLength(0);
		});

		it("refuses writes from a fixed-snapshot transaction", async () => {
			const aggregate = id();
			const other = id();
			const third = id();
			const snapshotted = id();

			await pg.run(
				Effect.gen(function* () {
					const repo = yield* repository;

					yield* repo.save(
						snapshotted,
						0,
						[counted(snapshotted, 1n)],
						metadata,
					);
				}),
			);

			const outcome = await pg.run(
				Effect.gen(function* () {
					const sql = yield* SqlClient;
					const repo = yield* repository;
					const snapshotting = yield* makePgRepository<
						string,
						Counter,
						CounterEvent
					>({
						...counterConfig,
						snapshots: {
							codec: CounterSnapshot,
							schemaVersion: 1,
							every: 1,
						},
					});

					return yield* sql.withTransaction(
						Effect.gen(function* () {
							yield* sql`SET TRANSACTION ISOLATION LEVEL REPEATABLE READ`;
							yield* sql`SELECT 1`;

							const saved = yield* Effect.result(
								repo.save(aggregate, 0, [counted(aggregate, 1n)], metadata),
							);

							const empty = yield* Effect.result(
								repo.save(other, 0, [], metadata),
							);

							const tombstoned = yield* Effect.result(repo.tombstone(third));

							// The load replays one event, so it owes a
							// snapshot write — but a snapshot is a cache, and
							// under a fixed snapshot the write is skipped
							// rather than refused, so the load still succeeds.
							const stale = yield* Effect.result(
								snapshotting.load(snapshotted),
							);

							return { saved, empty, tombstoned, stale };
						}),
					);
				}),
			);

			expect(outcome.saved._tag).toBe("Failure");
			expect(outcome.empty._tag).toBe("Failure");
			expect(outcome.tombstoned._tag).toBe("Failure");
			expect(outcome.stale._tag).toBe("Success");

			if (outcome.stale._tag === "Success") {
				expect(outcome.stale.success.version).toBe(1);
				expect(outcome.stale.success.state.total).toBe(1n);
			}

			const rows = await pg.run(
				Effect.gen(function* () {
					const sql = yield* SqlClient;
					const reader = yield* makePgEventStoreReader();
					const live = yield* reader.readAll(startPosition);
					const events = yield* sql<{ readonly aggregate_id: string }>`
						SELECT aggregate_id FROM events
						WHERE aggregate_id IN (${aggregate}, ${other}, ${third})
					`;

					const snapshots = yield* sql<{ readonly aggregate_id: string }>`
						SELECT aggregate_id FROM snapshots
						WHERE aggregate_id IN (${aggregate}, ${other}, ${third}, ${snapshotted})
					`;

					return {
						live: live.events.filter(
							(event) =>
								event.aggregateId === aggregate ||
								event.aggregateId === other ||
								event.aggregateId === third,
						),
						events,
						snapshots,
					};
				}),
			);

			expect(rows.live).toHaveLength(0);
			expect(rows.events).toHaveLength(0);
			expect(rows.snapshots).toHaveLength(0);
		});

		it("never resurrects a snapshot when a load races a tombstone", async () => {
			for (let round = 0; round < 10; round++) {
				const aggregate = id();

				const outcome = await pg.run(
					Effect.gen(function* () {
						const sql = yield* SqlClient;
						const repo = yield* makePgRepository<string, Counter, CounterEvent>(
							{
								...counterConfig,
								snapshots: {
									codec: CounterSnapshot,
									schemaVersion: 1,
									every: 1,
								},
							},
						);

						yield* repo.save(aggregate, 0, [counted(aggregate, 1n)], metadata);

						const go = yield* Deferred.make<void>();

						const loader = Deferred.await(go).pipe(
							Effect.andThen(Effect.result(repo.load(aggregate))),
						);

						const stoner = Deferred.await(go).pipe(
							Effect.andThen(Effect.result(repo.tombstone(aggregate))),
						);

						const loaderFiber = yield* Effect.forkChild(loader);
						const stonerFiber = yield* Effect.forkChild(stoner);

						yield* Deferred.succeed(go, undefined);

						const loaded = yield* Fiber.join(loaderFiber);
						const tombstoned = yield* Fiber.join(stonerFiber);

						const snapshots = yield* sql<{
							aggregate_id: string;
						}>`SELECT aggregate_id FROM snapshots WHERE aggregate_id = ${aggregate}`;

						return { loaded, tombstoned, snapshots };
					}),
				);

				expect(outcome.tombstoned._tag).toBe("Success");
				expect(outcome.snapshots).toHaveLength(0);

				if (outcome.loaded._tag === "Failure") {
					expect(outcome.loaded.failure._tag).toBe("StreamDeleted");
				}
			}
		});

		it("fails a load whose stream is tombstoned mid-read", async () => {
			const aggregate = id();

			const outcome = await pg.run(
				Effect.gen(function* () {
					const sql = yield* SqlClient;
					const repo = yield* repository;

					yield* repo.save(aggregate, 0, [counted(aggregate, 1n)], metadata);

					const locked = yield* Deferred.make<void>();
					const proceed = yield* Deferred.make<void>();

					const attacker = yield* Effect.forkChild(
						sql.withTransaction(
							Effect.gen(function* () {
								yield* sql.unsafe(
									`LOCK TABLE "${pg.schema}"."events" IN ACCESS EXCLUSIVE MODE`,
								);
								yield* Deferred.succeed(locked, undefined);
								yield* Deferred.await(proceed);
								yield* sql`INSERT INTO ${sql("events_tombstones")} (aggregate_type, aggregate_id) VALUES (${counterConfig.aggregateType}, ${aggregate})`;
								yield* sql`DELETE FROM ${sql("events")} WHERE aggregate_type = ${counterConfig.aggregateType} AND aggregate_id = ${aggregate}`;
								yield* sql`DELETE FROM ${sql("snapshots")} WHERE aggregate_type = ${counterConfig.aggregateType} AND aggregate_id = ${aggregate}`;
							}),
						),
					);

					yield* Deferred.await(locked);

					const loader = yield* Effect.forkChild(
						Effect.result(repo.load(aggregate)),
					);

					// The loader is past its marker check and parked on the events
					// table: only then does the tombstone commit.
					yield* Effect.retry(
						Effect.gen(function* () {
							const rows = yield* sql<{ readonly waiting: string }>`
								SELECT count(*)::text AS waiting FROM pg_locks
								WHERE NOT granted
									AND relation = to_regclass(${'"' + pg.schema + '"."events"'})::oid
							`;

							return yield* rows[0]?.waiting !== "0"
								? Effect.void
								: Effect.fail("not yet" as const);
						}),
						Schedule.spaced("10 millis"),
					).pipe(Effect.timeout("8 seconds"));

					yield* Deferred.succeed(proceed, undefined);
					yield* Fiber.join(attacker);

					return yield* Fiber.join(loader);
				}),
			);

			expect(outcome._tag).toBe("Failure");

			if (outcome._tag === "Failure") {
				expect(outcome.failure._tag).toBe("StreamDeleted");
			}
		});
	});

	describe("lifecycle migration", () => {
		it("migrates a store made before archiving in place", async () => {
			const table = `legacy_${crypto.randomUUID().replaceAll("-", "")}`;
			const checkpoint = `legacy-sub-${crypto.randomUUID()}`;

			const outcome = await pg.run(
				Effect.gen(function* () {
					const sql = yield* SqlClient;

					// A store made before archiving: the flag and the marker
					// table are both missing.
					yield* sql.unsafe(`CREATE TABLE "${table}" (
						global_seq BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
						transaction_id XID8 NOT NULL DEFAULT pg_current_xact_id(),
						event_id UUID NOT NULL,
						aggregate_type TEXT NOT NULL,
						aggregate_id TEXT NOT NULL,
						version INTEGER NOT NULL CHECK (version > 0),
						event_type TEXT NOT NULL,
						schema_version INTEGER NOT NULL,
						payload JSONB NOT NULL,
						metadata JSONB NOT NULL,
						occurred_at TIMESTAMPTZ NOT NULL,
						recorded_at TIMESTAMPTZ NOT NULL DEFAULT now(),
						CONSTRAINT "${table}_event_id_key" UNIQUE (event_id),
						CONSTRAINT "${table}_stream_version_key" UNIQUE (aggregate_type, aggregate_id, version)
					)`);

					const repo = yield* makePgRepository<string, Counter, CounterEvent>({
						...counterConfig,
						tableName: table,
					});

					// Seeded raw: the new writer names the tombstones table,
					// so only the migration lets it touch this store.
					const seed = (
						id: string,
						version: number,
						amount: string,
					) => sql`INSERT INTO ${sql(table)}
						(event_id, aggregate_type, aggregate_id, version, event_type, schema_version, payload, metadata, occurred_at)
						VALUES (gen_random_uuid(), 'Counter', ${id}, ${version}, 'Counted', 1,
							${`{"_tag":"Counted","id":"${id}","amount":"${amount}"}`}::text::jsonb,
							'{"correlationId":"corr-1","causationId":"Increment","actor":"tester"}'::text::jsonb,
							now())`;

					yield* seed("a", 1, "1");
					yield* seed("a", 2, "2");
					yield* seed("b", 1, "10");

					// The new reader names the flag, so the old log is read
					// raw until the migration adds it.
					const before = yield* sql<{
						readonly aggregate_id: string;
						readonly transaction_text: string;
						readonly global_seq: number | string | bigint;
					}>`SELECT aggregate_id, transaction_id::text AS transaction_text, global_seq
						FROM ${sql(table)} AS ev
						ORDER BY ev.transaction_id ASC, ev.global_seq ASC`;

					const checkpoints = yield* makePgCheckpoints();

					yield* checkpoints.ensure(checkpoint);
					yield* checkpoints.write(checkpoint, {
						transactionId: BigInt(before.at(-1)?.transaction_text ?? "0"),
						globalSeq: Number(before.at(-1)?.global_seq ?? 0),
					});
					const next = yield* checkpoints.read(checkpoint);

					yield* installPgEventStore({ eventsTable: table });

					yield* repo.archive("a");

					const reader = yield* makePgEventStoreReader(table);
					const loaded = yield* repo.load("a");
					const live = yield* reader.readAll(startPosition);
					const all = yield* reader.readAll(startPosition, {
						filter: { includeArchived: true },
					});

					const kept = yield* checkpoints.read(checkpoint);

					return { before, loaded, live, all, kept, next };
				}),
			);

			expect(outcome.loaded.version).toBe(2);
			expect(outcome.loaded.state.total).toBe(3n);
			expect(outcome.live.events.map((event) => event.aggregateId)).toEqual([
				"b",
			]);
			expect(
				outcome.all.events.map((event) => [
					event.aggregateId,
					event.transactionId,
					event.globalSeq,
				]),
			).toEqual(
				outcome.before.map((row) => [
					row.aggregate_id,
					BigInt(row.transaction_text),
					Number(row.global_seq),
				]),
			);
			expect(outcome.kept).toEqual(outcome.next);
		});
	});

	it("migrates a mixed-case table in place", async () => {
		const table = `Mixed${crypto.randomUUID().replaceAll("-", "")}`;

		const outcome = await pg.run(
			Effect.gen(function* () {
				const sql = yield* SqlClient;

				// A store made before archiving, under a name that folds if
				// quoted wrong: unquoted `Mixed…` would land lowercase.
				yield* sql.unsafe(`CREATE TABLE "${table}" (
					global_seq BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
					transaction_id XID8 NOT NULL DEFAULT pg_current_xact_id(),
					event_id UUID NOT NULL,
					aggregate_type TEXT NOT NULL,
					aggregate_id TEXT NOT NULL,
					version INTEGER NOT NULL CHECK (version > 0),
					event_type TEXT NOT NULL,
					schema_version INTEGER NOT NULL,
					payload JSONB NOT NULL,
					metadata JSONB NOT NULL,
					occurred_at TIMESTAMPTZ NOT NULL,
					recorded_at TIMESTAMPTZ NOT NULL DEFAULT now(),
					CONSTRAINT "${table}_event_id_key" UNIQUE (event_id),
					CONSTRAINT "${table}_stream_version_key" UNIQUE (aggregate_type, aggregate_id, version)
				)`);

				const repo = yield* makePgRepository<string, Counter, CounterEvent>({
					...counterConfig,
					tableName: table,
				});

				yield* sql`INSERT INTO ${sql(table)}
					(event_id, aggregate_type, aggregate_id, version, event_type, schema_version, payload, metadata, occurred_at)
					VALUES (gen_random_uuid(), 'Counter', 'a', 1, 'Counted', 1,
						${`{"_tag":"Counted","id":"a","amount":"1"}`}::text::jsonb,
						'{"correlationId":"corr-1","causationId":"Increment","actor":"tester"}'::text::jsonb,
						now())`;

				// Twice: the second run must add nothing and lock nothing.
				yield* installSchema(makePgArchiveMigrationSql(table));
				yield* installSchema(makePgArchiveMigrationSql(table));

				yield* repo.save("a", 1, [counted("a", 2n)], metadata);
				yield* repo.archive("a");

				const reader = yield* makePgEventStoreReader(table);
				const loaded = yield* repo.load("a");
				const live = yield* reader.readAll(startPosition);
				const all = yield* reader.readAll(startPosition, {
					filter: { includeArchived: true },
				});

				return { loaded, live, all };
			}),
		);

		expect(outcome.loaded.version).toBe(2);
		expect(outcome.loaded.state.total).toBe(3n);
		expect(outcome.live.events).toHaveLength(0);
		expect(outcome.all.events.map((event) => event.version)).toEqual([1, 2]);
	});

	it("reads live events without the marker table, and refuses lifecycle writes", async () => {
		const table = `unmarked_${crypto.randomUUID().replaceAll("-", "")}`;
		const aggregateType = `Counter-${crypto.randomUUID()}`;

		const outcome = await pg.run(
			Effect.gen(function* () {
				const sql = yield* SqlClient;

				// The flag is there, the marker table is not: a store whose
				// migration added the column but not the tombstones table.
				yield* sql.unsafe(`CREATE TABLE "${table}" (
						global_seq BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
						transaction_id XID8 NOT NULL DEFAULT pg_current_xact_id(),
						event_id UUID NOT NULL,
						aggregate_type TEXT NOT NULL,
						aggregate_id TEXT NOT NULL,
						version INTEGER NOT NULL CHECK (version > 0),
						event_type TEXT NOT NULL,
						schema_version INTEGER NOT NULL,
						payload JSONB NOT NULL,
						metadata JSONB NOT NULL,
						occurred_at TIMESTAMPTZ NOT NULL,
						recorded_at TIMESTAMPTZ NOT NULL DEFAULT now(),
						archived BOOLEAN NOT NULL DEFAULT false,
						CONSTRAINT "${table}_event_id_key" UNIQUE (event_id),
						CONSTRAINT "${table}_stream_version_key" UNIQUE (aggregate_type, aggregate_id, version)
					)`);

				const repo = yield* makePgRepository<string, Counter, CounterEvent>({
					...counterConfig,
					tableName: table,
					aggregateType,
				});

				// Seeded raw: the writer names the marker table, so no
				// write of its own can run without it.
				yield* sql`INSERT INTO ${sql(table)}
						(event_id, aggregate_type, aggregate_id, version, event_type, schema_version, payload, metadata, occurred_at)
						VALUES (gen_random_uuid(), ${aggregateType}, 'a', 1, 'Counted', 1,
							${`{"_tag":"Counted","id":"a","amount":"1"}`}::text::jsonb,
							'{"correlationId":"corr-1","causationId":"Increment","actor":"tester"}'::text::jsonb,
							now())`;

				const reader = yield* makePgEventStoreReader(table);
				const live = yield* reader.readAll(startPosition, {
					filter: { aggregateTypes: [aggregateType] },
				});

				const stream = yield* reader.readStream(aggregateType, "a", 0);

				// Every path through the marker table fails without it.
				const loaded = yield* Effect.result(repo.load("a"));
				const saved = yield* Effect.result(
					repo.save("a", 1, [counted("a", 2n)], metadata),
				);

				const archived = yield* Effect.result(repo.archive("a"));
				const tombstoned = yield* Effect.result(repo.tombstone("a"));

				return { live, stream, loaded, saved, archived, tombstoned };
			}),
		);

		expect(outcome.live.events.map((event) => event.aggregateId)).toEqual([
			"a",
		]);
		expect(outcome.stream.map((event) => event.version)).toEqual([1]);
		expect(outcome.loaded._tag).toBe("Failure");
		expect(outcome.saved._tag).toBe("Failure");
		expect(outcome.archived._tag).toBe("Failure");
		expect(outcome.tombstoned._tag).toBe("Failure");
	});
});
