import {
	afterAll,
	afterEach,
	beforeEach,
	describe,
	expect,
	it,
} from "bun:test";
import { defineProjection, on } from "@lemol/framework/core";
import {
	AsyncSQLiteProjectionCheckpoints,
	AsyncSQLiteRepository,
	SqliteAsyncDatabase,
} from "@lemol/framework/eventstore-sqlite";
import {
	execute,
	makeSqliteBatchProjector,
	makeSqliteEventStoreSchemaSql,
	query,
} from "@lemol/framework/utils-sqlite";
import { Effect, Layer } from "effect";
import {
	type Counter,
	type CounterEvent,
	CounterEventCodec,
	counted,
	counterConfig,
	metadata,
} from "../support/counter";
import { asyncSqliteDrivers, closeD1 } from "../support/sqlite";

const counterSource = {
	aggregateType: "Counter",
	events: CounterEventCodec,
	schemaVersion: 1,
} as const;

/** Written exactly as it would be for the synchronous projector. */
const totals = defineProjection({
	name: "totals",
	on: [
		on(counterSource, {
			Counted: (event) =>
				execute(
					"INSERT INTO totals (id, total, events) VALUES (?, ?, 1) ON CONFLICT (id) DO UPDATE SET total = total + excluded.total, events = events + 1",
					event.id,
					Number(event.amount),
				),
			Reset: (event) =>
				execute("UPDATE totals SET total = 0 WHERE id = ?", event.id),
		}),
	],
	reset: execute("DELETE FROM totals"),
});

const reading = defineProjection({
	name: "reading",
	on: [
		on(counterSource, {
			Counted: () => query("SELECT total FROM totals"),
		}),
	],
});

afterAll(() => closeD1());

describe.each(asyncSqliteDrivers)(
	"makeSqliteBatchProjector on %s",
	(_name, open) => {
		let db: SqliteAsyncDatabase;
		let close: () => void;
		let repository: AsyncSQLiteRepository<string, Counter, CounterEvent>;

		beforeEach(async () => {
			({ db, close } = await open());

			for (const statement of makeSqliteEventStoreSchemaSql()) {
				await db.exec(statement);
			}

			await db.exec(
				"CREATE TABLE totals (id TEXT PRIMARY KEY, total INTEGER NOT NULL, events INTEGER NOT NULL);",
			);

			repository = new AsyncSQLiteRepository(db, {
				...counterConfig,
				tableName: "events",
			});
		});

		afterEach(() => close());

		const run = <A, E>(effect: Effect.Effect<A, E, SqliteAsyncDatabase>) =>
			Effect.runPromise(
				Effect.provide(effect, Layer.succeed(SqliteAsyncDatabase, db)),
			);

		const save = (id: string, version: number, ...events: CounterEvent[]) =>
			Effect.runPromise(repository.save(id, version, events, metadata));

		const readTotals = async () =>
			(
				await db.all<{ id: string; total: unknown; events: unknown }>(
					"SELECT id, total, events FROM totals ORDER BY id",
				)
			).map((row) => ({
				id: row.id,
				total: Number(row.total),
				events: Number(row.events),
			}));

		it("applies each event once, a batch at a time", async () => {
			await save("a", 0, counted("a", 1n), counted("a", 2n), counted("a", 3n));
			await save("b", 0, counted("b", 10n), counted("b", 20n));

			const result = await run(
				Effect.gen(function* () {
					const projector = yield* makeSqliteBatchProjector(totals, {
						batchSize: 2,
					});

					const first = yield* projector.catchUp;
					const again = yield* projector.catchUp;

					yield* repository.save("a", 3, [counted("a", 4n)], metadata);

					const more = yield* projector.catchUp;

					return { first, again, more, position: yield* projector.position };
				}),
			);

			expect(result).toEqual({ first: 5, again: 0, more: 1, position: 6 });
			expect(await readTotals()).toEqual([
				{ id: "a", total: 10, events: 4 },
				{ id: "b", total: 30, events: 2 },
			]);
		});

		it("applies each event once when several catch up at the same time", async () => {
			for (let i = 0; i < 6; i++) {
				await save(`c${i}`, 0, counted(`c${i}`, 1n), counted(`c${i}`, 1n));
			}

			const stepped = await run(
				Effect.gen(function* () {
					const projectors = yield* Effect.all(
						Array.from({ length: 4 }, () =>
							makeSqliteBatchProjector(totals, { batchSize: 3 }),
						),
					);

					return yield* Effect.all(
						projectors.map((projector) => projector.catchUp),
						{ concurrency: "unbounded" },
					);
				}),
			);

			// Each batch was committed by exactly one of them.
			expect(stepped.reduce((sum, n) => sum + n, 0)).toBe(12);
			expect(await readTotals()).toEqual(
				Array.from({ length: 6 }, (_, i) => ({
					id: `c${i}`,
					total: 2,
					events: 2,
				})),
			);
		});

		it("refuses a batch built from a checkpoint that has since moved", async () => {
			const checkpoints = new AsyncSQLiteProjectionCheckpoints(db);

			await db.batch([checkpoints.writeStatement("totals", 4)]);

			const stale = await db
				.batch([
					checkpoints.guardStatement("totals", 2),
					{ sql: "INSERT INTO totals (id, total, events) VALUES ('x', 1, 1)" },
					checkpoints.writeStatement("totals", 3),
				])
				.then(
					() => "committed",
					() => "refused",
				);

			const current = await db.batch([
				checkpoints.guardStatement("totals", 4),
				{ sql: "INSERT INTO totals (id, total, events) VALUES ('y', 1, 1)" },
				checkpoints.writeStatement("totals", 5),
			]);

			expect(stale).toBe("refused");
			expect(current.map((result) => result.affectedRows)).toEqual([0, 1, 1]);
			expect(await readTotals()).toEqual([{ id: "y", total: 1, events: 1 }]);
			expect(await Effect.runPromise(checkpoints.read("totals"))).toBe(5);
		});

		it("refuses a batch when the checkpoint was removed since it was read", async () => {
			const checkpoints = new AsyncSQLiteProjectionCheckpoints(db);

			expect(
				await Effect.runPromise(checkpoints.read("totals")),
			).toBeUndefined();

			await db.batch([checkpoints.writeStatement("totals", 4)]);
			await db.batch([checkpoints.removeStatement("totals")]);

			const removed = await db
				.batch([
					checkpoints.guardStatement("totals", 4),
					{ sql: "INSERT INTO totals (id, total, events) VALUES ('x', 1, 1)" },
					checkpoints.writeStatement("totals", 5),
				])
				.then(
					() => "committed",
					() => "refused",
				);

			expect(removed).toBe("refused");
			expect(await readTotals()).toEqual([]);
			expect(
				await Effect.runPromise(checkpoints.read("totals")),
			).toBeUndefined();
		});

		it("rebuilds the read model from the whole log", async () => {
			await save("a", 0, counted("a", 5n), { _tag: "Reset", id: "a" });
			await save("a", 2, counted("a", 7n));

			const result = await run(
				Effect.gen(function* () {
					const projector = yield* makeSqliteBatchProjector(totals);

					yield* projector.catchUp;
					yield* Effect.promise(() =>
						db.batch([
							{ sql: "UPDATE totals SET total = 999, events = 999" },
							{
								sql: "INSERT INTO totals (id, total, events) VALUES ('stray', 1, 1)",
							},
						]),
					);

					return yield* projector.rebuild;
				}),
			);

			expect(result).toBe(3);
			expect(await readTotals()).toEqual([{ id: "a", total: 7, events: 2 }]);
		});

		it("catch-up and rebuild skip an archived aggregate", async () => {
			await save("a", 0, counted("a", 1n), counted("a", 2n));
			await save("b", 0, counted("b", 10n));
			await run(repository.archive("a"));

			const result = await run(
				Effect.gen(function* () {
					const projector = yield* makeSqliteBatchProjector(totals);

					const caughtUp = yield* projector.catchUp;
					const rows = yield* Effect.promise(() => readTotals());
					const rebuilt = yield* projector.rebuild;
					const afterRebuild = yield* Effect.promise(() => readTotals());

					return { caughtUp, rows, rebuilt, afterRebuild };
				}),
			);

			expect(result.rows).toEqual([{ id: "b", total: 10, events: 1 }]);
			expect(result.afterRebuild).toEqual(result.rows);

			const loaded = await run(repository.load("a"));

			expect(loaded.version).toBe(2);
			expect(loaded.state.total).toBe(3n);
		});

		it("writes nothing when a handler fails, and says that handlers cannot read", async () => {
			await save("a", 0, counted("a", 1n));

			const error = await run(
				Effect.gen(function* () {
					const projector = yield* makeSqliteBatchProjector(reading);

					return yield* Effect.flip(projector.catchUp);
				}),
			);

			expect(error._tag).toBe("StorageError");
			expect(String((error as { cause?: unknown }).cause)).toContain(
				"can only write",
			);
			expect(
				await Effect.runPromise(
					new AsyncSQLiteProjectionCheckpoints(db).read("reading"),
				),
			).toBe(0);
		});
	},
);
