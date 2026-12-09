import {
	afterAll,
	afterEach,
	beforeEach,
	describe,
	expect,
	it,
} from "bun:test";
import {
	AsyncSQLiteEventStoreReader,
	AsyncSQLiteRepository,
	type SqliteAsyncDatabase,
	makeEventsTableSql,
	makeSnapshotsTableSql,
	makeSqliteTombstonesTableSql,
} from "@lemol/framework/eventstore-sqlite";
import { Effect } from "effect";
import {
	type Counter,
	type CounterEvent,
	CounterSnapshot,
	counted,
	counterConfig,
	metadata,
} from "../support/counter";
import { asyncSqliteDrivers, closeD1 } from "../support/sqlite";

afterAll(() => closeD1());

describe.each(asyncSqliteDrivers)(
	"SQLite async lifecycle on %s",
	(_name, open) => {
		let db: SqliteAsyncDatabase;
		let close: () => void;
		let repository: AsyncSQLiteRepository<string, Counter, CounterEvent>;

		beforeEach(async () => {
			({ db, close } = await open());
			await db.exec(makeEventsTableSql());
			await db.exec(makeSqliteTombstonesTableSql());
			await db.exec(makeSnapshotsTableSql("counter_snapshots"));
			repository = new AsyncSQLiteRepository<string, Counter, CounterEvent>(
				db,
				{
					...counterConfig,
					tableName: "events",
					snapshots: {
						tableName: "counter_snapshots",
						codec: CounterSnapshot,
						schemaVersion: 1,
						every: 1,
					},
				},
			);
		});

		afterEach(() => close());

		const run = <A, E>(effect: Effect.Effect<A, E, never>) =>
			Effect.runPromise(effect as Effect.Effect<A, E>);

		it("archive keeps load working while readers skip the aggregate", async () => {
			await run(
				repository.save("a", 0, [counted("a", 1n), counted("a", 2n)], metadata),
			);
			await run(repository.save("b", 0, [counted("b", 10n)], metadata));
			await run(repository.archive("a"));

			const loaded = await run(repository.load("a"));

			expect(loaded.version).toBe(2);
			expect(loaded.state.total).toBe(3n);

			const reader = new AsyncSQLiteEventStoreReader(db);
			const live = await run(reader.readAll(0));

			expect(live.map((event) => event.aggregateId)).toEqual(["b"]);

			const all = await run(reader.readAll(0, 1000, true));

			expect(all.map((event) => event.aggregateId)).toEqual(["a", "a", "b"]);
		});

		it("tombstone deletes events and snapshot, refuses load and append", async () => {
			await run(
				repository.save("a", 0, [counted("a", 1n), counted("a", 2n)], metadata),
			);
			await run(repository.save("b", 0, [counted("b", 10n)], metadata));
			await run(repository.load("a"));
			await run(repository.tombstone("a"));

			const loaded = await Effect.runPromise(
				Effect.result(repository.load("a")),
			);

			expect(loaded._tag).toBe("Failure");

			if (loaded._tag === "Failure") {
				expect(loaded.failure._tag).toBe("StreamDeleted");
			}

			const refused = await Effect.runPromise(
				Effect.result(repository.save("a", 2, [counted("a", 99n)], metadata)),
			);

			expect(refused._tag).toBe("Failure");

			if (refused._tag === "Failure") {
				expect(refused.failure._tag).toBe("StreamDeleted");
			}

			const snapshots = await db.all<{ aggregate_id: string }>(
				"SELECT aggregate_id FROM counter_snapshots WHERE aggregate_id = ?",
				"a",
			);

			expect(snapshots).toHaveLength(0);

			const other = await run(repository.load("b"));

			expect(other.version).toBe(1);
			expect(other.state.total).toBe(10n);
		});
	},
);
