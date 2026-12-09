import {
	afterAll,
	afterEach,
	beforeEach,
	describe,
	expect,
	it,
} from "bun:test";
import { makeD1LifecycleMigrationSql } from "@lemol/framework/eventstore-d1";
import {
	AsyncSQLiteEventStoreReader,
	AsyncSQLiteRepository,
	type SqliteAsyncDatabase,
	makeEventsTableSql,
	makeSnapshotsTableSql,
	makeSqliteTombstonesTableSql,
} from "@lemol/framework/eventstore-sqlite";
import { makeSqliteLifecycleMigrationSql } from "@lemol/framework/utils-sqlite";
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
	(name, open) => {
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

		it("migrates an existing log without changing positions or checkpoints", async () => {
			await db.exec("DROP TABLE events");
			await db.exec(
				makeEventsTableSql().replace(
					"    archived INTEGER NOT NULL DEFAULT 0,\n",
					"",
				),
			);
			await db.exec(
				"CREATE TABLE projection_checkpoints (name TEXT PRIMARY KEY, global_seq INTEGER NOT NULL)",
			);
			await db.exec("INSERT INTO projection_checkpoints VALUES ('p', 1)");
			await db.exec(
				`INSERT INTO events (event_id, aggregate_type, aggregate_id, version, event_type, schema_version, payload, metadata, occurred_at) VALUES ('one', 'Counter', 'a', 1, 'Counted', 1, '{}', '{}', '2020-01-01'), ('two', 'Counter', 'b', 1, 'Counted', 1, '{}', '{}', '2020-01-01')`,
			);

			const refused = await Effect.runPromise(
				Effect.result(repository.archive("a")),
			);

			expect(refused._tag).toBe("Failure");

			if (refused._tag === "Failure") {
				expect(refused.failure._tag).toBe("LifecycleMigrationRequired");
				expect(refused.failure.message).toContain(
					"makeSqliteLifecycleMigrationSql",
				);
			}

			const before = await Effect.runPromise(
				Effect.result(
					new AsyncSQLiteEventStoreReader(db).readAll(0, 1000, true),
				),
			);

			expect(before._tag === "Failure" && before.failure._tag).toBe(
				"LifecycleMigrationRequired",
			);

			const loaded = await Effect.runPromise(
				Effect.result(repository.load("a")),
			);

			expect(loaded._tag === "Failure" && loaded.failure._tag).toBe(
				"LifecycleMigrationRequired",
			);

			expect(await db.all("PRAGMA table_info(events)")).not.toContainEqual(
				expect.objectContaining({ name: "archived" }),
			);

			const migration =
				name === "Cloudflare D1"
					? makeD1LifecycleMigrationSql()
					: makeSqliteLifecycleMigrationSql();

			await db.batch(migration.map((sql) => ({ sql })));
			await run(repository.archive("a"));
			const rows = await db.all<{ event_id: string; global_seq: number }>(
				"SELECT event_id, CAST(global_seq AS TEXT) AS global_seq FROM events ORDER BY global_seq",
			);

			const checkpoints = await db.all<{ global_seq: number }>(
				"SELECT CAST(global_seq AS TEXT) AS global_seq FROM projection_checkpoints WHERE name = 'p'",
			);

			expect(rows.map((row) => [row.event_id, String(row.global_seq)])).toEqual(
				[
					["one", "1"],
					["two", "2"],
				],
			);
			expect(String(checkpoints[0]?.global_seq)).toBe("1");
		});

		it("refuses an append when tombstoned before its batch", async () => {
			let intercepted = false;
			const racingDb: SqliteAsyncDatabase = {
				...db,
				batch: async (statements) => {
					if (
						!intercepted &&
						statements.some((statement) =>
							statement.sql.includes("INSERT INTO events\n"),
						)
					) {
						intercepted = true;
						await run(repository.tombstone("a"));
					}

					return db.batch(statements);
				},
			};

			const racing = new AsyncSQLiteRepository(racingDb, {
				...counterConfig,
				tableName: "events",
			});

			const result = await Effect.runPromise(
				Effect.result(racing.save("a", 0, [counted("a", 1n)], metadata)),
			);

			expect(intercepted).toBe(true);
			expect(result._tag).toBe("Failure");

			if (result._tag === "Failure") {
				expect(result.failure._tag).toBe("StreamDeleted");
			}

			expect(
				await db.all("SELECT * FROM events WHERE aggregate_id = ?", "a"),
			).toHaveLength(0);
		});

		it("does not recreate a snapshot when tombstoned during load", async () => {
			await run(repository.save("a", 0, [counted("a", 1n)], metadata));

			const originalBatch = db.batch.bind(db);
			let intercepted = false;
			const racingDb: SqliteAsyncDatabase = {
				...db,
				batch: async (statements) => {
					if (
						!intercepted &&
						statements.some((statement) =>
							statement.sql.includes(
								"INSERT OR REPLACE INTO counter_snapshots",
							),
						)
					) {
						intercepted = true;
						await run(repository.tombstone("a"));
					}

					return originalBatch(statements);
				},
			};

			const racing = new AsyncSQLiteRepository(racingDb, {
				...counterConfig,
				tableName: "events",
				snapshots: {
					tableName: "counter_snapshots",
					codec: CounterSnapshot,
					schemaVersion: 1,
					every: 1,
				},
			});

			await Effect.runPromise(Effect.result(racing.load("a")));
			expect(intercepted).toBe(true);
			expect(
				await db.all(
					"SELECT * FROM counter_snapshots WHERE aggregate_id = ?",
					"a",
				),
			).toHaveLength(0);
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
