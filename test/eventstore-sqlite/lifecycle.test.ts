import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import {
	SQLiteEventStoreReader,
	SQLiteProjectionCheckpoints,
	SQLiteRepository,
	makeEventsTableSql,
	makeSqliteLifecycleMigrationSql,
	makeProjectionCheckpointsTableSql,
	makeSnapshotsTableSql,
	makeSqliteTombstonesTableSql,
	tombstonesTableName,
} from "@lemol/framework/eventstore-sqlite";
import type { SqliteDatabase } from "@lemol/framework/eventstore-sqlite";
import { Result } from "effect";
import {
	type Counter,
	type CounterEvent,
	CounterSnapshot,
	counted,
	counterConfig,
	metadata,
} from "../support/counter";
import { type SqliteHandle, sqliteDrivers } from "../support/sqlite";

const withSchema = (db: SqliteDatabase) => {
	db.exec(makeEventsTableSql());
	db.exec(makeSqliteTombstonesTableSql());
	db.exec(makeSnapshotsTableSql("counter_snapshots"));
	db.exec(makeProjectionCheckpointsTableSql());
};

describe.each(sqliteDrivers)("SQLite lifecycle on %s", (_name, open) => {
	let handle: SqliteHandle;
	let repository: SQLiteRepository<string, Counter, CounterEvent>;

	beforeEach(() => {
		handle = open();
		withSchema(handle.db);
		repository = new SQLiteRepository<string, Counter, CounterEvent>(
			handle.db,
			{
				...counterConfig,
				tableName: "events",
			},
		);
	});

	afterEach(() => handle.close());

	it("requires and applies the one-time lifecycle migration", () => {
		handle.db.exec("DROP TABLE events");
		handle.db.exec("DROP TABLE events_tombstones");
		handle.db.exec(
			makeEventsTableSql().replace(
				"    archived INTEGER NOT NULL DEFAULT 0,\n",
				"",
			),
		);
		handle.db.exec("INSERT INTO projection_checkpoints VALUES ('sub', 1)");
		handle.db.exec(
			`INSERT INTO events (event_id, aggregate_type, aggregate_id, version, event_type, schema_version, payload, metadata, occurred_at) VALUES ('one', 'Counter', 'a', 1, 'Counted', 1, '{}', '{}', '2020-01-01'), ('two', 'Counter', 'b', 1, 'Counted', 1, '{}', '{}', '2020-01-01')`,
		);

		const refused = repository.load("a");

		expect(Result.isFailure(refused) && refused.failure._tag).toBe(
			"LifecycleMigrationRequired",
		);

		for (const sql of makeSqliteLifecycleMigrationSql()) handle.db.exec(sql);

		Result.getOrThrow(repository.archive("a"));
		const rows = handle.db.all(
			"SELECT event_id, CAST(global_seq AS TEXT) AS seq FROM events ORDER BY global_seq",
		);

		expect(rows).toEqual([
			{ event_id: "one", seq: "1" },
			{ event_id: "two", seq: "2" },
		]);
		expect(
			Result.getOrThrow(new SQLiteProjectionCheckpoints(handle.db).read("sub")),
		).toBe(1);
	});

	it("archive keeps load working while readers skip the aggregate", () => {
		Result.getOrThrow(
			repository.save("a", 0, [counted("a", 1n), counted("a", 2n)], metadata),
		);
		Result.getOrThrow(repository.save("b", 0, [counted("b", 10n)], metadata));

		Result.getOrThrow(repository.archive("a"));

		const loaded = Result.getOrThrow(repository.load("a"));

		expect(loaded.version).toBe(2);
		expect(loaded.state.total).toBe(3n);

		const reader = new SQLiteEventStoreReader(handle.db);
		const live = Result.getOrThrow(reader.readAll(0));

		expect(live.map((event) => event.aggregateId)).toEqual(["b"]);

		const all = Result.getOrThrow(reader.readAll(0, 1000, true));

		expect(all.map((event) => event.aggregateId)).toEqual(["a", "a", "b"]);

		// The log's order and horizon survive the operation.
		expect(Result.getOrThrow(reader.latestGlobalSeq())).toBe(3);
	});

	it("archive leaves checkpoints alone", () => {
		Result.getOrThrow(repository.save("a", 0, [counted("a", 1n)], metadata));

		const checkpoints = new SQLiteProjectionCheckpoints(handle.db);

		Result.getOrThrow(checkpoints.write("sub", 1));
		Result.getOrThrow(repository.archive("a"));

		expect(Result.getOrThrow(checkpoints.read("sub"))).toBe(1);
	});

	it("tombstone deletes events and snapshot, refuses load and append, spares others", () => {
		const snapshotting = new SQLiteRepository<string, Counter, CounterEvent>(
			handle.db,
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

		Result.getOrThrow(
			snapshotting.save("a", 0, [counted("a", 1n), counted("a", 2n)], metadata),
		);
		Result.getOrThrow(snapshotting.save("b", 0, [counted("b", 10n)], metadata));
		Result.getOrThrow(snapshotting.load("a"));

		expect(
			handle.db.all("SELECT aggregate_id FROM counter_snapshots"),
		).not.toHaveLength(0);

		Result.getOrThrow(snapshotting.tombstone("a"));

		const loaded = snapshotting.load("a");

		expect(Result.isFailure(loaded)).toBe(true);

		if (Result.isFailure(loaded)) {
			expect(loaded.failure._tag).toBe("StreamDeleted");

			if (loaded.failure._tag === "StreamDeleted") {
				expect(loaded.failure.aggregateId).toBe("a");
			}
		}

		const refused = snapshotting.save("a", 2, [counted("a", 99n)], metadata);

		expect(Result.isFailure(refused)).toBe(true);

		if (Result.isFailure(refused)) {
			expect(refused.failure._tag).toBe("StreamDeleted");
		}

		expect(
			handle.db.all(
				"SELECT aggregate_id FROM counter_snapshots WHERE aggregate_id = ?",
				"a",
			),
		).toHaveLength(0);

		// A marker row keeps the id reserved.
		expect(
			handle.db.all(
				`SELECT aggregate_id FROM ${tombstonesTableName("events")} WHERE aggregate_id = ?`,
				"a",
			),
		).toHaveLength(1);

		// Other aggregates are untouched.
		const other = Result.getOrThrow(snapshotting.load("b"));

		expect(other.version).toBe(1);
		expect(other.state.total).toBe(10n);

		const reader = new SQLiteEventStoreReader(handle.db);
		const live = Result.getOrThrow(reader.readAll(0));

		expect(live.map((event) => event.aggregateId)).toEqual(["b"]);
		expect(Result.getOrThrow(reader.latestGlobalSeq())).toBe(3);
	});

	it("tombstone of a tombstoned id succeeds, archive of one fails", () => {
		Result.getOrThrow(repository.save("a", 0, [counted("a", 1n)], metadata));
		Result.getOrThrow(repository.tombstone("a"));
		Result.getOrThrow(repository.tombstone("a"));

		const archived = repository.archive("a");

		expect(Result.isFailure(archived)).toBe(true);
	});
});
