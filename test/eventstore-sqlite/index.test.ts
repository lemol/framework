import { Database } from "bun:sqlite";
import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import type { EventMetadata, UpcasterRegistry } from "@lemol/framework/core";
import { Result, Schema } from "effect";
import {
	SQLiteEventStoreReader,
	SQLiteProjectionCheckpoints,
	SQLiteRepository,
	type SqliteDatabase,
	makeCheckpointStatement,
	makeEventsTableSql,
	makeSqliteTombstonesTableSql,
	makeProjectionCheckpointsTableSql,
	makeSnapshotsTableSql,
	toSafeInteger,
	upcast,
} from "../../src/eventstore-sqlite";
import { makeBunSqliteDatabase } from "../../src/eventstore-sqlite/bun-sqlite";

const Counted = Schema.TaggedStruct("Counted", {
	id: Schema.String,
	amount: Schema.BigInt,
	at: Schema.Date,
	note: Schema.optional(Schema.String),
});

const TestEvent = Schema.Union([Counted]);
type TestEvent = Schema.Schema.Type<typeof TestEvent>;
const TestEventCodec: Schema.Codec<TestEvent, Schema.Json> =
	Schema.toCodecJson(TestEvent);

interface Counter {
	readonly id: string;
	readonly total: bigint;
	readonly notes: ReadonlyArray<string>;
}

const CounterSnapshot: Schema.Codec<Counter, Schema.Json> = Schema.toCodecJson(
	Schema.Struct({
		id: Schema.String,
		total: Schema.BigInt,
		notes: Schema.Array(Schema.String),
	}),
);

const evolve = (state: Counter, event: TestEvent): Counter => ({
	...state,
	total: state.total + event.amount,
	notes: event.note ? [...state.notes, event.note] : state.notes,
});

const initial = (id: string): Counter => ({ id, total: 0n, notes: [] });

const metadata: EventMetadata = {
	correlationId: "corr-1",
	causationId: "Increment",
	actor: "tester",
};

const counted = (amount: bigint, note?: string): TestEvent =>
	Schema.decodeUnknownSync(TestEvent)({
		_tag: "Counted",
		id: "c1",
		amount,
		at: new Date("2026-01-01T00:00:00.000Z"),
		...(note === undefined ? {} : { note }),
	});

describe("SQLiteRepository", () => {
	let raw: Database;
	let db: SqliteDatabase;

	const makeRepo = (snapshotEvery?: number) =>
		new SQLiteRepository<string, Counter, TestEvent>(db, {
			tableName: "events",
			aggregateType: "Counter",
			events: TestEventCodec,
			schemaVersion: 1,
			evolve,
			initial,
			...(snapshotEvery === undefined
				? {}
				: {
						snapshots: {
							tableName: "counter_snapshots",
							codec: CounterSnapshot,
							schemaVersion: 1,
							every: snapshotEvery,
						},
					}),
		});

	beforeEach(() => {
		raw = new Database(":memory:");
		raw.exec(makeEventsTableSql());
		raw.exec(makeSqliteTombstonesTableSql());
		raw.exec(makeSnapshotsTableSql("counter_snapshots"));
		raw.exec(makeProjectionCheckpointsTableSql());
		db = makeBunSqliteDatabase(raw);
	});

	afterEach(() => {
		raw.close();
	});

	it("round-trips bigint and Date through the persisted payload", () => {
		const repo = makeRepo();

		Result.getOrThrow(
			repo.save(
				"c1",
				0,
				[counted(9007199254740993n, "2024-01-02T03:04:05Z")],
				metadata,
			),
		);

		const loaded = Result.getOrThrow(repo.load("c1"));

		expect(loaded.version).toBe(1);
		expect(loaded.state.total).toBe(9007199254740993n);
		expect(loaded.state.notes).toEqual(["2024-01-02T03:04:05Z"]);
	});

	it("stamps event_id, schema_version and metadata on every row", () => {
		const repo = makeRepo();

		Result.getOrThrow(repo.save("c1", 0, [counted(1n), counted(2n)], metadata));

		const rows = raw
			.query(
				"SELECT event_id, schema_version, metadata, event_type, version FROM events ORDER BY global_seq",
			)
			.all() as Array<{
			event_id: string;
			schema_version: number;
			metadata: string;
			event_type: string;
			version: number;
		}>;

		expect(rows).toHaveLength(2);
		expect(new Set(rows.map((r) => r.event_id)).size).toBe(2);
		expect(rows.every((r) => r.schema_version === 1)).toBe(true);
		expect(rows.map((r) => r.version)).toEqual([1, 2]);
		expect(JSON.parse(rows[0]?.metadata ?? "{}")).toEqual(metadata);
	});

	it("reports a stale writer as ConcurrencyConflict, not a prose message", () => {
		const repo = makeRepo();

		Result.getOrThrow(repo.save("c1", 0, [counted(1n)], metadata));

		const stale = repo.save("c1", 0, [counted(5n)], metadata);

		expect(Result.isFailure(stale)).toBe(true);

		if (Result.isFailure(stale)) {
			expect(stale.failure._tag).toBe("ConcurrencyConflict");

			if (stale.failure._tag === "ConcurrencyConflict") {
				expect(stale.failure.aggregateId).toBe("c1");
				expect(stale.failure.expectedVersion).toBe(0);
			}
		}
	});

	it("classifies save unique constraint errors as ConcurrencyConflict using uniqueConstraintOf rules", () => {
		const repo = makeRepo();
		const event = counted(1n);

		// First save at version 0 -> increments to version 1
		const first = repo.save("c-concurrency", 0, [event], metadata);

		expect(Result.isSuccess(first)).toBe(true);

		// Concurrent save also attempting expectedVersion 0 -> version collision (1)
		const second = repo.save("c-concurrency", 0, [event], metadata);

		expect(Result.isFailure(second)).toBe(true);

		if (Result.isFailure(second)) {
			expect(second.failure._tag).toBe("ConcurrencyConflict");
		}
	});

	it("orders events across aggregate types by global_seq", () => {
		const repo = makeRepo();

		Result.getOrThrow(repo.save("c1", 0, [counted(1n)], metadata));
		Result.getOrThrow(repo.save("c2", 0, [counted(2n)], metadata));
		Result.getOrThrow(repo.save("c1", 1, [counted(3n)], metadata));

		const reader = new SQLiteEventStoreReader(db);
		const all = Result.getOrThrow(reader.readAll(0));

		expect(all.map((e) => `${e.aggregateId}@${e.version}`)).toEqual([
			"c1@1",
			"c2@1",
			"c1@2",
		]);
		expect(all.map((e) => e.globalSeq)).toEqual([1, 2, 3]);
		expect(Result.getOrThrow(reader.latestGlobalSeq())).toBe(3);

		const after = Result.getOrThrow(reader.readAll(2));

		expect(after.map((e) => e.globalSeq)).toEqual([3]);
	});

	it("rolls back and preserves the typed failure", () => {
		const repo = makeRepo();

		const failed = repo.transaction<string, { _tag: "Nope" }>(() => {
			Result.getOrThrow(repo.save("c1", 0, [counted(1n)], metadata));

			return Result.fail({ _tag: "Nope" as const });
		});

		expect(Result.isFailure(failed)).toBe(true);

		if (Result.isFailure(failed)) expect(failed.failure._tag).toBe("Nope");

		expect(
			(raw.query("SELECT COUNT(*) AS n FROM events").get() as { n: number }).n,
		).toBe(0);
	});

	it("commits when the body succeeds", () => {
		const repo = makeRepo();
		const ok = repo.transaction<string, never>(() => {
			Result.getOrThrow(repo.save("c1", 0, [counted(4n)], metadata));

			return Result.succeed("done");
		});

		expect(Result.getOrThrow(ok)).toBe("done");
		expect(Result.getOrThrow(repo.load("c1")).state.total).toBe(4n);
	});

	it("snapshots once a load crosses the threshold and reuses it", () => {
		const repo = makeRepo(3);

		Result.getOrThrow(
			repo.save("c1", 0, [counted(1n), counted(2n), counted(3n)], metadata),
		);

		const first = Result.getOrThrow(repo.load("c1"));

		expect(first.state.total).toBe(6n);

		const snapshots = raw
			.query("SELECT version, schema_version FROM counter_snapshots")
			.all() as Array<{ version: number; schema_version: number }>;

		expect(snapshots).toEqual([{ version: 3, schema_version: 1 }]);

		// A later load starts from the snapshot and replays only what follows.
		Result.getOrThrow(repo.save("c1", 3, [counted(10n)], metadata));
		const second = Result.getOrThrow(repo.load("c1"));

		expect(second.version).toBe(4);
		expect(second.state.total).toBe(16n);
	});

	it("discards a snapshot written under a different schema version", () => {
		const repo = makeRepo(1);

		Result.getOrThrow(repo.save("c1", 0, [counted(7n)], metadata));
		Result.getOrThrow(repo.load("c1"));

		raw.exec("UPDATE counter_snapshots SET schema_version = 99");
		const reloaded = Result.getOrThrow(repo.load("c1"));

		expect(reloaded.state.total).toBe(7n);
		expect(reloaded.version).toBe(1);
	});

	it("fails to load when a payload no longer matches the schema", () => {
		const repo = makeRepo();

		Result.getOrThrow(repo.save("c1", 0, [counted(1n)], metadata));
		raw.exec(`UPDATE events SET payload = '{"_tag":"Counted","id":"c1"}'`);

		const loaded = repo.load("c1");

		expect(Result.isFailure(loaded)).toBe(true);

		if (Result.isFailure(loaded)) {
			expect(loaded.failure._tag).toBe("SerializationError");
		}
	});

	describe("transaction", () => {
		beforeEach(() => {
			raw.exec(
				"CREATE TABLE widget (id TEXT PRIMARY KEY, name TEXT NOT NULL UNIQUE)",
			);
		});

		it("reports a unique violation as a ConstraintViolation naming the constraint", () => {
			const repo = makeRepo();

			db.run("INSERT INTO widget (id, name) VALUES (?, ?)", "1", "taken");

			const result = repo.transaction(() => {
				db.run("INSERT INTO widget (id, name) VALUES (?, ?)", "2", "taken");

				return Result.succeed("unreachable");
			});

			expect(Result.isFailure(result)).toBe(true);

			if (Result.isFailure(result)) {
				expect(result.failure._tag).toBe("ConstraintViolation");

				if (result.failure._tag === "ConstraintViolation") {
					expect(result.failure.constraint).toBe("widget.name");
				}
			}
		});

		it("still reports an unrelated failure as a StorageError", () => {
			const repo = makeRepo();

			const result = repo.transaction(() => {
				db.run("INSERT INTO nonexistent_table (id) VALUES (?)", "1");

				return Result.succeed("unreachable");
			});

			expect(Result.isFailure(result)).toBe(true);

			if (Result.isFailure(result)) {
				expect((result.failure as { _tag: string })._tag).toBe("StorageError");
			}
		});

		// The message text alone is not sufficient evidence of a unique violation:
		// any error that happens to mention "UNIQUE constraint failed" must still
		// land as a StorageError unless bun:sqlite's own error code confirms it.
		it("still reports a StorageError when only the message mentions a unique constraint, wrong code", () => {
			const repo = makeRepo();

			const result = repo.transaction(() => {
				throw Object.assign(
					new Error("UNIQUE constraint failed: something.somewhere"),
					{ code: "SQLITE_ERROR" },
				);
			});

			expect(Result.isFailure(result)).toBe(true);

			if (Result.isFailure(result)) {
				expect((result.failure as { _tag: string })._tag).toBe("StorageError");
			}
		});

		it("still reports a StorageError when only the message mentions a unique constraint, missing code", () => {
			const repo = makeRepo();

			const result = repo.transaction(() => {
				throw new Error("UNIQUE constraint failed: something.somewhere");
			});

			expect(Result.isFailure(result)).toBe(true);

			if (Result.isFailure(result)) {
				expect((result.failure as { _tag: string })._tag).toBe("StorageError");
			}
		});

		it("rolls back, leaving no row behind", () => {
			const repo = makeRepo();

			db.run("INSERT INTO widget (id, name) VALUES (?, ?)", "1", "taken");

			repo.transaction(() => {
				db.run("INSERT INTO widget (id, name) VALUES (?, ?)", "2", "fresh");
				db.run("INSERT INTO widget (id, name) VALUES (?, ?)", "3", "taken");

				return Result.succeed("unreachable");
			});

			const rows = db.all("SELECT id FROM widget") as ReadonlyArray<{
				id: string;
			}>;

			expect(rows).toHaveLength(1);
		});
	});
});

describe("upcast", () => {
	const registry: UpcasterRegistry = {
		Counted: {
			1: (payload) => ({
				...(payload as Record<string, Schema.Json>),
				note: "added in v2",
			}),
			2: (payload) => ({
				...(payload as Record<string, Schema.Json>),
				amount: "99",
			}),
		},
	};

	it("is a no-op when the stored version is current", () => {
		const payload = { _tag: "Counted", id: "c1" };

		expect(Result.getOrThrow(upcast(registry, "Counted", 3, 3, payload))).toBe(
			payload,
		);
	});

	it("walks every step from the stored version to the current one", () => {
		const upgraded = Result.getOrThrow(
			upcast(registry, "Counted", 1, 3, { _tag: "Counted", id: "c1" }),
		);

		expect(upgraded).toEqual({
			_tag: "Counted",
			id: "c1",
			note: "added in v2",
			amount: "99",
		});
	});

	it("fails loudly on a missing step rather than passing a stale shape through", () => {
		const gap = upcast({}, "Counted", 1, 2, { _tag: "Counted" });

		expect(Result.isFailure(gap)).toBe(true);

		if (Result.isFailure(gap)) {
			expect(gap.failure._tag).toBe("SerializationError");
			expect(gap.failure.message).toContain("No upcaster registered");
		}
	});

	it("fails when an event was written by a newer schema version", () => {
		const ahead = upcast(registry, "Counted", 5, 3, { _tag: "Counted" });

		expect(Result.isFailure(ahead)).toBe(true);

		if (Result.isFailure(ahead)) {
			expect(ahead.failure.message).toContain("newer than the supported");
		}
	});
});

describe("SQLiteProjectionCheckpoints", () => {
	it("tells a missing checkpoint from zero, upserts on write, and removes it", () => {
		const raw = new Database(":memory:");

		raw.exec(makeProjectionCheckpointsTableSql());
		const checkpoints = new SQLiteProjectionCheckpoints(
			makeBunSqliteDatabase(raw),
		);

		expect(Result.getOrThrow(checkpoints.read("ledger"))).toBeUndefined();
		Result.getOrThrow(checkpoints.ensure("ledger"));
		expect(Result.getOrThrow(checkpoints.read("ledger"))).toBe(0);
		Result.getOrThrow(checkpoints.write("ledger", 12));
		Result.getOrThrow(checkpoints.ensure("ledger"));
		expect(Result.getOrThrow(checkpoints.read("ledger"))).toBe(12);
		Result.getOrThrow(checkpoints.write("ledger", 30));
		expect(Result.getOrThrow(checkpoints.read("ledger"))).toBe(30);
		Result.getOrThrow(checkpoints.remove("ledger"));
		expect(Result.getOrThrow(checkpoints.read("ledger"))).toBeUndefined();
		raw.close();
	});
});

describe("occurredAt", () => {
	it("uses the configured accessor rather than guessing at field names", () => {
		const raw = new Database(":memory:");

		raw.exec(makeEventsTableSql("events"));
		raw.exec(makeSqliteTombstonesTableSql("events"));
		const db = makeBunSqliteDatabase(raw);

		const At = Schema.TaggedStruct("Ticked", { at: Schema.Date });
		const stamped = new Date("2026-01-02T03:04:05.000Z");

		const repo = new SQLiteRepository<
			string,
			ReadonlyArray<unknown>,
			Schema.Schema.Type<typeof At>
		>(db, {
			tableName: "events",
			aggregateType: "Thing",
			events: Schema.toCodecJson(At),
			schemaVersion: 1,
			evolve: (state, event) => [...state, event],
			initial: () => [],
			occurredAt: (event) => event.at,
		});

		const saved = repo.save("thing-1", 0, [{ _tag: "Ticked", at: stamped }], {
			correlationId: "c",
			causationId: null,
			actor: null,
		});

		expect(Result.isSuccess(saved)).toBe(true);

		const row = raw.prepare("SELECT occurred_at FROM events").get() as {
			occurred_at: string;
		};

		expect(row.occurred_at).toBe("2026-01-02T03:04:05.000Z");
		raw.close();
	});

	it("still falls back to the field-name scan when no accessor is given", () => {
		const raw = new Database(":memory:");

		raw.exec(makeEventsTableSql("events"));
		raw.exec(makeSqliteTombstonesTableSql("events"));
		const db = makeBunSqliteDatabase(raw);

		const Opened = Schema.TaggedStruct("Opened", { openedAt: Schema.Date });
		const opened = new Date("2026-02-03T04:05:06.000Z");

		const repo = new SQLiteRepository<
			string,
			ReadonlyArray<unknown>,
			Schema.Schema.Type<typeof Opened>
		>(db, {
			tableName: "events",
			aggregateType: "Thing",
			events: Schema.toCodecJson(Opened),
			schemaVersion: 1,
			evolve: (state, event) => [...state, event],
			initial: () => [],
		});

		repo.save("thing-1", 0, [{ _tag: "Opened", openedAt: opened }], {
			correlationId: "c",
			causationId: null,
			actor: null,
		});

		const row = raw.prepare("SELECT occurred_at FROM events").get() as {
			occurred_at: string;
		};

		expect(row.occurred_at).toBe("2026-02-03T04:05:06.000Z");
		raw.close();
	});
});

describe("toSafeInteger", () => {
	it("parses safe integers from string, number and bigint", () => {
		expect(toSafeInteger(0, "test")).toBe(0);
		expect(toSafeInteger("42", "test")).toBe(42);
		expect(toSafeInteger(9007199254740991n, "test")).toBe(9007199254740991);
	});

	it("throws on integers exceeding safe integer range rather than rounding", () => {
		expect(() => toSafeInteger("9007199254740993", "global_seq")).toThrow(
			/Integer overflow on global_seq: 9007199254740993 exceeds safe integer range/,
		);
		expect(() => toSafeInteger(9007199254740993n, "version")).toThrow(
			/Integer overflow on version: 9007199254740993 exceeds safe integer range/,
		);
	});
});

describe("makeCheckpointStatement", () => {
	it("generates self-contained C1 checkpoint upsert statement", () => {
		const stmt = makeCheckpointStatement("ledger");

		expect(stmt.sql).toContain(
			"INSERT INTO projection_checkpoints (name, global_seq)",
		);
		expect(stmt.sql).toContain("COALESCE(MAX(global_seq), 0)");
		expect(stmt.params).toEqual(["ledger"]);
	});
});
