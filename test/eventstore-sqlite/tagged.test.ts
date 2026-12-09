import { Database } from "bun:sqlite";
import { describe, expect, it } from "bun:test";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { DatabaseSync } from "node:sqlite";
import type { TaggedEvent } from "@lemol/framework/core";
import {
	SQLiteRepository,
	SqliteDatabase,
	type SqliteTaggedEventStore,
	eventTagsTableName,
	makeEventTagsTableSql,
	makeEventsTableSql,
	makeSqliteTombstonesTableSql,
	makeSqliteTaggedEventStore,
	matchingGlobalSeqsSql,
} from "@lemol/framework/eventstore-sqlite";
import { makeBunSqliteDatabase } from "@lemol/framework/eventstore-sqlite/bun-sqlite";
import { makeNodeSqliteDatabase } from "@lemol/framework/eventstore-sqlite/node-sqlite";
import { Effect, Result } from "effect";
import { counted, counterConfig, metadata } from "../support/counter";
import { sqliteDrivers } from "../support/sqlite";
import {
	type SpecEvent,
	SpecEventCodec,
	runTaggedStoreSuite,
} from "../support/tagged-store-suite";

const A = (
	n: number,
	...tags: ReadonlyArray<string>
): TaggedEvent<SpecEvent> => ({ event: { _tag: "A", n }, tags });

const openTaggedStore = async (
	open: () => { db: SqliteDatabase; close: () => void },
): Promise<{
	db: SqliteDatabase;
	close: () => void;
	store: SqliteTaggedEventStore<SpecEvent>;
}> => {
	const handle = open();

	handle.db.exec(makeEventsTableSql());
	handle.db.exec(makeEventTagsTableSql());

	const store = await Effect.runPromise(
		Effect.provideService(
			makeSqliteTaggedEventStore({
				aggregateType: "Spec",
				events: SpecEventCodec,
				schemaVersion: 1,
			}),
			SqliteDatabase,
			handle.db,
		),
	);

	return { db: handle.db, close: handle.close, store };
};

for (const [name, open] of sqliteDrivers) {
	runTaggedStoreSuite(name, async () => {
		const handle = open();

		handle.db.exec(makeEventsTableSql());
		handle.db.exec(makeEventTagsTableSql());

		const store = await Effect.runPromise(
			Effect.provideService(
				makeSqliteTaggedEventStore({
					aggregateType: "Spec",
					events: SpecEventCodec,
					schemaVersion: 1,
				}),
				SqliteDatabase,
				handle.db,
			),
		);

		return { store, teardown: async () => handle.close() };
	});
}

describe("a SQLite tagged query across connections", () => {
	for (const name of ["bun:sqlite", "node:sqlite"] as const) {
		it(`holds its position at what it read on ${name}`, async () => {
			const dir = mkdtempSync(join(tmpdir(), "framework-tagged-race-"));
			const dbPath = join(dir, "race.db");

			const rawA =
				name === "bun:sqlite" ? new Database(dbPath) : new DatabaseSync(dbPath);

			const rawB =
				name === "bun:sqlite" ? new Database(dbPath) : new DatabaseSync(dbPath);

			try {
				for (const raw of [rawA, rawB]) {
					raw.exec("PRAGMA busy_timeout = 10000;");
				}

				rawA.exec("PRAGMA journal_mode = WAL;");
				rawA.exec(makeEventsTableSql());
				rawA.exec(makeEventTagsTableSql());

				const dbA =
					name === "bun:sqlite" && rawA instanceof Database
						? makeBunSqliteDatabase(rawA)
						: makeNodeSqliteDatabase(rawA as DatabaseSync);

				const dbB =
					name === "bun:sqlite" && rawB instanceof Database
						? makeBunSqliteDatabase(rawB)
						: makeNodeSqliteDatabase(rawB as DatabaseSync);

				const config = {
					aggregateType: "Spec",
					events: SpecEventCodec,
					schemaVersion: 1,
				} as const;

				const storeB = await Effect.runPromise(
					Effect.provideService(
						makeSqliteTaggedEventStore(config),
						SqliteDatabase,
						dbB,
					),
				);

				let raced = false;

				const readerDb: SqliteDatabase = {
					...dbA,
					get: (sql, ...params) => {
						const row = dbA.get(sql, ...params);

						if (!raced && sql.includes("MAX(global_seq)")) {
							raced = true;

							Effect.runSync(
								storeB.appendIf([
									{ event: { _tag: "A", n: 2 }, tags: ["user:ana"] },
								]),
							);
						}

						return row;
					},
				};

				const readerStore = await Effect.runPromise(
					Effect.provideService(
						makeSqliteTaggedEventStore(config),
						SqliteDatabase,
						readerDb,
					),
				);

				const read = await Effect.runPromise(
					readerStore.query({ items: [{ tags: ["user:ana"] }] }),
				);

				expect(read.events).toEqual([]);
				expect(read.position).toBe(0);

				const outcome = await Effect.runPromise(
					readerStore
						.appendIf([{ event: { _tag: "A", n: 1 }, tags: ["user:ana"] }], {
							failIfEventsMatch: { items: [{ tags: ["user:ana"] }] },
							after: read.position,
						})
						.pipe(
							Effect.as("success"),
							Effect.catch((error) => Effect.succeed(error._tag)),
						),
				);

				expect(outcome).toBe("AppendConditionFailed");

				const current = await Effect.runPromise(
					storeB.query({ items: [{ tags: ["user:ana"] }] }),
				);

				expect(current.events.map(({ event }) => event.n)).toEqual([2]);
			} finally {
				rawA.close();
				rawB.close();
				rmSync(dir, { recursive: true, force: true });
			}
		});
	}
});

describe("a SQLite tagged store without its tags table", () => {
	for (const [name, open] of sqliteDrivers) {
		it(`is refused on ${name}, naming the table's maker`, async () => {
			const handle = open();

			try {
				handle.db.exec(makeEventsTableSql());

				const message = await Effect.runPromise(
					Effect.provideService(
						makeSqliteTaggedEventStore({
							aggregateType: "Spec",
							events: SpecEventCodec,
							schemaVersion: 1,
						}),
						SqliteDatabase,
						handle.db,
					).pipe(
						Effect.as("made"),
						Effect.catch((error) =>
							Effect.succeed((error as { message: string }).message),
						),
					),
				);

				expect(message).toContain("events_tags");
				expect(message).toContain("makeEventTagsTableSql");
			} finally {
				handle.close();
			}
		});
	}
});

describe("two SQLite logs in one database", () => {
	for (const [name, open] of sqliteDrivers) {
		it(`keeps their tags apart on ${name}`, async () => {
			const handle = open();

			try {
				handle.db.exec(makeEventsTableSql("events"));
				handle.db.exec(makeEventsTableSql("audit"));

				// No audit_tags yet: the audit log's store is refused, naming it.
				const refused = await Effect.runPromise(
					Effect.provideService(
						makeSqliteTaggedEventStore({
							tableName: "audit",
							aggregateType: "Spec",
							events: SpecEventCodec,
							schemaVersion: 1,
						}),
						SqliteDatabase,
						handle.db,
					).pipe(
						Effect.as("made"),
						Effect.catch((error) =>
							Effect.succeed((error as { message: string }).message),
						),
					),
				);

				expect(refused).toContain("audit_tags");
				expect(refused).toContain("makeEventTagsTableSql");

				handle.db.exec(makeEventTagsTableSql("events"));
				handle.db.exec(makeEventTagsTableSql("audit"));

				const events = await Effect.runPromise(
					Effect.provideService(
						makeSqliteTaggedEventStore({
							aggregateType: "Spec",
							events: SpecEventCodec,
							schemaVersion: 1,
						}),
						SqliteDatabase,
						handle.db,
					),
				);

				const audit = await Effect.runPromise(
					Effect.provideService(
						makeSqliteTaggedEventStore({
							tableName: "audit",
							aggregateType: "Spec",
							events: SpecEventCodec,
							schemaVersion: 1,
						}),
						SqliteDatabase,
						handle.db,
					),
				);

				await Effect.runPromise(audit.appendIf([A(1, "user:ana", "user:bob")]));

				// Only the audit log wrote user:bob: the events log reads none.
				const seen = await Effect.runPromise(
					events.query({ items: [{ tags: ["user:bob"] }] }),
				);

				expect(seen.events).toEqual([]);

				// And registering user:bob over events still succeeds.
				const registered = await Effect.runPromise(
					events
						.appendIf([A(2, "user:bob")], {
							failIfEventsMatch: { items: [{ tags: ["user:bob"] }] },
						})
						.pipe(
							Effect.as("success"),
							Effect.catch((error) => Effect.succeed(error._tag)),
						),
				);

				expect(registered).toBe("success");
			} finally {
				handle.close();
			}
		});
	}
});

describe("a SQLite tagged append inside a caller's transaction", () => {
	for (const [name, open] of sqliteDrivers) {
		it(`commits with the transaction it is part of on ${name}`, async () => {
			const { db, close, store } = await openTaggedStore(open);

			try {
				db.exec("CREATE TABLE read_model (id TEXT PRIMARY KEY, name TEXT)");

				db.transaction(() =>
					Effect.runSync(
						Effect.gen(function* () {
							yield* store.appendIf([A(1, "user:ana")]);
							db.run(
								"INSERT INTO read_model (id, name) VALUES (?, ?)",
								"ana",
								"Ana",
							);
						}),
					),
				)();

				const read = await Effect.runPromise(
					store.query({ items: [{ tags: ["user:ana"] }] }),
				);

				expect(read.events.map(({ event }) => event.n)).toEqual([1]);
				expect(db.all("SELECT name FROM read_model")).toEqual([
					{ name: "Ana" },
				]);
			} finally {
				close();
			}
		});

		it(`rolls back with the transaction it is part of on ${name}`, async () => {
			const { db, close, store } = await openTaggedStore(open);

			try {
				db.exec("CREATE TABLE read_model (id TEXT PRIMARY KEY, name TEXT)");

				expect(() =>
					db.transaction(() => {
						Effect.runSync(store.appendIf([A(1, "user:ana")]));
						db.run(
							"INSERT INTO read_model (id, name) VALUES (?, ?)",
							"ana",
							"Ana",
						);

						throw new Error("abandoned");
					})(),
				).toThrow("abandoned");

				const read = await Effect.runPromise(
					store.query({ items: [{ tags: ["user:ana"] }] }),
				);

				expect(read.events).toEqual([]);
				expect(db.all("SELECT name FROM read_model")).toEqual([]);
			} finally {
				close();
			}
		});
	}
});

describe("a SQLite tagged query's parameters", () => {
	for (const [name, open] of sqliteDrivers) {
		it(`does not grow with the number of matches on ${name}`, async () => {
			const handle = open();

			try {
				handle.db.exec(makeEventsTableSql());
				handle.db.exec(makeEventTagsTableSql());

				let widest = 0;

				const counting: SqliteDatabase = {
					...handle.db,
					all: (sql, ...params) => {
						widest = Math.max(widest, params.length);

						return handle.db.all(sql, ...params);
					},
				};

				const store = await Effect.runPromise(
					Effect.provideService(
						makeSqliteTaggedEventStore({
							aggregateType: "Spec",
							events: SpecEventCodec,
							schemaVersion: 1,
						}),
						SqliteDatabase,
						counting,
					),
				);

				await Effect.runPromise(
					store.appendIf(
						Array.from({ length: 60 }, (_, index) => A(index + 1, "common")),
					),
				);

				const read = await Effect.runPromise(
					store.query({ items: [{ tags: ["common"] }] }),
				);

				expect(read.events).toHaveLength(60);
				expect(widest).toBeLessThan(10);
			} finally {
				handle.close();
			}
		});
	}
});

describe("a SQLite tagged query's plan", () => {
	for (const [name, open] of sqliteDrivers) {
		it(`starts a tagged item from the tag index on ${name}`, () => {
			const handle = open();

			try {
				handle.db.exec(makeEventsTableSql());
				handle.db.exec(makeEventTagsTableSql());

				const tags = eventTagsTableName("events");
				const matching = matchingGlobalSeqsSql(
					{ events: "events", tags },
					{ items: [{ tags: ["x"] }] },
					0,
					0,
				);

				const plan = handle.db.all(
					`EXPLAIN QUERY PLAN ${matching.sql}`,
					...matching.params,
				) as ReadonlyArray<{ detail: string }>;

				expect(plan.map(({ detail }) => detail).join("\n")).toContain(
					`${tags}_tag_seq_idx`,
				);
			} finally {
				handle.close();
			}
		});
	}
});

describe("tagged events beside a SQLite repository's", () => {
	for (const [name, open] of sqliteDrivers) {
		it(`files a tagged event as a stream of its own, and the repository's events with no tags, on ${name}`, async () => {
			const handle = open();

			try {
				handle.db.exec(makeEventsTableSql());
				handle.db.exec(makeSqliteTombstonesTableSql());
				handle.db.exec(makeEventTagsTableSql());

				const repository = new SQLiteRepository(handle.db, {
					tableName: "events",
					...counterConfig,
				});

				const store = await Effect.runPromise(
					Effect.provideService(
						makeSqliteTaggedEventStore({
							aggregateType: "Spec",
							events: SpecEventCodec,
							schemaVersion: 1,
						}),
						SqliteDatabase,
						handle.db,
					),
				);

				const saved = repository.save("c1", 0, [counted("c1", 2n)], metadata);

				if (Result.isFailure(saved)) throw saved.failure;

				await Effect.runPromise(
					store.appendIf([A(1, "x", "y")], undefined, metadata),
				);

				const rows = handle.db.all(
					"SELECT aggregate_type, aggregate_id, event_id, version, event_type FROM events ORDER BY global_seq ASC",
				) as ReadonlyArray<{
					aggregate_type: string;
					aggregate_id: string;
					event_id: string;
					version: number | bigint;
					event_type: string;
				}>;

				expect(
					rows.map((row) => ({
						aggregateType: row.aggregate_type,
						stream:
							row.aggregate_id === row.event_id ? "own" : row.aggregate_id,
						version: Number(row.version),
						eventType: row.event_type,
					})),
				).toEqual([
					{
						aggregateType: "Counter",
						stream: "c1",
						version: 1,
						eventType: "Counted",
					},
					{
						aggregateType: "Spec",
						stream: "own",
						version: 1,
						eventType: "A",
					},
				]);

				expect(
					handle.db.all(
						"SELECT CAST(global_seq AS TEXT) AS seq, tag FROM events_tags ORDER BY global_seq ASC, tag ASC",
					),
				).toEqual([
					{ seq: "2", tag: "x" },
					{ seq: "2", tag: "y" },
				]);

				const loaded = repository.load("c1");

				if (Result.isFailure(loaded)) throw loaded.failure;

				expect(loaded.success.state.total).toBe(2n);
			} finally {
				handle.close();
			}
		});
	}
});

describe("a SQLite tagged store's tag order", () => {
	for (const [name, open] of sqliteDrivers) {
		it(`returns supplementary-plane and BMP tags in one canonical order on ${name}`, async () => {
			const { close, store } = await openTaggedStore(open);

			try {
				const tags = ["\uE000", "\u{1F600}"];
				const appended = await Effect.runPromise(
					store.appendIf([{ event: { _tag: "A", n: 1 }, tags }]),
				);

				const read = await Effect.runPromise(
					store.query({ items: [{ tags: ["\uE000"] }] }),
				);

				expect(read.events).toHaveLength(1);
				expect(appended[0]?.tags).toEqual([...tags].toSorted());
				expect(read.events[0]?.tags).toEqual(appended[0]?.tags);
			} finally {
				close();
			}
		});
	}
});

describe("a SQLite tagged store's wide queries", () => {
	for (const [name, open] of sqliteDrivers) {
		it(`matches past the compound-SELECT branch limit on ${name}`, async () => {
			const { close, store } = await openTaggedStore(open);

			try {
				await Effect.runPromise(
					store.appendIf([{ event: { _tag: "A", n: 1 }, tags: ["match:yes"] }]),
				);

				const misses = Array.from(
					{ length: 500 },
					(_, index) => ({ tags: [`miss:${index}`] }) as const,
				);

				const wide = { items: [...misses, { tags: ["match:yes"] }] };

				const read = await Effect.runPromise(store.query(wide));

				expect(read.events.map(({ event }) => event.n)).toEqual([1]);

				const outcome = await Effect.runPromise(
					store
						.appendIf([{ event: { _tag: "A", n: 2 }, tags: ["other"] }], {
							failIfEventsMatch: wide,
						})
						.pipe(
							Effect.as("success"),
							Effect.catch((error) => Effect.succeed(error._tag)),
						),
				);

				expect(outcome).toBe("AppendConditionFailed");

				const current = await Effect.runPromise(
					store.query({ items: [{ tags: ["other"] }] }),
				);

				expect(current.events).toEqual([]);
			} finally {
				close();
			}
		});

		it(`reads each tag once when one event matches items in two chunks on ${name}`, async () => {
			const { close, store } = await openTaggedStore(open);

			try {
				await Effect.runPromise(
					store.appendIf([{ event: { _tag: "A", n: 1 }, tags: ["a", "b"] }]),
				);

				const misses = Array.from(
					{ length: 499 },
					(_, index) => ({ tags: [`miss:${index}`] }) as const,
				);

				const read = await Effect.runPromise(
					store.query({
						items: [{ tags: ["a"] }, ...misses, { tags: ["b"] }],
					}),
				);

				expect(read.events).toHaveLength(1);
				expect(read.events[0]?.tags).toEqual(["a", "b"]);
			} finally {
				close();
			}
		});

		it(`matches a long conjunction without nesting the expression on ${name}`, async () => {
			const { close, store } = await openTaggedStore(open);

			try {
				const tags = Array.from({ length: 1000 }, (_, index) => `tag:${index}`);

				await Effect.runPromise(
					store.appendIf([{ event: { _tag: "A", n: 1 }, tags }]),
				);

				const wanted = { items: [{ tags: tags.slice(0, 990) }] };
				const read = await Effect.runPromise(store.query(wanted));

				expect(read.events.map(({ event }) => event.n)).toEqual([1]);

				const outcome = await Effect.runPromise(
					store
						.appendIf([{ event: { _tag: "A", n: 2 }, tags: ["other"] }], {
							failIfEventsMatch: wanted,
						})
						.pipe(
							Effect.as("success"),
							Effect.catch((error) => Effect.succeed(error._tag)),
						),
				);

				expect(outcome).toBe("AppendConditionFailed");

				const current = await Effect.runPromise(
					store.query({ items: [{ tags: ["other"] }] }),
				);

				expect(current.events).toEqual([]);
			} finally {
				close();
			}
		});

		it(`misses a long conjunction on one absent tag on ${name}`, async () => {
			const { close, store } = await openTaggedStore(open);

			try {
				const tags = Array.from({ length: 1000 }, (_, index) => `tag:${index}`);

				await Effect.runPromise(
					store.appendIf([{ event: { _tag: "A", n: 1 }, tags }]),
				);

				const wanted = {
					items: [{ tags: [...tags.slice(0, 990), "tag:absent"] }],
				};

				const read = await Effect.runPromise(store.query(wanted));

				expect(read.events).toEqual([]);

				const outcome = await Effect.runPromise(
					store
						.appendIf([{ event: { _tag: "A", n: 2 }, tags: ["other"] }], {
							failIfEventsMatch: wanted,
						})
						.pipe(
							Effect.as("success"),
							Effect.catch((error) => Effect.succeed(error._tag)),
						),
				);

				expect(outcome).toBe("success");

				const current = await Effect.runPromise(
					store.query({ items: [{ tags: ["other"] }] }),
				);

				expect(current.events.map(({ event }) => event.n)).toEqual([2]);
			} finally {
				close();
			}
		});

		it(`treats a repeated tag like the single tag on ${name}`, async () => {
			const { close, store } = await openTaggedStore(open);

			try {
				await Effect.runPromise(
					store.appendIf([{ event: { _tag: "A", n: 1 }, tags: ["solo"] }]),
				);

				const wanted = { items: [{ tags: Array(1000).fill("solo") }] };
				const read = await Effect.runPromise(store.query(wanted));

				expect(read.events.map(({ event }) => event.n)).toEqual([1]);

				const outcome = await Effect.runPromise(
					store
						.appendIf([{ event: { _tag: "A", n: 2 }, tags: ["other"] }], {
							failIfEventsMatch: wanted,
						})
						.pipe(
							Effect.as("success"),
							Effect.catch((error) => Effect.succeed(error._tag)),
						),
				);

				expect(outcome).toBe("AppendConditionFailed");

				const current = await Effect.runPromise(
					store.query({ items: [{ tags: ["other"] }] }),
				);

				expect(current.events).toEqual([]);
			} finally {
				close();
			}
		});

		it(`splits a wide condition past the variable count on ${name}`, async () => {
			const { close, store } = await openTaggedStore(open);

			try {
				const matched = Array.from(
					{ length: 66 },
					(_, index) => `match:d:${index}`,
				);

				await Effect.runPromise(
					store.appendIf([{ event: { _tag: "A", n: 1 }, tags: matched }]),
				);

				const misses = Array.from({ length: 499 }, (_, index) => ({
					tags: Array.from(
						{ length: 66 },
						(_, each) => `miss:${index}:${each}`,
					),
				}));

				const wide = { items: [...misses, { tags: matched }] };
				const read = await Effect.runPromise(store.query(wide));

				expect(read.events.map(({ event }) => event.n)).toEqual([1]);

				const outcome = await Effect.runPromise(
					store
						.appendIf([{ event: { _tag: "A", n: 2 }, tags: ["other"] }], {
							failIfEventsMatch: wide,
						})
						.pipe(
							Effect.as("success"),
							Effect.catch((error) => Effect.succeed(error._tag)),
						),
				);

				expect(outcome).toBe("AppendConditionFailed");

				const current = await Effect.runPromise(
					store.query({ items: [{ tags: ["other"] }] }),
				);

				expect(current.events).toEqual([]);
			} finally {
				close();
			}
		});
	}
});
