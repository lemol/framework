import { Database } from "bun:sqlite";
import { describe, expect, it } from "bun:test";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { DatabaseSync } from "node:sqlite";
import {
	SqliteDatabase,
	makeEventTagsTableSql,
	makeEventsTableSql,
	makeSqliteTaggedEventStore,
} from "@lemol/framework/eventstore-sqlite";
import { makeBunSqliteDatabase } from "@lemol/framework/eventstore-sqlite/bun-sqlite";
import { makeNodeSqliteDatabase } from "@lemol/framework/eventstore-sqlite/node-sqlite";
import { Effect } from "effect";
import { sqliteDrivers } from "../support/sqlite";
import {
	SpecEventCodec,
	runTaggedStoreSuite,
} from "../support/tagged-store-suite";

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
					all: (sql, ...params) => {
						const rows = dbA.all(sql, ...params);

						if (!raced) {
							raced = true;

							Effect.runSync(
								storeB.appendIf([
									{ event: { _tag: "A", n: 2 }, tags: ["user:ana"] },
								]),
							);
						}

						return rows;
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

				expect(message).toContain("event_tags");
				expect(message).toContain("makeEventTagsTableSql");
			} finally {
				handle.close();
			}
		});
	}
});
