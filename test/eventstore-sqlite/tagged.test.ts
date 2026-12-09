import { describe, expect, it } from "bun:test";
import {
	SqliteDatabase,
	makeEventTagsTableSql,
	makeEventsTableSql,
	makeSqliteTaggedEventStore,
} from "@lemol/framework/eventstore-sqlite";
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
