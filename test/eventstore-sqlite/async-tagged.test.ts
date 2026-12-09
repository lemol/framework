import {
	SqliteAsyncDatabase,
	makeEventTagsTableSql,
	makeEventsTableSql,
	makeSqliteAsyncTaggedEventStore,
} from "@lemol/framework/eventstore-sqlite";
import { Effect } from "effect";
import { sqliteDrivers } from "../support/sqlite";
import {
	SpecEventCodec,
	runTaggedStoreSuite,
} from "../support/tagged-store-suite";

for (const [name, open] of sqliteDrivers) {
	runTaggedStoreSuite(`async ${name}`, async () => {
		const handle = open();

		handle.db.exec(makeEventsTableSql());
		handle.db.exec(makeEventTagsTableSql());

		const store = await Effect.runPromise(
			Effect.provideService(
				makeSqliteAsyncTaggedEventStore({
					aggregateType: "Spec",
					events: SpecEventCodec,
					schemaVersion: 1,
				}),
				SqliteAsyncDatabase,
				handle.asyncDb,
			),
		);

		return { store, teardown: async () => handle.close() };
	});
}
