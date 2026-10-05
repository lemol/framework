import { Database } from "bun:sqlite";
import { makeBunSqliteAsyncDatabase } from "../../src/eventstore-sqlite/bun-sqlite";
import { runEventStoreContractSuite } from "../../src/eventstore-sqlite/contract";

runEventStoreContractSuite("bun:sqlite", () => {
	const raw = new Database(":memory:");

	return {
		db: makeBunSqliteAsyncDatabase(raw),
		teardown: () => {
			raw.close();
		},
	};
});
