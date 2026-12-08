import { runEventStoreContractSuite } from "../../src/eventstore-sqlite/contract";
import { sqliteDrivers } from "../support/sqlite";

for (const [name, open] of sqliteDrivers) {
	runEventStoreContractSuite(name, () => {
		const handle = open();

		return { db: handle.asyncDb, teardown: handle.close };
	});
}
