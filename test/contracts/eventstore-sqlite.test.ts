import { describe, expect, it } from "bun:test";
import {
	AsyncSQLiteRepository,
	SQLiteRepository,
	SqliteAsyncDatabase,
	makeAsyncSQLiteRepository,
	makeCheckpointStatement,
	makeEventsTableSql,
} from "@lemol/framework/eventstore-sqlite";
import {
	initSqliteDb,
	makeBunSqliteAsyncDatabase,
	makeBunSqliteDatabase,
} from "@lemol/framework/eventstore-sqlite/bun-sqlite";
import { runEventStoreContractSuite } from "@lemol/framework/eventstore-sqlite/contract";

describe("@lemol/framework/eventstore-sqlite", () => {
	it("exports persistence and the Bun adapter", () => {
		expect(typeof SQLiteRepository).toBe("function");
		expect(typeof AsyncSQLiteRepository).toBe("function");
		expect(typeof makeAsyncSQLiteRepository).toBe("function");
		expect(typeof makeCheckpointStatement).toBe("function");
		expect(typeof SqliteAsyncDatabase).toBe("function");
		expect(makeEventsTableSql()).toContain("CREATE TABLE");
		expect(typeof makeBunSqliteDatabase).toBe("function");
		expect(typeof makeBunSqliteAsyncDatabase).toBe("function");
		expect(typeof initSqliteDb).toBe("function");
		expect(typeof runEventStoreContractSuite).toBe("function");
	});
});
