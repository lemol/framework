import { describe, expect, it } from "bun:test";
import {
	SQLiteRepository,
	makeEventsTableSql,
} from "@lemol/framework/eventstore-sqlite";
import {
	initSqliteDb,
	makeBunSqliteDatabase,
} from "@lemol/framework/eventstore-sqlite/bun-sqlite";

describe("@lemol/framework/eventstore-sqlite", () => {
	it("exports persistence and the Bun adapter", () => {
		expect(typeof SQLiteRepository).toBe("function");
		expect(makeEventsTableSql()).toContain("CREATE TABLE");
		expect(typeof makeBunSqliteDatabase).toBe("function");
		expect(typeof initSqliteDb).toBe("function");
	});
});
