import { Database } from "bun:sqlite";
import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import { makeBunSqliteAsyncDatabase } from "../../src/eventstore-sqlite/bun-sqlite";

describe("makeBunSqliteAsyncDatabase", () => {
	let raw: Database;

	beforeEach(() => {
		raw = new Database(":memory:");
		raw.exec(
			"CREATE TABLE items (id TEXT PRIMARY KEY, count INTEGER NOT NULL);",
		);
	});

	afterEach(() => {
		raw.close();
	});

	it("executes batch statements in one transaction and reports affected rows", async () => {
		const db = makeBunSqliteAsyncDatabase(raw);
		const results = await db.batch([
			{ sql: "INSERT INTO items (id, count) VALUES (?, ?)", params: ["a", 10] },
			{ sql: "INSERT INTO items (id, count) VALUES (?, ?)", params: ["b", 20] },
			{ sql: "UPDATE items SET count = count + 5 WHERE id = ?", params: ["a"] },
		]);

		expect(results).toEqual([
			{ affectedRows: 1 },
			{ affectedRows: 1 },
			{ affectedRows: 1 },
		]);

		const rows = await db.all<{ id: string; count: bigint }>(
			"SELECT id, count FROM items ORDER BY id ASC",
		);
		expect(rows).toEqual([
			{ id: "a", count: 15n },
			{ id: "b", count: 20n },
		]);
	});

	it("rolls back all batch statements when a later statement fails", async () => {
		const db = makeBunSqliteAsyncDatabase(raw);
		await expect(
			db.batch([
				{
					sql: "INSERT INTO items (id, count) VALUES (?, ?)",
					params: ["first", 1],
				},
				{
					sql: "INSERT INTO items (id, count) VALUES (?, ?)",
					params: ["second", 2],
				},
				// Duplicate primary key failure
				{
					sql: "INSERT INTO items (id, count) VALUES (?, ?)",
					params: ["first", 3],
				},
			]),
		).rejects.toThrow();

		const rows = await db.all("SELECT id FROM items");
		expect(rows).toHaveLength(0);
	});
});
