import { describe, expect, it } from "bun:test";
import { makeEventTagsTableSql } from "@lemol/framework/eventstore-sqlite";
import { sqliteDrivers } from "../support/sqlite";

describe("SQLite event tags schema", () => {
	for (const [name, open] of sqliteDrivers) {
		it(`stores each event tag once on ${name}`, () => {
			const { db, close } = open();

			try {
				db.exec(makeEventTagsTableSql());
				db.run(
					"INSERT INTO event_tags (global_seq, tag) VALUES (?, ?)",
					1,
					"x",
				);
				expect(() =>
					db.run(
						"INSERT INTO event_tags (global_seq, tag) VALUES (?, ?)",
						1,
						"x",
					),
				).toThrow();
				expect(
					db.all("SELECT tag FROM event_tags WHERE global_seq = ?", 1),
				).toEqual([{ tag: "x" }]);
			} finally {
				close();
			}
		});
	}
});
