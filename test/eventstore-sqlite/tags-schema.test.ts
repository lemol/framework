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
					"INSERT INTO events_tags (global_seq, tag) VALUES (?, ?)",
					1,
					"x",
				);
				expect(() =>
					db.run(
						"INSERT INTO events_tags (global_seq, tag) VALUES (?, ?)",
						1,
						"x",
					),
				).toThrow();
				expect(
					db.all("SELECT tag FROM events_tags WHERE global_seq = ?", 1),
				).toEqual([{ tag: "x" }]);
			} finally {
				close();
			}
		});

		it(`derives the tags table from the events table on ${name}`, () => {
			const { db, close } = open();

			try {
				db.exec(makeEventTagsTableSql("audit"));
				db.run(
					"INSERT INTO audit_tags (global_seq, tag) VALUES (?, ?)",
					1,
					"x",
				);
				expect(
					db.all("SELECT tag FROM audit_tags WHERE global_seq = ?", 1),
				).toEqual([{ tag: "x" }]);
				const other = db.get(
					"SELECT name FROM sqlite_master WHERE type = 'table' AND name = ?",
					"events_tags",
				) as unknown;

				expect(other ?? undefined).toBeUndefined();
			} finally {
				close();
			}
		});
	}
});
