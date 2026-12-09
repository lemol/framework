import { expect, it } from "bun:test";
import {
	SqliteDatabase,
	makeEventsTableSql,
	makeEventTagsTableSql,
	makeSqliteTaggedEventStore,
} from "@lemol/framework/eventstore-sqlite";
import { SubjectKeys, encrypted } from "@lemol/framework/privacy";
import {
	installSqliteSubjectKeys,
	layerSqliteSubjectKeys,
} from "@lemol/framework/privacy-sqlite";
import { Effect, Layer } from "effect";
import { customerSource, registered } from "../support/customer";
import { sqliteDrivers } from "../support/sqlite";
import { wrapLayer } from "../support/subject-keys-suite";

for (const [name, open] of sqliteDrivers) {
	it(`protects tagged events on ${name}`, async () => {
		const handle = open();
		const db = Layer.succeed(SqliteDatabase, handle.db);

		handle.db.exec(makeEventsTableSql());
		handle.db.exec(makeEventTagsTableSql());
		await Effect.runPromise(
			installSqliteSubjectKeys().pipe(Effect.provide(db)),
		);
		const layer = layerSqliteSubjectKeys().pipe(
			Layer.provideMerge(Layer.merge(db, wrapLayer)),
		);

		try {
			await Effect.runPromise(
				Effect.gen(function* () {
					const store = yield* makeSqliteTaggedEventStore({
						...customerSource,
						protect: encrypted(),
					});

					yield* store.appendIf([
						{
							event: registered("a", "Secret Name", "secret@example.com"),
							tags: ["customer"],
						},
					]);
					const raw = JSON.stringify(
						handle.db.get("SELECT payload FROM events"),
					);

					expect(raw).not.toContain("Secret Name");
					expect(raw).not.toContain("2026-01-02T03:04:05.000Z");
					expect(raw).not.toContain("secret@example.com");
					const keys = yield* SubjectKeys;

					yield* keys.destroy("a");
					const result = yield* store.query({
						items: [{ tags: ["customer"] }],
					});

					expect(result.events[0]?.event).toEqual({
						_tag: "CustomerRegistered",
						id: "a",
						name: "",
						email: "erased@invalid.example",
						since: new Date(0),
					});
					expect(result.events[0]?.stored?.erased?.toSorted()).toEqual([
						"email",
						"name",
						"registeredAt",
					]);
				}).pipe(Effect.provide(layer)),
			);
		} finally {
			handle.close();
		}
	});
}
