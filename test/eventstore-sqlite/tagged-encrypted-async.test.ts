import { afterAll, expect, it } from "bun:test";
import { makeD1TaggedEventStore } from "@lemol/framework/eventstore-d1";
import {
	SqliteAsyncDatabase,
	makeEventsTableSql,
	makeEventTagsTableSql,
	makeSqliteAsyncTaggedEventStore,
} from "@lemol/framework/eventstore-sqlite";
import { SubjectKeys, encrypted } from "@lemol/framework/privacy";
import {
	installSqliteAsyncSubjectKeys,
	layerSqliteAsyncSubjectKeys,
} from "@lemol/framework/privacy-sqlite";
import { Effect, Layer } from "effect";
import { customerSource, registered } from "../support/customer";
import { asyncSqliteDrivers, closeD1 } from "../support/sqlite";
import { wrapLayer } from "../support/subject-keys-suite";
afterAll(closeD1);

for (const [name, open] of asyncSqliteDrivers) {
	it(`protects tagged events on ${name}`, async () => {
		const handle = await open();
		const db = Layer.succeed(SqliteAsyncDatabase, handle.db);

		await handle.db.exec(makeEventsTableSql());
		await handle.db.exec(makeEventTagsTableSql());
		await Effect.runPromise(
			installSqliteAsyncSubjectKeys().pipe(Effect.provide(db)),
		);
		const layer = layerSqliteAsyncSubjectKeys().pipe(
			Layer.provideMerge(Layer.merge(db, wrapLayer)),
		);

		try {
			await Effect.runPromise(
				Effect.gen(function* () {
					const config = { ...customerSource, protect: encrypted() };
					const store = yield* name === "Cloudflare D1"
						? makeD1TaggedEventStore(config)
						: makeSqliteAsyncTaggedEventStore(config);

					yield* store.appendIf([
						{
							event: registered("a", "Secret Name", "secret@example.com"),
							tags: ["customer"],
						},
						{
							event: registered("a", "Second Name", "second@example.com"),
							tags: ["customer"],
						},
					]);
					const raw = JSON.stringify(
						yield* Effect.promise(() =>
							handle.db.all("SELECT payload FROM events"),
						),
					);

					expect(raw).not.toContain("Secret Name");
					expect(raw).not.toContain("2026-01-02T03:04:05.000Z");
					expect(raw).not.toContain("second@example.com");
					const keys = yield* SubjectKeys;

					yield* keys.destroy("a");
					const result = yield* store.query({
						items: [{ tags: ["customer"] }],
					});

					expect(result.events).toHaveLength(2);
					expect(result.events[0]?.event).toMatchObject({
						name: "",
						email: "erased@invalid.example",
					});
					expect(result.events[0]?.stored?.erased).toContain("name");
				}).pipe(Effect.provide(layer)),
			);
		} finally {
			handle.close();
		}
	});
}
