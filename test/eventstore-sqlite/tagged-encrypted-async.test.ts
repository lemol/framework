import { afterAll, expect, it } from "bun:test";
import { forgotten } from "@lemol/framework/core";
import { makeD1TaggedEventStore } from "@lemol/framework/eventstore-d1";
import { makeLibsqlTaggedEventStore } from "@lemol/framework/eventstore-libsql";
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
	it(`stops on the first forgotten payload on ${name}`, async () => {
		const handle = await open();
		const db = Layer.succeed(SqliteAsyncDatabase, handle.db);
		let calls = 0;

		await handle.db.exec(makeEventsTableSql());
		await handle.db.exec(makeEventTagsTableSql());

		try {
			await Effect.runPromise(
				Effect.gen(function* () {
					const store = yield* makeSqliteAsyncTaggedEventStore({
						...customerSource,
						payload: {
							encode: () =>
								++calls === 1
									? Effect.succeed(forgotten)
									: Effect.die("second encode ran"),
							decode: (payload) => Effect.succeed(payload),
						},
					});

					const result = yield* Effect.result(
						store.appendIf([
							{
								event: registered("a", "A", "a@example.com"),
								tags: ["customer"],
							},
							{
								event: registered("b", "B", "b@example.com"),
								tags: ["customer"],
							},
						]),
					);

					expect(result._tag).toBe("Failure");

					if (result._tag === "Failure") {
						expect(result.failure._tag).toBe("SubjectForgotten");
					}

					expect(calls).toBe(1);
					expect(
						yield* Effect.promise(() => handle.db.all("SELECT * FROM events")),
					).toHaveLength(0);
				}).pipe(Effect.provide(db)),
			);
		} finally {
			handle.close();
		}
	});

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
						: name === "libSQL"
							? makeLibsqlTaggedEventStore(config)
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
					const raw = yield* Effect.promise(() =>
						handle.db.all<{ payload: string }>("SELECT payload FROM events"),
					);

					expect(raw).toHaveLength(2);

					for (const row of raw) {
						const payload = JSON.parse(row.payload);

						for (const field of ["name", "email", "since"]) {
							expect(payload[field]).toMatch(/^pd1\.A256GCM\./);
						}
					}

					const live = yield* store.query({ items: [{ tags: ["customer"] }] });

					expect(live.events.map(({ event }) => event)).toEqual([
						registered("a", "Secret Name", "secret@example.com"),
						registered("a", "Second Name", "second@example.com"),
					]);
					const keys = yield* SubjectKeys;

					yield* keys.destroy("a");
					const result = yield* store.query({
						items: [{ tags: ["customer"] }],
					});

					expect(result.events).toHaveLength(2);

					for (const row of result.events) {
						expect(row.event).toEqual({
							_tag: "CustomerRegistered",
							id: "a",
							name: "",
							email: "erased@invalid.example",
							since: new Date(0),
						});
						expect(row.stored?.erased?.toSorted()).toEqual([
							"email",
							"name",
							"registeredAt",
						]);
					}
				}).pipe(Effect.provide(layer)),
			);
		} finally {
			handle.close();
		}
	});
}
