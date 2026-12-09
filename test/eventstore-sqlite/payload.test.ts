import { Database } from "bun:sqlite";
import { expect, it } from "bun:test";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { DatabaseSync } from "node:sqlite";
import { forgotten, emptyMetadata } from "@lemol/framework/core";
import { Effect, Result, Schema } from "effect";
import {
	SQLiteRepository,
	makeEventsTableSql,
	makeSqliteTombstonesTableSql,
	makeSnapshotsTableSql,
} from "../../src/eventstore-sqlite";
import { makeBunSqliteDatabase } from "../../src/eventstore-sqlite/bun-sqlite";
import { makeNodeSqliteDatabase } from "../../src/eventstore-sqlite/node-sqlite";
import { sqliteDrivers } from "../support/sqlite";

for (const name of ["bun:sqlite", "node:sqlite"] as const) {
	for (const transformed of [false, true]) {
		it(`loads during a concurrent writer on ${name} with payload ${transformed}`, () => {
			const dir = mkdtempSync(join(tmpdir(), "framework-load-"));
			const path = join(dir, "events.db");

			const holder = new Database(path);
			const raw =
				name === "bun:sqlite" ? new Database(path) : new DatabaseSync(path);

			const db =
				raw instanceof Database
					? makeBunSqliteDatabase(raw)
					: makeNodeSqliteDatabase(raw);

			try {
				holder.exec("PRAGMA journal_mode = WAL");
				db.exec("PRAGMA busy_timeout = 50");
				db.exec(makeEventsTableSql());
				db.exec(makeSqliteTombstonesTableSql());
				const repo = new SQLiteRepository(db, {
					tableName: "events",
					aggregateType: "Counter",
					events: Schema.toCodecJson(
						Schema.TaggedStruct("Added", { value: Schema.Number }),
					),
					schemaVersion: 1,
					initial: (_id: string) => 0,
					evolve: (state, event) => state + event.value,
					...(transformed
						? {
								payload: {
									encode: (value: Schema.Json) => value,
									decode: (value: Schema.Json) => value,
								},
							}
						: {}),
				});

				Result.getOrThrow(
					repo.save("a", 0, [{ _tag: "Added", value: 1 }], emptyMetadata),
				);
				holder.exec("BEGIN IMMEDIATE");
				expect(Result.getOrThrow(repo.load("a")).state).toBe(1);
			} finally {
				holder.exec("ROLLBACK");
				raw.close();
				holder.close();
				rmSync(dir, { recursive: true, force: true });
			}
		});
	}
}

for (const [name, open] of sqliteDrivers) {
	it(`forgets events and snapshots without affecting other aggregates on ${name}`, () => {
		const { db, close } = open();

		db.exec(makeEventsTableSql());
		db.exec(makeSqliteTombstonesTableSql());
		db.exec(makeSnapshotsTableSql("snapshots"));
		db.exec("CREATE TABLE keys (id TEXT PRIMARY KEY)");
		db.exec("INSERT INTO keys VALUES ('a'), ('b')");
		const codec = Schema.toCodecJson(
			Schema.TaggedStruct("Added", { value: Schema.Number }),
		);

		const stateCodec = Schema.toCodecJson(Schema.Number);
		const repo = new SQLiteRepository(db, {
			tableName: "events",
			aggregateType: "Counter",
			events: codec,
			schemaVersion: 1,
			initial: (_id: string) => 0,
			evolve: (state, event) => state + event.value,
			snapshots: {
				tableName: "snapshots",
				codec: stateCodec,
				schemaVersion: 1,
				every: 1,
			},
			payload: {
				encode: (payload, context) =>
					db.get("SELECT id FROM keys WHERE id = ?", context.aggregateId)
						? { wrapped: payload }
						: forgotten,
				decode: (payload, context) =>
					db.get("SELECT id FROM keys WHERE id = ?", context.aggregateId)
						? (payload as { wrapped: Schema.Json }).wrapped
						: forgotten,
			},
		});

		Result.getOrThrow(
			repo.save("a", 0, [{ _tag: "Added", value: 2 }], emptyMetadata),
		);
		Result.getOrThrow(
			repo.save("b", 0, [{ _tag: "Added", value: 3 }], emptyMetadata),
		);
		expect(Result.getOrThrow(repo.load("a")).state).toBe(2);
		expect(Result.getOrThrow(repo.load("b")).state).toBe(3);
		db.exec("DELETE FROM keys WHERE id = 'a'");
		const forgottenResult = repo.load("a");

		expect(
			Result.isFailure(forgottenResult) && forgottenResult.failure._tag,
		).toBe("SubjectForgotten");
		expect(Result.getOrThrow(repo.load("b")).state).toBe(3);
		db.exec("DELETE FROM snapshots WHERE aggregate_id = 'a'");
		const eventsForgotten = repo.load("a");

		expect(
			Result.isFailure(eventsForgotten) && eventsForgotten.failure._tag,
		).toBe("SubjectForgotten");
		close();
	});

	it(`decodes five hundred events together before upcasting and rolls back side writes on ${name}`, () => {
		const { db, close } = open();

		db.exec(makeEventsTableSql());
		db.exec(makeSqliteTombstonesTableSql());
		db.exec("CREATE TABLE side (event_id TEXT PRIMARY KEY)");
		const codec = Schema.toCodecJson(
			Schema.TaggedStruct("Added", {
				value: Schema.Number,
				extra: Schema.String,
			}),
		);

		const sizes: number[] = [];
		let upcastCount = 0;
		const repo = new SQLiteRepository(db, {
			tableName: "events",
			aggregateType: "Counter",
			events: codec,
			schemaVersion: 2,
			initial: (_id: string) => 0,
			evolve: (state, event) => state + event.value,
			upcasters: {
				Added: {
					1: (payload) => {
						expect((payload as { value: number }).value).toBe(1);
						upcastCount++;

						return { ...(payload as object), extra: "upcast" };
					},
				},
			},
			payload: {
				encode: (payload, context) => {
					if (context.kind === "event") {
						db.run("INSERT INTO side VALUES (?)", context.eventId);
					}

					return { wrapped: payload };
				},
				decode: (payload) => (payload as { wrapped: Schema.Json }).wrapped,
				decodeMany: (entries) => {
					sizes.push(entries.length);

					return entries.map(
						({ payload }) => (payload as { wrapped: Schema.Json }).wrapped,
					);
				},
			},
		});

		const events = Array.from({ length: 500 }, () => ({
			_tag: "Added" as const,
			value: 1,
			extra: "x",
		}));

		Result.getOrThrow(repo.save("a", 0, events, emptyMetadata));
		db.exec("UPDATE events SET schema_version = 1");
		expect(Result.getOrThrow(repo.load("a")).state).toBe(500);
		expect(sizes).toEqual([500]);
		expect(upcastCount).toBe(500);
		expect(
			Result.isFailure(repo.save("a", 0, [events[0]!], emptyMetadata)),
		).toBe(true);
		expect(
			(db.get("SELECT COUNT(*) AS count FROM side") as { count: bigint }).count,
		).toBe(500n);
		close();
	});
}

it("transforms tagged writes and reads", async () => {
	const { Effect } = await import("effect");
	const { SqliteDatabase, makeEventTagsTableSql, makeSqliteTaggedEventStore } =
		await import("../../src/eventstore-sqlite");

	const raw = new Database(":memory:");

	raw.exec(makeEventsTableSql());
	raw.exec(makeEventTagsTableSql());
	const codec = Schema.toCodecJson(
		Schema.TaggedStruct("Added", { value: Schema.Number }),
	);

	const store = Effect.runSync(
		Effect.provideService(
			makeSqliteTaggedEventStore({
				aggregateType: "Tagged",
				events: codec,
				schemaVersion: 1,
				payload: {
					encode: (value) => ({ wrapped: value }),
					decode: (value) => (value as { wrapped: Schema.Json }).wrapped,
				},
			}),
			SqliteDatabase,
			makeBunSqliteDatabase(raw),
		),
	);

	Effect.runSync(
		store.appendIf([{ event: { _tag: "Added", value: 7 }, tags: ["x"] }]),
	);
	expect(
		JSON.parse(
			(raw.query("SELECT payload FROM events").get() as { payload: string })
				.payload,
		),
	).toHaveProperty("wrapped");
	expect(
		Effect.runSync(store.query({ items: [{ tags: ["x"] }] })).events[0]?.event
			.value,
	).toBe(7);
	raw.close();
});

it("skips forgotten events when applying a projection", async () => {
	const { Effect } = await import("effect");
	const { on, applyProjection, defineProjection } =
		await import("@lemol/framework/core");

	const codec = Schema.toCodecJson(
		Schema.TaggedStruct("Added", { value: Schema.Number }),
	);

	let handled = 0;
	const projection = defineProjection({
		name: "test",
		on: [
			on(
				{
					aggregateType: "Counter",
					events: codec,
					schemaVersion: 1,
					payload: { encode: (payload) => payload, decode: () => forgotten },
				},
				{
					Added: () =>
						Effect.sync(() => {
							handled++;
						}),
				},
			),
		],
	});

	const stored = {
		globalSeq: 1,
		eventId: "e",
		aggregateType: "Counter",
		aggregateId: "a",
		eventType: "Added",
		schemaVersion: 1,
		version: 1,
		payload: { _tag: "Added", value: 1 },
		metadata: {},
		occurredAt: new Date(),
	};

	expect(Effect.runSync(applyProjection(projection, stored))).toBe(false);
	expect(handled).toBe(0);
});

it("prepares one projection decode for a page", async () => {
	const { Effect } = await import("effect");
	const { on, prepareProjection, defineProjection } =
		await import("@lemol/framework/core");

	const codec = Schema.toCodecJson(
		Schema.TaggedStruct("Added", { value: Schema.Number }),
	);

	const sizes: number[] = [];
	const projection = defineProjection({
		name: "test",
		on: [
			on(
				{
					aggregateType: "Counter",
					events: codec,
					schemaVersion: 1,
					payload: {
						encode: (payload) => payload,
						decode: (payload) => payload,
						decodeMany: (entries) => {
							sizes.push(entries.length);

							return entries.map((entry) => entry.payload);
						},
					},
				},
				{ Added: () => Effect.void },
			),
		],
	});

	const stored = {
		globalSeq: 1,
		eventId: "e",
		aggregateType: "Counter",
		aggregateId: "a",
		eventType: "Added",
		schemaVersion: 1,
		version: 1,
		payload: { _tag: "Added", value: 1 },
		metadata: {},
		occurredAt: new Date(),
	};

	const apply = Effect.runSync(prepareProjection(projection, [stored]));

	expect(Effect.runSync(apply(stored))).toBe(true);
	expect(sizes).toEqual([1]);
});

it("rebuilds a projection without forgotten subjects using one page decode", async () => {
	const { Effect } = await import("effect");
	const { on, defineProjection } = await import("@lemol/framework/core");
	const { SqliteDatabase } = await import("../../src/eventstore-sqlite");
	const { makeSqliteEventStoreSchemaSql, makeSqliteProjector, execute } =
		await import("../../src/utils-sqlite");

	const raw = new Database(":memory:");

	for (const statement of makeSqliteEventStoreSchemaSql()) raw.exec(statement);

	raw.exec("CREATE TABLE totals (id TEXT PRIMARY KEY)");
	const db = makeBunSqliteDatabase(raw);
	const codec = Schema.toCodecJson(
		Schema.TaggedStruct("Added", { id: Schema.String }),
	);

	const sizes: number[] = [];
	let gone = false;
	const payload = {
		encode: (value: Schema.Json) => value,
		decode: (value: Schema.Json) => value,
		decodeMany: (
			entries: ReadonlyArray<import("@lemol/framework/core").PayloadEntry>,
		) => {
			sizes.push(entries.length);

			return entries.map((entry) =>
				gone && entry.context.aggregateId === "a" ? forgotten : entry.payload,
			);
		},
	};

	const repo = new SQLiteRepository(db, {
		tableName: "events",
		aggregateType: "Counter",
		events: codec,
		schemaVersion: 1,
		initial: (_id: string) => 0,
		evolve: (state) => state + 1,
		payload,
	});

	Result.getOrThrow(
		repo.save("a", 0, [{ _tag: "Added", id: "a" }], emptyMetadata),
	);
	Result.getOrThrow(
		repo.save("b", 0, [{ _tag: "Added", id: "b" }], emptyMetadata),
	);
	gone = true;
	const projection = defineProjection({
		name: "totals",
		on: [
			on(
				{ aggregateType: "Counter", events: codec, schemaVersion: 1, payload },
				{
					Added: (event) => execute("INSERT INTO totals VALUES (?)", event.id),
				},
			),
		],
		reset: execute("DELETE FROM totals"),
	});

	const run = <A, E>(
		effect: import("effect").Effect.Effect<A, E, typeof SqliteDatabase.Service>,
	) => Effect.runSync(Effect.provideService(effect, SqliteDatabase, db));

	const projector = run(makeSqliteProjector(projection));

	run(projector.rebuild);
	expect(raw.query("SELECT id FROM totals").all()).toEqual([{ id: "b" }]);
	expect(sizes).toEqual([2]);
	raw.close();
});

it("holds a transaction while reading tagged keys", async () => {
	const { Effect } = await import("effect");
	const { SqliteDatabase, makeEventTagsTableSql, makeSqliteTaggedEventStore } =
		await import("../../src/eventstore-sqlite");

	const raw = new Database(":memory:");

	raw.exec(makeEventsTableSql());
	raw.exec(makeEventTagsTableSql());
	const original = makeBunSqliteDatabase(raw);
	let inside = false;
	const db = {
		...original,
		transaction: <A>(fn: () => A, mode?: "deferred" | "immediate") =>
			original.transaction(() => {
				inside = true;

				try {
					return fn();
				} finally {
					inside = false;
				}
			}, mode),
	};

	const codec = Schema.toCodecJson(
		Schema.TaggedStruct("Added", { value: Schema.Number }),
	);

	const store = Effect.runSync(
		Effect.provideService(
			makeSqliteTaggedEventStore({
				aggregateType: "Tagged",
				events: codec,
				schemaVersion: 1,
				payload: {
					encode: (value) => value,
					decode: (value) => {
						expect(inside).toBe(true);

						return value;
					},
				},
			}),
			SqliteDatabase,
			db,
		),
	);

	Effect.runSync(
		store.appendIf([{ event: { _tag: "Added", value: 1 }, tags: ["x"] }]),
	);
	Effect.runSync(store.query({ items: [{ tags: ["x"] }] }));
	raw.close();
});

it("does not decode an empty event list", () => {
	const raw = new Database(":memory:");

	raw.exec(makeEventsTableSql());
	raw.exec(makeSqliteTombstonesTableSql());
	const codec = Schema.toCodecJson(
		Schema.TaggedStruct("Added", { value: Schema.Number }),
	);

	let calls = 0;

	const repo = new SQLiteRepository(makeBunSqliteDatabase(raw), {
		tableName: "events",
		aggregateType: "Counter",
		events: codec,
		schemaVersion: 1,
		initial: (_id: string) => 0,
		evolve: (state) => state + 1,
		payload: {
			encode: (value) => value,
			decode: (value) => value,
			decodeMany: (entries) => {
				calls++;

				return entries.map((entry) => entry.payload);
			},
		},
	});

	Result.getOrThrow(repo.load("missing"));
	expect(calls).toBe(0);
	raw.close();
});

// SQLite callbacks cannot suspend a transaction.
const syncTypeCheck = (): void => {
	const bad: import("../../src/eventstore-sqlite").SqlitePayloadTransform = {
		// @ts-expect-error Promise callbacks are not synchronous
		encode: async (payload) => payload,
		decode: (payload) => payload,
	};

	const badEffect: import("../../src/eventstore-sqlite").SqlitePayloadTransform =
		{
			encode: (payload) => payload,
			// @ts-expect-error Effect callbacks are not synchronous
			decode: (payload) => Effect.succeed(payload),
		};

	void bad;
	void badEffect;
};

void syncTypeCheck;

for (const [name, open] of sqliteDrivers) {
	it(`commits and rolls back tagged side writes on ${name}`, async () => {
		const { Effect } = await import("effect");
		const {
			SqliteDatabase,
			makeEventTagsTableSql,
			makeSqliteTaggedEventStore,
		} = await import("../../src/eventstore-sqlite");

		const { db, close } = open();

		db.exec(makeEventsTableSql());
		db.exec(makeEventTagsTableSql());
		db.exec("CREATE TABLE side (event_id TEXT PRIMARY KEY)");
		const codec = Schema.toCodecJson(
			Schema.TaggedStruct("Added", { value: Schema.Number }),
		);

		const store = Effect.runSync(
			Effect.provideService(
				makeSqliteTaggedEventStore({
					aggregateType: "Tagged",
					events: codec,
					schemaVersion: 1,
					payload: {
						encode: (value, context) => {
							if (context.kind === "event") {
								db.run("INSERT INTO side VALUES (?)", context.eventId);
							}

							return value;
						},
						decode: (value) => value,
					},
				}),
				SqliteDatabase,
				db,
			),
		);

		Effect.runSync(
			store.appendIf([{ event: { _tag: "Added", value: 1 }, tags: ["x"] }]),
		);
		db.exec(
			"CREATE TRIGGER refuse_event BEFORE INSERT ON events BEGIN SELECT RAISE(ABORT, 'refused'); END",
		);
		expect(
			Result.isFailure(
				Effect.runSync(
					Effect.result(
						store.appendIf([
							{ event: { _tag: "Added", value: 2 }, tags: ["x"] },
						]),
					),
				),
			),
		).toBe(true);
		expect(
			(db.get("SELECT count(*) AS count FROM side") as { count: bigint }).count,
		).toBe(1n);
		close();
	});
}

it("leaves forgotten tagged events out of a query", async () => {
	const { SqliteDatabase, makeEventTagsTableSql, makeSqliteTaggedEventStore } =
		await import("../../src/eventstore-sqlite");

	const raw = new Database(":memory:");

	raw.exec(makeEventsTableSql());
	raw.exec(makeEventTagsTableSql());
	const codec = Schema.toCodecJson(
		Schema.TaggedStruct("Added", { value: Schema.Number }),
	);

	const store = Effect.runSync(
		Effect.provideService(
			makeSqliteTaggedEventStore({
				aggregateType: "Tagged",
				events: codec,
				schemaVersion: 1,
				payload: {
					encode: (value) => value,
					decode: (value) =>
						(value as { value: number }).value === 1 ? forgotten : value,
				},
			}),
			SqliteDatabase,
			makeBunSqliteDatabase(raw),
		),
	);

	Effect.runSync(
		store.appendIf([
			{ event: { _tag: "Added", value: 1 }, tags: ["x"] },
			{ event: { _tag: "Added", value: 2 }, tags: ["x"] },
		]),
	);
	expect(
		Effect.runSync(store.query({ items: [{ tags: ["x"] }] })).events.map(
			({ event }) => event.value,
		),
	).toEqual([2]);
	raw.close();
});
