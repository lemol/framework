import { afterAll, describe, expect, it } from "bun:test";
import {
	type EventMetadata,
	defineProjection,
	onSync,
	storageError,
} from "@lemol/framework/core";
import {
	SqliteAsyncDatabase,
	SqliteDatabase,
	makeAsyncSQLiteRepository,
	makeEventSubjectsTableSql,
	makeEventTagsTableSql,
	makeEventsTableSql,
	makeSQLiteRepository,
	makeSqliteAsyncTaggedEventStore,
	makeSqliteTaggedEventStore,
	makeSqliteTombstonesTableSql,
} from "@lemol/framework/eventstore-sqlite";
import { SubjectKeys, encrypted } from "@lemol/framework/privacy";
import {
	installSqliteAsyncSubjectKeys,
	installSqliteSubjectKeys,
	layerSqliteAsyncSubjectKeys,
	layerSqliteSubjectKeys,
	makeSqliteAsyncSubjectIndex,
	makeSqliteSubjectIndex,
} from "@lemol/framework/privacy-sqlite";
import { query } from "@lemol/framework/utils-sqlite";
import { Effect, Layer, Result, Schema } from "effect";
import {
	type CustomerEvent,
	customerSource,
	evolveCustomer,
	initialCustomer,
	metadata,
	registered,
} from "../support/customer";
import { asyncSqliteDrivers, closeD1, sqliteDrivers } from "../support/sqlite";
import { wrapLayer } from "../support/subject-keys-suite";

const protectedCustomer = { ...customerSource, protect: encrypted() } as const;
const protectedTagged = {
	aggregateType: "TaggedCustomer",
	events: customerSource.events,
	schemaVersion: 1,
	subject: "id",
	protect: encrypted(),
} as const;

const referred = (id: string, referrerId: string): CustomerEvent => ({
	_tag: "CustomerReferred",
	id,
	referrerId,
	note: "met at the conference",
	referrerName: "Ada Lovelace",
	comment: "say hello",
});

const PingEvent = Schema.TaggedStruct("Ping", { id: Schema.String });

const pingSource = {
	aggregateType: "Ping",
	events: Schema.toCodecJson(PingEvent),
	schemaVersion: 1,
};

const pings = defineProjection({
	name: "pings",
	on: [
		onSync(pingSource, {
			Ping: () => Effect.void,
		}),
	],
});

const syncCustomers = defineProjection({
	name: "customers",
	on: [
		onSync(protectedCustomer, {
			CustomerRegistered: () => Effect.void,
		}),
	],
	export: (subject: string) =>
		query<{ readonly id: string; readonly name: string }>(
			"SELECT id, name FROM customers WHERE id = ?",
			subject,
		),
});

const asyncCustomers = defineProjection({
	name: "customers",
	on: [
		onSync(protectedCustomer, {
			CustomerRegistered: () => Effect.void,
		}),
	],
	export: (subject: string) =>
		Effect.flatMap(SqliteAsyncDatabase, (db) =>
			Effect.tryPromise({
				try: () =>
					db.all<{ readonly id: string; readonly name: string }>(
						"SELECT id, name FROM customers WHERE id = ?",
						subject,
					),
				catch: (error) => storageError("Failed to read the customers", error),
			}),
		),
});

const mailingList = defineProjection({
	name: "mailing_list",
	on: [
		onSync(protectedCustomer, {
			EmailChanged: () => Effect.void,
		}),
	],
});

afterAll(closeD1);

/**
 * Runs a program over `layer`. The index methods quantify over the
 * projection exports' services, which the layer provides; the type cannot
 * see through that `any`, so it is discharged here, where the layer is.
 */
const runWith =
	(layer: Layer.Layer<any>) =>
	<A, E>(effect: Effect.Effect<A, E, any>): Promise<A> =>
		Effect.runPromise(
			Effect.provide(effect, layer) as Effect.Effect<A, E, never>,
		);

describe("the synchronous subject index", () => {
	for (const [name, open] of sqliteDrivers) {
		it(`exports each customer's own fields on ${name}`, async () => {
			const handle = open();

			try {
				handle.db.exec(makeEventsTableSql());
				handle.db.exec(makeSqliteTombstonesTableSql());
				handle.db.exec(makeEventTagsTableSql());
				handle.db.exec(makeEventSubjectsTableSql());
				handle.db.exec(
					"CREATE TABLE customers (id TEXT PRIMARY KEY, name TEXT NOT NULL)",
				);
				handle.db.run(
					"INSERT INTO customers (id, name) VALUES (?, ?)",
					"cus-1",
					"Ada Lovelace",
				);

				const db = Layer.succeed(SqliteDatabase, handle.db);

				await Effect.runPromise(
					installSqliteSubjectKeys().pipe(Effect.provide(db)),
				);

				const layer = layerSqliteSubjectKeys().pipe(
					Layer.provideMerge(Layer.merge(db, wrapLayer)),
				);

				const report = await runWith(layer)(
					Effect.gen(function* () {
						const repo = yield* makeSQLiteRepository({
							...customerSource,
							tableName: "events",
							protect: encrypted(),
							evolve: evolveCustomer,
							initial: initialCustomer,
						});

						const tagged = yield* makeSqliteTaggedEventStore({
							...protectedTagged,
						});

						const index = yield* makeSqliteSubjectIndex({
							sources: [protectedCustomer, protectedTagged],
							projections: [syncCustomers, mailingList, pings],
						});

						Result.getOrThrow(
							repo.save(
								"cus-1",
								0,
								[registered("cus-1", "Ada Lovelace", "ada@example.org")],
								metadata,
							),
						);
						Result.getOrThrow(
							repo.save(
								"cus-2",
								0,
								[registered("cus-2", "Bob", "bob@example.org")],
								metadata,
							),
						);
						Result.getOrThrow(
							repo.save("cus-2", 1, [referred("cus-2", "cus-1")], metadata),
						);

						const appended = yield* tagged.appendIf([
							{ event: referred("t-9", "cus-1"), tags: [] },
						]);

						const before = yield* index.exportSubject("cus-2");
						const aggregates = yield* index.aggregatesOf("cus-1");
						const subjects = yield* index.subjectsIn({
							from: 1,
							to: 1_000_000,
						});

						const narrow = yield* index.subjectsIn({ from: 2, to: 2 });

						const keys = yield* SubjectKeys;

						yield* keys.destroy("cus-1");

						return {
							before,
							aggregates,
							subjects,
							narrow,
							taggedId: appended[0]?.stored.aggregateId ?? "",
							forgotten: yield* index.exportSubject("cus-1"),
						};
					}),
				);

				expect(report.before.events.map((event) => event.type)).toEqual([
					"CustomerRegistered",
					"CustomerReferred",
				]);
				expect(report.before.events[0]?.aggregate).toEqual([
					"Customer",
					"cus-2",
				]);
				expect(report.before.events[0]?.data).toEqual({
					name: "Bob",
					email: "bob@example.org",
					since: "2026-01-02T03:04:05.000Z",
				});
				expect(report.before.events[1]?.aggregate).toEqual([
					"Customer",
					"cus-2",
				]);
				expect(report.before.events[1]?.data).toEqual({
					note: "met at the conference",
				});
				expect(report.before.readModels).toEqual({ customers: [] });
				expect(report.before.notCovered).toEqual(["mailing_list"]);

				expect(report.aggregates).toEqual([
					["Customer", "cus-1"],
					["Customer", "cus-2"],
					["TaggedCustomer", report.taggedId],
				]);
				expect(report.subjects).toEqual(["cus-1", "cus-2", "t-9"]);
				expect(report.narrow).toEqual(["cus-2"]);

				// The log holds no value of the subject anymore. The customers
				// table still names them: read models follow a forget in the
				// task on forgetting as an event, not here.
				const forgotten = JSON.stringify(report.forgotten.events);

				expect(forgotten).not.toContain("Ada Lovelace");
				expect(forgotten).not.toContain("ada@example.org");
				expect(report.forgotten.events.map((event) => event.type)).toEqual([
					"CustomerRegistered",
					"CustomerReferred",
					"CustomerReferred",
				]);
				expect(report.forgotten.events[0]?.data).toEqual({
					name: "",
					email: "erased@invalid.example",
					since: "1970-01-01T00:00:00.000Z",
				});
				expect(report.forgotten.events[1]?.data).toEqual({ referrerName: "" });
				expect(report.forgotten.events[2]?.data).toEqual({ referrerName: "" });
			} finally {
				handle.close();
			}
		});

		it(`rolls the index back with a failed append on ${name}`, async () => {
			const handle = open();

			try {
				handle.db.exec(makeEventsTableSql());
				handle.db.exec(makeSqliteTombstonesTableSql());
				handle.db.exec(makeEventSubjectsTableSql());

				const db = Layer.succeed(SqliteDatabase, handle.db);

				await Effect.runPromise(
					installSqliteSubjectKeys().pipe(Effect.provide(db)),
				);

				const layer = layerSqliteSubjectKeys().pipe(
					Layer.provideMerge(Layer.merge(db, wrapLayer)),
				);

				await runWith(layer)(
					Effect.gen(function* () {
						const repo = yield* makeSQLiteRepository({
							...customerSource,
							tableName: "events",
							protect: encrypted(),
							evolve: evolveCustomer,
							initial: initialCustomer,
						});

						Result.getOrThrow(
							repo.save(
								"cus-9",
								0,
								[registered("cus-9", "Nobody", "nobody@example.org")],
								metadata,
							),
						);

						const failed = repo.save(
							"cus-9",
							0,
							[registered("cus-9", "Nobody", "nobody@example.org")],
							metadata,
						);

						expect(Result.isFailure(failed)).toBe(true);
					}),
				);

				expect(
					(
						handle.db.all(
							"SELECT * FROM events_subjects WHERE subject = ?",
							"cus-9",
						) as ReadonlyArray<unknown>
					).length,
				).toBe(1);
				expect(
					(handle.db.all("SELECT * FROM events") as ReadonlyArray<unknown>)
						.length,
				).toBe(1);
			} finally {
				handle.close();
			}
		});

		it(`tombstone clears the index on ${name}`, async () => {
			const handle = open();

			try {
				handle.db.exec(makeEventsTableSql());
				handle.db.exec(makeSqliteTombstonesTableSql());
				handle.db.exec(makeEventSubjectsTableSql());

				const db = Layer.succeed(SqliteDatabase, handle.db);

				await Effect.runPromise(
					installSqliteSubjectKeys().pipe(Effect.provide(db)),
				);

				const layer = layerSqliteSubjectKeys().pipe(
					Layer.provideMerge(Layer.merge(db, wrapLayer)),
				);

				const report = await runWith(layer)(
					Effect.gen(function* () {
						const repo = yield* makeSQLiteRepository({
							...customerSource,
							tableName: "events",
							protect: encrypted(),
							evolve: evolveCustomer,
							initial: initialCustomer,
						});

						const index = yield* makeSqliteSubjectIndex({
							sources: [protectedCustomer],
						});

						Result.getOrThrow(
							repo.save(
								"cus-1",
								0,
								[registered("cus-1", "Ada Lovelace", "ada@example.org")],
								metadata,
							),
						);
						Result.getOrThrow(
							repo.save(
								"cus-2",
								0,
								[registered("cus-2", "Bob", "bob@example.org")],
								metadata,
							),
						);
						Result.getOrThrow(
							repo.save("cus-2", 1, [referred("cus-2", "cus-1")], metadata),
						);
						Result.getOrThrow(repo.tombstone("cus-2"));

						return {
							aggregates: yield* index.aggregatesOf("cus-2"),
							subjects: yield* index.subjectsIn({ from: 1, to: 1_000_000 }),
						};
					}),
				);

				expect(report.aggregates).toEqual([]);
				expect(report.subjects).toEqual(["cus-1"]);
				expect(
					handle.db.all(
						"SELECT DISTINCT subject FROM events_subjects",
					) as ReadonlyArray<unknown>,
				).toHaveLength(1);
			} finally {
				handle.close();
			}
		});

		it(`still writes without the index table on ${name}`, async () => {
			const handle = open();

			try {
				handle.db.exec(makeEventsTableSql());
				handle.db.exec(makeSqliteTombstonesTableSql());

				const db = Layer.succeed(SqliteDatabase, handle.db);

				await Effect.runPromise(
					installSqliteSubjectKeys().pipe(Effect.provide(db)),
				);

				const layer = layerSqliteSubjectKeys().pipe(
					Layer.provideMerge(Layer.merge(db, wrapLayer)),
				);

				await runWith(layer)(
					Effect.gen(function* () {
						const repo = yield* makeSQLiteRepository({
							...customerSource,
							tableName: "events",
							protect: encrypted(),
							evolve: evolveCustomer,
							initial: initialCustomer,
						});

						const index = yield* makeSqliteSubjectIndex({
							sources: [protectedCustomer],
						});

						Result.getOrThrow(
							repo.save(
								"cus-1",
								0,
								[registered("cus-1", "Ada Lovelace", "ada@example.org")],
								metadata,
							),
						);

						const failure = yield* Effect.flip(index.subjectEvents("cus-1"));

						expect((failure as { readonly message: string }).message).toContain(
							"makeEventSubjectsTableSql()",
						);
					}),
				);
			} finally {
				handle.close();
			}
		});
	}
});

describe("the asynchronous subject index", () => {
	for (const [name, open] of asyncSqliteDrivers) {
		it(`exports each customer's own fields on ${name}`, async () => {
			const handle = await open();

			try {
				await handle.db.batch(
					[
						makeEventsTableSql(),
						makeSqliteTombstonesTableSql(),
						makeEventTagsTableSql(),
						makeEventSubjectsTableSql(),
						"CREATE TABLE customers (id TEXT PRIMARY KEY, name TEXT NOT NULL)",
						"INSERT INTO customers (id, name) VALUES ('cus-1', 'Ada Lovelace')",
					].map((sql) => ({ sql })),
				);

				const db = Layer.succeed(SqliteAsyncDatabase, handle.db);

				await Effect.runPromise(
					installSqliteAsyncSubjectKeys().pipe(Effect.provide(db)),
				);

				const layer = layerSqliteAsyncSubjectKeys().pipe(
					Layer.provideMerge(Layer.merge(db, wrapLayer)),
				);

				const actorMetadata: EventMetadata = { ...metadata, actor: "op-9" };

				const report = await runWith(layer)(
					Effect.gen(function* () {
						const repo = yield* makeAsyncSQLiteRepository({
							...customerSource,
							tableName: "events",
							protect: encrypted(),
							evolve: evolveCustomer,
							initial: initialCustomer,
						});

						const tagged = yield* makeSqliteAsyncTaggedEventStore({
							...protectedTagged,
						});

						const index = yield* makeSqliteAsyncSubjectIndex({
							sources: [protectedCustomer, protectedTagged],
							projections: [asyncCustomers, mailingList, pings],
						});

						yield* repo.save(
							"cus-1",
							0,
							[registered("cus-1", "Ada Lovelace", "ada@example.org")],
							metadata,
						);
						yield* repo.save(
							"cus-2",
							0,
							[registered("cus-2", "Bob", "bob@example.org")],
							metadata,
						);
						yield* repo.save(
							"cus-2",
							1,
							[referred("cus-2", "cus-1")],
							metadata,
						);
						yield* tagged.appendIf([
							{ event: referred("t-9", "cus-1"), tags: [] },
						]);
						yield* repo.save(
							"cus-1",
							1,
							[
								{
									_tag: "EmailChanged",
									id: "cus-1",
									email: "ada.new@example.org",
								} satisfies CustomerEvent,
							],
							actorMetadata,
						);

						const keys = yield* SubjectKeys;
						const exported = yield* index.exportSubject("cus-1", {
							actedAs: true,
						});

						const full = yield* index.exportSubject("cus-1", { full: true });

						yield* keys.destroy("cus-1");

						return {
							exported,
							full,
							withoutActedAs: yield* index.subjectEvents("op-9"),
							withActedAs: yield* index.subjectEvents("op-9", {
								actedAs: true,
							}),
							aggregates: yield* index.aggregatesOf("op-9", { actedAs: true }),
							subjects: yield* index.subjectsIn({
								from: 1,
								to: 1_000_000,
								actedAs: true,
							}),
							forgotten: yield* index.exportSubject("cus-1"),
						};
					}),
				);

				expect(report.exported.events.map((event) => event.type)).toEqual([
					"CustomerRegistered",
					"CustomerReferred",
					"CustomerReferred",
					"EmailChanged",
				]);
				expect(report.exported.events[0]?.data).toEqual({
					name: "Ada Lovelace",
					email: "ada@example.org",
					since: "2026-01-02T03:04:05.000Z",
				});
				expect(report.exported.events[1]?.aggregate).toEqual([
					"Customer",
					"cus-2",
				]);
				expect(report.exported.events[1]?.data).toEqual({
					referrerName: "Ada Lovelace",
				});
				expect(report.exported.events[3]?.data).toEqual({
					email: "ada.new@example.org",
				});
				expect(report.full.events[1]?.data).toMatchObject({
					note: "met at the conference",
					referrerName: "Ada Lovelace",
				});
				expect(report.exported.readModels).toEqual({
					customers: [{ id: "cus-1", name: "Ada Lovelace" }],
				});
				expect(report.exported.notCovered).toEqual(["mailing_list"]);

				expect(report.withoutActedAs).toEqual([]);
				expect(report.withActedAs).toHaveLength(1);
				expect(report.withActedAs[0]?.type).toBe("EmailChanged");
				expect(report.withActedAs[0]?.paths).toEqual([]);
				expect(report.aggregates).toEqual([["Customer", "cus-1"]]);
				expect(report.subjects).toEqual(["cus-1", "cus-2", "op-9", "t-9"]);

				// The log holds no value of the subject anymore. The customers
				// table still names them: read models follow a forget in the
				// task on forgetting as an event, not here.
				const forgotten = JSON.stringify(report.forgotten.events);

				expect(forgotten).not.toContain("Ada Lovelace");
				expect(forgotten).not.toContain("ada@example.org");
				expect(forgotten).not.toContain("ada.new@example.org");
			} finally {
				handle.close();
			}
		});

		it(`tombstone clears the index on ${name}`, async () => {
			const handle = await open();

			try {
				await handle.db.batch(
					[
						makeEventsTableSql(),
						makeSqliteTombstonesTableSql(),
						makeEventSubjectsTableSql(),
					].map((sql) => ({ sql })),
				);

				const db = Layer.succeed(SqliteAsyncDatabase, handle.db);

				await Effect.runPromise(
					installSqliteAsyncSubjectKeys().pipe(Effect.provide(db)),
				);

				const layer = layerSqliteAsyncSubjectKeys().pipe(
					Layer.provideMerge(Layer.merge(db, wrapLayer)),
				);

				const report = await runWith(layer)(
					Effect.gen(function* () {
						const repo = yield* makeAsyncSQLiteRepository({
							...customerSource,
							tableName: "events",
							protect: encrypted(),
							evolve: evolveCustomer,
							initial: initialCustomer,
						});

						const index = yield* makeSqliteAsyncSubjectIndex({
							sources: [protectedCustomer],
						});

						yield* repo.save(
							"cus-1",
							0,
							[registered("cus-1", "Ada Lovelace", "ada@example.org")],
							metadata,
						);
						yield* repo.save(
							"cus-2",
							0,
							[registered("cus-2", "Bob", "bob@example.org")],
							metadata,
						);
						yield* repo.save(
							"cus-2",
							1,
							[referred("cus-2", "cus-1")],
							metadata,
						);
						yield* repo.tombstone("cus-2");

						return {
							aggregates: yield* index.aggregatesOf("cus-2"),
							subjects: yield* index.subjectsIn({ from: 1, to: 1_000_000 }),
						};
					}),
				);

				expect(report.aggregates).toEqual([]);
				expect(report.subjects).toEqual(["cus-1"]);
			} finally {
				handle.close();
			}
		});
	}
});
