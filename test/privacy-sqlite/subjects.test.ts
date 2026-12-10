import { afterAll, describe, expect, it } from "bun:test";
import {
	type EventMetadata,
	defineProjection,
	onSync,
	personal,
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
	customerUpcastersV2,
	CustomerEventV2Codec,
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

// Version 2 renames the changed email: an event written at version 1 reads
// through the upcaster, and the export follows the current declaration.
const customerV2Source = {
	aggregateType: "Customer",
	events: CustomerEventV2Codec,
	schemaVersion: 2,
	subject: "id",
	protect: encrypted(),
	upcasters: customerUpcastersV2,
} as const;

// A decoded value that is not JSON: the counter stays a `BigInt` through
// the codec and would die on `JSON.stringify`.
const BigCounted = Schema.TaggedStruct("BigCounted", {
	id: Schema.String,
	count: personal(Schema.BigInt, { category: "identifier", erased: 0n }),
});

const bigSource = {
	aggregateType: "Big",
	events: Schema.toCodecJson(BigCounted),
	schemaVersion: 1,
	subject: "id",
} as const;

const emailChanged = (id: string, email: string): CustomerEvent => ({
	_tag: "EmailChanged",
	id,
	email,
});

const PingEvent = Schema.TaggedStruct("Ping", { id: Schema.String });

const pingSource = {
	aggregateType: "Ping",
	events: Schema.toCodecJson(PingEvent),
	schemaVersion: 1,
};

const pings = defineProjection({
	name: "pings",
	forget: "nothing to do",
	on: [
		onSync(pingSource, {
			Ping: () => Effect.void,
		}),
	],
});

const syncCustomers = defineProjection({
	name: "customers",
	forget: "nothing to do",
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
	forget: "nothing to do",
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
	forget: "nothing to do",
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
						const cus2Aggregates = yield* index.aggregatesOf("cus-2");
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
							cus2Aggregates,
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
				// Two events in cus-2's aggregate, named once.
				expect(report.cus2Aggregates).toEqual([["Customer", "cus-2"]]);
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

		it(`fails the whole save when the index insert fails on ${name}`, async () => {
			const handle = open();

			try {
				handle.db.exec(makeEventsTableSql());
				handle.db.exec(makeSqliteTombstonesTableSql());
				handle.db.exec(makeEventSubjectsTableSql());
				handle.db.exec(
					"CREATE TRIGGER refuse_subject_index BEFORE INSERT ON events_subjects BEGIN SELECT RAISE(ABORT, 'no index writes'); END",
				);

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

						const failed = repo.save(
							"cus-1",
							0,
							[registered("cus-1", "Ada Lovelace", "ada@example.org")],
							metadata,
						);

						expect(Result.isFailure(failed)).toBe(true);
					}),
				);

				expect(
					handle.db.all("SELECT * FROM events") as ReadonlyArray<unknown>,
				).toHaveLength(0);
				expect(
					handle.db.all(
						"SELECT * FROM events_subjects",
					) as ReadonlyArray<unknown>,
				).toHaveLength(0);
			} finally {
				handle.close();
			}
		});

		it(`fails the whole tagged append when the index insert fails on ${name}`, async () => {
			const handle = open();

			try {
				handle.db.exec(makeEventsTableSql());
				handle.db.exec(makeSqliteTombstonesTableSql());
				handle.db.exec(makeEventTagsTableSql());
				handle.db.exec(makeEventSubjectsTableSql());
				handle.db.exec(
					"CREATE TRIGGER refuse_subject_index BEFORE INSERT ON events_subjects BEGIN SELECT RAISE(ABORT, 'no index writes'); END",
				);

				const db = Layer.succeed(SqliteDatabase, handle.db);

				await Effect.runPromise(
					installSqliteSubjectKeys().pipe(Effect.provide(db)),
				);

				const layer = layerSqliteSubjectKeys().pipe(
					Layer.provideMerge(Layer.merge(db, wrapLayer)),
				);

				await runWith(layer)(
					Effect.gen(function* () {
						const tagged = yield* makeSqliteTaggedEventStore({
							...protectedTagged,
						});

						const failed = yield* Effect.flip(
							tagged.appendIf([{ event: referred("t-9", "cus-1"), tags: [] }]),
						);

						expect(failed._tag).toBe("StorageError");
					}),
				);

				expect(
					handle.db.all("SELECT * FROM events") as ReadonlyArray<unknown>,
				).toHaveLength(0);
				expect(
					handle.db.all(
						"SELECT * FROM events_subjects",
					) as ReadonlyArray<unknown>,
				).toHaveLength(0);
			} finally {
				handle.close();
			}
		});

		it(`reads renamed fields through an upcaster on ${name}`, async () => {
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

						// Written at version 1, read at version 2: the stored
						// index paths name `email`, the current declaration
						// names `contactEmail`.
						const index = yield* makeSqliteSubjectIndex({
							sources: [customerV2Source],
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
								"cus-1",
								1,
								[emailChanged("cus-1", "ada.new@example.org")],
								metadata,
							),
						);

						const events = yield* index.subjectEvents("cus-1");

						return {
							events,
							exported: yield* index.exportSubject("cus-1"),
						};
					}),
				);

				expect(report.events.map((event) => event.type)).toEqual([
					"CustomerRegistered",
					"EmailChanged",
				]);
				expect(report.events[1]?.paths).toEqual(["contactEmail"]);
				expect(report.events[1]?.event).toMatchObject({
					contactEmail: "ada.new@example.org",
				});
				expect(report.exported.events[1]?.data).toEqual({
					contactEmail: "ada.new@example.org",
				});
			} finally {
				handle.close();
			}
		});

		it(`exports a decoded value that is not JSON on ${name}`, async () => {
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
							...bigSource,
							tableName: "events",
							evolve: (state) => state,
							initial: (id: string) => ({ id }),
						});

						const index = yield* makeSqliteSubjectIndex({
							sources: [bigSource],
						});

						Result.getOrThrow(
							repo.save(
								"big-1",
								0,
								[{ _tag: "BigCounted", id: "big-1", count: 5n }],
								metadata,
							),
						);

						const events = yield* index.subjectEvents("big-1");

						return {
							events,
							exported: yield* index.exportSubject("big-1"),
						};
					}),
				);

				expect(report.events).toHaveLength(1);
				expect(report.events[0]?.paths).toEqual(["count"]);
				expect(report.events[0]?.event).toEqual({
					_tag: "BigCounted",
					id: "big-1",
					count: "5",
				});
				expect(report.exported.events[0]?.data).toEqual({ count: "5" });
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
						const appended = yield* tagged.appendIf([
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
							cus1Aggregates: yield* index.aggregatesOf("cus-1"),
							subjects: yield* index.subjectsIn({
								from: 1,
								to: 1_000_000,
								actedAs: true,
							}),
							taggedId: appended[0]?.stored.aggregateId ?? "",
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
				// Two events in cus-1's aggregate, named once.
				expect(report.cus1Aggregates).toEqual([
					["Customer", "cus-1"],
					["Customer", "cus-2"],
					["TaggedCustomer", report.taggedId],
				]);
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

		it(`fails the whole save when the index insert fails on ${name}`, async () => {
			const handle = await open();

			try {
				await handle.db.batch(
					[
						makeEventsTableSql(),
						makeSqliteTombstonesTableSql(),
						makeEventSubjectsTableSql(),
						"CREATE TRIGGER refuse_subject_index BEFORE INSERT ON events_subjects BEGIN SELECT RAISE(ABORT, 'no index writes'); END",
					].map((sql) => ({ sql })),
				);

				const db = Layer.succeed(SqliteAsyncDatabase, handle.db);

				await Effect.runPromise(
					installSqliteAsyncSubjectKeys().pipe(Effect.provide(db)),
				);

				const layer = layerSqliteAsyncSubjectKeys().pipe(
					Layer.provideMerge(Layer.merge(db, wrapLayer)),
				);

				await runWith(layer)(
					Effect.gen(function* () {
						const repo = yield* makeAsyncSQLiteRepository({
							...customerSource,
							tableName: "events",
							protect: encrypted(),
							evolve: evolveCustomer,
							initial: initialCustomer,
						});

						const failed = yield* Effect.flip(
							repo.save(
								"cus-1",
								0,
								[registered("cus-1", "Ada Lovelace", "ada@example.org")],
								metadata,
							),
						);

						expect(failed._tag).toBe("StorageError");
					}),
				);

				expect(
					(await handle.db.all(
						"SELECT * FROM events",
					)) as ReadonlyArray<unknown>,
				).toHaveLength(0);
				expect(
					(await handle.db.all(
						"SELECT * FROM events_subjects",
					)) as ReadonlyArray<unknown>,
				).toHaveLength(0);
			} finally {
				handle.close();
			}
		});

		it(`fails the whole tagged append when the index insert fails on ${name}`, async () => {
			const handle = await open();

			try {
				await handle.db.batch(
					[
						makeEventsTableSql(),
						makeSqliteTombstonesTableSql(),
						makeEventTagsTableSql(),
						makeEventSubjectsTableSql(),
						"CREATE TRIGGER refuse_subject_index BEFORE INSERT ON events_subjects BEGIN SELECT RAISE(ABORT, 'no index writes'); END",
					].map((sql) => ({ sql })),
				);

				const db = Layer.succeed(SqliteAsyncDatabase, handle.db);

				await Effect.runPromise(
					installSqliteAsyncSubjectKeys().pipe(Effect.provide(db)),
				);

				const layer = layerSqliteAsyncSubjectKeys().pipe(
					Layer.provideMerge(Layer.merge(db, wrapLayer)),
				);

				await runWith(layer)(
					Effect.gen(function* () {
						const tagged = yield* makeSqliteAsyncTaggedEventStore({
							...protectedTagged,
						});

						const failed = yield* Effect.flip(
							tagged.appendIf([{ event: referred("t-9", "cus-1"), tags: [] }]),
						);

						expect(failed._tag).toBe("StorageError");
					}),
				);

				expect(
					(await handle.db.all(
						"SELECT * FROM events",
					)) as ReadonlyArray<unknown>,
				).toHaveLength(0);
				expect(
					(await handle.db.all(
						"SELECT * FROM events_subjects",
					)) as ReadonlyArray<unknown>,
				).toHaveLength(0);
			} finally {
				handle.close();
			}
		});

		it(`reads renamed fields through an upcaster on ${name}`, async () => {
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
							sources: [customerV2Source],
						});

						yield* repo.save(
							"cus-1",
							0,
							[registered("cus-1", "Ada Lovelace", "ada@example.org")],
							metadata,
						);
						yield* repo.save(
							"cus-1",
							1,
							[emailChanged("cus-1", "ada.new@example.org")],
							metadata,
						);

						const events = yield* index.subjectEvents("cus-1");

						return {
							events,
							exported: yield* index.exportSubject("cus-1"),
						};
					}),
				);

				expect(report.events.map((event) => event.type)).toEqual([
					"CustomerRegistered",
					"EmailChanged",
				]);
				expect(report.events[1]?.paths).toEqual(["contactEmail"]);
				expect(report.events[1]?.event).toMatchObject({
					contactEmail: "ada.new@example.org",
				});
				expect(report.exported.events[1]?.data).toEqual({
					contactEmail: "ada.new@example.org",
				});
			} finally {
				handle.close();
			}
		});

		it(`exports a decoded value that is not JSON on ${name}`, async () => {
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
							...bigSource,
							tableName: "events",
							evolve: (state) => state,
							initial: (id: string) => ({ id }),
						});

						const index = yield* makeSqliteAsyncSubjectIndex({
							sources: [bigSource],
						});

						yield* repo.save(
							"big-1",
							0,
							[{ _tag: "BigCounted", id: "big-1", count: 5n }],
							metadata,
						);

						const events = yield* index.subjectEvents("big-1");

						return {
							events,
							exported: yield* index.exportSubject("big-1"),
						};
					}),
				);

				expect(report.events).toHaveLength(1);
				expect(report.events[0]?.paths).toEqual(["count"]);
				expect(report.events[0]?.event).toEqual({
					_tag: "BigCounted",
					id: "big-1",
					count: "5",
				});
				expect(report.exported.events[0]?.data).toEqual({ count: "5" });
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
