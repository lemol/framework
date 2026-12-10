import { afterAll, describe, expect, it } from "bun:test";
import {
	type BatchStatement,
	defineProjection,
	on,
	onSync,
} from "@lemol/framework/core";
import {
	AsyncSQLiteRepository,
	SqliteAsyncDatabase,
	SqliteDatabase,
	makeAsyncSQLiteRepository,
	makeSQLiteRepository,
	makeSnapshotsTableSql,
} from "@lemol/framework/eventstore-sqlite";
import {
	CommandBus,
	makeBatchCommandBusLayer,
} from "@lemol/framework/monolith-sqlite";
import { keptApart } from "@lemol/framework/privacy";
import {
	installSqliteAsyncErasure,
	installSqliteAsyncKeptValues,
	installSqliteAsyncSubjectKeys,
	installSqliteErasure,
	installSqliteKeptValues,
	installSqliteSubjectKeys,
	layerSqliteAsyncKeptValues,
	layerSqliteAsyncSubjectKeys,
	layerSqliteKeptValues,
	layerSqliteSubjectKeys,
	makeSqliteAsyncErasure,
	makeSqliteErasure,
} from "@lemol/framework/privacy-sqlite";
import {
	makeSqliteBatchProjector,
	makeSqliteEventStoreSchemaSql,
	makeSqliteProjector,
} from "@lemol/framework/utils-sqlite";
import { Context, Effect, Layer, Result, Schema } from "effect";
import {
	type Customer,
	type CustomerEvent,
	CustomerEventCodec,
	CustomerState,
	customerSource,
	evolveCustomer,
	initialCustomer,
	metadata,
	registered,
} from "../support/customer";
import { asyncSqliteDrivers, closeD1, sqliteDrivers } from "../support/sqlite";
import { wrapLayer } from "../support/subject-keys-suite";

const keptSource = { ...customerSource, protect: keptApart() } as const;

const customerConfig = {
	...keptSource,
	tableName: "events",
	evolve: evolveCustomer,
	initial: initialCustomer,
	snapshots: {
		tableName: "snapshots",
		codec: CustomerState,
		schemaVersion: 1,
		every: 2,
	},
} as const;

const snapshots = [{ aggregateType: "Customer", table: "snapshots" }] as const;

const forgetOptions = { reason: "erasure request", actor: "dpo" };

afterAll(closeD1);

const directorySchema =
	"CREATE TABLE directory (id TEXT PRIMARY KEY, name TEXT NOT NULL, email TEXT NOT NULL)";

interface DirectoryRow {
	readonly id: string;
	readonly name: string;
	readonly email: string;
}

const syncDirectoryHandlers = () => ({
	CustomerRegistered: (event: {
		readonly id: string;
		readonly name: string;
		readonly email: string;
	}) =>
		Effect.map(SqliteDatabase, (db) =>
			db.run(
				"INSERT INTO directory (id, name, email) VALUES (?, ?, ?) ON CONFLICT(id) DO UPDATE SET name = excluded.name, email = excluded.email",
				event.id,
				event.name,
				event.email,
			),
		),
	EmailChanged: (event: { readonly id: string; readonly email: string }) =>
		Effect.map(SqliteDatabase, (db) =>
			db.run(
				"UPDATE directory SET email = ? WHERE id = ?",
				event.email,
				event.id,
			),
		),
});

const asyncDirectoryHandlers = () => ({
	CustomerRegistered: (event: {
		readonly id: string;
		readonly name: string;
		readonly email: string;
	}) =>
		Effect.flatMap(SqliteAsyncDatabase, (db) =>
			Effect.promise(() =>
				db.batch([
					{
						sql: "INSERT INTO directory (id, name, email) VALUES (?, ?, ?) ON CONFLICT(id) DO UPDATE SET name = excluded.name, email = excluded.email",
						params: [event.id, event.name, event.email],
					},
				]),
			),
		),
	EmailChanged: (event: { readonly id: string; readonly email: string }) =>
		Effect.flatMap(SqliteAsyncDatabase, (db) =>
			Effect.promise(() =>
				db.batch([
					{
						sql: "UPDATE directory SET email = ? WHERE id = ?",
						params: [event.email, event.id],
					},
				]),
			),
		),
});

describe.each(sqliteDrivers)(
	"kept-apart forget on synchronous SQLite through %s",
	(_name, open) => {
		const run = async <A, E>(body: Effect.Effect<A, E, any>): Promise<A> => {
			const handle = open();

			try {
				for (const statement of makeSqliteEventStoreSchemaSql()) {
					handle.db.exec(statement);
				}

				handle.db.exec(makeSnapshotsTableSql("snapshots"));
				handle.db.exec(directorySchema);

				const dbLayer = Layer.succeed(SqliteDatabase, handle.db);
				const full = Layer.merge(
					layerSqliteSubjectKeys(),
					layerSqliteKeptValues(),
				).pipe(Layer.provideMerge(Layer.merge(dbLayer, wrapLayer)));

				return await Effect.runPromise(
					Effect.gen(function* () {
						yield* installSqliteSubjectKeys();
						yield* installSqliteKeptValues();
						yield* installSqliteErasure({ sources: [customerConfig] });

						return yield* body;
					}).pipe(Effect.provide(full as Layer.Layer<any>)),
				);
			} finally {
				handle.close();
			}
		};

		const seed = Effect.gen(function* () {
			const customers = yield* makeSQLiteRepository(customerConfig);

			Result.getOrThrow(
				customers.save(
					"cus-1",
					0,
					[registered("cus-1", "Alice", "alice@example.com")],
					metadata,
				),
			);
			Result.getOrThrow(
				customers.save(
					"cus-1",
					1,
					[
						{
							_tag: "EmailChanged",
							id: "cus-1",
							email: "alice+2@example.com",
						},
					],
					metadata,
				),
			);
			Result.getOrThrow(
				customers.save(
					"cus-2",
					0,
					[
						registered("cus-2", "Bob", "bob@example.com"),
						{
							_tag: "CustomerReferred",
							id: "cus-2",
							referrerId: "cus-1",
							note: "met at the fair",
							referrerName: "Alice",
							comment: "plain",
						},
					],
					metadata,
				),
			);

			// Each load replays its events, and writes a snapshot.
			Result.getOrThrow(customers.load("cus-1"));
			Result.getOrThrow(customers.load("cus-2"));

			return customers;
		});

		const subjectsOf = Effect.map(SqliteDatabase, (db) =>
			(
				db.all(
					"SELECT DISTINCT subject FROM personal_values ORDER BY subject",
				) as ReadonlyArray<{ readonly subject: string }>
			).map((row) => row.subject),
		);

		const directoryOf = Effect.map(
			SqliteDatabase,
			(db) =>
				db.all(
					"SELECT id, name, email FROM directory ORDER BY id",
				) as ReadonlyArray<DirectoryRow>,
		);

		it("deletes the subject's rows in the forgetting transaction, loads erased, and leaves another subject", async () => {
			const out = await run(
				Effect.gen(function* () {
					const customers = yield* seed;
					const erasure = yield* makeSqliteErasure({
						sources: [customerConfig],
						snapshots,
					});

					const before = yield* subjectsOf;
					const verifiedBefore = yield* erasure.verifyForgotten("cus-1");

					const projection = defineProjection({
						name: "directory",
						on: [onSync(keptSource, syncDirectoryHandlers())],
						forget: (subject) =>
							Effect.map(SqliteDatabase, (db) =>
								db.run("DELETE FROM directory WHERE id = ?", subject),
							),
						reset: Effect.map(SqliteDatabase, (db) =>
							db.run("DELETE FROM directory"),
						),
					});

					const projector = yield* makeSqliteProjector(projection);

					yield* projector.rebuild;

					const directoryBefore = yield* directoryOf;
					const forgotten = yield* erasure.forget("cus-1", forgetOptions);
					const after = yield* subjectsOf;

					const alice = Result.getOrThrow(customers.load("cus-1"));
					const bob = Result.getOrThrow(customers.load("cus-2"));

					yield* projector.catchUp;

					const directoryAfterCatchUp = yield* directoryOf;

					yield* projector.rebuild;

					const directoryAfterRebuild = yield* directoryOf;
					const verified = yield* erasure.verifyForgotten("cus-1");

					return {
						before,
						verifiedBefore: verifiedBefore.remaining.length,
						directoryBefore,
						forgotten,
						after,
						alice: alice.state,
						bob: bob.state,
						directoryAfterCatchUp,
						directoryAfterRebuild,
						verified: verified.remaining,
					};
				}),
			);

			expect(out.before).toContain("cus-1");
			expect(out.before).toContain("cus-2");
			expect(out.verifiedBefore).toBeGreaterThan(0);
			expect(out.directoryBefore).toEqual([
				{ id: "cus-1", name: "Alice", email: "alice+2@example.com" },
				{ id: "cus-2", name: "Bob", email: "bob@example.com" },
			]);
			expect(out.forgotten.subject).toBe("cus-1");
			expect(out.forgotten.appended).toBe(true);
			expect(out.after).not.toContain("cus-1");
			expect(out.after).toContain("cus-2");
			expect(out.alice).toEqual({
				id: "cus-1",
				name: "",
				email: "erased@invalid.example",
				active: true,
			});
			expect(out.bob).toEqual({
				id: "cus-2",
				name: "Bob",
				email: "bob@example.com",
				referrerId: "cus-1",
				referrerName: "",
				active: true,
			});
			expect(out.directoryAfterCatchUp).toEqual([
				{ id: "cus-2", name: "Bob", email: "bob@example.com" },
			]);
			expect(out.directoryAfterRebuild).toEqual([
				{ id: "cus-2", name: "Bob", email: "bob@example.com" },
			]);
			expect(out.verified).toEqual([]);
		});

		it("reports a values row put back for a forgotten subject", async () => {
			const out = await run(
				Effect.gen(function* () {
					yield* seed;

					const db = yield* SqliteDatabase;
					const erasure = yield* makeSqliteErasure({
						sources: [customerConfig],
						snapshots,
					});

					yield* erasure.forget("cus-1", forgetOptions);

					const empty = yield* erasure.verifyForgotten("cus-1");

					db.run(
						"INSERT INTO personal_values (owner, subject, aggregate_type, aggregate_id, fields, written_at) VALUES (?, ?, ?, ?, ?, ?)",
						"put-back",
						"cus-1",
						"Customer",
						"cus-1",
						JSON.stringify({
							"[0]": {
								value: "Alice",
								category: "name",
								path: "name",
								label: "name",
							},
						}),
						new Date().toISOString(),
					);

					const putBack = yield* erasure.verifyForgotten("cus-1");

					return { empty: empty.remaining, putBack: putBack.remaining };
				}),
			);

			expect(out.empty).toEqual([]);
			expect(out.putBack.length).toBeGreaterThan(0);
			expect(out.putBack[0]?.kind).toBe("event");
		});
	},
);

describe.each(asyncSqliteDrivers)(
	"kept-apart correct on asynchronous SQLite through %s",
	(_name, open) => {
		const run = async <A, E>(body: Effect.Effect<A, E, any>): Promise<A> => {
			const handle = await open();

			try {
				for (const statement of makeSqliteEventStoreSchemaSql()) {
					await handle.db.exec(statement);
				}

				await handle.db.exec(makeSnapshotsTableSql("snapshots"));
				await handle.db.exec(directorySchema);
				await handle.db.exec(
					"CREATE TABLE directory_inline (id TEXT PRIMARY KEY, name TEXT NOT NULL, email TEXT NOT NULL)",
				);

				const dbLayer = Layer.succeed(SqliteAsyncDatabase, handle.db);
				const full = Layer.merge(
					layerSqliteAsyncSubjectKeys(),
					layerSqliteAsyncKeptValues(),
				).pipe(Layer.provideMerge(Layer.merge(dbLayer, wrapLayer)));

				return await Effect.runPromise(
					Effect.gen(function* () {
						yield* installSqliteAsyncSubjectKeys();
						yield* installSqliteAsyncKeptValues();
						yield* installSqliteAsyncErasure({ sources: [customerConfig] });

						return yield* body;
					}).pipe(Effect.provide(full as Layer.Layer<any>)),
				);
			} finally {
				handle.close();
			}
		};

		const seed = Effect.gen(function* () {
			const customers = yield* makeAsyncSQLiteRepository(customerConfig);

			yield* customers.save(
				"cus-1",
				0,
				[registered("cus-1", "Alice", "alice@example.com")],
				metadata,
			);
			yield* customers.save(
				"cus-1",
				1,
				[
					{
						_tag: "EmailChanged",
						id: "cus-1",
						email: "alice+2@example.com",
					},
				],
				metadata,
			);
			yield* customers.save(
				"cus-2",
				0,
				[
					registered("cus-2", "Bob", "bob@example.com"),
					{
						_tag: "CustomerReferred",
						id: "cus-2",
						referrerId: "cus-1",
						note: "met at the fair",
						referrerName: "Alice",
						comment: "plain",
					},
				],
				metadata,
			);

			yield* customers.load("cus-1");
			yield* customers.load("cus-2");

			return customers;
		});

		it("corrects by category across events and snapshots, appends a $corrected marker without the value, and leaves no trace of the old value", async () => {
			const out = await run(
				Effect.gen(function* () {
					const customers = yield* seed;
					const db = yield* SqliteAsyncDatabase;
					const seen: Array<string> = [];
					const seenInline: Array<string> = [];

					const reloadInto =
						(table: string, seenInto: Array<string>) => (subject: string) =>
							Effect.gen(function* () {
								seenInto.push(subject);

								const loaded = yield* customers.load(subject);
								const database = yield* SqliteAsyncDatabase;

								yield* Effect.promise(() =>
									database.batch([
										{
											sql: `UPDATE ${table} SET name = ?, email = ? WHERE id = ?`,
											params: [loaded.state.name, loaded.state.email, subject],
										},
									]),
								);
							});

					const checkpointed = defineProjection({
						name: "directory",
						on: [on(keptSource, asyncDirectoryHandlers())],
						forget: (subject) =>
							Effect.flatMap(SqliteAsyncDatabase, (db) =>
								Effect.promise(() =>
									db.batch([
										{
											sql: "DELETE FROM directory WHERE id = ?",
											params: [subject],
										},
									]),
								),
							),
						reset: Effect.flatMap(SqliteAsyncDatabase, (db) =>
							Effect.promise(() =>
								db.batch([{ sql: "DELETE FROM directory" }]),
							),
						),
						correct: reloadInto("directory", seen),
					});

					// An inline hook on an asynchronous SQLite can only write: its
					// statements join the correcting batch, so it writes the value
					// under test rather than reading it back.
					const inlineCorrect = (subject: string) =>
						Effect.flatMap(SqliteDatabase, (recorder) =>
							Effect.sync(() => {
								seenInline.push(subject);
								recorder.run(
									"UPDATE directory_inline SET name = ? WHERE id = ?",
									"Ada King",
									subject,
								);
							}),
						);

					// Inline-only: it never rebuilds, so its event handlers never
					// run — they only fix its services to the recorder's.
					const inline = defineProjection({
						name: "directory-inline",
						on: [on(keptSource, syncDirectoryHandlers())],
						forget: (subject) =>
							Effect.map(SqliteDatabase, (db) =>
								db.run("DELETE FROM directory_inline WHERE id = ?", subject),
							),
						reset: Effect.map(SqliteDatabase, (db) =>
							db.run("DELETE FROM directory_inline"),
						),
						correct: inlineCorrect,
					});

					const projector = yield* makeSqliteBatchProjector(checkpointed);

					yield* projector.rebuild;

					yield* Effect.promise(() =>
						db.batch([
							{
								sql: "INSERT INTO directory_inline (id, name, email) VALUES (?, ?, ?) ON CONFLICT(id) DO UPDATE SET name = excluded.name, email = excluded.email",
								params: ["cus-1", "Alice", "alice+2@example.com"],
							},
							{
								sql: "INSERT INTO directory_inline (id, name, email) VALUES (?, ?, ?) ON CONFLICT(id) DO UPDATE SET name = excluded.name, email = excluded.email",
								params: ["cus-2", "Bob", "bob@example.com"],
							},
						]),
					);

					const erasure = yield* makeSqliteAsyncErasure({
						sources: [customerConfig],
						snapshots,
						projections: [inline],
					});

					const corrected = yield* erasure.correct("cus-1", {
						category: "name",
						value: "Ada King",
						reason: "legal name change",
						actor: "dpo",
					});

					const dump = () =>
						Effect.gen(function* () {
							const events = yield* Effect.promise(() =>
								db.all<{
									readonly aggregate_type: string;
									readonly aggregate_id: string;
									readonly event_type: string;
									readonly payload: string;
								}>(
									"SELECT aggregate_type, aggregate_id, event_type, payload FROM events ORDER BY global_seq",
								),
							);

							const snapshotsRows = yield* Effect.promise(() =>
								db.all<{
									readonly aggregate_id: string;
									readonly payload: string;
								}>(
									"SELECT aggregate_id, payload FROM snapshots ORDER BY aggregate_id",
								),
							);

							const values = yield* Effect.promise(() =>
								db.all<{
									readonly owner: string;
									readonly subject: string;
									readonly fields: string;
								}>(
									"SELECT owner, subject, fields FROM personal_values ORDER BY owner, subject",
								),
							);

							return { events, snapshots: snapshotsRows, values };
						});

					const tablesAfterCorrect = yield* dump();

					const noSnapshots = yield* makeAsyncSQLiteRepository({
						...keptSource,
						tableName: "events",
						evolve: evolveCustomer,
						initial: initialCustomer,
					});

					const aliceFromEvents = yield* noSnapshots.load("cus-1");
					const aliceFromLoad = yield* customers.load("cus-1");
					const bobFromLoad = yield* customers.load("cus-2");

					const tablesAfterReload = yield* dump();

					yield* projector.catchUp;

					const directoryAfterCatchUp = yield* Effect.promise(() =>
						db.all<DirectoryRow>(
							"SELECT id, name, email FROM directory ORDER BY id",
						),
					);

					yield* projector.rebuild;

					const directoryAfterRebuild = yield* Effect.promise(() =>
						db.all<DirectoryRow>(
							"SELECT id, name, email FROM directory ORDER BY id",
						),
					);

					const inlineRows = yield* Effect.promise(() =>
						db.all<DirectoryRow>(
							"SELECT id, name, email FROM directory_inline ORDER BY id",
						),
					);

					return {
						corrected,
						tablesAfterCorrect,
						tablesAfterReload,
						aliceFromEvents: aliceFromEvents.state,
						aliceFromLoad: aliceFromLoad.state,
						bobFromLoad: bobFromLoad.state,
						seen,
						seenInline,
						directoryAfterCatchUp,
						directoryAfterRebuild,
						inlineRows,
					};
				}),
			);

			expect(out.corrected.subject).toBe("cus-1");
			expect(out.corrected.target).toEqual({ category: "name" });
			expect(out.corrected.fieldsUpdated).toBe(2);
			expect(out.corrected.rowsUpdated).toBe(2);
			expect(out.corrected.snapshotsDeleted).toBe(2);
			expect(out.aliceFromEvents).toMatchObject({
				id: "cus-1",
				name: "Ada King",
				email: "alice+2@example.com",
			});
			expect(out.aliceFromLoad).toMatchObject({
				id: "cus-1",
				name: "Ada King",
				email: "alice+2@example.com",
			});
			expect(out.bobFromLoad).toMatchObject({
				id: "cus-2",
				name: "Bob",
				email: "bob@example.com",
				referrerId: "cus-1",
				referrerName: "Ada King",
			});

			for (const tables of [out.tablesAfterCorrect, out.tablesAfterReload]) {
				const raw = JSON.stringify([
					tables.events,
					tables.snapshots,
					tables.values,
				]);

				expect(raw).not.toContain("Alice");
				expect(JSON.stringify(tables.events)).not.toContain("Ada King");
			}

			const markers = out.tablesAfterCorrect.events.filter(
				(event) => event.aggregate_type === "$corrected",
			);

			expect(markers).toHaveLength(1);
			expect(markers[0]).toMatchObject({
				aggregate_id: "cus-1",
				event_type: "SubjectCorrected",
			});
			expect(JSON.parse(markers[0]!.payload)).toEqual({
				_tag: "SubjectCorrected",
				subject: "cus-1",
				target: { category: "name" },
				reason: "legal name change",
				actor: "dpo",
			});

			expect(out.seen).toEqual(["cus-1", "cus-1"]);
			expect(out.seenInline).toEqual(["cus-1"]);
			expect(out.directoryAfterCatchUp).toEqual([
				{ id: "cus-1", name: "Ada King", email: "alice+2@example.com" },
				{ id: "cus-2", name: "Bob", email: "bob@example.com" },
			]);
			expect(out.directoryAfterRebuild).toEqual([
				{ id: "cus-1", name: "Ada King", email: "alice+2@example.com" },
				{ id: "cus-2", name: "Bob", email: "bob@example.com" },
			]);
			expect(out.inlineRows).toEqual([
				{ id: "cus-1", name: "Ada King", email: "alice+2@example.com" },
				{ id: "cus-2", name: "Bob", email: "bob@example.com" },
			]);
		});

		it("corrects by event and path, updating only that event", async () => {
			const out = await run(
				Effect.gen(function* () {
					yield* seed;

					const db = yield* SqliteAsyncDatabase;
					const emailEvent = yield* Effect.promise(() =>
						db.get<{ readonly event_id: string }>(
							"SELECT event_id FROM events WHERE aggregate_id = 'cus-1' AND event_type = 'EmailChanged'",
						),
					);

					const erasure = yield* makeSqliteAsyncErasure({
						sources: [customerConfig],
						snapshots,
					});

					const corrected = yield* erasure.correct("cus-1", {
						eventId: emailEvent!.event_id,
						path: "email",
						value: "ada@example.com",
						reason: "typo",
						actor: "support",
					});

					const customers = yield* makeAsyncSQLiteRepository(customerConfig);
					const alice = yield* customers.load("cus-1");

					const events = yield* Effect.promise(() =>
						db.all<{ readonly payload: string }>("SELECT payload FROM events"),
					);

					const snapshotsRows = yield* Effect.promise(() =>
						db.all<{ readonly payload: string }>(
							"SELECT payload FROM snapshots",
						),
					);

					const values = yield* Effect.promise(() =>
						db.all<{ readonly fields: string }>(
							"SELECT fields FROM personal_values",
						),
					);

					return {
						eventId: emailEvent!.event_id,
						corrected,
						alice: alice.state,
						tables: { events, snapshots: snapshotsRows, values },
					};
				}),
			);

			expect(out.corrected.target).toEqual({
				eventId: out.eventId,
				path: "email",
			});
			expect(out.corrected.fieldsUpdated).toBe(1);
			expect(out.corrected.rowsUpdated).toBe(1);
			expect(out.alice).toMatchObject({
				id: "cus-1",
				name: "Alice",
				email: "ada@example.com",
			});

			const raw = JSON.stringify([
				out.tables.events,
				out.tables.snapshots,
				out.tables.values,
			]);

			expect(raw).not.toContain("alice+2@example.com");
			expect(JSON.stringify(out.tables.values)).toContain("alice@example.com");
			expect(JSON.stringify(out.tables.events)).not.toContain(
				"ada@example.com",
			);
		});

		it("refuses correct for a forgotten subject and for a reference value", async () => {
			const out = await run(
				Effect.gen(function* () {
					yield* seed;

					const erasure = yield* makeSqliteAsyncErasure({
						sources: [customerConfig],
						snapshots,
					});

					yield* erasure.forget("cus-1", forgetOptions);

					const forgotten = yield* Effect.result(
						erasure.correct("cus-1", { category: "name", value: "Ada King" }),
					);

					const reference = yield* Effect.result(
						erasure.correct("cus-2", {
							category: "name",
							value: "pv1.KEPT.label.erased",
						}),
					);

					const verified = yield* erasure.verifyForgotten("cus-1");

					return {
						forgotten: Result.isFailure(forgotten)
							? (forgotten.failure as { readonly _tag: string })._tag
							: "success",
						reference: Result.isFailure(reference)
							? (reference.failure as { readonly _tag: string })._tag
							: "success",
						verified: verified.remaining,
					};
				}),
			);

			expect(out.forgotten).toBe("SubjectForgotten");
			expect(out.reference).toBe("SerializationError");
			expect(out.verified).toEqual([]);
		});
	},
);

describe.each(sqliteDrivers)(
	"kept-apart correct on synchronous SQLite through %s",
	(_name, open) => {
		const run = async <A, E>(body: Effect.Effect<A, E, any>): Promise<A> => {
			const handle = open();

			try {
				for (const statement of makeSqliteEventStoreSchemaSql()) {
					handle.db.exec(statement);
				}

				handle.db.exec(makeSnapshotsTableSql("snapshots"));
				handle.db.exec(directorySchema);
				handle.db.exec(
					"CREATE TABLE directory_inline (id TEXT PRIMARY KEY, name TEXT NOT NULL, email TEXT NOT NULL)",
				);

				const dbLayer = Layer.succeed(SqliteDatabase, handle.db);
				const full = Layer.merge(
					layerSqliteSubjectKeys(),
					layerSqliteKeptValues(),
				).pipe(Layer.provideMerge(Layer.merge(dbLayer, wrapLayer)));

				return await Effect.runPromise(
					Effect.gen(function* () {
						yield* installSqliteSubjectKeys();
						yield* installSqliteKeptValues();
						yield* installSqliteErasure({ sources: [customerConfig] });

						return yield* body;
					}).pipe(Effect.provide(full as Layer.Layer<any>)),
				);
			} finally {
				handle.close();
			}
		};

		const seed = Effect.gen(function* () {
			const customers = yield* makeSQLiteRepository(customerConfig);

			Result.getOrThrow(
				customers.save(
					"cus-1",
					0,
					[registered("cus-1", "Alice", "alice@example.com")],
					metadata,
				),
			);
			Result.getOrThrow(
				customers.save(
					"cus-1",
					1,
					[
						{
							_tag: "EmailChanged",
							id: "cus-1",
							email: "alice+2@example.com",
						},
					],
					metadata,
				),
			);
			Result.getOrThrow(
				customers.save(
					"cus-2",
					0,
					[
						registered("cus-2", "Bob", "bob@example.com"),
						{
							_tag: "CustomerReferred",
							id: "cus-2",
							referrerId: "cus-1",
							note: "met at the fair",
							referrerName: "Alice",
							comment: "plain",
						},
					],
					metadata,
				),
			);

			Result.getOrThrow(customers.load("cus-1"));
			Result.getOrThrow(customers.load("cus-2"));

			return customers;
		});

		it("corrects by category across events and snapshots, appends a $corrected marker without the value, and leaves no trace of the old value", async () => {
			const out = await run(
				Effect.gen(function* () {
					const customers = yield* seed;
					const db = yield* SqliteDatabase;
					const seen: Array<string> = [];
					const seenInline: Array<string> = [];

					const reloadInto =
						(table: string, seenInto: Array<string>) => (subject: string) =>
							Effect.gen(function* () {
								seenInto.push(subject);

								const loaded = Result.getOrThrow(customers.load(subject));
								const database = yield* SqliteDatabase;

								database.run(
									`UPDATE ${table} SET name = ?, email = ? WHERE id = ?`,
									loaded.state.name,
									loaded.state.email,
									subject,
								);
							});

					const checkpointed = defineProjection({
						name: "directory",
						on: [onSync(keptSource, syncDirectoryHandlers())],
						forget: (subject) =>
							Effect.map(SqliteDatabase, (db) =>
								db.run("DELETE FROM directory WHERE id = ?", subject),
							),
						reset: Effect.map(SqliteDatabase, (db) =>
							db.run("DELETE FROM directory"),
						),
						correct: reloadInto("directory", seen),
					});

					// An inline hook runs inside the correcting transaction, where a
					// repository load cannot run: it reads the values table itself.
					const inlineCorrect = (subject: string) =>
						Effect.gen(function* () {
							seenInline.push(subject);

							const database = yield* SqliteDatabase;
							const rows = database.all(
								"SELECT fields FROM personal_values WHERE subject = ? AND owner NOT LIKE 'snapshot:%'",
								subject,
							) as ReadonlyArray<{ readonly fields: string }>;

							let name: string | undefined;

							for (const row of rows) {
								const fields = JSON.parse(row.fields) as Record<
									string,
									{ readonly category: string; readonly value: unknown }
								>;

								for (const field of Object.values(fields)) {
									if (
										field.category === "name" &&
										typeof field.value === "string"
									) {
										name = field.value;
									}
								}
							}

							if (name !== undefined) {
								database.run(
									"UPDATE directory_inline SET name = ? WHERE id = ?",
									name,
									subject,
								);
							}
						});

					const inline = defineProjection({
						name: "directory-inline",
						on: [
							onSync(keptSource, {
								CustomerRegistered: (event: {
									readonly id: string;
									readonly name: string;
									readonly email: string;
								}) =>
									Effect.map(SqliteDatabase, (db) =>
										db.run(
											"INSERT INTO directory_inline (id, name, email) VALUES (?, ?, ?) ON CONFLICT(id) DO UPDATE SET name = excluded.name, email = excluded.email",
											event.id,
											event.name,
											event.email,
										),
									),
								EmailChanged: (event: {
									readonly id: string;
									readonly email: string;
								}) =>
									Effect.map(SqliteDatabase, (db) =>
										db.run(
											"UPDATE directory_inline SET email = ? WHERE id = ?",
											event.email,
											event.id,
										),
									),
							}),
						],
						forget: (subject) =>
							Effect.map(SqliteDatabase, (db) =>
								db.run("DELETE FROM directory_inline WHERE id = ?", subject),
							),
						reset: Effect.map(SqliteDatabase, (db) =>
							db.run("DELETE FROM directory_inline"),
						),
						correct: inlineCorrect,
					});

					const projector = yield* makeSqliteProjector(checkpointed);

					yield* projector.rebuild;

					db.run(
						"INSERT INTO directory_inline (id, name, email) VALUES (?, ?, ?)",
						"cus-1",
						"Alice",
						"alice+2@example.com",
					);
					db.run(
						"INSERT INTO directory_inline (id, name, email) VALUES (?, ?, ?)",
						"cus-2",
						"Bob",
						"bob@example.com",
					);

					const erasure = yield* makeSqliteErasure({
						sources: [customerConfig],
						snapshots,
						projections: [inline],
					});

					const corrected = yield* erasure.correct("cus-1", {
						category: "name",
						value: "Ada King",
						reason: "legal name change",
						actor: "dpo",
					});

					const dump = () => ({
						events: db.all(
							"SELECT aggregate_type, aggregate_id, event_type, payload FROM events ORDER BY global_seq",
						) as ReadonlyArray<{
							readonly aggregate_type: string;
							readonly aggregate_id: string;
							readonly event_type: string;
							readonly payload: string;
						}>,
						snapshots: db.all(
							"SELECT aggregate_id, payload FROM snapshots ORDER BY aggregate_id",
						) as ReadonlyArray<{
							readonly aggregate_id: string;
							readonly payload: string;
						}>,
						values: db.all(
							"SELECT owner, subject, fields FROM personal_values ORDER BY owner, subject",
						) as ReadonlyArray<{
							readonly owner: string;
							readonly subject: string;
							readonly fields: string;
						}>,
					});

					const tablesAfterCorrect = dump();

					const noSnapshots = yield* makeSQLiteRepository({
						...keptSource,
						tableName: "events",
						evolve: evolveCustomer,
						initial: initialCustomer,
					});

					const aliceFromEvents = Result.getOrThrow(noSnapshots.load("cus-1"));
					const aliceFromLoad = Result.getOrThrow(customers.load("cus-1"));
					const bobFromLoad = Result.getOrThrow(customers.load("cus-2"));

					const tablesAfterReload = dump();

					yield* projector.catchUp;

					const directoryAfterCatchUp = db.all(
						"SELECT id, name, email FROM directory ORDER BY id",
					) as ReadonlyArray<DirectoryRow>;

					yield* projector.rebuild;

					const directoryAfterRebuild = db.all(
						"SELECT id, name, email FROM directory ORDER BY id",
					) as ReadonlyArray<DirectoryRow>;

					const inlineRows = db.all(
						"SELECT id, name, email FROM directory_inline ORDER BY id",
					) as ReadonlyArray<DirectoryRow>;

					return {
						corrected,
						tablesAfterCorrect,
						tablesAfterReload,
						aliceFromEvents: aliceFromEvents.state,
						aliceFromLoad: aliceFromLoad.state,
						bobFromLoad: bobFromLoad.state,
						seen,
						seenInline,
						directoryAfterCatchUp,
						directoryAfterRebuild,
						inlineRows,
					};
				}),
			);

			expect(out.corrected.subject).toBe("cus-1");
			expect(out.corrected.target).toEqual({ category: "name" });
			expect(out.corrected.fieldsUpdated).toBe(2);
			expect(out.corrected.rowsUpdated).toBe(2);
			expect(out.corrected.snapshotsDeleted).toBe(2);
			expect(out.aliceFromEvents).toMatchObject({
				id: "cus-1",
				name: "Ada King",
				email: "alice+2@example.com",
			});
			expect(out.aliceFromLoad).toMatchObject({
				id: "cus-1",
				name: "Ada King",
				email: "alice+2@example.com",
			});
			expect(out.bobFromLoad).toMatchObject({
				id: "cus-2",
				name: "Bob",
				email: "bob@example.com",
				referrerId: "cus-1",
				referrerName: "Ada King",
			});

			for (const tables of [out.tablesAfterCorrect, out.tablesAfterReload]) {
				const raw = JSON.stringify([
					tables.events,
					tables.snapshots,
					tables.values,
				]);

				expect(raw).not.toContain("Alice");
				expect(JSON.stringify(tables.events)).not.toContain("Ada King");
			}

			const markers = out.tablesAfterCorrect.events.filter(
				(event) => event.aggregate_type === "$corrected",
			);

			expect(markers).toHaveLength(1);
			expect(markers[0]).toMatchObject({
				aggregate_id: "cus-1",
				event_type: "SubjectCorrected",
			});
			expect(JSON.parse(markers[0]!.payload)).toEqual({
				_tag: "SubjectCorrected",
				subject: "cus-1",
				target: { category: "name" },
				reason: "legal name change",
				actor: "dpo",
			});

			// The checkpointed hook runs at catch-up and again at rebuild; the
			// inline hook runs once, in the correcting transaction.
			expect(out.seen).toEqual(["cus-1", "cus-1"]);
			expect(out.seenInline).toEqual(["cus-1"]);
			expect(out.directoryAfterCatchUp).toEqual([
				{ id: "cus-1", name: "Ada King", email: "alice+2@example.com" },
				{ id: "cus-2", name: "Bob", email: "bob@example.com" },
			]);
			expect(out.directoryAfterRebuild).toEqual([
				{ id: "cus-1", name: "Ada King", email: "alice+2@example.com" },
				{ id: "cus-2", name: "Bob", email: "bob@example.com" },
			]);
			expect(out.inlineRows).toEqual([
				{ id: "cus-1", name: "Ada King", email: "alice+2@example.com" },
				{ id: "cus-2", name: "Bob", email: "bob@example.com" },
			]);
		});

		it("corrects by event and path, updating only that event", async () => {
			const out = await run(
				Effect.gen(function* () {
					yield* seed;

					const db = yield* SqliteDatabase;
					const emailEvent = db.get(
						"SELECT event_id, payload FROM events WHERE aggregate_id = 'cus-1' AND event_type = 'EmailChanged'",
					) as { readonly event_id: string };

					const erasure = yield* makeSqliteErasure({
						sources: [customerConfig],
						snapshots,
					});

					const corrected = yield* erasure.correct("cus-1", {
						eventId: emailEvent.event_id,
						path: "email",
						value: "ada@example.com",
						reason: "typo",
						actor: "support",
					});

					const customers = yield* makeSQLiteRepository(customerConfig);
					const alice = Result.getOrThrow(customers.load("cus-1"));

					const tables = {
						events: db.all("SELECT payload FROM events") as ReadonlyArray<{
							readonly payload: string;
						}>,
						snapshots: db.all(
							"SELECT payload FROM snapshots",
						) as ReadonlyArray<{
							readonly payload: string;
						}>,
						values: db.all(
							"SELECT fields FROM personal_values",
						) as ReadonlyArray<{
							readonly fields: string;
						}>,
					};

					return {
						eventId: emailEvent.event_id,
						corrected,
						alice: alice.state,
						tables,
					};
				}),
			);

			expect(out.corrected.target).toEqual({
				eventId: out.eventId,
				path: "email",
			});
			expect(out.corrected.fieldsUpdated).toBe(1);
			expect(out.corrected.rowsUpdated).toBe(1);
			expect(out.alice).toMatchObject({
				id: "cus-1",
				name: "Alice",
				email: "ada@example.com",
			});

			const raw = JSON.stringify([
				out.tables.events,
				out.tables.snapshots,
				out.tables.values,
			]);

			expect(raw).not.toContain("alice+2@example.com");
			expect(JSON.stringify(out.tables.values)).toContain("alice@example.com");
			expect(JSON.stringify(out.tables.events)).not.toContain(
				"ada@example.com",
			);
		});

		it("refuses correct for a forgotten subject and for a reference value", async () => {
			const out = await run(
				Effect.gen(function* () {
					yield* seed;

					const erasure = yield* makeSqliteErasure({
						sources: [customerConfig],
						snapshots,
					});

					yield* erasure.forget("cus-1", forgetOptions);

					const forgotten = yield* Effect.result(
						erasure.correct("cus-1", { category: "name", value: "Ada King" }),
					);

					const reference = yield* Effect.result(
						erasure.correct("cus-2", {
							category: "name",
							value: "pv1.KEPT.label.erased",
						}),
					);

					const verified = yield* erasure.verifyForgotten("cus-1");

					return {
						forgotten: Result.isFailure(forgotten)
							? (forgotten.failure as { readonly _tag: string })._tag
							: "success",
						reference: Result.isFailure(reference)
							? (reference.failure as { readonly _tag: string })._tag
							: "success",
						verified: verified.remaining,
					};
				}),
			);

			expect(out.forgotten).toBe("SubjectForgotten");
			expect(out.reference).toBe("SerializationError");
			expect(out.verified).toEqual([]);
		});
	},
);

describe.each(asyncSqliteDrivers)(
	"kept-apart forget on asynchronous SQLite through %s",
	(_name, open) => {
		const run = async <A, E>(body: Effect.Effect<A, E, any>): Promise<A> => {
			const handle = await open();

			try {
				for (const statement of makeSqliteEventStoreSchemaSql()) {
					await handle.db.exec(statement);
				}

				await handle.db.exec(makeSnapshotsTableSql("snapshots"));
				await handle.db.exec(directorySchema);

				const dbLayer = Layer.succeed(SqliteAsyncDatabase, handle.db);
				const full = Layer.merge(
					layerSqliteAsyncSubjectKeys(),
					layerSqliteAsyncKeptValues(),
				).pipe(Layer.provideMerge(Layer.merge(dbLayer, wrapLayer)));

				return await Effect.runPromise(
					Effect.gen(function* () {
						yield* installSqliteAsyncSubjectKeys();
						yield* installSqliteAsyncKeptValues();
						yield* installSqliteAsyncErasure({ sources: [customerConfig] });

						return yield* body;
					}).pipe(Effect.provide(full as Layer.Layer<any>)),
				);
			} finally {
				handle.close();
			}
		};

		// The async repository saves and loads as effects, not results.
		const seed = Effect.gen(function* () {
			const customers = yield* makeAsyncSQLiteRepository(customerConfig);

			yield* customers.save(
				"cus-1",
				0,
				[registered("cus-1", "Alice", "alice@example.com")],
				metadata,
			);
			yield* customers.save(
				"cus-1",
				1,
				[
					{
						_tag: "EmailChanged",
						id: "cus-1",
						email: "alice+2@example.com",
					},
				],
				metadata,
			);
			yield* customers.save(
				"cus-2",
				0,
				[
					registered("cus-2", "Bob", "bob@example.com"),
					{
						_tag: "CustomerReferred",
						id: "cus-2",
						referrerId: "cus-1",
						note: "met at the fair",
						referrerName: "Alice",
						comment: "plain",
					},
				],
				metadata,
			);

			yield* customers.load("cus-1");
			yield* customers.load("cus-2");

			return customers;
		});

		const subjectsOf = Effect.flatMap(SqliteAsyncDatabase, (db) =>
			Effect.promise(() =>
				db
					.all<{ readonly subject: string }>(
						"SELECT DISTINCT subject FROM personal_values ORDER BY subject",
					)
					.then((rows) => rows.map((row) => row.subject)),
			),
		);

		const directoryOf = Effect.flatMap(SqliteAsyncDatabase, (db) =>
			Effect.promise(() =>
				db.all<DirectoryRow>(
					"SELECT id, name, email FROM directory ORDER BY id",
				),
			),
		);

		it("deletes the subject's rows in the forgetting batch, loads erased, and leaves another subject", async () => {
			const out = await run(
				Effect.gen(function* () {
					const customers = yield* seed;
					const erasure = yield* makeSqliteAsyncErasure({
						sources: [customerConfig],
						snapshots,
					});

					const before = yield* subjectsOf;
					const verifiedBefore = yield* erasure.verifyForgotten("cus-1");

					const projection = defineProjection({
						name: "directory",
						on: [on(keptSource, asyncDirectoryHandlers())],
						forget: (subject) =>
							Effect.flatMap(SqliteAsyncDatabase, (db) =>
								Effect.promise(() =>
									db.batch([
										{
											sql: "DELETE FROM directory WHERE id = ?",
											params: [subject],
										},
									]),
								),
							),
						reset: Effect.flatMap(SqliteAsyncDatabase, (db) =>
							Effect.promise(() =>
								db.batch([{ sql: "DELETE FROM directory" }]),
							),
						),
					});

					const projector = yield* makeSqliteBatchProjector(projection);

					yield* projector.rebuild;

					const directoryBefore = yield* directoryOf;
					const forgotten = yield* erasure.forget("cus-1", forgetOptions);
					const after = yield* subjectsOf;

					const alice = yield* customers.load("cus-1");
					const bob = yield* customers.load("cus-2");

					yield* projector.catchUp;

					const directoryAfterCatchUp = yield* directoryOf;

					yield* projector.rebuild;

					const directoryAfterRebuild = yield* directoryOf;
					const verified = yield* erasure.verifyForgotten("cus-1");

					return {
						before,
						verifiedBefore: verifiedBefore.remaining.length,
						directoryBefore,
						forgotten,
						after,
						alice: alice.state,
						bob: bob.state,
						directoryAfterCatchUp,
						directoryAfterRebuild,
						verified: verified.remaining,
					};
				}),
			);

			expect(out.before).toContain("cus-1");
			expect(out.before).toContain("cus-2");
			expect(out.verifiedBefore).toBeGreaterThan(0);
			expect(out.directoryBefore).toEqual([
				{ id: "cus-1", name: "Alice", email: "alice+2@example.com" },
				{ id: "cus-2", name: "Bob", email: "bob@example.com" },
			]);
			expect(out.forgotten.subject).toBe("cus-1");
			expect(out.forgotten.appended).toBe(true);
			expect(out.after).not.toContain("cus-1");
			expect(out.after).toContain("cus-2");
			expect(out.alice).toEqual({
				id: "cus-1",
				name: "",
				email: "erased@invalid.example",
				active: true,
			});
			expect(out.bob).toEqual({
				id: "cus-2",
				name: "Bob",
				email: "bob@example.com",
				referrerId: "cus-1",
				referrerName: "",
				active: true,
			});
			expect(out.directoryAfterCatchUp).toEqual([
				{ id: "cus-2", name: "Bob", email: "bob@example.com" },
			]);
			expect(out.directoryAfterRebuild).toEqual([
				{ id: "cus-2", name: "Bob", email: "bob@example.com" },
			]);
			expect(out.verified).toEqual([]);
		});

		it("refuses an append whose batch a forget slips in before, leaving no row and no event", async () => {
			const out = await run(
				Effect.gen(function* () {
					const customers = yield* seed;
					const db = yield* SqliteAsyncDatabase;
					const erasure = yield* makeSqliteAsyncErasure({
						sources: [customerConfig],
						snapshots,
					});

					yield* customers.save(
						"cus-3",
						0,
						[registered("cus-3", "Carol", "carol@example.com")],
						metadata,
					);

					const eventIdsOf = Effect.promise(() =>
						db
							.all<{ readonly event_id: string }>(
								"SELECT event_id FROM events WHERE aggregate_type = 'Customer' AND aggregate_id = 'cus-3'",
							)
							.then((rows) => rows.map((row) => row.event_id)),
					);

					const valueOwnersOf = Effect.promise(() =>
						db.all<{ readonly owner: string }>(
							"SELECT owner FROM personal_values WHERE subject = 'cus-3'",
						),
					);

					const before = (yield* eventIdsOf).length;

					// A forget that commits after the append's encode but before
					// its batch: without an in-batch guard the values land and
					// the load reads them back.
					const rawBatch = db.batch.bind(db);
					let armed = true;

					(db as unknown as { batch: typeof db.batch }).batch = async (
						statements: ReadonlyArray<BatchStatement>,
					) => {
						if (armed) {
							armed = false;
							await Effect.runPromise(erasure.forget("cus-3", forgetOptions));
						}

						return rawBatch(statements);
					};

					const write = yield* Effect.result(
						customers.save(
							"cus-3",
							1,
							[
								{
									_tag: "EmailChanged",
									id: "cus-3",
									email: "carol+2@example.com",
								},
							],
							metadata,
						),
					);

					(db as unknown as { batch: typeof db.batch }).batch = rawBatch;

					const after = (yield* eventIdsOf).length;
					const values = yield* valueOwnersOf;
					const verified = yield* erasure.verifyForgotten("cus-3");
					const bob = yield* customers.load("cus-2");

					return {
						write: Result.isFailure(write)
							? (write.failure as { readonly _tag: string })._tag
							: "success",
						before,
						after,
						values,
						verified: verified.remaining,
						bob: bob.state,
					};
				}),
			);

			expect(out.write).toBe("SubjectForgotten");
			expect(out.after).toBe(out.before);
			expect(out.values).toEqual([]);
			expect(out.verified).toEqual([]);
			expect(out.bob.name).toBe("Bob");
		});

		it("fails a batch-bus dispatch for a forgotten subject with SubjectForgotten", async () => {
			const ChangeEmail = Schema.TaggedStruct("ChangeEmail", {
				id: Schema.String,
				email: Schema.String,
			});

			type ChangeEmail = Schema.Schema.Type<typeof ChangeEmail>;

			const out = await run(
				Effect.gen(function* () {
					const customers = yield* seed;
					const db = yield* SqliteAsyncDatabase;
					const erasure = yield* makeSqliteAsyncErasure({
						sources: [customerConfig],
						snapshots,
					});

					yield* erasure.forget("cus-1", forgetOptions);

					const RepoTag =
						Context.Service<
							AsyncSQLiteRepository<string, Customer, CustomerEvent>
						>("KeptApartCustomers");

					const busLayer = makeBatchCommandBusLayer<
						ChangeEmail,
						never,
						AsyncSQLiteRepository<string, Customer, CustomerEvent>
					>({
						db,
						workflows: {
							ChangeEmail: {
								model: {
									commands: ChangeEmail,
									events: CustomerEventCodec,
									evolve: evolveCustomer,
									decide: (_state, command) =>
										Result.succeed([
											{
												_tag: "EmailChanged",
												id: command.id,
												email: command.email,
											},
										]),
									repositoryService: RepoTag,
								},
								runner: (command) =>
									Effect.succeed({
										aggregate: {
											id: command.id,
											version: 2,
											state: initialCustomer(command.id),
										},
										events: [
											{
												_tag: "EmailChanged",
												id: command.id,
												email: command.email,
											},
										],
									}),
							},
						},
					}).pipe(Layer.provide(Layer.succeed(RepoTag, customers)));

					const bus = yield* Effect.service(CommandBus<ChangeEmail>()).pipe(
						Effect.provide(busLayer),
					);

					const dispatched = yield* Effect.result(
						bus.dispatch({
							_tag: "ChangeEmail",
							id: "cus-1",
							email: "cus@new.example",
						}),
					);

					return {
						dispatched: Result.isFailure(dispatched)
							? (dispatched.failure as { readonly _tag: string })._tag
							: "success",
					};
				}),
			);

			// The guard fails the batch, and the bus runs the transform's
			// recheck to say why instead of failing with a bare StorageError.
			expect(out.dispatched).toBe("SubjectForgotten");
		});

		it("reports a values row put back for a forgotten subject", async () => {
			const out = await run(
				Effect.gen(function* () {
					yield* seed;

					const db = yield* SqliteAsyncDatabase;
					const erasure = yield* makeSqliteAsyncErasure({
						sources: [customerConfig],
						snapshots,
					});

					yield* erasure.forget("cus-1", forgetOptions);

					const empty = yield* erasure.verifyForgotten("cus-1");

					yield* Effect.promise(() =>
						db.batch([
							{
								sql: "INSERT INTO personal_values (owner, subject, aggregate_type, aggregate_id, fields, written_at) VALUES (?, ?, ?, ?, ?, ?)",
								params: [
									"put-back",
									"cus-1",
									"Customer",
									"cus-1",
									JSON.stringify({
										"[0]": {
											value: "Alice",
											category: "name",
											path: "name",
											label: "name",
										},
									}),
									new Date().toISOString(),
								],
							},
						]),
					);

					const putBack = yield* erasure.verifyForgotten("cus-1");

					return { empty: empty.remaining, putBack: putBack.remaining };
				}),
			);

			expect(out.empty).toEqual([]);
			expect(out.putBack.length).toBeGreaterThan(0);
			expect(out.putBack[0]?.kind).toBe("event");
		});
	},
);
