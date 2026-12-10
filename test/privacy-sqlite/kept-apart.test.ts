import { afterAll, describe, expect, it } from "bun:test";
import {
	type StoredEvent,
	defineProjection,
	isErasedFields,
	on,
	onSync,
} from "@lemol/framework/core";
import {
	SqliteAsyncDatabase,
	SqliteDatabase,
	makeAsyncSQLiteRepository,
	makeSQLiteRepository,
	makeSnapshotsTableSql,
} from "@lemol/framework/eventstore-sqlite";
import {
	type BatchKeptValues,
	KeptValues,
	SyncKeptValues,
	accesses,
	keptApart,
	withAccess,
} from "@lemol/framework/privacy";
import {
	installSqliteAsyncKeptValues,
	installSqliteAsyncSubjectAccess,
	installSqliteKeptValues,
	installSqliteSubjectAccess,
	layerSqliteAccessLog,
	layerSqliteAsyncAccessLog,
	layerSqliteAsyncKeptValues,
	layerSqliteKeptValues,
} from "@lemol/framework/privacy-sqlite";
import {
	makeSqliteBatchProjector,
	makeSqliteEventStoreSchemaSql,
	makeSqliteProjector,
} from "@lemol/framework/utils-sqlite";
import { Effect, Layer, Result } from "effect";
import { withoutIdAndAt } from "../support/access";
import {
	type Customer,
	type CustomerEvent,
	type CustomerEventV2,
	CustomerEventV2Codec,
	CustomerState,
	customerSource,
	customerUpcastersV2,
	evolveCustomer,
	initialCustomer,
	metadata,
	registered,
} from "../support/customer";
import { asyncSqliteDrivers, closeD1, sqliteDrivers } from "../support/sqlite";

const keptSource = { ...customerSource, protect: keptApart() } as const;

interface RawPayloadRow {
	readonly aggregate_id: string;
	readonly payload: string;
}

interface ValueRow {
	readonly owner: string;
	readonly subject: string;
	readonly fields: string;
}

interface Seen {
	readonly id: string;
	readonly name: string;
	readonly email: string;
	readonly erased: ReadonlyArray<string>;
}

const syncDirectory = () => {
	const seen: Array<Seen> = [];

	const record = (
		event: { readonly id: string; readonly email: string },
		name: string,
		stored: StoredEvent,
	) =>
		Effect.sync(() => {
			seen.push({
				id: event.id,
				name,
				email: event.email,
				erased: [...(stored.erased ?? [])].toSorted(),
			});
		});

	const projection = defineProjection({
		name: "directory",
		forget: "nothing to do",
		on: [
			onSync(keptSource, {
				CustomerRegistered: (event, stored) =>
					record(event, event.name, stored),
				EmailChanged: (event, stored) => record(event, "-", stored),
			}),
		],
		reset: Effect.sync(() => {
			seen.length = 0;
		}),
	});

	return { projection, seen };
};

const asyncDirectory = () => {
	const seen: Array<Seen> = [];

	const record = (
		event: { readonly id: string; readonly email: string },
		name: string,
		stored: StoredEvent,
	) =>
		Effect.sync(() => {
			seen.push({
				id: event.id,
				name,
				email: event.email,
				erased: [...(stored.erased ?? [])].toSorted(),
			});
		});

	const projection = defineProjection({
		name: "directory",
		forget: "nothing to do",
		on: [
			on(keptSource, {
				CustomerRegistered: (event, stored) =>
					record(event, event.name, stored),
				EmailChanged: (event, stored) => record(event, "-", stored),
			}),
		],
		reset: Effect.sync(() => {
			seen.length = 0;
		}),
	});

	return { projection, seen };
};

const countingSync = () => {
	const reads: Array<number> = [];

	const layer = Layer.effect(
		SyncKeptValues,
		Effect.map(Effect.service(SyncKeptValues), (values) =>
			SyncKeptValues.of({
				...values,
				read: (owners) => {
					reads.push(owners.length);

					return values.read(owners);
				},
			}),
		),
	).pipe(Layer.provide(layerSqliteKeptValues()));

	return { layer, reads };
};

const countingAsync = () => {
	const reads: Array<number> = [];

	const layer = Layer.effect(
		KeptValues,
		Effect.map(Effect.service(KeptValues), (values) =>
			KeptValues.of({
				...values,
				read: (owners) => {
					reads.push(owners.length);

					return values.read(owners);
				},
			}),
		),
	).pipe(Layer.provideMerge(layerSqliteAsyncKeptValues()));

	return { layer, reads };
};

afterAll(() => closeD1());

describe.each(sqliteDrivers)(
	"declared fields kept apart on synchronous SQLite through %s",
	(_name, open) => {
		const run = async <A, E>(
			body: Effect.Effect<A, E, any>,
			extraLayer: Layer.Layer<
				any,
				never,
				SqliteDatabase
			> = layerSqliteKeptValues(),
		): Promise<A> => {
			const handle = open();

			try {
				for (const statement of makeSqliteEventStoreSchemaSql()) {
					handle.db.exec(statement);
				}

				handle.db.exec(makeSnapshotsTableSql("snapshots"));

				const dbLayer = Layer.succeed(SqliteDatabase, handle.db);
				const fullLayer = extraLayer.pipe(Layer.provideMerge(dbLayer));

				return await Effect.runPromise(
					Effect.gen(function* () {
						yield* installSqliteKeptValues();

						return yield* body;
					}).pipe(Effect.provide(fullLayer)),
				);
			} finally {
				handle.close();
			}
		};

		const repository = (every = 100) =>
			makeSQLiteRepository({
				...keptSource,
				tableName: "events",
				evolve: evolveCustomer,
				initial: initialCustomer,
				snapshots: {
					tableName: "snapshots",
					codec: CustomerState,
					schemaVersion: 1,
					every,
				},
			});

		const rawPayloads = (table: "events" | "snapshots") =>
			Effect.map(
				Effect.service(SqliteDatabase),
				(db) =>
					db.all(
						`SELECT aggregate_id, payload FROM ${table} ORDER BY aggregate_id`,
					) as ReadonlyArray<RawPayloadRow>,
			);

		const valueRows = Effect.map(
			Effect.service(SqliteDatabase),
			(db) =>
				db.all(
					"SELECT owner, subject, fields FROM personal_values ORDER BY owner, subject",
				) as ReadonlyArray<ValueRow>,
		);

		const seed = Effect.gen(function* () {
			const customers = yield* repository(2);

			expect(
				Result.isSuccess(
					customers.save(
						"cus-1",
						0,
						[
							registered("cus-1", "Alice", "alice@example.com"),
							{
								_tag: "EmailChanged",
								id: "cus-1",
								email: "alice+2@example.com",
							},
						],
						metadata,
					),
				),
			).toBe(true);
			expect(
				Result.isSuccess(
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
				),
			).toBe(true);

			// Each load replays two events, and writes a snapshot.
			expect(Result.isSuccess(customers.load("cus-1"))).toBe(true);
			expect(Result.isSuccess(customers.load("cus-2"))).toBe(true);
		});

		it("keeps every declared value out of the events and snapshots tables", async () => {
			const out = await run(
				Effect.gen(function* () {
					yield* seed;

					const customers = yield* repository(2);
					const alice = customers.load("cus-1");
					const bob = customers.load("cus-2");

					if (Result.isFailure(alice)) throw alice.failure;

					if (Result.isFailure(bob)) throw bob.failure;

					return {
						events: yield* rawPayloads("events"),
						snapshots: yield* rawPayloads("snapshots"),
						values: yield* valueRows,
						alice: alice.success.state,
						bob: bob.success.state,
					};
				}),
			);

			const raw = JSON.stringify([...out.events, ...out.snapshots]);

			expect(out.events).toHaveLength(4);
			expect(out.snapshots).toHaveLength(2);

			for (const secret of [
				"Alice",
				"Bob",
				"example.com",
				"met at the fair",
				"2026-01-02",
			]) {
				expect(raw).not.toContain(secret);
			}

			expect(raw).toContain("plain");
			expect(raw).toContain("pv1.KEPT.");

			const owners = out.values.map((row) => [
				row.owner.startsWith("snapshot:") ? row.owner : "event",
				row.subject,
			]);

			expect(owners).toEqual(
				expect.arrayContaining([
					["snapshot:Customer:cus-1", "cus-1"],
					["snapshot:Customer:cus-2", "cus-1"],
					["snapshot:Customer:cus-2", "cus-2"],
				]),
			);
			expect(owners.filter(([owner]) => owner === "event")).toHaveLength(5);
			expect(JSON.stringify(out.values)).toContain("met at the fair");

			expect(out.alice).toEqual({
				id: "cus-1",
				name: "Alice",
				email: "alice+2@example.com",
				active: true,
			});
			expect(out.bob).toEqual({
				id: "cus-2",
				name: "Bob",
				email: "bob@example.com",
				referrerId: "cus-1",
				referrerName: "Alice",
				active: true,
			});
		});

		it("reads the forgetting marker once per subject, not once per row", async () => {
			const out = await run(
				Effect.gen(function* () {
					const db = yield* SqliteDatabase;
					const rawGet = db.get.bind(db);
					let markerReads = 0;

					(db as unknown as Record<string, unknown>).get = (
						sql: unknown,
						...params: Array<unknown>
					) => {
						if (typeof sql === "string" && sql.includes("SubjectForgotten")) {
							markerReads += 1;
						}

						return (rawGet as (...args: Array<unknown>) => unknown)(
							sql,
							...params,
						);
					};

					try {
						const values = yield* SyncKeptValues;

						// Two rows of one subject: an append builds one row per
						// subject, so this pins the layer's contract directly.
						values.insert([
							{
								owner: "event-1",
								subject: "cus-9",
								aggregateType: "Customer",
								aggregateId: "cus-9",
								fields: {
									"[0]": {
										value: "Nine",
										category: "name",
										path: "name",
										label: "name",
									},
								},
							},
							{
								owner: "event-2",
								subject: "cus-9",
								aggregateType: "Customer",
								aggregateId: "cus-9",
								fields: {
									"[0]": {
										value: "nine@example.com",
										category: "contact",
										path: "email",
										label: "email",
									},
								},
							},
						]);

						return { markerReads };
					} finally {
						(db as unknown as Record<string, unknown>).get = rawGet;
					}
				}),
			);

			expect(out.markerReads).toBe(1);
		});

		it("fails closed when the forgetting marker cannot be read", async () => {
			const out = await run(
				Effect.gen(function* () {
					const customers = yield* repository(100);

					const write = customers.save(
						"cus-1",
						0,
						[registered("cus-1", "Alice", "alice@example.com")],
						metadata,
					);

					return Result.isFailure(write)
						? (write.failure as { readonly _tag: string })._tag
						: "success";
				}),
				layerSqliteKeptValues({ eventsTable: "snapshots" }),
			);

			// `snapshots` has no aggregate columns: a swallowed error would
			// leave the refusal off and the append would succeed.
			expect(out).toBe("StorageError");
		});

		it("reads a value whose row is gone as erased, in a load, a snapshot and a rebuild, and leaves another subject's", async () => {
			const applied = syncDirectory();

			const out = await run(
				Effect.gen(function* () {
					yield* seed;

					const db = yield* SqliteDatabase;

					db.run("DELETE FROM personal_values WHERE subject = ?", "cus-1");

					const customers = yield* repository(2);
					const fromSnapshot = customers.load("cus-1");

					const noSnapshots = yield* makeSQLiteRepository({
						...keptSource,
						tableName: "events",
						evolve: evolveCustomer,
						initial: initialCustomer,
					});

					const fromEvents = noSnapshots.load("cus-1");
					const bob = customers.load("cus-2");

					if (Result.isFailure(fromSnapshot)) throw fromSnapshot.failure;

					if (Result.isFailure(fromEvents)) throw fromEvents.failure;

					if (Result.isFailure(bob)) throw bob.failure;

					const projector = yield* makeSqliteProjector(applied.projection);

					yield* projector.rebuild;

					return {
						fromSnapshot: fromSnapshot.success.state,
						fromEvents: fromEvents.success.state,
						bob: bob.success.state,
					};
				}),
			);

			const erasedAlice = {
				id: "cus-1",
				name: "",
				email: "erased@invalid.example",
				active: true,
			};

			expect(out.fromSnapshot).toEqual(erasedAlice);
			expect(out.fromEvents).toEqual(erasedAlice);
			expect(out.bob).toEqual({
				id: "cus-2",
				name: "Bob",
				email: "bob@example.com",
				referrerId: "cus-1",
				referrerName: "",
				active: true,
			});
			expect(applied.seen.toSorted((a, b) => a.id.localeCompare(b.id))).toEqual(
				[
					{
						id: "cus-1",
						name: "",
						email: "erased@invalid.example",
						erased: ["email", "name", "registeredAt"],
					},
					{
						id: "cus-1",
						name: "-",
						email: "erased@invalid.example",
						erased: ["email"],
					},
					{ id: "cus-2", name: "Bob", email: "bob@example.com", erased: [] },
				],
			);
		});

		it("leaves no row behind a failed append, and none but the events' after a retry", async () => {
			const out = await run(
				Effect.gen(function* () {
					const customers = yield* repository();

					expect(
						Result.isSuccess(
							customers.save(
								"cus-1",
								0,
								[registered("cus-1", "Alice", "alice@example.com")],
								metadata,
							),
						),
					).toBe(true);

					const stale = customers.save(
						"cus-1",
						0,
						[registered("cus-1", "Mallory", "mallory@example.com")],
						metadata,
					);

					const retried = customers.save(
						"cus-1",
						1,
						[{ _tag: "EmailChanged", id: "cus-1", email: "a2@example.com" }],
						metadata,
					);

					if (Result.isFailure(retried)) throw retried.failure;

					const db = yield* SqliteDatabase;
					const orphans = db.all(
						`SELECT v.owner FROM personal_values AS v
						WHERE NOT EXISTS (
							SELECT 1 FROM events AS e WHERE e.event_id = v.owner
						)`,
					) as ReadonlyArray<{ readonly owner: string }>;

					return {
						stale: Result.isFailure(stale)
							? (stale.failure as { readonly _tag: string })._tag
							: "success",
						values: yield* valueRows,
						orphans,
					};
				}),
			);

			expect(out.stale).toBe("ConcurrencyConflict");
			expect(JSON.stringify(out.values)).not.toContain("Mallory");
			expect(out.values).toHaveLength(2);
			expect(out.orphans).toEqual([]);
		});

		it("reads a load of five hundred events with one lookup, and a projector's page with one", async () => {
			const values = countingSync();

			const out = await run(
				Effect.gen(function* () {
					const customers = yield* makeSQLiteRepository({
						...keptSource,
						tableName: "events",
						evolve: evolveCustomer,
						initial: initialCustomer,
					});

					expect(
						Result.isSuccess(
							customers.save(
								"cus-1",
								0,
								[registered("cus-1", "Alice", "alice@example.com")],
								metadata,
							),
						),
					).toBe(true);

					const changes: Array<CustomerEvent> = Array.from(
						{ length: 499 },
						(_, index) => ({
							_tag: "EmailChanged",
							id: "cus-1",
							email: `alice+${index}@example.com`,
						}),
					);

					expect(
						Result.isSuccess(customers.save("cus-1", 1, changes, metadata)),
					).toBe(true);

					values.reads.length = 0;

					const loaded = customers.load("cus-1");

					if (Result.isFailure(loaded)) throw loaded.failure;

					const loadReads = [...values.reads];

					values.reads.length = 0;

					const applied = syncDirectory();
					const projector = yield* makeSqliteProjector(applied.projection, {
						batchSize: 100,
					});

					yield* projector.rebuild;

					return {
						loaded: loaded.success.state,
						version: loaded.success.version,
						loadReads,
						projected: applied.seen.length,
						pageReads: [...values.reads],
					};
				}),
				values.layer,
			);

			expect(out.version).toBe(500);
			expect(out.loaded.email).toBe("alice+498@example.com");
			expect(out.loadReads).toEqual([500]);
			expect(out.projected).toBe(500);
			expect(out.pageReads).toEqual([100, 100, 100, 100, 100]);
		});

		it("runs upcasters on the payload with its values put back", async () => {
			const out = await run(
				Effect.gen(function* () {
					yield* seed;

					const v2 = yield* makeSQLiteRepository<
						string,
						Customer,
						CustomerEventV2,
						SyncKeptValues
					>({
						...keptSource,
						tableName: "events",
						events: CustomerEventV2Codec,
						schemaVersion: 2,
						upcasters: customerUpcastersV2,
						evolve: (state, event) =>
							event._tag === "EmailChanged"
								? { ...state, email: event.contactEmail }
								: evolveCustomer(state, event as CustomerEvent),
						initial: initialCustomer,
					});

					const loaded = v2.load("cus-1");

					if (Result.isFailure(loaded)) throw loaded.failure;

					return loaded.success.state.email;
				}),
			);

			expect(out).toBe("alice+2@example.com");
		});

		it("records the subjects whose values a load resolved, and not one read as erased", async () => {
			const records = await run(
				Effect.gen(function* () {
					yield* installSqliteSubjectAccess();

					const customers = yield* makeSQLiteRepository({
						...keptSource,
						tableName: "events",
						evolve: evolveCustomer,
						initial: initialCustomer,
					});

					expect(
						Result.isSuccess(
							customers.save(
								"cus-1",
								0,
								[registered("cus-1", "Alice", "alice@example.com")],
								metadata,
							),
						),
					).toBe(true);
					expect(
						Result.isSuccess(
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
						),
					).toBe(true);

					const db = yield* SqliteDatabase;

					yield* withAccess(
						{ actor: "clerk-2", purpose: "payment" },
						Effect.sync(() => {
							const loaded = customers.load("cus-2");

							if (Result.isFailure(loaded)) throw loaded.failure;
						}),
					);
					db.run("DELETE FROM personal_values WHERE subject = ?", "cus-1");
					yield* withAccess(
						{ actor: "clerk-3", purpose: "payment" },
						Effect.sync(() => {
							const loaded = customers.load("cus-2");

							if (Result.isFailure(loaded)) throw loaded.failure;
						}),
					);

					return yield* accesses({});
				}),
				Layer.merge(
					layerSqliteKeptValues(),
					layerSqliteAccessLog({ instance: "node-a" }),
				),
			);

			const seen = withoutIdAndAt(records).map((record) => [
				record.actor,
				record.subject,
			]);

			expect(seen.toSorted()).toEqual([
				["clerk-2", "cus-1"],
				["clerk-2", "cus-2"],
				["clerk-3", "cus-2"],
			]);
			expect(records[0]!.what).toEqual({ aggregate: ["Customer", "cus-2"] });
		});

		it("replaces a snapshot's rows, dropping a subject it no longer names", async () => {
			const row = (subject: string, value: string) => ({
				owner: "snapshot:Customer:cus-2",
				subject,
				aggregateType: "Customer",
				aggregateId: "cus-2",
				fields: {
					"[0]": { value, category: "name", path: "name", label: "name" },
				},
			});

			const out = await run(
				Effect.gen(function* () {
					const values = yield* SyncKeptValues;

					values.replace("snapshot:Customer:cus-2", [
						row("cus-1", "Alice"),
						row("cus-2", "Bob"),
					]);
					values.replace("snapshot:Customer:cus-2", [row("cus-2", "Robert")]);

					return yield* valueRows;
				}),
			);

			expect(out.map((each) => each.subject)).toEqual(["cus-2"]);
			expect(out[0]!.fields).toContain("Robert");
		});

		it("reads a reference moved to a place no value was written at as erased, and refuses one written in", async () => {
			const out = await run(
				Effect.gen(function* () {
					yield* seed;

					const db = yield* SqliteDatabase;
					const row = db.get(
						"SELECT event_id, payload FROM events WHERE event_type = 'CustomerReferred'",
					) as { readonly event_id: string; readonly payload: string };

					const stored = JSON.parse(row.payload) as Record<string, string>;
					const transform =
						yield* keptApart().bind(customerSource).syncTransform;

					const moved = transform.decode(
						{ ...stored, comment: stored.note! },
						{
							kind: "event",
							aggregateType: "Customer",
							aggregateId: "cus-2",
							eventType: "CustomerReferred",
							schemaVersion: 1,
							eventId: row.event_id,
						},
					);

					const customers = yield* makeSQLiteRepository({
						...keptSource,
						tableName: "events",
						evolve: evolveCustomer,
						initial: initialCustomer,
					});

					const typed = customers.save(
						"cus-3",
						0,
						[registered("cus-3", stored.note!, "c@example.com")],
						metadata,
					);

					return {
						moved,
						typed: Result.isFailure(typed)
							? (typed.failure as { readonly _tag: string })._tag
							: "success",
					};
				}),
			);

			expect(isErasedFields(out.moved)).toBe(true);
			expect(out.moved).toMatchObject({
				payload: { note: "met at the fair", comment: "" },
				erased: ["note"],
			});
			expect(out.typed).toBe("SerializationError");
		});
	},
);

describe.each(asyncSqliteDrivers)(
	"declared fields kept apart on asynchronous SQLite through %s",
	(_name, open) => {
		const run = async <A, E>(
			body: Effect.Effect<A, E, any>,
			extraLayer: Layer.Layer<
				any,
				never,
				SqliteAsyncDatabase
			> = layerSqliteAsyncKeptValues(),
		): Promise<A> => {
			const handle = await open();

			try {
				for (const statement of makeSqliteEventStoreSchemaSql()) {
					await handle.db.exec(statement);
				}

				await handle.db.exec(makeSnapshotsTableSql("snapshots"));

				const dbLayer = Layer.succeed(SqliteAsyncDatabase, handle.db);
				const fullLayer = extraLayer.pipe(Layer.provideMerge(dbLayer));

				return await Effect.runPromise(
					Effect.gen(function* () {
						yield* installSqliteAsyncKeptValues();

						return yield* body;
					}).pipe(Effect.provide(fullLayer)),
				);
			} finally {
				handle.close();
			}
		};

		const repository = (every = 100) =>
			makeAsyncSQLiteRepository({
				...keptSource,
				tableName: "events",
				evolve: evolveCustomer,
				initial: initialCustomer,
				snapshots: {
					tableName: "snapshots",
					codec: CustomerState,
					schemaVersion: 1,
					every,
				},
			});

		const rawPayloads = (table: "events" | "snapshots") =>
			Effect.flatMap(Effect.service(SqliteAsyncDatabase), (db) =>
				Effect.promise(() =>
					db.all<RawPayloadRow>(
						`SELECT aggregate_id, payload FROM ${table} ORDER BY aggregate_id`,
					),
				),
			);

		const valueRows = Effect.flatMap(
			Effect.service(SqliteAsyncDatabase),
			(db) =>
				Effect.promise(() =>
					db.all<ValueRow>(
						"SELECT owner, subject, fields FROM personal_values ORDER BY owner, subject",
					),
				),
		);

		const seed = Effect.gen(function* () {
			const customers = yield* repository(2);

			yield* customers.save(
				"cus-1",
				0,
				[
					registered("cus-1", "Alice", "alice@example.com"),
					{ _tag: "EmailChanged", id: "cus-1", email: "alice+2@example.com" },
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

			// Each load replays two events, and writes a snapshot.
			yield* customers.load("cus-1");
			yield* customers.load("cus-2");
		});

		it("keeps every declared value out of the events and snapshots tables", async () => {
			const out = await run(
				Effect.gen(function* () {
					yield* seed;

					const customers = yield* repository(2);

					return {
						events: yield* rawPayloads("events"),
						snapshots: yield* rawPayloads("snapshots"),
						values: yield* valueRows,
						alice: (yield* customers.load("cus-1")).state,
						bob: (yield* customers.load("cus-2")).state,
					};
				}),
			);

			const raw = JSON.stringify([...out.events, ...out.snapshots]);

			expect(out.events).toHaveLength(4);
			expect(out.snapshots).toHaveLength(2);

			for (const secret of [
				"Alice",
				"Bob",
				"example.com",
				"met at the fair",
				"2026-01-02",
			]) {
				expect(raw).not.toContain(secret);
			}

			expect(raw).toContain("plain");
			expect(raw).toContain("pv1.KEPT.");

			const owners = out.values.map((row) => [
				row.owner.startsWith("snapshot:") ? row.owner : "event",
				row.subject,
			]);

			expect(owners).toEqual(
				expect.arrayContaining([
					["snapshot:Customer:cus-1", "cus-1"],
					["snapshot:Customer:cus-2", "cus-1"],
					["snapshot:Customer:cus-2", "cus-2"],
				]),
			);
			expect(owners.filter(([owner]) => owner === "event")).toHaveLength(5);
			expect(JSON.stringify(out.values)).toContain("met at the fair");

			expect(out.alice).toEqual({
				id: "cus-1",
				name: "Alice",
				email: "alice+2@example.com",
				active: true,
			});
			expect(out.bob).toEqual({
				id: "cus-2",
				name: "Bob",
				email: "bob@example.com",
				referrerId: "cus-1",
				referrerName: "Alice",
				active: true,
			});
		});

		it("reads a value whose row is gone as erased, in a load, a snapshot and a rebuild, and leaves another subject's", async () => {
			const applied = asyncDirectory();

			const out = await run(
				Effect.gen(function* () {
					yield* seed;

					const db = yield* SqliteAsyncDatabase;

					yield* Effect.promise(() =>
						db.batch([
							{
								sql: "DELETE FROM personal_values WHERE subject = ?",
								params: ["cus-1"],
							},
						]),
					);

					const customers = yield* repository(2);
					const fromSnapshot = yield* customers.load("cus-1");

					const fromEvents = yield* Effect.flatMap(
						makeAsyncSQLiteRepository({
							...keptSource,
							tableName: "events",
							evolve: evolveCustomer,
							initial: initialCustomer,
						}),
						(each) => each.load("cus-1"),
					);

					const projector = yield* makeSqliteBatchProjector(applied.projection);

					yield* projector.rebuild;

					return {
						fromSnapshot: fromSnapshot.state,
						fromEvents: fromEvents.state,
						bob: (yield* customers.load("cus-2")).state,
					};
				}),
			);

			const erasedAlice = {
				id: "cus-1",
				name: "",
				email: "erased@invalid.example",
				active: true,
			};

			expect(out.fromSnapshot).toEqual(erasedAlice);
			expect(out.fromEvents).toEqual(erasedAlice);
			expect(out.bob).toEqual({
				id: "cus-2",
				name: "Bob",
				email: "bob@example.com",
				referrerId: "cus-1",
				referrerName: "",
				active: true,
			});
			expect(applied.seen.toSorted((a, b) => a.id.localeCompare(b.id))).toEqual(
				[
					{
						id: "cus-1",
						name: "",
						email: "erased@invalid.example",
						erased: ["email", "name", "registeredAt"],
					},
					{
						id: "cus-1",
						name: "-",
						email: "erased@invalid.example",
						erased: ["email"],
					},
					{ id: "cus-2", name: "Bob", email: "bob@example.com", erased: [] },
				],
			);
		});

		it("leaves no row behind a failed append, and none but the events' after a retry", async () => {
			const out = await run(
				Effect.gen(function* () {
					const customers = yield* repository();

					yield* customers.save(
						"cus-1",
						0,
						[registered("cus-1", "Alice", "alice@example.com")],
						metadata,
					);

					const stale = yield* Effect.result(
						customers.save(
							"cus-1",
							0,
							[registered("cus-1", "Mallory", "mallory@example.com")],
							metadata,
						),
					);

					yield* customers.save(
						"cus-1",
						1,
						[{ _tag: "EmailChanged", id: "cus-1", email: "a2@example.com" }],
						metadata,
					);

					const db = yield* SqliteAsyncDatabase;
					const orphans = yield* Effect.promise(() =>
						db.all<{ readonly owner: string }>(
							`SELECT v.owner FROM personal_values AS v
							WHERE NOT EXISTS (
								SELECT 1 FROM events AS e WHERE e.event_id = v.owner
							)`,
						),
					);

					return {
						stale: Result.isFailure(stale)
							? (stale.failure as { readonly _tag: string })._tag
							: "success",
						values: yield* valueRows,
						orphans,
					};
				}),
			);

			expect(out.stale).toBe("ConcurrencyConflict");
			expect(JSON.stringify(out.values)).not.toContain("Mallory");
			expect(out.values).toHaveLength(2);
			expect(out.orphans).toEqual([]);
		});

		it("reads a load of five hundred events with one lookup, and a projector's page with one", async () => {
			const values = countingAsync();

			const out = await run(
				Effect.gen(function* () {
					const customers = yield* makeAsyncSQLiteRepository({
						...keptSource,
						tableName: "events",
						evolve: evolveCustomer,
						initial: initialCustomer,
					});

					yield* customers.save(
						"cus-1",
						0,
						[registered("cus-1", "Alice", "alice@example.com")],
						metadata,
					);

					const changes: Array<CustomerEvent> = Array.from(
						{ length: 499 },
						(_, index) => ({
							_tag: "EmailChanged",
							id: "cus-1",
							email: `alice+${index}@example.com`,
						}),
					);

					yield* customers.save("cus-1", 1, changes, metadata);

					values.reads.length = 0;

					const loaded = yield* customers.load("cus-1");
					const loadReads = [...values.reads];

					values.reads.length = 0;

					const applied = asyncDirectory();
					const projector = yield* makeSqliteBatchProjector(
						applied.projection,
						{ batchSize: 100 },
					);

					yield* projector.rebuild;

					return {
						loaded: loaded.state,
						version: loaded.version,
						loadReads,
						projected: applied.seen.length,
						pageReads: [...values.reads],
					};
				}),
				values.layer,
			);

			expect(out.version).toBe(500);
			expect(out.loaded.email).toBe("alice+498@example.com");
			expect(out.loadReads).toEqual([500]);
			expect(out.projected).toBe(500);
			expect(out.pageReads).toEqual([100, 100, 100, 100, 100]);
		});

		it("appends five hundred events of one subject with one guard and no marker read", async () => {
			const out = await run(
				Effect.gen(function* () {
					const db = yield* SqliteAsyncDatabase;
					const rawGet = db.get.bind(db);
					let markerReads = 0;

					(db as unknown as Record<string, unknown>).get = (
						sql: unknown,
						...params: Array<unknown>
					) => {
						if (typeof sql === "string" && sql.includes("SubjectForgotten")) {
							markerReads += 1;
						}

						return (rawGet as (...args: Array<unknown>) => unknown)(
							sql,
							...params,
						);
					};

					const rawBatch = db.batch.bind(db);
					let guards = 0;

					(db as unknown as Record<string, unknown>).batch = (
						statements: unknown,
					) => {
						for (const statement of statements as ReadonlyArray<{
							readonly sql: string;
						}>) {
							if (statement.sql.includes("SubjectForgotten")) guards += 1;
						}

						return (rawBatch as (args: unknown) => unknown)(statements);
					};

					try {
						const customers = yield* repository(100);
						const changes: Array<CustomerEvent> = Array.from(
							{ length: 499 },
							(_, index) => ({
								_tag: "EmailChanged",
								id: "cus-1",
								email: `alice+${index}@example.com`,
							}),
						);

						yield* customers.save(
							"cus-1",
							0,
							[registered("cus-1", "Alice", "alice@example.com"), ...changes],
							metadata,
						);

						return { markerReads, guards };
					} finally {
						(db as unknown as Record<string, unknown>).get = rawGet;
						(db as unknown as Record<string, unknown>).batch = rawBatch;
					}
				}),
			);

			// The batch carries the marker check, once for the subject, so
			// the append pays no round trip for it — on D1 each read is one.
			expect(out.markerReads).toBe(0);
			expect(out.guards).toBe(1);
		});

		it("runs one marker read on a refused five-hundred-event batch of one subject", async () => {
			const out = await run(
				Effect.gen(function* () {
					yield* seed;

					const db = yield* SqliteAsyncDatabase;
					const rawGet = db.get.bind(db);
					let markerReads = 0;

					(db as unknown as Record<string, unknown>).get = (
						sql: unknown,
						...params: Array<unknown>
					) => {
						if (typeof sql === "string" && sql.includes("SubjectForgotten")) {
							markerReads += 1;
						}

						return (rawGet as (...args: Array<unknown>) => unknown)(
							sql,
							...params,
						);
					};

					try {
						const customers = yield* repository(100);
						const changes: Array<CustomerEvent> = Array.from(
							{ length: 500 },
							(_, index) => ({
								_tag: "EmailChanged",
								id: "cus-1",
								email: `alice+${index}@example.com`,
							}),
						);

						const stale = yield* Effect.result(
							customers.save("cus-1", 0, changes, metadata),
						);

						return {
							stale: Result.isFailure(stale)
								? (stale.failure as { readonly _tag: string })._tag
								: "success",
							markerReads,
						};
					} finally {
						(db as unknown as Record<string, unknown>).get = rawGet;
					}
				}),
			);

			// The version guard refuses the stale batch; the recheck that
			// explains a refusal runs once for the subject, not once per
			// event — on D1 each read is a network round trip.
			expect(out.stale).toBe("ConcurrencyConflict");
			expect(out.markerReads).toBe(1);
		});

		it("runs upcasters on the payload with its values put back", async () => {
			const out = await run(
				Effect.gen(function* () {
					yield* seed;

					const v2 = yield* makeAsyncSQLiteRepository<
						string,
						Customer,
						CustomerEventV2,
						KeptValues | BatchKeptValues
					>({
						...keptSource,
						tableName: "events",
						events: CustomerEventV2Codec,
						schemaVersion: 2,
						upcasters: customerUpcastersV2,
						evolve: (state, event) =>
							event._tag === "EmailChanged"
								? { ...state, email: event.contactEmail }
								: evolveCustomer(state, event as CustomerEvent),
						initial: initialCustomer,
					});

					return (yield* v2.load("cus-1")).state.email;
				}),
			);

			expect(out).toBe("alice+2@example.com");
		});

		it("records the subjects whose values a load resolved, and not one read as erased", async () => {
			const records = await run(
				Effect.gen(function* () {
					yield* installSqliteAsyncSubjectAccess();

					const customers = yield* makeAsyncSQLiteRepository({
						...keptSource,
						tableName: "events",
						evolve: evolveCustomer,
						initial: initialCustomer,
					});

					yield* customers.save(
						"cus-1",
						0,
						[registered("cus-1", "Alice", "alice@example.com")],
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

					const db = yield* SqliteAsyncDatabase;

					yield* withAccess(
						{ actor: "clerk-2", purpose: "payment" },
						customers.load("cus-2"),
					);
					yield* Effect.promise(() =>
						db.batch([
							{
								sql: "DELETE FROM personal_values WHERE subject = ?",
								params: ["cus-1"],
							},
						]),
					);
					yield* withAccess(
						{ actor: "clerk-3", purpose: "payment" },
						customers.load("cus-2"),
					);

					return yield* accesses({});
				}),
				Layer.merge(
					layerSqliteAsyncKeptValues(),
					layerSqliteAsyncAccessLog({ instance: "node-a" }),
				),
			);

			const seen = withoutIdAndAt(records).map((record) => [
				record.actor,
				record.subject,
			]);

			expect(seen.toSorted()).toEqual([
				["clerk-2", "cus-1"],
				["clerk-2", "cus-2"],
				["clerk-3", "cus-2"],
			]);
			expect(records[0]!.what).toEqual({ aggregate: ["Customer", "cus-2"] });
		});

		it("replaces a snapshot's rows, dropping a subject it no longer names", async () => {
			const row = (subject: string, value: string) => ({
				owner: "snapshot:Customer:cus-2",
				subject,
				aggregateType: "Customer",
				aggregateId: "cus-2",
				fields: {
					"[0]": { value, category: "name", path: "name", label: "name" },
				},
			});

			const out = await run(
				Effect.gen(function* () {
					const values = yield* KeptValues;

					yield* values.replace("snapshot:Customer:cus-2", [
						row("cus-1", "Alice"),
						row("cus-2", "Bob"),
					]);
					yield* values.replace("snapshot:Customer:cus-2", [
						row("cus-2", "Robert"),
					]);

					return yield* valueRows;
				}),
			);

			expect(out.map((each) => each.subject)).toEqual(["cus-2"]);
			expect(out[0]!.fields).toContain("Robert");
		});

		it("reads a reference moved to a place no value was written at as erased, and refuses one written in", async () => {
			const out = await run(
				Effect.gen(function* () {
					yield* seed;

					const db = yield* SqliteAsyncDatabase;
					const row = yield* Effect.promise(() =>
						db.get<{ readonly event_id: string; readonly payload: string }>(
							"SELECT event_id, payload FROM events WHERE event_type = 'CustomerReferred'",
						),
					);

					const stored = JSON.parse(row!.payload) as Record<string, string>;
					const transform = yield* keptApart().bind(customerSource).transform;

					const moved = yield* transform.decode(
						{ ...stored, comment: stored.note! },
						{
							kind: "event",
							aggregateType: "Customer",
							aggregateId: "cus-2",
							eventType: "CustomerReferred",
							schemaVersion: 1,
							eventId: row!.event_id,
						},
					);

					const customers = yield* makeAsyncSQLiteRepository({
						...keptSource,
						tableName: "events",
						evolve: evolveCustomer,
						initial: initialCustomer,
					});

					const typed = yield* Effect.result(
						customers.save(
							"cus-3",
							0,
							[registered("cus-3", stored.note!, "c@example.com")],
							metadata,
						),
					);

					return {
						moved,
						typed: Result.isFailure(typed)
							? (typed.failure as { readonly _tag: string })._tag
							: "success",
					};
				}),
			);

			expect(isErasedFields(out.moved)).toBe(true);
			expect(out.moved).toMatchObject({
				payload: { note: "met at the fair", comment: "" },
				erased: ["note"],
			});
			expect(out.typed).toBe("SerializationError");
		});
	},
);
