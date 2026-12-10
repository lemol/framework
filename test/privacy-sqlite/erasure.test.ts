import { afterAll, describe, expect, it } from "bun:test";
import {
	defineProjection,
	isSubjectForgotten,
	on,
	onSync,
} from "@lemol/framework/core";
import {
	SqliteAsyncDatabase,
	SqliteDatabase,
	makeAsyncSQLiteRepository,
	makeEventTagsTableSql,
	makeEventsTableSql,
	makeProjectionCheckpointsTableSql,
	makeProjectionVersionsTableSql,
	makeSQLiteRepository,
	makeSnapshotsTableSql,
	makeSqliteTombstonesTableSql,
} from "@lemol/framework/eventstore-sqlite";
import { type ErasureRequest, encrypted } from "@lemol/framework/privacy";
import {
	installSqliteAsyncErasure,
	installSqliteAsyncSubjectKeys,
	installSqliteErasure,
	installSqliteSubjectKeys,
	layerSqliteAsyncSubjectKeys,
	layerSqliteSubjectKeys,
	makeSqliteAsyncErasure,
	makeSqliteErasure,
} from "@lemol/framework/privacy-sqlite";
import {
	makeSqliteBatchProjector,
	makeSqliteProjector,
} from "@lemol/framework/utils-sqlite";
import { Deferred, Duration, Effect, Fiber, Layer, Result } from "effect";
import {
	type Customer,
	type CustomerEvent,
	CustomerEventUndeclaredCodec,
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
import { wrapLayer } from "../support/subject-keys-suite";
import { makeTelemetry } from "../support/telemetry";

afterAll(closeD1);

const protectedCustomer = { ...customerSource, protect: encrypted() } as const;

/** The source as the erasure and the repositories are given it. */
const customerConfig = {
	...protectedCustomer,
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

const emailChanged = (id: string, email: string): CustomerEvent => ({
	_tag: "EmailChanged",
	id,
	email,
});

const forgetOptions = { reason: "erasure request 17", actor: "dpo-2" };

const snapshots = [{ aggregateType: "Customer", table: "snapshots" }] as const;

const schema = [
	makeEventsTableSql(),
	makeSqliteTombstonesTableSql(),
	makeEventTagsTableSql(),
	makeSnapshotsTableSql("snapshots"),
	makeProjectionCheckpointsTableSql(),
	makeProjectionVersionsTableSql(),
	"CREATE TABLE customers (id TEXT PRIMARY KEY, name TEXT NOT NULL, email TEXT NOT NULL)",
];

const isForgotten = (customer: Customer) =>
	customer.name === "" && customer.email === "erased@invalid.example";

const holdsAda = (
	rows: ReadonlyArray<{ readonly name: string; readonly email: string }>,
) => rows.some((row) => row.name === "Ada" || row.email.includes("ada"));

type Row = {
	readonly id: string;
	readonly name: string;
	readonly email: string;
};

const sqliteDb = Effect.service(SqliteDatabase);

/** Writes through `SqliteDatabase`, which a batch projector records. */
const customerHandlers = (gate?: Effect.Effect<void> | undefined) => ({
	CustomerRegistered: (
		event: Extract<CustomerEvent, { _tag: "CustomerRegistered" }>,
	) =>
		Effect.map(sqliteDb, (db) =>
			db.run(
				"INSERT INTO customers (id, name, email) VALUES (?, ?, ?)",
				event.id,
				event.name,
				event.email,
			),
		),
	EmailChanged: (event: Extract<CustomerEvent, { _tag: "EmailChanged" }>) =>
		Effect.flatMap(
			event.id === "cus-1" && gate !== undefined ? gate : Effect.void,
			() =>
				Effect.map(sqliteDb, (db) =>
					db.run(
						"UPDATE customers SET email = ? WHERE id = ?",
						event.email,
						event.id,
					),
				),
		),
});

const forgetRows = (subject: string) =>
	Effect.map(sqliteDb, (db) =>
		db.run("DELETE FROM customers WHERE id = ?", subject),
	);

const resetRows = Effect.map(sqliteDb, (db) => db.run("DELETE FROM customers"));

const syncCustomers = (name: string) =>
	defineProjection({
		name,
		on: [onSync(protectedCustomer, customerHandlers())],
		forget: forgetRows,
		reset: resetRows,
	});

const asyncCustomers = (name: string, gate?: Effect.Effect<void>) =>
	defineProjection({
		name,
		on: [on(protectedCustomer, customerHandlers(gate))],
		forget: forgetRows,
		reset: resetRows,
	});

describe("forget on synchronous SQLite", () => {
	for (const [name, open] of sqliteDrivers) {
		const setup = async () => {
			const handle = open();

			for (const statement of schema) handle.db.exec(statement);

			const db = Layer.succeed(SqliteDatabase, handle.db);

			await Effect.runPromise(
				Effect.gen(function* () {
					yield* installSqliteSubjectKeys();
					yield* installSqliteErasure({ sources: [customerConfig] });
				}).pipe(Effect.provide(db)),
			);

			const layer = layerSqliteSubjectKeys({ cacheFor: "1 hour" }).pipe(
				Layer.provideMerge(Layer.merge(db, wrapLayer)),
			);

			const run = <A, E>(
				effect: Effect.Effect<A, E, Layer.Success<typeof layer>>,
			) => Effect.runPromise(Effect.provide(effect, layer));

			return { handle, run };
		};

		const seed = Effect.gen(function* () {
			const customers = yield* makeSQLiteRepository(customerConfig);

			for (const [id, person, email] of [
				["cus-1", "Ada", "ada@example.org"],
				["cus-2", "Bob", "bob@example.org"],
			] as const) {
				Result.getOrThrow(
					customers.save(id, 0, [registered(id, person, email)], metadata),
				);
				Result.getOrThrow(
					customers.save(
						id,
						1,
						[emailChanged(id, email.replace("@", "+2@"))],
						metadata,
					),
				);
				Result.getOrThrow(customers.load(id));
			}

			return customers;
		});

		const snapshotIds = Effect.map(sqliteDb, (db) =>
			(
				db.all(
					"SELECT DISTINCT aggregate_id FROM snapshots ORDER BY aggregate_id",
				) as ReadonlyArray<{ readonly aggregate_id: string }>
			).map((row) => row.aggregate_id),
		);

		const markers = Effect.map(sqliteDb, (db) =>
			Number(
				(
					db.get(
						"SELECT count(*) AS count FROM events WHERE aggregate_type = '$subject'",
					) as { readonly count: number | bigint }
				).count,
			),
		);

		it(`erases the snapshot, refuses an append and leaves another subject whole on ${name}`, async () => {
			const { handle, run } = await setup();

			try {
				const result = await run(
					Effect.gen(function* () {
						const customers = yield* seed;
						const erasure = yield* makeSqliteErasure({
							sources: [customerConfig],
							snapshots,
						});

						const before = yield* snapshotIds;
						const first = yield* erasure.forget("cus-1", forgetOptions);
						const second = yield* erasure.forget("cus-1", forgetOptions);
						const after = yield* snapshotIds;
						const count = yield* markers;

						const alice = Result.getOrThrow(customers.load("cus-1"));
						const bob = Result.getOrThrow(customers.load("cus-2"));
						const write = customers.save(
							"cus-1",
							2,
							[emailChanged("cus-1", "ada+3@example.org")],
							metadata,
						);

						return { before, first, second, after, count, alice, bob, write };
					}),
				);

				expect(result.before).toEqual(["cus-1", "cus-2"]);
				expect(result.first).toMatchObject({
					appended: true,
					snapshotsDeleted: 1,
				});
				expect(result.second).toMatchObject({
					appended: false,
					snapshotsDeleted: 0,
					forgottenAt: result.first.forgottenAt,
				});
				expect(result.after).toEqual(["cus-2"]);
				expect(result.count).toBe(1);
				expect(isForgotten(result.alice.state)).toBe(true);
				expect(result.bob.state.name).toBe("Bob");
				expect(
					Result.isFailure(result.write) &&
						isSubjectForgotten(result.write.failure),
				).toBe(true);
			} finally {
				handle.close();
			}
		});

		it(`runs an inline projection in the forgetting transaction, and takes it all back when one fails, on ${name}`, async () => {
			const { handle, run } = await setup();

			try {
				const result = await run(
					Effect.gen(function* () {
						yield* seed;

						const inline = syncCustomers("customers_inline");
						const projector = yield* makeSqliteProjector(inline);

						yield* projector.catchUp;

						const failing = defineProjection({
							name: "failing",
							on: [onSync(protectedCustomer, {})],
							forget: () => Effect.fail({ _tag: "Refused" } as const),
						});

						const refused = yield* Effect.result(
							(yield* makeSqliteErasure({
								sources: [customerConfig],
								projections: [inline, failing],
								snapshots,
							})).forget("cus-1", forgetOptions),
						);

						const afterRefused = {
							markers: yield* markers,
							snapshots: yield* snapshotIds,
							rows: (yield* sqliteDb).all(
								"SELECT id FROM customers ORDER BY id",
							),
						};

						yield* (yield* makeSqliteErasure({
							sources: [customerConfig],
							projections: [inline],
							snapshots,
						})).forget("cus-1", forgetOptions);

						const rows = (yield* sqliteDb).all(
							"SELECT id FROM customers ORDER BY id",
						);

						return { refused, afterRefused, rows };
					}),
				);

				expect(Result.isFailure(result.refused)).toBe(true);
				expect(result.afterRefused).toEqual({
					markers: 0,
					snapshots: ["cus-1", "cus-2"],
					rows: [{ id: "cus-1" }, { id: "cus-2" }],
				});
				expect(result.rows).toEqual([{ id: "cus-2" }]);
			} finally {
				handle.close();
			}
		});

		it(`leaves no value in a read model behind a checkpoint, and none after a rebuild, on ${name}`, async () => {
			const { handle, run } = await setup();

			try {
				const result = await run(
					Effect.gen(function* () {
						const customers = yield* seed;
						const projection = syncCustomers("customers_behind");
						const projector = yield* makeSqliteProjector(projection);

						yield* projector.catchUp;

						// The last event lands while the projector is paused.
						Result.getOrThrow(
							customers.save(
								"cus-1",
								2,
								[emailChanged("cus-1", "ada+last@example.org")],
								metadata,
							),
						);

						yield* (yield* makeSqliteErasure({
							sources: [customerConfig],
							snapshots,
						})).forget("cus-1", forgetOptions);

						yield* projector.catchUp;

						const caughtUp = (yield* sqliteDb).all(
							"SELECT id, name, email FROM customers ORDER BY id",
						) as ReadonlyArray<Row>;

						yield* projector.rebuild;

						const rebuilt = (yield* sqliteDb).all(
							"SELECT id, name, email FROM customers ORDER BY id",
						) as ReadonlyArray<Row>;

						return { caughtUp, rebuilt };
					}),
				);

				expect(holdsAda(result.caughtUp)).toBe(false);
				expect(result.caughtUp.map((row) => row.id)).toEqual(["cus-2"]);
				expect(holdsAda(result.rebuilt)).toBe(false);
				expect(result.rebuilt.map((row) => row.id)).toEqual(["cus-2"]);
			} finally {
				handle.close();
			}
		});

		it(`verifies nothing remains, names a snapshot put back by hand, and keeps the ledger, on ${name}`, async () => {
			const { handle, run } = await setup();

			try {
				const result = await run(
					Effect.gen(function* () {
						const db = yield* sqliteDb;
						const customers = yield* seed;
						const erasure = yield* makeSqliteErasure({
							sources: [customerConfig],
							snapshots,
						});

						const receivedAt = new Date(Date.now() - 20 * 24 * 3600 * 1000);

						yield* erasure.requestErasure("cus-1", { receivedAt });
						yield* erasure.requestErasure("cus-2");

						const open = yield* erasure.erasureRequests({ status: "open" });

						const kept = db.all(
							"SELECT * FROM snapshots WHERE aggregate_id = 'cus-1'",
						) as ReadonlyArray<Record<string, unknown>>;

						yield* erasure.forget("cus-1", forgetOptions);

						// A load after the forget writes a snapshot of erased values.
						Result.getOrThrow(customers.load("cus-1"));

						const after = yield* erasure.verifyForgotten("cus-1");
						const stillOpen = yield* erasure.erasureRequests({
							status: "open",
						});

						db.run("DELETE FROM snapshots WHERE aggregate_id = 'cus-1'");

						for (const row of kept) {
							db.run(
								"INSERT INTO snapshots (aggregate_id, version, schema_version, payload, created_at) VALUES (?, ?, ?, ?, ?)",
								row.aggregate_id,
								row.version,
								row.schema_version,
								row.payload,
								row.created_at,
							);
						}

						const putBack = yield* erasure.verifyForgotten("cus-1");

						return { receivedAt, open, after, stillOpen, putBack };
					}),
				);

				expect(result.open.map((entry) => entry.subject)).toEqual([
					"cus-1",
					"cus-2",
				]);
				expect(Duration.toDays(result.open[0]!.age)).toBeGreaterThanOrEqual(20);
				expect(result.after.remaining).toEqual([]);
				expect(result.after.request).toMatchObject({
					subject: "cus-1",
					requestedAt: result.receivedAt.toISOString(),
				});
				expect(result.after.request?.forgottenAt).toBeDefined();
				expect(result.stillOpen.map((entry) => entry.subject)).toEqual([
					"cus-2",
				]);
				expect(result.putBack.remaining).toEqual([
					{
						kind: "snapshot",
						table: "snapshots",
						aggregate: ["Customer", "cus-1"],
						reason: "sealed",
					},
				]);
			} finally {
				handle.close();
			}
		});

		it(`stops an inline forget that suspends, so it writes nothing after the failed erasure, on ${name}`, async () => {
			const { handle, run } = await setup();

			try {
				const result = await run(
					Effect.gen(function* () {
						const db = yield* sqliteDb;

						db.exec("CREATE TABLE hooked (subject TEXT NOT NULL)");

						yield* seed;

						const release = yield* Deferred.make<void>();

						const suspending = defineProjection({
							name: "suspending",
							on: [onSync(protectedCustomer, {})],
							forget: (subject) =>
								Effect.andThen(
									Deferred.await(release),
									Effect.map(sqliteDb, (inner) =>
										inner.run(
											"INSERT INTO hooked (subject) VALUES (?)",
											subject,
										),
									),
								),
						});

						const erasure = yield* makeSqliteErasure({
							sources: [customerConfig],
							projections: [suspending],
							snapshots,
						});

						const forgotten = yield* Effect.result(
							erasure.forget("cus-1", forgetOptions),
						);

						yield* Deferred.succeed(release, undefined);
						yield* Effect.sleep("20 millis");

						return {
							forgotten,
							hooked: db.all("SELECT subject FROM hooked"),
							markers: yield* markers,
							snapshots: yield* snapshotIds,
						};
					}),
				);

				expect(Result.isFailure(result.forgotten)).toBe(true);
				expect(result.hooked).toEqual([]);
				expect(result.markers).toBe(0);
				expect(result.snapshots).toEqual(["cus-1", "cus-2"]);
			} finally {
				handle.close();
			}
		});

		it(`indexes a log written before its index, and forgets what it finds there, on ${name}`, async () => {
			const { handle, run } = await setup();

			try {
				const result = await run(
					Effect.gen(function* () {
						const db = yield* sqliteDb;

						db.exec(
							"DROP TABLE events_subjects; DROP TABLE events_subjects_coverage",
						);

						yield* seed;

						const erasure = yield* makeSqliteErasure({
							sources: [customerConfig],
							snapshots,
						});

						const before = yield* Effect.result(
							erasure.forget("cus-1", forgetOptions),
						);

						yield* installSqliteErasure({ sources: [customerConfig] });

						const indexed = db.all(
							"SELECT subject, paths FROM events_subjects WHERE subject = 'cus-1' ORDER BY rowid",
						);

						const forgotten = yield* erasure.forget("cus-1", forgetOptions);
						const verified = yield* erasure.verifyForgotten("cus-1");

						return {
							before,
							indexed,
							forgotten,
							snapshots: yield* snapshotIds,
							verified,
						};
					}),
				);

				expect(
					Result.isFailure(result.before) && result.before.failure.message,
				).toMatch(/not known to cover the log/);
				expect(result.indexed).toEqual([
					{ subject: "cus-1", paths: '["name","email","since"]' },
					{ subject: "cus-1", paths: '["email"]' },
				]);
				expect(result.forgotten.snapshotsDeleted).toBe(1);
				expect(result.snapshots).toEqual(["cus-2"]);
				expect(result.verified.remaining).toEqual([]);
			} finally {
				handle.close();
			}
		});

		it(`refuses to forget over a source the index was not swept for, until it is, on ${name}`, async () => {
			const { handle, run } = await setup();

			try {
				const result = await run(
					Effect.gen(function* () {
						const db = yield* sqliteDb;

						db.exec(
							"DROP TABLE events_subjects; DROP TABLE events_subjects_coverage",
						);

						yield* seed;

						// Installed, but with the customer left out.
						yield* installSqliteErasure({ sources: [] });

						const erasure = yield* makeSqliteErasure({
							sources: [customerConfig],
							snapshots,
						});

						const before = yield* Effect.result(
							erasure.forget("cus-1", forgetOptions),
						);

						const verifiedBefore = yield* Effect.result(
							erasure.verifyForgotten("cus-1"),
						);

						const markersBefore = yield* markers;

						yield* installSqliteErasure({ sources: [customerConfig] });

						const forgotten = yield* erasure.forget("cus-1", forgetOptions);

						return {
							before,
							verifiedBefore,
							markersBefore,
							forgotten,
							snapshots: yield* snapshotIds,
							verified: yield* erasure.verifyForgotten("cus-1"),
						};
					}),
				);

				expect(
					Result.isFailure(result.before) && result.before.failure.message,
				).toMatch(/not known to cover the log for Customer/);
				expect(
					Result.isFailure(result.verifiedBefore) &&
						result.verifiedBefore.failure.message,
				).toMatch(/not known to cover the log for Customer/);
				expect(result.markersBefore).toBe(0);
				expect(result.forgotten.snapshotsDeleted).toBe(1);
				expect(result.snapshots).toEqual(["cus-2"]);
				expect(result.verified.remaining).toEqual([]);
			} finally {
				handle.close();
			}
		});

		it(`sweeps a source again when its declarations change, reading old events through its upcasters, on ${name}`, async () => {
			const { handle, run } = await setup();

			const customerConfigV2 = {
				...customerConfig,
				events: CustomerEventV2Codec,
				schemaVersion: 2,
				upcasters: customerUpcastersV2,
			} as const;

			try {
				const result = await run(
					Effect.gen(function* () {
						const db = yield* sqliteDb;

						yield* seed;

						const erasure = yield* makeSqliteErasure({
							sources: [customerConfigV2],
							snapshots,
						});

						// Covered under version 1's declarations, not these.
						const before = yield* Effect.result(
							erasure.forget("cus-1", forgetOptions),
						);

						const unreadable = yield* Effect.result(
							installSqliteErasure({
								sources: [{ ...customerConfigV2, upcasters: {} }],
							}),
						);

						yield* installSqliteErasure({ sources: [customerConfigV2] });

						const indexed = (
							db.all(
								"SELECT x.paths FROM events_subjects x JOIN events e ON e.event_id = x.event_id WHERE x.subject = 'cus-1' ORDER BY e.global_seq",
							) as ReadonlyArray<{ readonly paths: string }>
						).map((row) => JSON.parse(row.paths) as unknown);

						const forgotten = yield* erasure.forget("cus-1", forgetOptions);
						const verified = yield* erasure.verifyForgotten("cus-1");

						// A version-1 event put back by hand, in the clear.
						const eventId = crypto.randomUUID();

						db.run(
							"INSERT INTO events (event_id, aggregate_type, aggregate_id, version, event_type, schema_version, payload, metadata, occurred_at) VALUES (?, 'Customer', 'cus-1', 3, 'EmailChanged', 1, ?, '{}', ?)",
							eventId,
							JSON.stringify({
								_tag: "EmailChanged",
								id: "cus-1",
								email: "ada@example.org",
							}),
							new Date().toISOString(),
						);

						yield* installSqliteErasure({ sources: [customerConfigV2] });

						return {
							before,
							unreadable,
							indexed,
							forgotten,
							verified,
							putBack: yield* erasure.verifyForgotten("cus-1"),
							eventId,
						};
					}),
				);

				expect(
					Result.isFailure(result.before) && result.before.failure.message,
				).toMatch(/not known to cover the log for Customer/);
				expect(
					Result.isFailure(result.unreadable) &&
						result.unreadable.failure.message,
				).toMatch(/Failed to install the erasure/);
				expect(result.indexed).toEqual([
					["name", "email", "since"],
					["contactEmail"],
				]);
				expect(result.forgotten.snapshotsDeleted).toBe(1);
				expect(result.verified.remaining).toEqual([]);
				expect(result.putBack.remaining).toEqual([
					{
						kind: "event",
						eventId: result.eventId,
						aggregate: ["Customer", "cus-1"],
						reason: "readable",
					},
				]);
			} finally {
				handle.close();
			}
		});

		it(`indexes, when installed again, what a node still writing without the declarations left, on ${name}`, async () => {
			const { handle, run } = await setup();

			try {
				const result = await run(
					Effect.gen(function* () {
						yield* seed;

						// A node that has not taken the declarations yet.
						const stale = yield* makeSQLiteRepository({
							...customerSource,
							events: CustomerEventUndeclaredCodec,
							tableName: "events",
							evolve: evolveCustomer,
							initial: initialCustomer,
						});

						Result.getOrThrow(
							stale.save(
								"cus-3",
								0,
								[registered("cus-3", "Cy", "cy@example.org")],
								metadata,
							),
						);

						const customers = yield* makeSQLiteRepository(customerConfig);

						Result.getOrThrow(
							customers.save(
								"cus-3",
								1,
								[emailChanged("cus-3", "cy+2@example.org")],
								metadata,
							),
						);

						yield* installSqliteErasure({ sources: [customerConfig] });

						const erasure = yield* makeSqliteErasure({
							sources: [customerConfig],
							snapshots,
						});

						yield* erasure.forget("cus-3", forgetOptions);

						return yield* erasure.verifyForgotten("cus-3");
					}),
				);

				expect(result.remaining).toEqual([
					expect.objectContaining({
						kind: "event",
						aggregate: ["Customer", "cus-3"],
						reason: "readable",
					}),
				]);
			} finally {
				handle.close();
			}
		});

		it(`keeps the marker's stream to itself on ${name}`, async () => {
			const { handle, run } = await setup();

			try {
				const result = await run(
					Effect.gen(function* () {
						const db = yield* sqliteDb;
						const customers = yield* seed;

						db.run(
							"INSERT INTO events (event_id, aggregate_type, aggregate_id, version, event_type, schema_version, payload, metadata, occurred_at) VALUES (?, '$subject', 'cus-1', 1, 'CustomerRegistered', 1, '{}', '{}', ?)",
							crypto.randomUUID(),
							new Date().toISOString(),
						);

						const erasure = yield* makeSqliteErasure({
							sources: [customerConfig],
							snapshots,
						});

						const forgotten = yield* Effect.result(
							erasure.forget("cus-1", forgetOptions),
						);

						return {
							forgotten,
							alice: Result.getOrThrow(customers.load("cus-1")).state.name,
						};
					}),
				);

				expect(() =>
					makeSQLiteRepository({
						...customerConfig,
						aggregateType: "$subject",
					}),
				).toThrow(/framework keeps for itself/);
				expect(
					Result.isFailure(result.forgotten) &&
						result.forgotten.failure.message,
				).toMatch(/not the framework's marker/);
				expect(result.alice).toBe("Ada");
			} finally {
				handle.close();
			}
		});

		it(`logs one warning at start for a source with declared fields and no retention rule, on ${name}`, async () => {
			const { handle, run } = await setup();

			const rule = {
				after: "7 years",
				from: "last-event",
				then: "forget-subject",
			} as const;

			try {
				const unretained = makeTelemetry();

				await run(
					makeSqliteErasure({ sources: [customerConfig] }).pipe(
						Effect.provide(unretained.layer),
					),
				);

				const unretainedWarnings = unretained.logs.filter(
					(log) => log.level === "Warn",
				);

				expect(unretainedWarnings).toHaveLength(1);
				expect(unretainedWarnings[0]?.message).toBe(
					"Customer declares personal fields and has no retention rule",
				);

				const retained = makeTelemetry();

				await run(
					makeSqliteErasure({
						sources: [{ ...customerConfig, retention: rule }],
					}).pipe(Effect.provide(retained.layer)),
				);

				expect(
					retained.logs.filter((log) => log.level === "Warn"),
				).toHaveLength(0);

				const byCategory = makeTelemetry();

				await run(
					makeSqliteErasure({
						sources: [customerConfig],
						retention: {
							name: rule,
							contact: rule,
							identifier: rule,
							"free-text": rule,
						},
					}).pipe(Effect.provide(byCategory.layer)),
				);

				expect(
					byCategory.logs.filter((log) => log.level === "Warn"),
				).toHaveLength(0);
			} finally {
				handle.close();
			}
		});

		it(`refuses a malformed retention rule at start as a typed DataError, on ${name}`, async () => {
			const { handle, run } = await setup();

			try {
				const badCategory = await run(
					Effect.result(
						makeSqliteErasure({
							sources: [customerConfig],
							retention: {
								name: {
									after: "7 centuries" as "7 years",
									from: "event",
									then: "archive",
								},
							},
						}),
					),
				);

				expect(Result.isFailure(badCategory)).toBe(true);
				expect(Result.isFailure(badCategory) && badCategory.failure._tag).toBe(
					"StorageError",
				);
				expect(
					Result.isFailure(badCategory) && badCategory.failure.message,
				).toMatch(/invalid retention rule/);

				const badSource = await run(
					Effect.result(
						makeSqliteErasure({
							sources: [
								{
									...customerConfig,
									retention: {
										after: "1 year",
										from: "event",
										then: "tombstone" as "archive",
									},
								},
							],
						}),
					),
				);

				expect(Result.isFailure(badSource)).toBe(true);
				expect(Result.isFailure(badSource) && badSource.failure._tag).toBe(
					"StorageError",
				);
				expect(
					Result.isFailure(badSource) && badSource.failure.message,
				).toMatch(/invalid retention rule/);
			} finally {
				handle.close();
			}
		});
	}
});

describe("forget on asynchronous SQLite", () => {
	for (const [name, open] of asyncSqliteDrivers) {
		const setup = async () => {
			const handle = await open();

			await handle.db.batch(schema.map((sql) => ({ sql })));

			const db = Layer.succeed(SqliteAsyncDatabase, handle.db);

			await Effect.runPromise(
				Effect.gen(function* () {
					yield* installSqliteAsyncSubjectKeys();
					yield* installSqliteAsyncErasure({ sources: [customerConfig] });
				}).pipe(Effect.provide(db)),
			);

			const node = () =>
				layerSqliteAsyncSubjectKeys({ cacheFor: "1 hour" }).pipe(
					Layer.provideMerge(Layer.merge(db, wrapLayer)),
				);

			const layer = node();

			const run = <A, E>(
				effect: Effect.Effect<A, E, Layer.Success<typeof layer>>,
				on: typeof layer = layer,
			) => Effect.runPromise(Effect.provide(effect, on));

			return { handle, run, node };
		};

		const repository = makeAsyncSQLiteRepository(customerConfig);

		const seed = Effect.gen(function* () {
			const customers = yield* repository;

			for (const [id, person, email] of [
				["cus-1", "Ada", "ada@example.org"],
				["cus-2", "Bob", "bob@example.org"],
			] as const) {
				yield* customers.save(id, 0, [registered(id, person, email)], metadata);
				yield* customers.save(
					id,
					1,
					[emailChanged(id, email.replace("@", "+2@"))],
					metadata,
				);
				yield* customers.load(id);
			}

			return customers;
		});

		const all = <T>(sql: string) =>
			Effect.flatMap(Effect.service(SqliteAsyncDatabase), (db) =>
				Effect.promise(() => db.all<T>(sql)),
			);

		const snapshotIds = Effect.map(
			all<{ readonly aggregate_id: string }>(
				"SELECT DISTINCT aggregate_id FROM snapshots ORDER BY aggregate_id",
			),
			(rows) => rows.map((row) => row.aggregate_id),
		);

		const markers = Effect.map(
			all<{ readonly count: number | bigint }>(
				"SELECT count(*) AS count FROM events WHERE aggregate_type = '$subject'",
			),
			(rows) => Number(rows[0]?.count ?? 0),
		);

		const readCustomers = all<Row>(
			"SELECT id, name, email FROM customers ORDER BY id",
		);

		it(`erases the snapshot, refuses an append and leaves another subject whole on ${name}`, async () => {
			const { handle, run } = await setup();

			try {
				const result = await run(
					Effect.gen(function* () {
						const customers = yield* seed;
						const erasure = yield* makeSqliteAsyncErasure({
							sources: [customerConfig],
							snapshots,
						});

						const before = yield* snapshotIds;
						const first = yield* erasure.forget("cus-1", forgetOptions);
						const second = yield* erasure.forget("cus-1", forgetOptions);
						const after = yield* snapshotIds;
						const count = yield* markers;

						const alice = yield* customers.load("cus-1");
						const bob = yield* customers.load("cus-2");
						const write = yield* Effect.result(
							customers.save(
								"cus-1",
								2,
								[emailChanged("cus-1", "ada+3@example.org")],
								metadata,
							),
						);

						const verified = yield* erasure.verifyForgotten("cus-1");

						return {
							before,
							first,
							second,
							after,
							count,
							alice,
							bob,
							write,
							verified,
						};
					}),
				);

				expect(result.before).toEqual(["cus-1", "cus-2"]);
				expect(result.first).toMatchObject({
					appended: true,
					snapshotsDeleted: 1,
				});
				expect(result.second).toMatchObject({
					appended: false,
					snapshotsDeleted: 0,
					forgottenAt: result.first.forgottenAt,
				});
				expect(result.after).toEqual(["cus-2"]);
				expect(result.count).toBe(1);
				expect(isForgotten(result.alice.state)).toBe(true);
				expect(result.bob.state.name).toBe("Bob");
				expect(
					Result.isFailure(result.write) &&
						isSubjectForgotten(result.write.failure),
				).toBe(true);
				expect(result.verified.remaining).toEqual([]);
				expect(result.verified.request?.forgottenAt).toBeDefined();
			} finally {
				handle.close();
			}
		});

		it(`appends one marker when two forgets race on ${name}`, async () => {
			const { handle, run, node } = await setup();

			try {
				await run(seed);

				const forgetOn = (each: ReturnType<typeof node>) =>
					run(
						Effect.flatMap(
							makeSqliteAsyncErasure({
								sources: [customerConfig],
								snapshots,
							}),
							(erasure) => erasure.forget("cus-1", forgetOptions),
						),
						each,
					);

				const results = await Promise.all([forgetOn(node()), forgetOn(node())]);
				const count = await run(markers);

				expect(count).toBe(1);
				expect(results.map((result) => result.appended).toSorted()).toEqual([
					false,
					true,
				]);
			} finally {
				handle.close();
			}
		});

		it(`refuses an append on every node, whatever key each holds in memory, on ${name}`, async () => {
			const { handle, run, node } = await setup();

			try {
				const nodes = [node(), node(), node()];

				await run(seed, nodes[0]);

				for (const [position, each] of nodes.entries()) {
					await run(
						Effect.flatMap(repository, (customers) =>
							customers.save(
								"cus-1",
								2 + position,
								[emailChanged("cus-1", `ada+${position}@example.org`)],
								metadata,
							),
						),
						each,
					);
				}

				await run(
					Effect.flatMap(
						makeSqliteAsyncErasure({ sources: [customerConfig], snapshots }),
						(erasure) => erasure.forget("cus-1", forgetOptions),
					),
					nodes[1],
				);

				for (const each of nodes) {
					const write = await run(
						Effect.flatMap(repository, (customers) =>
							Effect.result(
								customers.save(
									"cus-1",
									5,
									[emailChanged("cus-1", "ada+late@example.org")],
									metadata,
								),
							),
						),
						each,
					);

					expect(
						Result.isFailure(write) && isSubjectForgotten(write.failure),
					).toBe(true);
				}
			} finally {
				handle.close();
			}
		});

		it(`runs an inline projection's statements in the forgetting batch on ${name}`, async () => {
			const { handle, run } = await setup();

			try {
				const rows = await run(
					Effect.gen(function* () {
						yield* seed;

						const inline = asyncCustomers("customers_inline");
						const projector = yield* makeSqliteBatchProjector(inline);

						yield* projector.catchUp;

						const erasure = yield* makeSqliteAsyncErasure({
							sources: [customerConfig],
							projections: [inline],
							snapshots,
						});

						yield* erasure.forget("cus-1", forgetOptions);

						return yield* readCustomers;
					}),
				);

				expect(rows.map((row) => row.id)).toEqual(["cus-2"]);
			} finally {
				handle.close();
			}
		});

		it(`leaves no value in a read model whose projector decoded the last event before the key went, and none after a rebuild, on ${name}`, async () => {
			const { handle, run } = await setup();

			try {
				const result = await run(
					Effect.gen(function* () {
						yield* seed;

						const reached = yield* Deferred.make<void>();
						const release = yield* Deferred.make<void>();

						const gate = Effect.flatMap(
							Deferred.succeed(reached, undefined),
							() => Deferred.await(release),
						);

						const projector = yield* makeSqliteBatchProjector(
							asyncCustomers("customers_behind", gate),
						);

						const erasure = yield* makeSqliteAsyncErasure({
							sources: [customerConfig],
							snapshots,
						});

						const running = yield* Effect.forkChild(projector.catchUp);

						yield* Deferred.await(reached);
						yield* erasure.forget("cus-1", forgetOptions);
						yield* Deferred.succeed(release, undefined);
						yield* Fiber.join(running);
						yield* projector.catchUp;

						const caughtUp = yield* readCustomers;

						yield* projector.rebuild;

						const rebuilt = yield* readCustomers;

						return { caughtUp, rebuilt };
					}),
				);

				expect(holdsAda(result.caughtUp)).toBe(false);
				expect(result.caughtUp.map((row) => row.id)).toEqual(["cus-2"]);
				expect(holdsAda(result.rebuilt)).toBe(false);
				expect(result.rebuilt.map((row) => row.id)).toEqual(["cus-2"]);
			} finally {
				handle.close();
			}
		});

		it(`names a snapshot put back by hand, sealed or readable, on ${name}`, async () => {
			const { handle, run } = await setup();

			try {
				const result = await run(
					Effect.gen(function* () {
						const db = yield* Effect.service(SqliteAsyncDatabase);
						const customers = yield* seed;
						const erasure = yield* makeSqliteAsyncErasure({
							sources: [customerConfig],
							snapshots,
						});

						const kept = yield* Effect.promise(() =>
							db.all<Record<string, unknown>>(
								"SELECT * FROM snapshots WHERE aggregate_id = 'cus-1'",
							),
						);

						yield* erasure.forget("cus-1", forgetOptions);
						yield* customers.load("cus-1");

						const after = yield* erasure.verifyForgotten("cus-1");

						const putBack = (payload: unknown) =>
							Effect.promise(() =>
								db.batch([
									{ sql: "DELETE FROM snapshots WHERE aggregate_id = 'cus-1'" },
									...kept.map((row) => ({
										sql: "INSERT INTO snapshots (aggregate_id, version, schema_version, payload, created_at) VALUES (?, ?, ?, ?, ?)",
										params: [
											row.aggregate_id,
											row.version,
											row.schema_version,
											payload ?? row.payload,
											row.created_at,
										],
									})),
								]),
							);

						yield* putBack(undefined);

						const sealed = yield* erasure.verifyForgotten("cus-1");

						yield* putBack(
							JSON.stringify({
								id: "cus-1",
								name: "Ada",
								email: "ada@example.org",
								active: true,
							}),
						);

						const readable = yield* erasure.verifyForgotten("cus-1");

						return { after, sealed, readable };
					}),
				);

				expect(result.after.remaining).toEqual([]);
				expect(result.sealed.remaining).toEqual([
					{
						kind: "snapshot",
						table: "snapshots",
						aggregate: ["Customer", "cus-1"],
						reason: "sealed",
					},
				]);
				expect(result.readable.remaining).toEqual([
					expect.objectContaining({ kind: "snapshot", reason: "readable" }),
				]);
			} finally {
				handle.close();
			}
		});

		it(`forgets in one batch, and writes nothing after it, on ${name}`, async () => {
			const { handle, run } = await setup();

			try {
				await run(seed);

				const batches: Array<number> = [];

				const counting = Layer.succeed(SqliteAsyncDatabase, {
					...handle.db,
					batch: (statements) => {
						batches.push(statements.length);

						return handle.db.batch(statements);
					},
				});

				const forgotten = await Effect.runPromise(
					Effect.flatMap(
						makeSqliteAsyncErasure({ sources: [customerConfig], snapshots }),
						(erasure) => erasure.forget("cus-9", forgetOptions),
					).pipe(
						Effect.provide(
							layerSqliteAsyncSubjectKeys({ cacheFor: "1 hour" }).pipe(
								Layer.provideMerge(Layer.merge(counting, wrapLayer)),
							),
						),
					),
				);

				expect(forgotten.appended).toBe(true);
				expect(batches).toHaveLength(1);
			} finally {
				handle.close();
			}
		});

		it(`indexes a log written before its index, and forgets what it finds there, on ${name}`, async () => {
			const { handle, run } = await setup();

			try {
				await handle.db.exec("DROP TABLE events_subjects");
				await handle.db.exec("DROP TABLE events_subjects_coverage");

				const result = await run(
					Effect.gen(function* () {
						yield* seed;

						const erasure = yield* makeSqliteAsyncErasure({
							sources: [customerConfig],
							snapshots,
						});

						const before = yield* Effect.result(
							erasure.forget("cus-1", forgetOptions),
						);

						yield* installSqliteAsyncErasure({ sources: [customerConfig] });

						const indexed = yield* all<{
							readonly subject: string;
							readonly paths: string;
						}>(
							"SELECT subject, paths FROM events_subjects WHERE subject = 'cus-1' ORDER BY rowid",
						);

						const forgotten = yield* erasure.forget("cus-1", forgetOptions);
						const verified = yield* erasure.verifyForgotten("cus-1");

						return {
							before,
							indexed,
							forgotten,
							snapshots: yield* snapshotIds,
							verified,
						};
					}),
				);

				expect(
					Result.isFailure(result.before) && result.before.failure.message,
				).toMatch(/not known to cover the log/);
				expect(result.indexed).toEqual([
					{ subject: "cus-1", paths: '["name","email","since"]' },
					{ subject: "cus-1", paths: '["email"]' },
				]);
				expect(result.forgotten.snapshotsDeleted).toBe(1);
				expect(result.snapshots).toEqual(["cus-2"]);
				expect(result.verified.remaining).toEqual([]);
			} finally {
				handle.close();
			}
		});

		it(`refuses to forget over a source the index was not swept for, until it is, on ${name}`, async () => {
			const { handle, run } = await setup();

			try {
				await handle.db.exec("DROP TABLE events_subjects");
				await handle.db.exec("DROP TABLE events_subjects_coverage");

				const result = await run(
					Effect.gen(function* () {
						yield* seed;

						// Installed, but with the customer left out.
						yield* installSqliteAsyncErasure({ sources: [] });

						const erasure = yield* makeSqliteAsyncErasure({
							sources: [customerConfig],
							snapshots,
						});

						const before = yield* Effect.result(
							erasure.forget("cus-1", forgetOptions),
						);

						const markersBefore = yield* markers;

						yield* installSqliteAsyncErasure({ sources: [customerConfig] });

						const forgotten = yield* erasure.forget("cus-1", forgetOptions);

						return {
							before,
							markersBefore,
							forgotten,
							snapshots: yield* snapshotIds,
							verified: yield* erasure.verifyForgotten("cus-1"),
						};
					}),
				);

				expect(
					Result.isFailure(result.before) && result.before.failure.message,
				).toMatch(/not known to cover the log for Customer/);
				expect(result.markersBefore).toBe(0);
				expect(result.forgotten.snapshotsDeleted).toBe(1);
				expect(result.snapshots).toEqual(["cus-2"]);
				expect(result.verified.remaining).toEqual([]);
			} finally {
				handle.close();
			}
		});

		it(`indexes, when installed again, what a writer that had not seen the index left, on ${name}`, async () => {
			const { handle, run } = await setup();

			try {
				const result = await run(
					Effect.gen(function* () {
						yield* seed;

						// A node still writing without the declarations: what
						// a writer that missed the index leaves, too.
						const stale = yield* makeAsyncSQLiteRepository({
							...customerSource,
							events: CustomerEventUndeclaredCodec,
							tableName: "events",
							evolve: evolveCustomer,
							initial: initialCustomer,
						});

						yield* stale.save(
							"cus-3",
							0,
							[registered("cus-3", "Cy", "cy@example.org")],
							metadata,
						);

						const customers = yield* repository;

						yield* customers.save(
							"cus-3",
							1,
							[emailChanged("cus-3", "cy+2@example.org")],
							metadata,
						);

						yield* installSqliteAsyncErasure({ sources: [customerConfig] });

						const erasure = yield* makeSqliteAsyncErasure({
							sources: [customerConfig],
							snapshots,
						});

						yield* erasure.forget("cus-3", forgetOptions);

						return yield* erasure.verifyForgotten("cus-3");
					}),
				);

				expect(result.remaining).toEqual([
					expect.objectContaining({
						kind: "event",
						aggregate: ["Customer", "cus-3"],
						reason: "readable",
					}),
				]);
			} finally {
				handle.close();
			}
		});

		it(`reapplies an entry with its own dates after a restore from before the request, on ${name}`, async () => {
			const { handle, run } = await setup();

			try {
				const kept: Array<ErasureRequest> = [];

				const result = await run(
					Effect.gen(function* () {
						const db = yield* Effect.service(SqliteAsyncDatabase);

						yield* seed;

						const erasure = yield* makeSqliteAsyncErasure({
							sources: [customerConfig],
							snapshots,
							onForgotten: (request) => Effect.sync(() => kept.push(request)),
						});

						const receivedAt = new Date(Date.now() - 20 * 24 * 3600 * 1000);

						yield* erasure.requestErasure("cus-1", { receivedAt });
						yield* erasure.forget("cus-1", forgetOptions);
						yield* erasure.forget("cus-1", forgetOptions);

						// The restore: no marker and no entry. (The key's bytes are
						// the PG suite's to put back; here the ledger is the point.)
						yield* Effect.promise(() =>
							db.batch([
								{ sql: "DELETE FROM events WHERE aggregate_type = '$subject'" },
								{ sql: "DELETE FROM erasure_requests" },
							]),
						);

						const reapplied = yield* erasure.reapplyErasures([kept[0]!]);
						const verified = yield* erasure.verifyForgotten("cus-1");

						return { receivedAt, reapplied, verified };
					}),
				);

				expect(kept).toHaveLength(3);
				expect(kept[1]).toEqual(kept[0]!);
				expect(kept[0]?.requestedAt).toBe(result.receivedAt.toISOString());
				expect(result.reapplied).toBe(1);
				expect(result.verified.request).toMatchObject({
					requestedAt: kept[0]!.requestedAt,
					forgottenAt: kept[0]!.forgottenAt,
				});
			} finally {
				handle.close();
			}
		});

		it(`logs one warning at start for a source with declared fields and no retention rule, on ${name}`, async () => {
			const { handle, run } = await setup();

			const rule = {
				after: "7 years",
				from: "last-event",
				then: "forget-subject",
			} as const;

			try {
				const unretained = makeTelemetry();

				await run(
					makeSqliteAsyncErasure({ sources: [customerConfig] }).pipe(
						Effect.provide(unretained.layer),
					),
				);

				const unretainedWarnings = unretained.logs.filter(
					(log) => log.level === "Warn",
				);

				expect(unretainedWarnings).toHaveLength(1);
				expect(unretainedWarnings[0]?.message).toBe(
					"Customer declares personal fields and has no retention rule",
				);

				const retained = makeTelemetry();

				await run(
					makeSqliteAsyncErasure({
						sources: [{ ...customerConfig, retention: rule }],
					}).pipe(Effect.provide(retained.layer)),
				);

				expect(
					retained.logs.filter((log) => log.level === "Warn"),
				).toHaveLength(0);

				const byCategory = makeTelemetry();

				await run(
					makeSqliteAsyncErasure({
						sources: [customerConfig],
						retention: {
							name: rule,
							contact: rule,
							identifier: rule,
							"free-text": rule,
						},
					}).pipe(Effect.provide(byCategory.layer)),
				);

				expect(
					byCategory.logs.filter((log) => log.level === "Warn"),
				).toHaveLength(0);
			} finally {
				handle.close();
			}
		});

		it(`refuses a malformed retention rule at start as a typed DataError, on ${name}`, async () => {
			const { handle, run } = await setup();

			try {
				const badCategory = await run(
					Effect.result(
						makeSqliteAsyncErasure({
							sources: [customerConfig],
							retention: {
								name: {
									after: "7 centuries" as "7 years",
									from: "event",
									then: "archive",
								},
							},
						}),
					),
				);

				expect(Result.isFailure(badCategory)).toBe(true);
				expect(Result.isFailure(badCategory) && badCategory.failure._tag).toBe(
					"StorageError",
				);
				expect(
					Result.isFailure(badCategory) && badCategory.failure.message,
				).toMatch(/invalid retention rule/);

				const badSource = await run(
					Effect.result(
						makeSqliteAsyncErasure({
							sources: [
								{
									...customerConfig,
									retention: {
										after: "1 year",
										from: "event",
										then: "tombstone" as "archive",
									},
								},
							],
						}),
					),
				);

				expect(Result.isFailure(badSource)).toBe(true);
				expect(Result.isFailure(badSource) && badSource.failure._tag).toBe(
					"StorageError",
				);
				expect(
					Result.isFailure(badSource) && badSource.failure.message,
				).toMatch(/invalid retention rule/);
			} finally {
				handle.close();
			}
		});
	}
});
