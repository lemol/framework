import { afterAll, describe, expect, it } from "bun:test";
import {
	type DataError,
	defineProjection,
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
import {
	type Erasure,
	type ErasureSource,
	SubjectKeyStore,
	encrypted,
} from "@lemol/framework/privacy";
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
import { Effect, Layer, Result } from "effect";
import {
	type Customer,
	type CustomerEvent,
	CustomerState,
	customerSource,
	evolveCustomer,
	initialCustomer,
	metadata,
	registered,
} from "../support/customer";
import { asyncSqliteDrivers, closeD1, sqliteDrivers } from "../support/sqlite";
import { wrapLayer } from "../support/subject-keys-suite";

afterAll(closeD1);

const protectedCustomer = { ...customerSource, protect: encrypted() } as const;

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

/** The same source, under a rule that keeps its records whole. */
const keptConfig = {
	...customerConfig,
	retention: {
		after: "10 years",
		from: "event",
		then: "forget-subject",
		scrub: false,
	},
} as const;

const snapshots = [{ aggregateType: "Customer", table: "snapshots" }] as const;

const schema = [
	makeEventsTableSql(),
	makeSqliteTombstonesTableSql(),
	makeEventTagsTableSql(),
	makeSnapshotsTableSql("snapshots"),
	makeProjectionCheckpointsTableSql(),
	makeProjectionVersionsTableSql(),
	"CREATE TABLE customers (id TEXT PRIMARY KEY, name TEXT NOT NULL, email TEXT NOT NULL, referrer TEXT)",
];

const forgetOptions = { reason: "erasure request 17", actor: "dpo-2" };

const emailChanged = (id: string, email: string): CustomerEvent => ({
	_tag: "EmailChanged",
	id,
	email,
});

const referred = (id: string, referrerId: string): CustomerEvent => ({
	_tag: "CustomerReferred",
	id,
	referrerId,
	note: "met at the fair",
	referrerName: "Ada",
	comment: "",
});

/** Ada with three events, and Bob, whose referral names her. */
const history: ReadonlyArray<readonly [string, number, CustomerEvent]> = [
	["cus-1", 0, registered("cus-1", "Ada", "ada@example.org")],
	["cus-1", 1, emailChanged("cus-1", "ada+2@example.org")],
	["cus-1", 2, emailChanged("cus-1", "ada+3@example.org")],
	["cus-2", 0, registered("cus-2", "Bob", "bob@example.org")],
	["cus-2", 1, referred("cus-2", "cus-1")],
];

const sqliteDb = Effect.service(SqliteDatabase);

const handlers = {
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
		Effect.map(sqliteDb, (db) =>
			db.run(
				"UPDATE customers SET email = ? WHERE id = ?",
				event.email,
				event.id,
			),
		),
	CustomerReferred: (
		event: Extract<CustomerEvent, { _tag: "CustomerReferred" }>,
	) =>
		Effect.map(sqliteDb, (db) =>
			db.run(
				"UPDATE customers SET referrer = ? WHERE id = ?",
				event.referrerName,
				event.id,
			),
		),
};

const forgetRows = (subject: string) =>
	Effect.map(sqliteDb, (db) =>
		db.run("DELETE FROM customers WHERE id = ?", subject),
	);

const resetRows = Effect.map(sqliteDb, (db) => db.run("DELETE FROM customers"));

/** What the scenarios need of one face of SQLite. */
interface Face {
	readonly erasure: (
		sources: ReadonlyArray<ErasureSource>,
		scrubBatchSize?: number,
	) => Effect.Effect<Erasure<never>, DataError, any>;
	readonly seed: Effect.Effect<void, unknown, any>;
	readonly load: (
		id: string,
	) => Effect.Effect<
		{ readonly state: Customer; readonly version: number },
		unknown,
		any
	>;
	readonly rebuild: Effect.Effect<void, unknown, any>;
	readonly all: <T>(sql: string) => Effect.Effect<ReadonlyArray<T>, never, any>;
	readonly exec: (sql: string) => Effect.Effect<void, never, any>;
}

const syncFace: Face = {
	erasure: (sources, scrubBatchSize) =>
		makeSqliteErasure({ sources, snapshots, scrubBatchSize }),
	seed: Effect.gen(function* () {
		const customers = yield* makeSQLiteRepository(customerConfig);

		for (const [id, version, event] of history) {
			Result.getOrThrow(customers.save(id, version, [event], metadata));
		}
	}),
	load: (id) =>
		Effect.flatMap(makeSQLiteRepository(customerConfig), (customers) =>
			Effect.fromResult(customers.load(id)),
		),
	rebuild: Effect.flatMap(
		makeSqliteProjector(
			defineProjection({
				name: "customers",
				on: [onSync(protectedCustomer, handlers)],
				forget: forgetRows,
				reset: resetRows,
			}),
		),
		(projector) => projector.rebuild,
	),
	all: <T>(sql: string) =>
		Effect.map(sqliteDb, (db) => db.all(sql) as ReadonlyArray<T>),
	exec: (sql) => Effect.map(sqliteDb, (db) => db.exec(sql)),
};

const asyncDb = Effect.service(SqliteAsyncDatabase);
const asyncRepository = makeAsyncSQLiteRepository(customerConfig);

const asyncFace: Face = {
	erasure: (sources, scrubBatchSize) =>
		makeSqliteAsyncErasure({ sources, snapshots, scrubBatchSize }),
	seed: Effect.gen(function* () {
		const customers = yield* asyncRepository;

		for (const [id, version, event] of history) {
			yield* customers.save(id, version, [event], metadata);
		}
	}),
	load: (id) =>
		Effect.flatMap(asyncRepository, (customers) => customers.load(id)),
	rebuild: Effect.flatMap(
		makeSqliteBatchProjector(
			defineProjection({
				name: "customers",
				on: [on(protectedCustomer, handlers)],
				forget: forgetRows,
				reset: resetRows,
			}),
		),
		(projector) => projector.rebuild,
	),
	all: <T>(sql: string) =>
		Effect.flatMap(asyncDb, (db) => Effect.promise(() => db.all<T>(sql))),
	exec: (sql) =>
		Effect.flatMap(asyncDb, (db) => Effect.promise(() => db.exec(sql))),
};

type Runner = <A, E>(effect: Effect.Effect<A, E, any>) => Promise<A>;

/** The faces, each over every driver it runs on. */
const targets: ReadonlyArray<
	readonly [
		string,
		Face,
		() => Promise<{ readonly run: Runner; readonly close: () => void }>,
	]
> = [
	...sqliteDrivers.map(
		([name, open]) =>
			[
				`synchronous ${name}`,
				syncFace,
				async () => {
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

					return {
						run: ((effect) =>
							Effect.runPromise(
								Effect.provide(effect, layer) as Effect.Effect<any, any>,
							)) as Runner,
						close: handle.close,
					};
				},
			] as const,
	),
	...asyncSqliteDrivers.map(
		([name, open]) =>
			[
				`asynchronous ${name}`,
				asyncFace,
				async () => {
					const handle = await open();

					await handle.db.batch(schema.map((sql) => ({ sql })));

					const db = Layer.succeed(SqliteAsyncDatabase, handle.db);

					await Effect.runPromise(
						Effect.gen(function* () {
							yield* installSqliteAsyncSubjectKeys();
							yield* installSqliteAsyncErasure({ sources: [customerConfig] });
						}).pipe(Effect.provide(db)),
					);

					const layer = layerSqliteAsyncSubjectKeys({
						cacheFor: "1 hour",
					}).pipe(Layer.provideMerge(Layer.merge(db, wrapLayer)));

					return {
						run: ((effect) =>
							Effect.runPromise(
								Effect.provide(effect, layer) as Effect.Effect<any, any>,
							)) as Runner,
						close: handle.close,
					};
				},
			] as const,
	),
];

/** The key ids each subject's values are sealed under. */
const keyIdsOf = (subject: string) =>
	Effect.flatMap(Effect.service(SubjectKeyStore), (store) =>
		Effect.map(store.versions(subject), (rows) => rows.map((row) => row.keyId)),
	);

describe("forget with scrub on SQLite", () => {
	for (const [name, face, open] of targets) {
		/** How many stored payloads hold a value sealed under one of these keys. */
		const sealedUnder = (keyIds: ReadonlyArray<string>) =>
			Effect.map(
				face.all<{ readonly payload: string }>("SELECT payload FROM events"),
				(rows) =>
					rows.filter((row) =>
						keyIds.some((keyId) =>
							row.payload.includes(`pd1.A256GCM.${keyId}.`),
						),
					).length,
			);

		const records = Effect.map(
			face.all<{ readonly reason: string; readonly actor: string }>(
				"SELECT reason, actor FROM event_rewrites",
			),
			(rows) => rows.map((row) => [row.reason, row.actor] as const),
		);

		const readCustomers = face.all<Record<string, unknown>>(
			"SELECT id, name, email, referrer FROM customers ORDER BY id",
		);

		it(`overwrites every value sealed under the subject's keys, and load and a rebuild read as after a plain forget, on ${name}`, async () => {
			const { run, close } = await open();

			try {
				const result = await run(
					Effect.gen(function* () {
						yield* face.seed;

						const erasure = yield* face.erasure([customerConfig]);
						const ada = yield* keyIdsOf("cus-1");
						const bob = yield* keyIdsOf("cus-2");

						const plain = yield* erasure.forget("cus-1", forgetOptions);
						const plainAda = yield* face.load("cus-1");
						const plainBob = yield* face.load("cus-2");

						yield* face.rebuild;

						const plainRows = yield* readCustomers;
						const plainVerified = yield* erasure.verifyForgotten("cus-1");
						const sealedBefore = yield* sealedUnder(ada);

						const scrubbed = yield* erasure.forget("cus-1", {
							...forgetOptions,
							scrub: true,
						});

						const scrubbedAda = yield* face.load("cus-1");
						const scrubbedBob = yield* face.load("cus-2");

						yield* face.rebuild;

						return {
							plain,
							plainAda,
							plainBob,
							plainRows,
							plainVerified,
							sealedBefore,
							scrubbed,
							scrubbedAda,
							scrubbedBob,
							scrubbedRows: yield* readCustomers,
							verified: yield* erasure.verifyForgotten("cus-1"),
							sealedAfter: yield* sealedUnder(ada),
							bobSealed: yield* sealedUnder(bob),
							records: yield* records,
						};
					}),
				);

				expect(result.plain.scrubbed).toBeUndefined();
				expect(result.plainVerified.remaining).toEqual([]);
				expect(result.sealedBefore).toBe(4);
				expect(result.scrubbed).toMatchObject({
					appended: false,
					scrubbed: 4,
				});
				expect(result.sealedAfter).toBe(0);
				expect(result.bobSealed).toBe(2);
				expect(result.scrubbedAda).toEqual(result.plainAda);
				expect(result.scrubbedBob).toEqual(result.plainBob);
				expect(result.scrubbedBob.state.name).toBe("Bob");
				expect(result.scrubbedBob.state.referrerName).toBe("");
				expect(result.scrubbedRows).toEqual(result.plainRows);
				expect(result.verified.remaining).toEqual([]);
				expect(result.verified.request?.scrub).toBe(true);
				expect(result.records).toEqual(
					Array.from({ length: 4 }, () => [forgetOptions.reason, "dpo-2"]),
				);
			} finally {
				close();
			}
		});

		it(`names an event that still holds a sealed value once a scrub was asked for, on ${name}`, async () => {
			const { run, close } = await open();

			try {
				const result = await run(
					Effect.gen(function* () {
						yield* face.seed;

						const erasure = yield* face.erasure([customerConfig]);

						const [kept] = yield* face.all<{
							readonly event_id: string;
							readonly payload: string;
						}>(
							"SELECT event_id, payload FROM events WHERE aggregate_id = 'cus-1' AND version = 2",
						);

						yield* erasure.forget("cus-1", { ...forgetOptions, scrub: true });

						const scrubbed = yield* erasure.verifyForgotten("cus-1");

						yield* face.exec(
							`UPDATE events SET payload = '${kept!.payload.replaceAll("'", "''")}' WHERE event_id = '${kept!.event_id}'`,
						);

						const putBack = yield* erasure.verifyForgotten("cus-1");

						return { eventId: kept!.event_id, scrubbed, putBack };
					}),
				);

				expect(result.scrubbed.remaining).toEqual([]);
				expect(result.putBack.remaining).toEqual([
					{
						kind: "event",
						eventId: result.eventId,
						aggregate: ["Customer", "cus-1"],
						reason: "sealed",
					},
				]);
			} finally {
				close();
			}
		});

		it(`finishes when run again after it was stopped halfway, on ${name}`, async () => {
			const { run, close } = await open();

			try {
				const result = await run(
					Effect.gen(function* () {
						yield* face.seed;

						const erasure = yield* face.erasure([customerConfig], 1);
						const ada = yield* keyIdsOf("cus-1");

						// The third of Ada's events refuses to change, once.
						yield* face.exec(
							"CREATE TRIGGER stop_scrub BEFORE UPDATE ON events WHEN old.aggregate_id = 'cus-1' AND old.version = 3 BEGIN SELECT RAISE(ABORT, 'stopped halfway'); END",
						);

						const stopped = yield* Effect.result(
							erasure.forget("cus-1", { ...forgetOptions, scrub: true }),
						);

						const halfway = yield* sealedUnder(ada);
						const named = yield* erasure.verifyForgotten("cus-1");

						yield* face.exec("DROP TRIGGER stop_scrub");

						// Run again without the option: the ledger keeps the ask.
						const finished = yield* erasure.forget("cus-1", forgetOptions);

						return {
							stopped,
							halfway,
							named,
							finished,
							after: yield* sealedUnder(ada),
							verified: yield* erasure.verifyForgotten("cus-1"),
							records: (yield* records).length,
						};
					}),
				);

				expect(Result.isFailure(result.stopped)).toBe(true);
				expect(result.halfway).toBe(2);
				expect(
					result.named.remaining.map((entry) => entry.reason).toSorted(),
				).toEqual(["sealed", "sealed"]);
				expect(result.finished.scrubbed).toBe(4);
				expect(result.after).toBe(0);
				expect(result.verified.remaining).toEqual([]);
				expect(result.records).toBe(4);
			} finally {
				close();
			}
		});

		it(`leaves out a source whose retention rule keeps its records whole, on ${name}`, async () => {
			const { run, close } = await open();

			try {
				const result = await run(
					Effect.gen(function* () {
						yield* face.seed;

						const erasure = yield* face.erasure([keptConfig]);
						const ada = yield* keyIdsOf("cus-1");

						const forgotten = yield* erasure.forget("cus-1", {
							...forgetOptions,
							scrub: true,
						});

						return {
							forgotten,
							sealed: yield* sealedUnder(ada),
							verified: yield* erasure.verifyForgotten("cus-1"),
						};
					}),
				);

				expect(result.forgotten.scrubbed).toBe(0);
				expect(result.sealed).toBe(4);
				expect(result.verified.remaining).toEqual([]);
			} finally {
				close();
			}
		});
	}
});
