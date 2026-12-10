import { afterAll, describe, expect, it } from "bun:test";
import {
	type DataError,
	type RewriteResult,
	defineProjection,
	on,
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
	makeProjectionCheckpointsTableSql,
	makeProjectionVersionsTableSql,
	makeSQLiteRepository,
	makeSqliteTombstonesTableSql,
} from "@lemol/framework/eventstore-sqlite";
import {
	installSqliteAsyncEventRewrites,
	installSqliteEventRewrites,
} from "@lemol/framework/eventstore-sqlite/rewrite";
import {
	SubjectKeys,
	encrypted,
	protectedValuePrefix,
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
	type AdoptProtectionResult,
	type SqlitePrivacyRewriteOptions,
	type SqliteRedactOptions,
	adoptSqliteAsyncProtection,
	adoptSqliteProtection,
	redactSqliteAsyncEvent,
	redactSqliteEvent,
} from "@lemol/framework/privacy-sqlite/rewrite";
import {
	makeSqliteBatchProjector,
	makeSqliteProjector,
} from "@lemol/framework/utils-sqlite";
import { Effect, Exit, Layer, Result } from "effect";
import {
	type Customer,
	type CustomerEvent,
	CustomerEventUndeclaredCodec,
	CustomerEventV2Codec,
	customerSource,
	customerUpcastersV2,
	evolveCustomer,
	initialCustomer,
	metadata,
	registered,
} from "../support/customer";
import { asyncSqliteDrivers, closeD1, sqliteDrivers } from "../support/sqlite";
import { wrapLayer } from "../support/subject-keys-suite";

afterAll(closeD1);

const protectedCustomer = { ...customerSource, protect: encrypted() } as const;

/** The same source, before it declared or protected anything. */
const clearConfig = {
	...customerSource,
	events: CustomerEventUndeclaredCodec,
	tableName: "events",
	evolve: evolveCustomer,
	initial: initialCustomer,
} as const;

const protectedConfig = {
	...protectedCustomer,
	tableName: "events",
	evolve: evolveCustomer,
	initial: initialCustomer,
} as const;

/** Version 2 keeps the email at `contactEmail`, where version 1 has none. */
const protectedV2 = {
	...protectedCustomer,
	events: CustomerEventV2Codec,
	schemaVersion: 2,
	upcasters: customerUpcastersV2,
} as const;

const schema = [
	makeEventsTableSql(),
	makeSqliteTombstonesTableSql(),
	makeEventTagsTableSql(),
	makeProjectionCheckpointsTableSql(),
	makeProjectionVersionsTableSql(),
	...makeEventSubjectsTableSql()
		.split(";")
		.map((sql) => sql.trim())
		.filter((sql) => sql !== ""),
	"CREATE TABLE customers (id TEXT PRIMARY KEY, name TEXT NOT NULL, email TEXT NOT NULL)",
];

const adoptOptions = { reason: "adopt field encryption", actor: "ops-1" };

const emailChanged = (id: string, email: string): CustomerEvent => ({
	_tag: "EmailChanged",
	id,
	email,
});

const referred = (id: string, referrerId: string, referrerName: string) =>
	({
		_tag: "CustomerReferred",
		id,
		referrerId,
		note: "met at the Lisbon fair",
		referrerName,
		comment: "card 4111 1111 1111 1111",
	}) as CustomerEvent;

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
};

const forgetRows = (subject: string) =>
	Effect.map(sqliteDb, (db) =>
		db.run("DELETE FROM customers WHERE id = ?", subject),
	);

const resetRows = Effect.map(sqliteDb, (db) => db.run("DELETE FROM customers"));

const syncCustomers = defineProjection({
	name: "customers",
	on: [onSync(protectedCustomer, handlers)],
	forget: forgetRows,
	reset: resetRows,
});

const asyncCustomers = defineProjection({
	name: "customers",
	on: [on(protectedCustomer, handlers)],
	forget: forgetRows,
	reset: resetRows,
});

interface EventRow {
	readonly global_seq: number;
	readonly event_id: string;
	readonly aggregate_id: string;
	readonly version: number;
	readonly event_type: string;
	readonly schema_version: number;
	readonly payload: string;
	readonly metadata: string;
	readonly occurred_at: string;
}

interface RecordRow {
	readonly event_id: string;
	readonly reason: string;
	readonly actor: string;
	readonly payload_hash_before: string;
	readonly payload_hash_after: string;
}

/** What a test needs of one database, whichever way it is reached. */
interface Fixture {
	readonly all: <T>(
		sql: string,
		...params: ReadonlyArray<unknown>
	) => Promise<ReadonlyArray<T>>;
	/** Writes past every API, as a hand-made change to the table does. */
	readonly run: (
		sql: string,
		...params: ReadonlyArray<unknown>
	) => Promise<void>;
	/** Appends in the clear, as the app did before it declared anything. */
	readonly writeClear: (
		id: string,
		version: number,
		events: ReadonlyArray<CustomerEvent>,
		schemaVersion?: number,
	) => Promise<void>;
	/** Loads through the protected source. */
	readonly load: (id: string) => Promise<Customer>;
	/** Rebuilds the read model from the log and reads it. */
	readonly rebuild: () => Promise<ReadonlyArray<unknown>>;
	readonly adopt: (
		options: SqlitePrivacyRewriteOptions,
		source?: typeof protectedCustomer | typeof protectedV2,
		failOn?: string,
	) => Promise<Exit.Exit<AdoptProtectionResult, DataError>>;
	readonly redact: (
		eventId: string,
		paths: ReadonlyArray<string>,
		options: SqliteRedactOptions,
	) => Promise<Exit.Exit<RewriteResult, DataError>>;
	readonly destroy: (subject: string) => Promise<void>;
	readonly forget: (subject: string) => Promise<void>;
	/** Restricts processing of `subject`, and answers its status after. */
	readonly restrict: (subject: string) => Promise<string>;
	readonly close: () => void;
}

/** `SubjectKeys` whose `status` fails for one subject: a run stopped there. */
const failingOn = (subject: string | undefined) =>
	Effect.provideServiceEffect(
		SubjectKeys,
		Effect.map(Effect.service(SubjectKeys), (keys) => ({
			...keys,
			status: (each: string) =>
				each === subject
					? Effect.fail(storageError("stopped", undefined) as DataError)
					: keys.status(each),
		})),
	);

const syncFixture =
	(open: (typeof sqliteDrivers)[number][1]) => async (): Promise<Fixture> => {
		const handle = open();

		for (const statement of schema) handle.db.exec(statement);

		const db = Layer.succeed(SqliteDatabase, handle.db);

		await Effect.runPromise(
			Effect.gen(function* () {
				yield* installSqliteSubjectKeys();
				yield* installSqliteEventRewrites();
			}).pipe(Effect.provide(db)),
		);

		const layer = layerSqliteSubjectKeys({ cacheFor: "1 hour" }).pipe(
			Layer.provideMerge(Layer.merge(db, wrapLayer)),
		);

		const run = <A, E>(
			effect: Effect.Effect<A, E, Layer.Success<typeof layer>>,
		) => Effect.runPromise(Effect.provide(effect, layer));

		const runExit = <A, E>(
			effect: Effect.Effect<A, E, Layer.Success<typeof layer>>,
		) => Effect.runPromiseExit(Effect.provide(effect, layer));

		const clear = await run(makeSQLiteRepository(clearConfig));
		const customers = await run(makeSQLiteRepository(protectedConfig));

		return {
			all: async (sql, ...params) => handle.db.all(sql, ...params) as never,
			run: async (sql, ...params) => handle.db.run(sql, ...params),
			writeClear: async (id, version, events, schemaVersion = 1) => {
				const repository =
					schemaVersion === 1
						? clear
						: await run(
								makeSQLiteRepository({ ...clearConfig, schemaVersion }),
							);

				Result.getOrThrow(repository.save(id, version, events, metadata));
			},
			load: async (id) => Result.getOrThrow(customers.load(id)).state,
			rebuild: () =>
				run(
					Effect.gen(function* () {
						const projector = yield* makeSqliteProjector(syncCustomers);

						yield* projector.rebuild;

						return handle.db.all("SELECT * FROM customers ORDER BY id");
					}),
				),
			adopt: (options, source = protectedCustomer, failOn) =>
				runExit(failingOn(failOn)(adoptSqliteProtection(source, options))),
			redact: (eventId, paths, options) =>
				runExit(redactSqliteEvent(eventId, paths, options)),
			destroy: (subject) =>
				run(
					Effect.flatMap(Effect.service(SubjectKeys), (keys) =>
						keys.destroy(subject),
					),
				),
			forget: (subject) =>
				run(
					Effect.gen(function* () {
						yield* installSqliteErasure({ sources: [protectedConfig] });

						const erasure = yield* makeSqliteErasure({
							sources: [protectedConfig],
							projections: [syncCustomers],
						});

						yield* erasure.forget(subject, {
							reason: "erasure request 17",
							actor: "dpo-2",
						});
					}),
				),
			restrict: (subject) =>
				run(
					Effect.gen(function* () {
						yield* installSqliteErasure({ sources: [protectedConfig] });

						const erasure = yield* makeSqliteErasure({
							sources: [protectedConfig],
							projections: [syncCustomers],
						});

						yield* erasure.restrict(subject, {
							reason: "accuracy contested",
							actor: "dpo-2",
						});

						return yield* erasure.subjectStatus(subject);
					}),
				),
			close: handle.close,
		};
	};

const asyncFixture =
	(open: (typeof asyncSqliteDrivers)[number][1]) =>
	async (): Promise<Fixture> => {
		const handle = await open();

		await handle.db.batch(schema.map((sql) => ({ sql })));

		const db = Layer.succeed(SqliteAsyncDatabase, handle.db);

		await Effect.runPromise(
			Effect.gen(function* () {
				yield* installSqliteAsyncSubjectKeys();
				yield* installSqliteAsyncEventRewrites();
			}).pipe(Effect.provide(db)),
		);

		const layer = layerSqliteAsyncSubjectKeys({ cacheFor: "1 hour" }).pipe(
			Layer.provideMerge(Layer.merge(db, wrapLayer)),
		);

		const run = <A, E>(
			effect: Effect.Effect<A, E, Layer.Success<typeof layer>>,
		) => Effect.runPromise(Effect.provide(effect, layer));

		const runExit = <A, E>(
			effect: Effect.Effect<A, E, Layer.Success<typeof layer>>,
		) => Effect.runPromiseExit(Effect.provide(effect, layer));

		const clear = await run(makeAsyncSQLiteRepository(clearConfig));
		const customers = await run(makeAsyncSQLiteRepository(protectedConfig));

		return {
			all: (sql, ...params) => handle.db.all(sql, ...params),
			run: async (sql, ...params) => {
				await handle.db.batch([{ sql, params }]);
			},
			writeClear: async (id, version, events, schemaVersion = 1) => {
				const repository =
					schemaVersion === 1
						? clear
						: await run(
								makeAsyncSQLiteRepository({ ...clearConfig, schemaVersion }),
							);

				await run(repository.save(id, version, events, metadata));
			},
			load: async (id) => (await run(customers.load(id))).state,
			rebuild: () =>
				run(
					Effect.gen(function* () {
						const projector = yield* makeSqliteBatchProjector(asyncCustomers);

						yield* projector.rebuild;

						return yield* Effect.promise(() =>
							handle.db.all("SELECT * FROM customers ORDER BY id"),
						);
					}),
				),
			adopt: (options, source = protectedCustomer, failOn) =>
				runExit(failingOn(failOn)(adoptSqliteAsyncProtection(source, options))),
			redact: (eventId, paths, options) =>
				runExit(redactSqliteAsyncEvent(eventId, paths, options)),
			destroy: (subject) =>
				run(
					Effect.flatMap(Effect.service(SubjectKeys), (keys) =>
						keys.destroy(subject),
					),
				),
			forget: (subject) =>
				run(
					Effect.gen(function* () {
						yield* installSqliteAsyncErasure({ sources: [protectedConfig] });

						const erasure = yield* makeSqliteAsyncErasure({
							sources: [protectedConfig],
							projections: [asyncCustomers],
						});

						yield* erasure.forget(subject, {
							reason: "erasure request 17",
							actor: "dpo-2",
						});
					}),
				),
			restrict: (subject) =>
				run(
					Effect.gen(function* () {
						yield* installSqliteAsyncErasure({ sources: [protectedConfig] });

						const erasure = yield* makeSqliteAsyncErasure({
							sources: [protectedConfig],
							projections: [asyncCustomers],
						});

						yield* erasure.restrict(subject, {
							reason: "accuracy contested",
							actor: "dpo-2",
						});

						return yield* erasure.subjectStatus(subject);
					}),
				),
			close: handle.close,
		};
	};

const fixtures: ReadonlyArray<readonly [string, () => Promise<Fixture>]> = [
	...sqliteDrivers.map(
		([name, open]) => [`${name}, synchronous`, syncFixture(open)] as const,
	),
	...asyncSqliteDrivers.map(
		([name, open]) => [`${name}, asynchronous`, asyncFixture(open)] as const,
	),
];

const succeeded = <A, E>(exit: Exit.Exit<A, E>): A => {
	if (Exit.isFailure(exit)) throw new Error(String(exit.cause));

	return exit.value;
};

const forgotten = (customer: Customer) =>
	customer.name === "" && customer.email === "erased@invalid.example";

/** Every value the clear log held that a declaration covers. */
const declaredValues = [
	"Ada",
	"ada@example.org",
	"ada+2@example.org",
	"Bob",
	"bob@example.org",
	"met at the Lisbon fair",
];

/**
 * Whether any unsealed string field in `rows` holds `value`: raw substring
 * checks on serialized payloads false-positive when a 3-letter name ("Ada",
 * "Bob") appears by chance inside a random base64url nonce or ciphertext.
 */
const holdsClear = (rows: ReadonlyArray<EventRow>, value: string): boolean =>
	rows.some((row) =>
		Object.values(JSON.parse(row.payload) as Record<string, unknown>).some(
			(field) =>
				typeof field === "string" &&
				!field.startsWith(protectedValuePrefix) &&
				field.includes(value),
		),
	);

for (const [name, open] of fixtures) {
	describe(`adoptProtection and redact on ${name}`, () => {
		const withFixture = (body: (fx: Fixture) => Promise<void>) => async () => {
			const fx = await open();

			try {
				await body(fx);
			} finally {
				fx.close();
			}
		};

		const events = (fx: Fixture) =>
			fx.all<EventRow>(
				"SELECT global_seq, event_id, aggregate_id, version, event_type, schema_version, payload, metadata, occurred_at FROM events ORDER BY global_seq",
			);

		const records = (fx: Fixture) =>
			fx.all<RecordRow>("SELECT * FROM event_rewrites ORDER BY rowid");

		const seed = async (fx: Fixture) => {
			await fx.writeClear("cus-1", 0, [
				registered("cus-1", "Ada", "ada@example.org"),
				emailChanged("cus-1", "ada+2@example.org"),
			]);
			await fx.writeClear("cus-2", 0, [
				registered("cus-2", "Bob", "bob@example.org"),
			]);
			await fx.writeClear("cus-1", 2, [referred("cus-1", "cus-2", "Bob")]);
		};

		it(
			"seals every declared value in place, keeps load and a rebuild as they were, and lets forget erase what was written before",
			withFixture(async (fx) => {
				await seed(fx);

				const before = await events(fx);

				expect(
					declaredValues.every((value) =>
						before.some((row) => row.payload.includes(value)),
					),
				).toBe(true);
				expect(await fx.all("SELECT * FROM events_subjects")).toHaveLength(0);

				const loaded = [await fx.load("cus-1"), await fx.load("cus-2")];
				const rebuilt = await fx.rebuild();

				const adopted = succeeded(
					await fx.adopt({
						...adoptOptions,
						batchSize: 2,
						projections: [syncCustomers],
					}),
				);

				expect(adopted).toEqual({
					rewritten: 4,
					stale: ["customers"],
					left: [],
				});

				const after = await events(fx);

				for (const value of declaredValues) {
					expect(holdsClear(after, value)).toBe(false);
				}

				// The payload changed and nothing else did.
				expect(after.map(({ payload: _payload, ...rest }) => rest)).toEqual(
					before.map(({ payload: _payload, ...rest }) => rest),
				);
				expect(JSON.parse(after[3]!.payload).comment).toBe(
					"card 4111 1111 1111 1111",
				);

				// Each event has its rows in the subject index, as an append writes.
				const indexed = await fx.all<{
					readonly event_id: string;
					readonly subject: string;
					readonly paths: string;
				}>(
					"SELECT event_id, subject, paths FROM events_subjects ORDER BY event_id, subject",
				);

				expect(
					indexed
						.map((row) => [
							after.findIndex((event) => event.event_id === row.event_id),
							row.subject,
							JSON.parse(row.paths),
						])
						.toSorted((a, b) => String(a).localeCompare(String(b))),
				).toEqual([
					[0, "cus-1", ["name", "email", "since"]],
					[1, "cus-1", ["email"]],
					[2, "cus-2", ["name", "email", "since"]],
					[3, "cus-1", ["note"]],
					[3, "cus-2", ["referrerName"]],
				]);

				const recorded = await records(fx);

				expect(recorded).toHaveLength(4);
				expect(recorded.map((row) => row.event_id).toSorted()).toEqual(
					after.map((row) => row.event_id).toSorted(),
				);

				for (const row of recorded) {
					expect(row).toMatchObject(adoptOptions);
					expect(
						declaredValues.some((value) => JSON.stringify(row).includes(value)),
					).toBe(false);
				}

				expect([await fx.load("cus-1"), await fx.load("cus-2")]).toEqual(
					loaded,
				);
				expect(await fx.rebuild()).toEqual(rebuilt);

				// Started again, it finds everything sealed, and seals nothing twice.
				const again = succeeded(await fx.adopt(adoptOptions));

				expect(again.rewritten).toBe(4);
				expect(await records(fx)).toHaveLength(4);

				// A run of its own reads every event again, and finds each one
				// already protected.
				const fresh = succeeded(
					await fx.adopt({ ...adoptOptions, run: "a second adoption" }),
				);

				expect(fresh).toMatchObject({ rewritten: 0, left: [] });
				expect(await records(fx)).toHaveLength(4);
				expect(await events(fx)).toEqual(after);

				await fx.forget("cus-1");

				const ada = await fx.load("cus-1");

				expect(forgotten(ada)).toBe(true);
				// The referrer's name in Ada's stream is Bob's, under Bob's key.
				expect(ada.referrerName).toBe("Bob");
				expect(await fx.load("cus-2")).toEqual(loaded[1]!);
			}),
		);

		it(
			"stopped halfway and started again, finishes and seals no event twice",
			withFixture(async (fx) => {
				for (let n = 1; n <= 6; n++) {
					await fx.writeClear(`cus-${n}`, 0, [
						registered(`cus-${n}`, `Name ${n}`, `c${n}@example.org`),
					]);
				}

				const loaded = await Promise.all(
					[1, 2, 3, 4, 5, 6].map((n) => fx.load(`cus-${n}`)),
				);

				const stopped = await fx.adopt(
					{ ...adoptOptions, batchSize: 2 },
					protectedCustomer,
					"cus-4",
				);

				expect(Exit.isFailure(stopped)).toBe(true);
				expect(await records(fx)).toHaveLength(2);

				const resumed = succeeded(
					await fx.adopt({ ...adoptOptions, batchSize: 2 }),
				);

				expect(resumed.rewritten).toBe(6);

				const recorded = await records(fx);

				expect(recorded).toHaveLength(6);
				expect(new Set(recorded.map((row) => row.event_id)).size).toBe(6);

				for (const row of await events(fx)) {
					expect(row.payload).not.toMatch(/Name \d|example\.org/);
				}

				expect(
					await Promise.all([1, 2, 3, 4, 5, 6].map((n) => fx.load(`cus-${n}`))),
				).toEqual(loaded);
			}),
		);

		it(
			"leaves an event whose stored shape holds no declared field where the declarations name one, and reports it, without upcasting",
			withFixture(async (fx) => {
				// Written at version 1, where the email is `email`; version 2
				// declares it at `contactEmail`.
				await fx.writeClear("cus-1", 0, [
					registered("cus-1", "Ada", "ada@example.org"),
					emailChanged("cus-1", "ada+2@example.org"),
				]);

				const [first, second] = await events(fx);

				const adopted = succeeded(await fx.adopt(adoptOptions, protectedV2));

				expect(adopted.rewritten).toBe(1);
				expect(adopted.left).toEqual([second!.event_id]);

				const after = await events(fx);

				expect(holdsClear([after[0]!], "Ada")).toBe(false);
				expect(after[0]!.schema_version).toBe(first!.schema_version);
				expect(after[1]).toEqual(second!);
			}),
		);

		it(
			"writes a forgotten subject's fields as their erased value, sealing the rest",
			withFixture(async (fx) => {
				await seed(fx);
				await fx.destroy("cus-2");

				succeeded(await fx.adopt(adoptOptions));

				const after = await events(fx);

				// A run of its own finds the erased fields erased, and the rest sealed.
				expect(
					succeeded(
						await fx.adopt({ ...adoptOptions, run: "a second adoption" }),
					),
				).toMatchObject({ rewritten: 0, left: [] });
				expect(await events(fx)).toEqual(after);

				for (const value of declaredValues) {
					expect(holdsClear(after, value)).toBe(false);
				}

				const bob = JSON.parse(after[2]!.payload);

				expect(bob).toMatchObject({
					name: "",
					email: "erased@invalid.example",
				});

				const referral = JSON.parse(after[3]!.payload);

				expect(referral.referrerName).toBe("");
				expect(referral.note).toStartWith("pd1.");

				const ada = await fx.load("cus-1");

				expect(ada).toMatchObject({
					name: "Ada",
					email: "ada+2@example.org",
					referrerName: "",
				});

				expect(
					(
						await fx.all<{ readonly subject: string }>(
							"SELECT DISTINCT subject FROM events_subjects ORDER BY subject",
						)
					).map((row) => row.subject),
				).toEqual(["cus-1"]);
			}),
		);

		it(
			"seals a field declared after protection was on, and leaves the values already sealed as they were",
			withFixture(async (fx) => {
				await seed(fx);

				succeeded(await fx.adopt(adoptOptions));

				const [first] = await events(fx);
				const sealed = JSON.parse(first!.payload);

				expect(sealed.name).toStartWith("pd1.");
				expect(sealed.email).toStartWith("pd1.");

				// As if `email` was declared only after the log was protected: the
				// event holds a sealed name beside an email in the clear.
				await fx.run(
					"UPDATE events SET payload = ? WHERE event_id = ?",
					JSON.stringify({ ...sealed, email: "late@example.org" }),
					first!.event_id,
				);

				const adopted = succeeded(
					await fx.adopt({ ...adoptOptions, run: "a second adoption" }),
				);

				expect(adopted).toMatchObject({ rewritten: 1, left: [] });

				const [after] = await events(fx);
				const resealed = JSON.parse(after!.payload);

				expect(after!.payload).not.toContain("late@example.org");
				expect(resealed.email).toStartWith("pd1.");
				// The name was sealed already, and is not sealed again.
				expect(resealed.name).toBe(sealed.name);
				expect(await fx.load("cus-1")).toMatchObject({
					name: "Ada",
					email: "ada+2@example.org",
				});
				expect(await records(fx)).toHaveLength(5);
			}),
		);

		it(
			"seals a restricted subject's fields, and the restriction stands",
			withFixture(async (fx) => {
				await seed(fx);

				expect(await fx.restrict("cus-2")).toBe("restricted");

				const adopted = succeeded(await fx.adopt(adoptOptions));

				expect(adopted).toMatchObject({ rewritten: 4, left: [] });

				const after = await events(fx);

				for (const value of declaredValues) {
					expect(holdsClear(after, value)).toBe(false);
				}

				expect(await fx.restrict("cus-2")).toBe("restricted");
				expect(
					(
						await fx.all<{ readonly subject: string }>(
							"SELECT DISTINCT subject FROM events_subjects ORDER BY subject",
						)
					).map((row) => row.subject),
				).toEqual(["cus-1", "cus-2"]);
			}),
		);

		it(
			"redacts one path of one event: its position, version and every other event stay, and the record holds no payload",
			withFixture(async (fx) => {
				await seed(fx);

				const before = await events(fx);
				const target = before[3]!;

				const redacted = succeeded(
					await fx.redact(target.event_id, ["comment"], {
						reason: "card number in free text",
						actor: "dpo-2",
						sources: [protectedCustomer],
					}),
				);

				expect(redacted.rewritten).toBe(1);

				const after = await events(fx);

				expect(after.filter((_, index) => index !== 3)).toEqual(
					before.filter((_, index) => index !== 3),
				);

				const { payload: _after, ...rest } = after[3]!;
				const { payload: _before, ...was } = target;

				expect(rest).toEqual(was);
				// Nothing declared at `comment`: it reads as null; the rest stays.
				expect(JSON.parse(after[3]!.payload)).toEqual({
					...JSON.parse(target.payload),
					comment: null,
				});

				const recorded = await records(fx);

				expect(recorded).toHaveLength(1);
				expect(recorded[0]).toMatchObject({
					event_id: target.event_id,
					reason: "card number in free text",
					actor: "dpo-2",
				});
				expect(JSON.stringify(recorded[0])).not.toContain("card 4111");
				expect(recorded[0]!.payload_hash_before).not.toBe(
					recorded[0]!.payload_hash_after,
				);

				// A declared path reads as its declared erased value.
				succeeded(
					await fx.redact(target.event_id, ["note", "referrerName"], {
						reason: "card number in free text",
						actor: "dpo-2",
						sources: [protectedCustomer],
					}),
				);

				expect(JSON.parse((await events(fx))[3]!.payload)).toMatchObject({
					note: "",
					referrerName: "",
					comment: null,
				});
				expect(await records(fx)).toHaveLength(2);
			}),
		);

		it(
			"refuses a path that reaches nothing, and an event that is not there",
			withFixture(async (fx) => {
				await seed(fx);

				const [first] = await events(fx);
				const options = {
					reason: "typo",
					actor: "dpo-2",
					sources: [protectedCustomer],
				};

				expect(
					Exit.isFailure(
						await fx.redact(first!.event_id, ["nickname"], options),
					),
				).toBe(true);
				expect(
					Exit.isFailure(await fx.redact("no-such-event", ["name"], options)),
				).toBe(true);
				expect(await records(fx)).toHaveLength(0);
				expect(await events(fx)).toHaveLength(4);
			}),
		);
	});
}
