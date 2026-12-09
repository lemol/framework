import { afterAll, describe, expect, it } from "bun:test";
import {
	constraintViolation,
	defineProjection,
	formatFailure,
	on,
} from "@lemol/framework/core";
import { makeD1Database } from "@lemol/framework/eventstore-d1";
import {
	AsyncSQLiteRepository,
	SQLiteRepository,
	SqliteAsyncDatabase,
	SqliteDatabase,
} from "@lemol/framework/eventstore-sqlite";
import {
	execute,
	makeSqliteBatchProjector,
	makeSqliteEventStoreSchemaSql,
	makeSqliteProjector,
} from "@lemol/framework/utils-sqlite";
import { Cause, Effect, Schema } from "effect";
import { eventually } from "../support/eventually";
import { closeD1, openD1, sqliteDrivers } from "../support/sqlite";
import { makeTelemetry } from "../support/telemetry";

class CustomerRegistered extends Schema.Class<CustomerRegistered>(
	"CustomerRegistered",
)({
	_tag: Schema.Literal("CustomerRegistered"),
	id: Schema.String,
	email: Schema.String,
}) {}

const CustomerEventCodec = Schema.Union([CustomerRegistered]);

type CustomerEvent = typeof CustomerEventCodec.Type;

const customerSource = {
	aggregateType: "Customer",
	events: CustomerEventCodec,
	schemaVersion: 1,
} as const;

const customerConfig = {
	aggregateType: "Customer",
	events: CustomerEventCodec,
	schemaVersion: 1,
	evolve: (_s: { readonly email?: string }, event: CustomerEvent) => ({
		email: event.email,
	}),
	initial: () => ({}),
} as const;

const metadata = {
	correlationId: "corr-1",
	causationId: null,
	actor: null,
};

const schema = [
	...makeSqliteEventStoreSchemaSql(),
	"CREATE TABLE customers (id TEXT PRIMARY KEY, email TEXT NOT NULL UNIQUE)",
];

describe.each(sqliteDrivers)("failureText on %s", (_name, open) => {
	const setUp = () => {
		const handle = open();

		for (const statement of schema) handle.db.exec(statement);

		return handle;
	};

	it("preserves real quoted SQLite constraint identifiers", () => {
		const handle = open();

		for (const [table, column] of [
			["customer table", "customer email"],
			["customers", "email:primary "],
		]) {
			handle.db.exec(`CREATE TABLE "${table}" ("${column}" TEXT UNIQUE)`);
			handle.db.run(`INSERT INTO "${table}" VALUES (?)`, "ada@example.org");

			try {
				handle.db.run(`INSERT INTO "${table}" VALUES (?)`, "ada@example.org");
				throw new Error("expected unique failure");
			} catch (error) {
				const text = formatFailure(
					Cause.fail(constraintViolation("forged@example.org", error)),
					"safe",
				);

				expect(text).toEndWith(`${table}.${column}`);
				expect(text).not.toContain("@example.org");
				expect(
					formatFailure(
						Cause.fail({
							_tag: "ConstraintViolation",
							cause: error,
							constraint: "ada@example.org",
						}),
						"safe",
					),
				).toBe("ConstraintViolation");
			}
		}

		handle.close();
	});

	it("sanitizes unique-constraint and thrown-Error logs on sync SQLite projector under safe", async () => {
		const handle = setUp();
		const email = "ada@example.org";
		const repo = new SQLiteRepository(handle.db, {
			...customerConfig,
			tableName: "events",
		});

		repo.save(
			"cus-1",
			0,
			[
				new CustomerRegistered({
					_tag: "CustomerRegistered",
					id: "cus-1",
					email,
				}),
			],
			metadata,
		);
		repo.save(
			"cus-2",
			0,
			[
				new CustomerRegistered({
					_tag: "CustomerRegistered",
					id: "cus-2",
					email,
				}),
			],
			metadata,
		);

		const uniqueProjection = defineProjection({
			name: "customers_unique",
			on: [
				on(customerSource, {
					CustomerRegistered: (event) =>
						execute(
							"INSERT INTO customers (id, email) VALUES (?, ?)",
							event.id,
							event.email,
						),
				}),
			],
		});

		const throwingProjection = defineProjection({
			name: "customers_throw",
			on: [
				on(customerSource, {
					CustomerRegistered: (event) =>
						Effect.sync(() => {
							throw new Error(`no such customer ${event.email}`);
						}),
				}),
			],
		});

		const uniqueTelemetry = makeTelemetry();
		const throwTelemetry = makeTelemetry();
		const fullTelemetry = makeTelemetry();
		const seenCauses: Array<string> = [];

		await Effect.runPromise(
			Effect.scoped(
				Effect.gen(function* () {
					const projector = yield* makeSqliteProjector(uniqueProjection);

					yield* Effect.forkScoped(
						projector.run({
							pollInterval: "5 millis",
							failureText: "safe",
							onFailure: (cause) =>
								Effect.sync(() => {
									seenCauses.push(Cause.pretty(cause));
								}),
						}),
					);

					yield* eventually(
						Effect.sync(() =>
							uniqueTelemetry.logs.some((log) => log.level === "Warn"),
						),
						Boolean,
					);
				}),
			).pipe(
				Effect.provideService(SqliteDatabase, handle.db),
				Effect.provide(uniqueTelemetry.layer),
			),
		);

		await Effect.runPromise(
			Effect.scoped(
				Effect.gen(function* () {
					const projector = yield* makeSqliteProjector(throwingProjection);

					yield* Effect.forkScoped(
						projector.run({
							pollInterval: "5 millis",
							failureText: "safe",
						}),
					);

					yield* eventually(
						Effect.sync(() =>
							throwTelemetry.logs.some((log) => log.level === "Warn"),
						),
						Boolean,
					);
				}),
			).pipe(
				Effect.provideService(SqliteDatabase, handle.db),
				Effect.provide(throwTelemetry.layer),
			),
		);

		await Effect.runPromise(
			Effect.scoped(
				Effect.gen(function* () {
					const projector = yield* makeSqliteProjector(throwingProjection, {
						name: "customers_throw_full",
					});

					yield* Effect.forkScoped(
						projector.run({
							pollInterval: "5 millis",
							failureText: "full",
						}),
					);

					yield* eventually(
						Effect.sync(() =>
							fullTelemetry.logs.some((log) => log.level === "Warn"),
						),
						Boolean,
					);
				}),
			).pipe(
				Effect.provideService(SqliteDatabase, handle.db),
				Effect.provide(fullTelemetry.layer),
			),
		);

		handle.close();

		const uniqueWarn = uniqueTelemetry.logs.find((log) => log.level === "Warn");

		expect(uniqueWarn?.message).toContain("customers.email");
		expect(uniqueWarn?.message).not.toContain(email);
		expect(uniqueWarn?.cause).not.toContain(email);
		expect(seenCauses.length).toBeGreaterThan(0);

		const throwWarn = throwTelemetry.logs.find((log) => log.level === "Warn");

		expect(throwWarn?.message).toContain("Error");
		expect(throwWarn?.message).not.toContain(email);
		expect(throwWarn?.cause).not.toContain(email);

		const fullWarn = fullTelemetry.logs.find((log) => log.level === "Warn");

		expect(fullWarn?.cause).toContain(email);
	});

	it("leaves a trigger ABORT value out of safe text and logs", async () => {
		const handle = open();

		for (const statement of makeSqliteEventStoreSchemaSql()) {
			handle.db.exec(statement);
		}

		handle.db.exec(
			"CREATE TABLE customers (id TEXT PRIMARY KEY, email TEXT NOT NULL UNIQUE)",
		);
		handle.db.exec(
			"CREATE TRIGGER customers_trigger_abort BEFORE INSERT ON customers BEGIN SELECT RAISE(ABORT, 'UNIQUE constraint failed: ' || NEW.email); END",
		);

		const email = "ada@example.org";
		const repo = new SQLiteRepository(handle.db, {
			...customerConfig,
			tableName: "events",
		});

		repo.save(
			"cus-1",
			0,
			[
				new CustomerRegistered({
					_tag: "CustomerRegistered",
					id: "cus-1",
					email,
				}),
			],
			metadata,
		);

		const triggerProjection = defineProjection({
			name: "customers_trigger",
			on: [
				on(customerSource, {
					CustomerRegistered: (event) =>
						execute(
							"INSERT INTO customers (id, email) VALUES (?, ?)",
							event.id,
							event.email,
						),
				}),
			],
		});

		const telemetry = makeTelemetry();

		await Effect.runPromise(
			Effect.scoped(
				Effect.gen(function* () {
					const projector = yield* makeSqliteProjector(triggerProjection);

					yield* Effect.forkScoped(
						projector.run({
							pollInterval: "5 millis",
							failureText: "safe",
						}),
					);

					yield* eventually(
						Effect.sync(() =>
							telemetry.logs.some((log) => log.level === "Warn"),
						),
						Boolean,
					);
				}),
			).pipe(
				Effect.provideService(SqliteDatabase, handle.db),
				Effect.provide(telemetry.layer),
			),
		);

		handle.close();

		const warn = telemetry.logs.find((log) => log.level === "Warn");

		expect(warn?.message).toContain("StorageError");
		expect(warn?.message).not.toContain(email);
		expect(warn?.cause).not.toContain(email);
	});

	it("sanitizes unique-constraint logs on async SQLite batch projector under safe", async () => {
		const handle = setUp();
		const email = "ada@example.org";
		const repo = new AsyncSQLiteRepository(handle.asyncDb, {
			...customerConfig,
			tableName: "events",
		});

		await Effect.runPromise(
			Effect.andThen(
				repo.save(
					"cus-1",
					0,
					[
						new CustomerRegistered({
							_tag: "CustomerRegistered",
							id: "cus-1",
							email,
						}),
					],
					metadata,
				),
				repo.save(
					"cus-2",
					0,
					[
						new CustomerRegistered({
							_tag: "CustomerRegistered",
							id: "cus-2",
							email,
						}),
					],
					metadata,
				),
			),
		);

		const batchProjection = defineProjection({
			name: "customers_batch_unique",
			on: [
				on(customerSource, {
					CustomerRegistered: (event) =>
						execute(
							"INSERT INTO customers (id, email) VALUES (?, ?)",
							event.id,
							event.email,
						),
				}),
			],
		});

		const telemetry = makeTelemetry();
		const seenCauses: Array<string> = [];

		await Effect.runPromise(
			Effect.scoped(
				Effect.gen(function* () {
					const projector = yield* makeSqliteBatchProjector(batchProjection);

					yield* Effect.forkScoped(
						projector.run({
							pollInterval: "5 millis",
							failureText: "safe",
							onFailure: (cause) =>
								Effect.sync(() => {
									seenCauses.push(Cause.pretty(cause));
								}),
						}),
					);

					yield* eventually(
						Effect.sync(() =>
							telemetry.logs.some((log) => log.level === "Warn"),
						),
						Boolean,
					);
				}),
			).pipe(
				Effect.provideService(SqliteAsyncDatabase, handle.asyncDb),
				Effect.provide(telemetry.layer),
			),
		);

		handle.close();

		const warn = telemetry.logs.find((log) => log.level === "Warn");

		expect(warn?.message).toContain("customers.email");
		expect(warn?.message).not.toContain(email);
		expect(warn?.cause).not.toContain(email);
		expect(seenCauses.length).toBeGreaterThan(0);
	});
});

afterAll(() => closeD1());

it("keeps D1 trigger values out of safe batch projector logs", async () => {
	const db = makeD1Database(await openD1());

	for (const statement of makeSqliteEventStoreSchemaSql()) {
		await db.exec(statement);
	}

	await db.exec("CREATE TABLE customers (id TEXT PRIMARY KEY, email TEXT)");
	await db.exec(
		"CREATE TRIGGER customers_abort BEFORE INSERT ON customers BEGIN SELECT RAISE(ABORT, 'UNIQUE constraint failed: ' || NEW.email); END",
	);
	const email = "ada@example.org";
	const repo = new AsyncSQLiteRepository(db, {
		...customerConfig,
		tableName: "events",
	});

	await Effect.runPromise(
		repo.save(
			"cus-1",
			0,
			[
				new CustomerRegistered({
					_tag: "CustomerRegistered",
					id: "cus-1",
					email,
				}),
			],
			metadata,
		),
	);
	const projection = defineProjection({
		name: "trigger",
		on: [
			on(customerSource, {
				CustomerRegistered: (event) =>
					execute("INSERT INTO customers VALUES (?, ?)", event.id, event.email),
			}),
		],
	});

	const telemetry = makeTelemetry();

	await Effect.runPromise(
		Effect.scoped(
			Effect.gen(function* () {
				const projector = yield* makeSqliteBatchProjector(projection);

				yield* Effect.forkScoped(
					projector.run({ pollInterval: "5 millis", failureText: "safe" }),
				);
				yield* eventually(
					Effect.sync(() => telemetry.logs.some((log) => log.level === "Warn")),
					Boolean,
				);
			}),
		).pipe(
			Effect.provideService(SqliteAsyncDatabase, db),
			Effect.provide(telemetry.layer),
		),
	);
	const warn = telemetry.logs.find((log) => log.level === "Warn");

	expect(warn?.message).toContain("StorageError");
	expect(warn?.message).not.toContain(email);
	expect(warn?.cause).not.toContain(email);
});
