import { afterAll, describe, expect, it } from "bun:test";
import {
	definePreset,
	personal,
	PolicyViolation,
	unprotected,
} from "@lemol/framework/core";
import {
	SqliteAsyncDatabase,
	SqliteDatabase,
	makeAsyncSQLiteRepository,
	makeEventsTableSql,
	makeEventTagsTableSql,
	makeSnapshotsTableSql,
	makeSqliteAsyncTaggedEventStore,
	makeSqliteTaggedEventStore,
	makeSqliteTombstonesTableSql,
	makeSQLiteRepository,
} from "@lemol/framework/eventstore-sqlite";
import {
	describePrivacy,
	gdpr,
	layerPrivacy,
	pciDss,
} from "@lemol/framework/privacy";
import {
	installSqliteAsyncSubjectKeys,
	installSqliteSubjectKeys,
	layerSqliteAsyncSubjectKeys,
	layerSqliteSubjectKeys,
} from "@lemol/framework/privacy-sqlite";
import { Cause, Effect, Exit, Layer, Result, Schema } from "effect";
import {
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

const secrets = ["Secret Name", "secret@example.com", "2026-01-02T03:04:05"];

const PaymentTaken = Schema.TaggedStruct("PaymentTaken", {
	id: Schema.String,
	pan: personal(Schema.String, { category: "card-number", erased: "" }),
	amount: Schema.Number,
});

const CardVerified = Schema.TaggedStruct("CardVerified", {
	id: Schema.String,
	cvv: personal(Schema.String, {
		category: { name: "card-verification", special: false },
		erased: "",
	}),
});

const PaymentEvent = Schema.Union([PaymentTaken, CardVerified]);

type PaymentEvent = Schema.Schema.Type<typeof PaymentEvent>;

const paymentSource = {
	aggregateType: "Payment",
	events: Schema.toCodecJson(PaymentTaken) as unknown as Schema.Codec<
		PaymentEvent,
		Schema.Json
	>,
	schemaVersion: 1,
	subject: "id",
};

const withCodes = {
	...paymentSource,
	events: Schema.toCodecJson(PaymentEvent),
};

const repositoryConfig = {
	...customerSource,
	tableName: "events",
	evolve: evolveCustomer,
	initial: initialCustomer,
	snapshots: {
		tableName: "snapshots",
		codec: CustomerState,
		schemaVersion: 1,
		every: 1,
	},
};

const paymentConfig = {
	...paymentSource,
	tableName: "events",
	evolve: (state: number) => state,
	initial: () => 0,
};

const defectOf = (exit: Exit.Exit<unknown, unknown>): unknown =>
	Exit.isFailure(exit) ? Cause.squash(exit.cause) : undefined;

describe.each([...sqliteDrivers])(
	"layerPrivacy on synchronous SQLite through %s",
	(_name, open) => {
		const setup = async () => {
			const handle = open();
			const db = Layer.succeed(SqliteDatabase, handle.db);

			handle.db.exec(makeEventsTableSql());
			handle.db.exec(makeEventTagsTableSql());
			handle.db.exec(makeSnapshotsTableSql("snapshots"));
			handle.db.exec(makeSqliteTombstonesTableSql());
			await Effect.runPromise(
				installSqliteSubjectKeys().pipe(Effect.provide(db)),
			);

			const keys = layerSqliteSubjectKeys().pipe(
				Layer.provideMerge(Layer.merge(db, wrapLayer)),
			);

			const under = (preset: Parameters<typeof layerPrivacy>[0]) =>
				layerPrivacy(preset).pipe(Layer.provideMerge(keys));

			const raw = () =>
				JSON.stringify([
					...handle.db.all("SELECT payload FROM events"),
					...handle.db.all("SELECT payload FROM snapshots"),
				]);

			return { handle, keys, under, raw };
		};

		it("under gdpr() and nothing else, stores a declared field encrypted, its snapshot too", async () => {
			const { handle, under, raw } = await setup();

			try {
				const state = await Effect.runPromise(
					Effect.gen(function* () {
						const customers = yield* makeSQLiteRepository(repositoryConfig);

						Result.getOrThrow(
							customers.save(
								"cus-1",
								0,
								[registered("cus-1", "Secret Name", "secret@example.com")],
								metadata,
							),
						);

						const tagged = yield* makeSqliteTaggedEventStore({
							...customerSource,
							aggregateType: "CustomerTagged",
						});

						yield* tagged.appendIf([
							{
								event: registered("t-1", "Secret Name", "secret@example.com"),
								tags: ["customer"],
							},
						]);

						return Result.getOrThrow(customers.load("cus-1")).state;
					}).pipe(Effect.provide(under(gdpr()))),
				);

				const stored = raw();

				for (const secret of secrets) expect(stored).not.toContain(secret);

				expect(stored).toContain("pd1.A256GCM.");
				expect(state).toMatchObject({
					name: "Secret Name",
					email: "secret@example.com",
				});
			} finally {
				handle.close();
			}
		});

		it("with no layerPrivacy, stores what it stores", async () => {
			const { handle, keys, raw } = await setup();

			try {
				await Effect.runPromise(
					Effect.gen(function* () {
						const customers = yield* makeSQLiteRepository(repositoryConfig);

						Result.getOrThrow(
							customers.save(
								"cus-1",
								0,
								[registered("cus-1", "Secret Name", "secret@example.com")],
								metadata,
							),
						);
					}).pipe(Effect.provide(keys)),
				);

				expect(raw()).toContain("secret@example.com");
			} finally {
				handle.close();
			}
		});

		it("under pciDss(), refuses a security code at start and keeps the card number unreadable", async () => {
			const { handle, under, raw } = await setup();

			try {
				const refused = await Effect.runPromiseExit(
					makeSQLiteRepository({ ...paymentConfig, ...withCodes }).pipe(
						Effect.provide(under(pciDss())),
					),
				);

				const error = defectOf(refused);

				expect(error).toBeInstanceOf(PolicyViolation);
				expect((error as PolicyViolation).findings).toMatchObject([
					{
						rule: "forbidden-category",
						source: "Payment",
						path: "cvv",
						clause: "PCI DSS 3.3.1.2",
					},
				]);

				await Effect.runPromise(
					Effect.gen(function* () {
						const payments = yield* makeSQLiteRepository(paymentConfig);

						Result.getOrThrow(
							payments.save(
								"pay-1",
								0,
								[
									{
										_tag: "PaymentTaken",
										id: "pay-1",
										pan: "4111111111111111",
										amount: 10,
									},
								],
								metadata,
							),
						);
					}).pipe(Effect.provide(under(pciDss()))),
				);

				expect(raw()).not.toContain("4111111111111111");
			} finally {
				handle.close();
			}
		});

		it("refuses at start a place that turns protection off under gdpr(), naming the source and the clause", async () => {
			const { handle, under } = await setup();

			try {
				const exit = await Effect.runPromiseExit(
					makeSQLiteRepository({
						...repositoryConfig,
						protect: unprotected(),
					}).pipe(Effect.provide(under(gdpr()))),
				);

				const error = defectOf(exit) as PolicyViolation;

				expect(error).toBeInstanceOf(PolicyViolation);
				expect(error.message).toContain("Customer.CustomerRegistered");
				expect(error.message).toContain("GDPR Art. 32(1)(a)");
				expect(new Set(error.findings.map((f) => f.source))).toEqual(
					new Set(["Customer"]),
				);
			} finally {
				handle.close();
			}
		});

		it("describePrivacy lists an application's own preset by its own name, and an override by its place", async () => {
			const { handle, under } = await setup();

			const own = definePreset({
				name: "provincial-health",
				categories: {
					contact: { protection: "encrypted", clause: "s. 12(1)" },
				},
			});

			try {
				const described = await Effect.runPromise(
					Effect.gen(function* () {
						yield* makeSqliteTaggedEventStore({
							...customerSource,
							aggregateType: "CustomerTagged",
							protect: unprotected(),
						}).pipe(Effect.exit);

						return yield* describePrivacy();
					}).pipe(Effect.provide(under(own))),
				);

				expect(described).toEqual([
					{
						setting: "protection",
						category: "contact",
						value: ["encrypted"],
						preset: "provincial-health",
						from: "preset",
						clause: "s. 12(1)",
					},
					{
						setting: "protection",
						value: "none",
						preset: "provincial-health",
						from: "override",
						place: "CustomerTagged",
					},
				]);
			} finally {
				handle.close();
			}
		});
	},
);

describe.each([...asyncSqliteDrivers])(
	"layerPrivacy on asynchronous SQLite through %s",
	(_name, open) => {
		const setup = async () => {
			const handle = await open();
			const db = Layer.succeed(SqliteAsyncDatabase, handle.db);

			await handle.db.exec(makeEventsTableSql());
			await handle.db.exec(makeEventTagsTableSql());
			await handle.db.exec(makeSnapshotsTableSql("snapshots"));
			await handle.db.exec(makeSqliteTombstonesTableSql());
			await Effect.runPromise(
				installSqliteAsyncSubjectKeys().pipe(Effect.provide(db)),
			);

			const under = (preset: Parameters<typeof layerPrivacy>[0]) =>
				layerPrivacy(preset).pipe(
					Layer.provideMerge(
						layerSqliteAsyncSubjectKeys().pipe(
							Layer.provideMerge(Layer.merge(db, wrapLayer)),
						),
					),
				);

			const raw = async () =>
				JSON.stringify([
					...(await handle.db.all("SELECT payload FROM events")),
					...(await handle.db.all("SELECT payload FROM snapshots")),
				]);

			return { handle, under, raw };
		};

		it("under gdpr() and nothing else, stores a declared field encrypted", async () => {
			const { handle, under, raw } = await setup();

			try {
				const state = await Effect.runPromise(
					Effect.gen(function* () {
						const customers =
							yield* makeAsyncSQLiteRepository(repositoryConfig);

						yield* customers.save(
							"cus-1",
							0,
							[registered("cus-1", "Secret Name", "secret@example.com")],
							metadata,
						);

						const tagged = yield* makeSqliteAsyncTaggedEventStore({
							...customerSource,
							aggregateType: "CustomerTagged",
						});

						yield* tagged.appendIf([
							{
								event: registered("t-1", "Secret Name", "secret@example.com"),
								tags: ["customer"],
							},
						]);

						return (yield* customers.load("cus-1")).state;
					}).pipe(Effect.provide(under(gdpr()))),
				);

				const stored = await raw();

				for (const secret of secrets) expect(stored).not.toContain(secret);

				expect(stored).toContain("pd1.A256GCM.");
				expect(state).toMatchObject({ email: "secret@example.com" });
			} finally {
				handle.close();
			}
		});

		it("under pciDss(), refuses a security code at start and keeps the card number unreadable", async () => {
			const { handle, under, raw } = await setup();

			try {
				const refused = await Effect.runPromiseExit(
					makeAsyncSQLiteRepository({ ...paymentConfig, ...withCodes }).pipe(
						Effect.provide(under(pciDss())),
					),
				);

				expect(defectOf(refused)).toBeInstanceOf(PolicyViolation);

				await Effect.runPromise(
					Effect.gen(function* () {
						const payments = yield* makeAsyncSQLiteRepository(paymentConfig);

						yield* payments.save(
							"pay-1",
							0,
							[
								{
									_tag: "PaymentTaken",
									id: "pay-1",
									pan: "4111111111111111",
									amount: 10,
								},
							],
							metadata,
						);
					}).pipe(Effect.provide(under(pciDss()))),
				);

				expect(await raw()).not.toContain("4111111111111111");
			} finally {
				handle.close();
			}
		});

		it("refuses at start a place that turns protection off under gdpr()", async () => {
			const { handle, under } = await setup();

			try {
				const exit = await Effect.runPromiseExit(
					makeSqliteAsyncTaggedEventStore({
						...customerSource,
						protect: unprotected(),
					}).pipe(Effect.provide(under(gdpr()))),
				);

				const error = defectOf(exit) as PolicyViolation;

				expect(error).toBeInstanceOf(PolicyViolation);
				expect(error.message).toContain("GDPR Art. 32(1)(a)");
			} finally {
				handle.close();
			}
		});
	},
);
