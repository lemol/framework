import { afterAll, describe, expect, it } from "bun:test";
import {
	combine,
	definePreset,
	personal,
	type PolicyCheck,
	PolicyViolation,
	unprotected,
} from "@lemol/framework/core";
import {
	AsyncSQLiteRepository,
	SQLiteRepository,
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
	SubjectKeys,
	describePrivacy,
	encrypted,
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
import { Cause, Context, Effect, Exit, Layer, Result, Schema } from "effect";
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

const findingsOf = (exit: Exit.Exit<unknown, unknown>) => {
	const defect = defectOf(exit);

	if (!(defect instanceof PolicyViolation)) {
		throw new Error(`expected a PolicyViolation, got ${String(defect)}`);
	}

	return defect.findings.map((each) => [
		each.rule,
		each.source,
		each.path,
		each.clause,
	]);
};

interface Row {
	readonly aggregate_type?: string;
	readonly payload: string;
}

const sealed = (value: unknown) =>
	typeof value === "string" && value.startsWith("pd1.A256GCM.");

/**
 * The rows of one role — one aggregate type's events, or the snapshots —
 * counted, with whether each holds every field named sealed.
 */
const role = (
	rows: ReadonlyArray<Row>,
	fields: ReadonlyArray<string>,
	aggregateType?: string,
) => {
	const own = rows.filter(
		(row) =>
			aggregateType === undefined || row.aggregate_type === aggregateType,
	);

	return {
		count: own.length,
		sealed:
			own.length > 0 &&
			own.every((row) => {
				const payload = JSON.parse(row.payload) as Record<string, unknown>;

				return fields.every((field) => sealed(payload[field]));
			}),
	};
};

const Repo = Context.Service<{ readonly built: true }>(
	"test/layer-privacy/Repo",
);

/** An application's own rule: no source named Legacy. */
const noLegacy: PolicyCheck = ({ wiring }) =>
	(wiring.sources ?? [])
		.filter((each) => each.aggregateType === "Legacy")
		.map((each) => ({
			rule: "no-legacy",
			source: each.aggregateType,
			schema: "events" as const,
			event: "",
			path: "",
			clause: "s. 40",
			message: `${each.aggregateType} is retired (no-legacy)`,
		}));

const provincialHealth = definePreset({
	name: "provincial-health",
	categories: {
		contact: { protection: "encrypted", clause: "s. 12(1)" },
	},
	rules: [noLegacy],
});

/** Accepts a card number only kept apart, a form the layer never applies. */
const keptApartOnly = definePreset({
	name: "kept-apart-only",
	categories: {
		"card-number": { protection: "kept-apart", clause: "s. 3" },
	},
});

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

			const rows = () => ({
				events: handle.db.all(
					"SELECT aggregate_type, payload FROM events",
				) as ReadonlyArray<Row>,
				snapshots: handle.db.all(
					"SELECT payload FROM snapshots",
				) as ReadonlyArray<Row>,
			});

			return { handle, db, keys, under, raw, rows };
		};

		it("under gdpr() and nothing else, stores a declared field encrypted, its snapshot too", async () => {
			const { handle, under, raw, rows } = await setup();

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
				const { events, snapshots } = rows();

				for (const secret of secrets) expect(stored).not.toContain(secret);

				expect(role(events, ["name", "email"], "Customer")).toEqual({
					count: 1,
					sealed: true,
				});
				expect(role(events, ["name", "email"], "CustomerTagged")).toEqual({
					count: 1,
					sealed: true,
				});
				expect(role(snapshots, ["name", "email"])).toEqual({
					count: 1,
					sealed: true,
				});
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

		it("refuses a source that states no protection where the preset accepts none the layer applies", async () => {
			const { handle, under } = await setup();

			try {
				const refused = await Effect.runPromiseExit(
					makeSQLiteRepository(paymentConfig).pipe(
						Effect.provide(under(keptApartOnly)),
					),
				);

				const error = defectOf(refused);

				expect(error).toBeInstanceOf(PolicyViolation);
				expect((error as PolicyViolation).findings).toMatchObject([
					{
						rule: "protection",
						source: "Payment",
						path: "pan",
						clause: "s. 3",
					},
				]);
			} finally {
				handle.close();
			}
		});

		it("under pciDss(), refuses a security code at start and keeps the card number unreadable", async () => {
			const { handle, under, raw, rows } = await setup();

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
				expect(role(rows().events, ["pan"], "Payment")).toEqual({
					count: 1,
					sealed: true,
				});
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

		it("describePrivacy lists an application's own preset, combined with gdpr(), by its own name, and an accepted override by its place; its own rule refuses a bad model at start", async () => {
			const { handle, under } = await setup();

			try {
				const out = await Effect.runPromise(
					Effect.gen(function* () {
						yield* makeSqliteTaggedEventStore({
							...customerSource,
							aggregateType: "CustomerTagged",
							protect: encrypted(),
						});

						const legacy = yield* makeSQLiteRepository({
							...repositoryConfig,
							aggregateType: "Legacy",
						}).pipe(Effect.exit);

						return { legacy, described: yield* describePrivacy() };
					}).pipe(Effect.provide(under(combine(gdpr(), provincialHealth)))),
				);

				expect(findingsOf(out.legacy)).toEqual([
					["no-legacy", "Legacy", "", "s. 40"],
				]);
				expect(
					out.described.filter(
						(entry) =>
							entry.category === "contact" && entry.setting === "protection",
					),
				).toMatchObject([
					{
						preset: "provincial-health",
						from: "preset",
						clause: "GDPR Art. 32(1)(a); s. 12(1)",
					},
				]);
				expect(
					out.described.filter((entry) => entry.from === "override"),
				).toEqual([
					{
						setting: "protection",
						value: "encrypted",
						preset: "gdpr + provincial-health",
						from: "override",
						place: "CustomerTagged",
						clause: expect.stringContaining("s. 12(1)"),
					},
				]);
			} finally {
				handle.close();
			}
		});

		it("describePrivacy leaves out a place refused at start", async () => {
			const { handle, under } = await setup();

			try {
				const described = await Effect.runPromise(
					Effect.gen(function* () {
						for (let attempt = 0; attempt < 2; attempt++) {
							const exit = yield* makeSqliteTaggedEventStore({
								...customerSource,
								aggregateType: "CustomerTagged",
								protect: unprotected(),
							}).pipe(Effect.exit);

							expect(Exit.isFailure(exit)).toBe(true);
						}

						return yield* describePrivacy();
					}).pipe(Effect.provide(under(provincialHealth))),
				);

				expect(described.filter((entry) => entry.from === "override")).toEqual(
					[],
				);
			} finally {
				handle.close();
			}
		});

		it("refuses at start a repository built beside the preset on the same database, before its first write", async () => {
			const { handle, db, under, rows } = await setup();

			try {
				const exit = await Effect.runPromiseExit(
					Effect.gen(function* () {
						yield* Repo;
					}).pipe(
						Effect.provide(
							Layer.merge(
								under(gdpr()),
								Layer.effect(
									Repo,
									Effect.gen(function* () {
										const customers =
											yield* makeSQLiteRepository(repositoryConfig);

										Result.getOrThrow(
											customers.save(
												"cus-1",
												0,
												[
													registered(
														"cus-1",
														"Secret Name",
														"secret@example.com",
													),
												],
												metadata,
											),
										);

										return { built: true as const };
									}),
								).pipe(Layer.provide(db)),
							),
						),
					),
				);

				expect(findingsOf(exit)).toContainEqual([
					"outside-preset",
					"Customer",
					"email",
					"GDPR Art. 32(1)(a)",
				]);
				expect(rows().events).toEqual([]);
			} finally {
				handle.close();
			}
		});

		it("refuses a repository constructed directly on a database the preset is in force for", async () => {
			const { handle, under } = await setup();

			try {
				const constructed = await Effect.runPromise(
					Effect.gen(function* () {
						yield* makeSQLiteRepository(repositoryConfig);

						return Result.try(
							() => new SQLiteRepository(handle.db, repositoryConfig),
						);
					}).pipe(Effect.provide(under(gdpr()))),
				);

				expect(Result.isFailure(constructed)).toBe(true);
				expect(
					Result.isFailure(constructed) && constructed.failure,
				).toBeInstanceOf(PolicyViolation);
			} finally {
				handle.close();
			}
		});

		it("builds under gdpr() on a database an earlier run with no preset built on, once that run is over", async () => {
			const { handle, db, under, rows } = await setup();

			try {
				await Effect.runPromise(
					makeSQLiteRepository(repositoryConfig).pipe(Effect.provide(db)),
				);
				await Effect.runPromise(
					Effect.scoped(
						Layer.build(
							Layer.effectDiscard(
								Effect.asVoid(makeSQLiteRepository(repositoryConfig)),
							).pipe(Layer.provide(db)),
						),
					),
				);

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
					}).pipe(Effect.provide(under(gdpr()))),
				);

				expect(role(rows().events, ["name", "email"], "Customer")).toEqual({
					count: 1,
					sealed: true,
				});
			} finally {
				handle.close();
			}
		});

		it("with no layerPrivacy, stores what it stores on a database an earlier run held to gdpr(), once that run is over", async () => {
			const { handle, db, under, rows } = await setup();

			try {
				await Effect.runPromise(
					makeSQLiteRepository(repositoryConfig).pipe(
						Effect.provide(under(gdpr())),
					),
				);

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
					}).pipe(Effect.provide(db)),
				);

				expect(
					() => new SQLiteRepository(handle.db, repositoryConfig),
				).not.toThrow();
				expect(JSON.stringify(rows().events)).toContain("secret@example.com");
			} finally {
				handle.close();
			}
		});

		it("refuses at start a store whose keys the layer was not given, naming the source and the preset", async () => {
			const { handle, db, keys } = await setup();

			const onlySubjectKeys = Layer.effect(
				SubjectKeys,
				Effect.service(SubjectKeys),
			).pipe(Layer.provide(keys));

			try {
				const exit = await Effect.runPromiseExit(
					makeSQLiteRepository(repositoryConfig).pipe(
						Effect.provide(
							layerPrivacy(gdpr()).pipe(
								Layer.provide(onlySubjectKeys),
								Layer.provideMerge(db),
							),
						),
					),
				);

				expect(findingsOf(exit)).toEqual([
					["protection", "Customer", "", "GDPR Art. 32(1)(a)"],
				]);
				expect(String(defectOf(exit))).toContain("SyncSubjectKeys");
				expect(String(defectOf(exit))).toContain("gdpr");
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

			const rows = async () => ({
				events: (await handle.db.all(
					"SELECT aggregate_type, payload FROM events",
				)) as ReadonlyArray<Row>,
				snapshots: (await handle.db.all(
					"SELECT payload FROM snapshots",
				)) as ReadonlyArray<Row>,
			});

			const subjectKeysOnly = Layer.effect(
				SubjectKeys,
				Effect.service(SubjectKeys),
			).pipe(
				Layer.provide(
					layerSqliteAsyncSubjectKeys().pipe(
						Layer.provideMerge(Layer.merge(db, wrapLayer)),
					),
				),
			);

			return { handle, db, under, raw, rows, subjectKeysOnly };
		};

		it("under gdpr() and nothing else, stores a declared field encrypted", async () => {
			const { handle, under, raw, rows } = await setup();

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
				const { events, snapshots } = await rows();

				for (const secret of secrets) expect(stored).not.toContain(secret);

				expect(role(events, ["name", "email"], "Customer")).toEqual({
					count: 1,
					sealed: true,
				});
				expect(role(events, ["name", "email"], "CustomerTagged")).toEqual({
					count: 1,
					sealed: true,
				});
				expect(role(snapshots, ["name", "email"])).toEqual({
					count: 1,
					sealed: true,
				});
				expect(state).toMatchObject({ email: "secret@example.com" });
			} finally {
				handle.close();
			}
		});

		it("under pciDss(), refuses a security code at start and keeps the card number unreadable", async () => {
			const { handle, under, raw, rows } = await setup();

			try {
				const refused = await Effect.runPromiseExit(
					makeAsyncSQLiteRepository({ ...paymentConfig, ...withCodes }).pipe(
						Effect.provide(under(pciDss())),
					),
				);

				expect(findingsOf(refused)).toEqual([
					["forbidden-category", "Payment", "cvv", "PCI DSS 3.3.1.2"],
				]);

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
				expect(role((await rows()).events, ["pan"], "Payment")).toEqual({
					count: 1,
					sealed: true,
				});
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

		it("refuses a repository constructed directly on a database the preset is in force for", async () => {
			const { handle, under } = await setup();

			try {
				const constructed = await Effect.runPromise(
					Effect.gen(function* () {
						yield* makeAsyncSQLiteRepository(repositoryConfig);

						return Result.try(
							() => new AsyncSQLiteRepository(handle.db, repositoryConfig),
						);
					}).pipe(Effect.provide(under(gdpr()))),
				);

				expect(Result.isFailure(constructed)).toBe(true);
				expect(
					Result.isFailure(constructed) && constructed.failure,
				).toBeInstanceOf(PolicyViolation);
				expect(
					() => new AsyncSQLiteRepository(handle.db, repositoryConfig),
				).not.toThrow();
			} finally {
				handle.close();
			}
		});

		it("refuses at start a store whose batch keys the layer was not given, naming the source and the preset", async () => {
			const { handle, db, subjectKeysOnly } = await setup();

			try {
				const exit = await Effect.runPromiseExit(
					makeAsyncSQLiteRepository(repositoryConfig).pipe(
						Effect.provide(
							layerPrivacy(gdpr()).pipe(
								Layer.provide(subjectKeysOnly),
								Layer.provideMerge(db),
							),
						),
					),
				);

				expect(findingsOf(exit)).toEqual([
					["protection", "Customer", "", "GDPR Art. 32(1)(a)"],
				]);
				expect(String(defectOf(exit))).toContain("BatchSubjectKeys");
			} finally {
				handle.close();
			}
		});
	},
);
