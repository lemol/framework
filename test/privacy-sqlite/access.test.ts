import { afterAll, describe, expect, it } from "bun:test";
import {
	type AccessNotDeclared,
	type DataError,
	defineProjection,
	onSync,
} from "@lemol/framework/core";
import { CommandBus } from "@lemol/framework/core";
import {
	type AsyncSQLiteRepository,
	type SQLiteRepository,
	SqliteAsyncDatabase,
	SqliteDatabase,
	makeAsyncSQLiteRepository,
	makeEventSubjectsTableSql,
	makeEventTagsTableSql,
	makeEventsTableSql,
	makeSQLiteRepository,
	makeSqliteTombstonesTableSql,
} from "@lemol/framework/eventstore-sqlite";
import {
	makeBatchCommandBusLayer,
	makeCommandBusLayer,
} from "@lemol/framework/monolith-sqlite";
import {
	type AccessLogOptions,
	accesses,
	encrypted,
	recordAccess,
	withAccess,
} from "@lemol/framework/privacy";
import {
	installSqliteAsyncSubjectAccess,
	installSqliteAsyncSubjectKeys,
	installSqliteSubjectAccess,
	installSqliteSubjectKeys,
	layerSqliteAccessLog,
	layerSqliteAsyncAccessLog,
	layerSqliteAsyncSubjectKeys,
	layerSqliteSubjectKeys,
	makeSqliteSubjectIndex,
} from "@lemol/framework/privacy-sqlite";
import {
	makeSqliteEventStoreSchemaSql,
	makeSqliteProjector,
} from "@lemol/framework/utils-sqlite";
import { Context, Effect, Layer, Result } from "effect";
import {
	type CustomerCommand,
	customerWorkflows,
	withoutIdAndAt,
} from "../support/access";
import {
	type Customer,
	type CustomerEvent,
	customerSource,
	evolveCustomer,
	initialCustomer,
	metadata,
	registered,
} from "../support/customer";
import {
	type SqliteHandle,
	asyncSqliteDrivers,
	closeD1,
	sqliteDrivers,
} from "../support/sqlite";
import { wrapLayer } from "../support/subject-keys-suite";

const source = { ...customerSource, protect: encrypted() } as const;

type Customers = SQLiteRepository<string, Customer, CustomerEvent>;

const Customers = Context.Service<Customers>("SqliteAccessCustomers");

type AsyncCustomers = AsyncSQLiteRepository<string, Customer, CustomerEvent>;

const AsyncCustomers = Context.Service<AsyncCustomers>(
	"AsyncSqliteAccessCustomers",
);

const Bus = CommandBus<CustomerCommand, never>();

const emails = defineProjection({
	name: "emails",
	on: [onSync(source, { EmailChanged: () => Effect.void })],
	// Keeps nothing of a subject.
	forget: "nothing to do",
});

const clinician = { actor: "dr-7", purpose: "treatment" } as const;
const clerk = { actor: "clerk-2", purpose: "payment" } as const;

const referral: CustomerEvent = {
	_tag: "CustomerReferred",
	id: "cus-2",
	referrerId: "cus-1",
	note: "met at the conference",
	referrerName: "Ada Lovelace",
	comment: "say hello",
};

afterAll(() => closeD1());

describe.each(sqliteDrivers)(
	"reads of protected data on SQLite through %s",
	(_name, open) => {
		const run = async <A, E>(
			options: AccessLogOptions,
			body: (handle: SqliteHandle) => Effect.Effect<A, E, any>,
		): Promise<A> => {
			const handle = open();

			try {
				for (const statement of makeSqliteEventStoreSchemaSql()) {
					handle.db.exec(statement);
				}

				handle.db.exec(makeEventSubjectsTableSql());

				const db = Layer.succeed(SqliteDatabase, handle.db);

				await Effect.runPromise(
					Effect.andThen(
						installSqliteSubjectKeys(),
						installSqliteSubjectAccess(),
					).pipe(Effect.provide(db)),
				);

				const keys = layerSqliteSubjectKeys().pipe(
					Layer.provideMerge(Layer.merge(db, wrapLayer)),
				);

				const repository = Layer.effect(
					Customers,
					makeSQLiteRepository({
						...source,
						tableName: "events",
						evolve: evolveCustomer,
						initial: initialCustomer,
					}),
				);

				const layer = makeCommandBusLayer({
					workflows: customerWorkflows(Customers),
				}).pipe(
					Layer.provideMerge(repository),
					Layer.provideMerge(
						layerSqliteAccessLog({ instance: "node-a", ...options }),
					),
					Layer.provideMerge(keys),
				);

				return await Effect.runPromise(
					body(handle).pipe(Effect.provide(layer)) as Effect.Effect<A, E>,
				);
			} finally {
				handle.close();
			}
		};

		// A synchronous load reads its reader off the fiber that calls it:
		// it is called inside the effect, not when the effect is built.
		const load = (id: string) =>
			Effect.flatMap(Effect.service(Customers), (customers) =>
				Effect.suspend(() => Effect.fromResult(customers.load(id))),
			);

		const seed = Effect.flatMap(Effect.service(Customers), (customers) =>
			Effect.sync(() => {
				Result.getOrThrow(
					customers.save(
						"cus-1",
						0,
						[registered("cus-1", "Ada Lovelace", "ada@example.org")],
						metadata,
					),
				);
				Result.getOrThrow(
					customers.save(
						"cus-2",
						0,
						[registered("cus-2", "Bob", "bob@example.org"), referral],
						metadata,
					),
				);
			}),
		);

		it("records a load inside withAccess once per call, with its actor and purpose", async () => {
			const out = await run({}, () =>
				Effect.gen(function* () {
					yield* seed;

					const chart = yield* withAccess(
						clinician,
						Effect.andThen(load("cus-1"), load("cus-1")),
					);

					yield* withAccess(clerk, load("cus-1"));
					yield* load("cus-1");

					return { chart, records: yield* accesses({ subject: "cus-1" }) };
				}),
			);

			expect(out.chart.state.name).toBe("Ada Lovelace");
			expect(withoutIdAndAt(out.records)).toEqual([
				{
					subject: "cus-1",
					actor: "dr-7",
					purpose: "treatment",
					emergency: false,
					what: { aggregate: ["Customer", "cus-1"] },
					kind: "query",
					instance: "node-a",
				},
				{
					subject: "cus-1",
					actor: "clerk-2",
					purpose: "payment",
					emergency: false,
					what: { aggregate: ["Customer", "cus-1"] },
					kind: "query",
					instance: "node-a",
				},
				{
					subject: "cus-1",
					actor: null,
					purpose: null,
					emergency: false,
					what: { aggregate: ["Customer", "cus-1"] },
					kind: "query",
					instance: "node-a",
				},
			]);
		});

		it("records nothing for a dispatch or a projector by default, and both when turned on", async () => {
			const exercise = Effect.gen(function* () {
				yield* seed;

				const bus = yield* Bus;

				yield* withAccess(
					clinician,
					bus.dispatch({
						_tag: "ChangeEmail",
						id: "cus-1",
						email: "ada@new.example",
					}),
				);

				const projector = yield* makeSqliteProjector(emails);

				yield* projector.rebuild;

				return yield* accesses({ subject: "cus-1" });
			});

			expect(await run({}, () => exercise)).toEqual([]);

			const turnedOn = await run(
				{ record: { dispatches: true, projectors: true } },
				() => exercise,
			);

			expect(
				turnedOn.map((record) => [record.kind, record.actor, record.what]),
			).toEqual([
				["dispatch", "dr-7", { aggregate: ["Customer", "cus-1"] }],
				["projector", null, { aggregate: ["Customer", "cus-1"] }],
			]);
		});

		it("refuses a read outside withAccess when access is required, and hands back nothing", async () => {
			const out = await run({ requireAccess: true }, () =>
				Effect.gen(function* () {
					yield* seed;

					const index = yield* makeSqliteSubjectIndex({ sources: [source] });

					return {
						load: yield* Effect.flip(load("cus-1")),
						subjectEvents: yield* Effect.flip(index.subjectEvents("cus-1")),
						recorded: yield* Effect.flip(
							recordAccess("cus-1", { what: { readModel: "customers" } }),
						),
						allowed: yield* withAccess(clinician, load("cus-1")),
						records: yield* accesses({}),
					};
				}),
			);

			const refusals: ReadonlyArray<DataError> = [
				out.load,
				out.subjectEvents,
				out.recorded,
			];

			expect(refusals.map((refusal) => refusal._tag)).toEqual([
				"AccessNotDeclared",
				"AccessNotDeclared",
				"AccessNotDeclared",
			]);
			expect((out.load as AccessNotDeclared).subjects).toEqual(["cus-1"]);
			expect(out.allowed.state.name).toBe("Ada Lovelace");
			expect(out.records.map((record) => record.actor)).toEqual(["dr-7"]);
		});

		it("records an emergency read whatever else is turned off, and lists it for review", async () => {
			const out = await run(
				{ emergencyPurposes: ["emergency"], record: { queries: false } },
				() =>
					Effect.gen(function* () {
						yield* seed;

						const bus = yield* Bus;
						const emergency = { actor: "dr-9", purpose: "emergency" };

						yield* withAccess(clinician, load("cus-1"));
						yield* withAccess(emergency, load("cus-1"));
						yield* withAccess(
							emergency,
							bus.dispatch({
								_tag: "ChangeEmail",
								id: "cus-1",
								email: "ada@er.example",
							}),
						);

						return {
							all: yield* accesses({}),
							emergency: yield* accesses({ emergency: true }),
						};
					}),
			);

			expect(
				out.emergency.map((record) => [
					record.actor,
					record.purpose,
					record.emergency,
					record.kind,
				]),
			).toEqual([
				["dr-9", "emergency", true, "query"],
				["dr-9", "emergency", true, "dispatch"],
			]);
			expect(out.all).toEqual(out.emergency);
		});

		it("lists for a subject the reads of other people's aggregates, and of their export", async () => {
			const out = await run({}, () =>
				Effect.gen(function* () {
					yield* seed;
					yield* withAccess(clinician, load("cus-2"));

					const index = yield* makeSqliteSubjectIndex({ sources: [source] });
					const before = new Date();

					yield* withAccess(
						{ actor: "dpo-1", purpose: "access-request" },
						index.exportSubject("cus-1"),
					);

					return {
						ada: yield* accesses({ subject: "cus-1" }),
						exported: yield* accesses({ actor: "dpo-1", from: before }),
						none: yield* accesses({ purpose: [] }),
					};
				}),
			);

			expect(
				out.ada.map((record) => [record.subject, record.actor, record.what]),
			).toEqual([
				["cus-1", "dr-7", { aggregate: ["Customer", "cus-2"] }],
				["cus-1", "dpo-1", { export: "cus-1" }],
			]);
			// The export opened the referral whole, Bob's note with it.
			expect(
				out.exported.map((record) => [record.subject, record.what]),
			).toEqual([
				["cus-1", { export: "cus-1" }],
				["cus-2", { export: "cus-1" }],
			]);
			expect(out.none).toEqual([]);
		});

		it("refuses to change or remove a record", async () => {
			const out = await run({}, (handle) =>
				Effect.gen(function* () {
					yield* seed;
					yield* withAccess(clinician, load("cus-1"));

					const attempt = (sql: string) =>
						Effect.sync(() => {
							try {
								handle.db.run(sql);

								return "changed";
							} catch {
								return "refused";
							}
						});

					return {
						update: yield* attempt("UPDATE subject_access SET actor = 'x'"),
						remove: yield* attempt("DELETE FROM subject_access"),
						records: yield* accesses({}),
					};
				}),
			);

			expect(out.update).toBe("refused");
			expect(out.remove).toBe("refused");
			expect(withoutIdAndAt(out.records).map((record) => record.actor)).toEqual(
				["dr-7"],
			);
		});
	},
);

describe.each(asyncSqliteDrivers)(
	"reads of protected data on an asynchronous SQLite through %s",
	(_name, open) => {
		it("records a load inside withAccess, and refuses one outside it when required", async () => {
			const handle = await open();

			try {
				await handle.db.batch(
					[
						makeEventsTableSql(),
						makeSqliteTombstonesTableSql(),
						makeEventTagsTableSql(),
						makeEventSubjectsTableSql(),
					].map((sql) => ({ sql })),
				);

				const db = Layer.succeed(SqliteAsyncDatabase, handle.db);

				await Effect.runPromise(
					Effect.andThen(
						installSqliteAsyncSubjectKeys(),
						installSqliteAsyncSubjectAccess(),
					).pipe(Effect.provide(db)),
				);

				const layer = layerSqliteAsyncAccessLog({
					instance: "node-a",
					requireAccess: true,
				}).pipe(
					Layer.provideMerge(layerSqliteAsyncSubjectKeys()),
					Layer.provideMerge(Layer.merge(db, wrapLayer)),
				);

				const repository = Layer.effect(
					AsyncCustomers,
					makeAsyncSQLiteRepository({
						...source,
						tableName: "events",
						evolve: evolveCustomer,
						initial: initialCustomer,
					}),
				);

				const bus = makeBatchCommandBusLayer({
					db: handle.db,
					workflows: customerWorkflows(AsyncCustomers),
				}).pipe(Layer.provideMerge(repository));

				const out = await Effect.runPromise(
					Effect.gen(function* () {
						const repo = yield* AsyncCustomers;

						yield* repo.save(
							"cus-2",
							0,
							[registered("cus-2", "Bob", "bob@example.org"), referral],
							metadata,
						);

						// A dispatch needs no reader, and is not recorded.
						yield* Effect.flatMap(Effect.service(Bus), (dispatcher) =>
							dispatcher.dispatch({
								_tag: "ChangeEmail",
								id: "cus-2",
								email: "bob@new.example",
							}),
						);

						return {
							refused: yield* Effect.flip(repo.load("cus-2")),
							chart: yield* withAccess(
								clinician,
								Effect.andThen(repo.load("cus-2"), repo.load("cus-2")),
							),
							records: yield* accesses({}),
						};
					}).pipe(Effect.provide(bus), Effect.provide(layer)),
				);

				expect(out.refused._tag).toBe("AccessNotDeclared");
				expect(out.chart.state.name).toBe("Bob");
				expect(
					withoutIdAndAt(out.records).map((record) => [
						record.subject,
						record.actor,
						record.what,
					]),
				).toEqual([
					["cus-2", "dr-7", { aggregate: ["Customer", "cus-2"] }],
					["cus-1", "dr-7", { aggregate: ["Customer", "cus-2"] }],
				]);
			} finally {
				handle.close();
			}
		});
	},
);
