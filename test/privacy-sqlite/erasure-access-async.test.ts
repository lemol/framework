import { afterAll, describe, expect, it } from "bun:test";
import { PrivacySettings, personal } from "@lemol/framework/core";
import {
	SqliteAsyncDatabase,
	makeAsyncSQLiteRepository,
	makeEventsTableSql,
	makeEventTagsTableSql,
	makeProjectionCheckpointsTableSql,
	makeSnapshotsTableSql,
	makeSqliteTombstonesTableSql,
} from "@lemol/framework/eventstore-sqlite";
import { makeSqliteBatchLogSealer } from "@lemol/framework/integrity-sqlite";
import {
	accesses,
	encrypted,
	gdpr,
	hipaa,
	layerPrivacy,
	withAccess,
} from "@lemol/framework/privacy";
import {
	installSqliteAsyncErasure,
	installSqliteAsyncSubjectAccess,
	installSqliteAsyncSubjectKeys,
	layerSqliteAsyncAccessLog,
	layerSqliteAsyncSubjectKeys,
	makeSqliteAsyncErasure,
} from "@lemol/framework/privacy-sqlite";
import { Context, Effect, Layer, Schema } from "effect";
import { TestClock } from "effect/testing";
import {
	customerSource,
	evolveCustomer,
	initialCustomer,
	metadata,
	registered,
} from "../support/customer";
import { asyncSqliteDrivers, closeD1 } from "../support/sqlite";
import { wrapLayer } from "../support/subject-keys-suite";

afterAll(closeD1);

const repositoryConfig = {
	...customerSource,
	tableName: "events",
	evolve: evolveCustomer,
	initial: initialCustomer,
};

const protectedConfig = {
	...repositoryConfig,
	protect: encrypted(),
};

const forgetOptions = { reason: "erasure request", actor: "dpo-1" };

const HealthVisit = Schema.TaggedStruct("HealthVisit", {
	id: Schema.String,
	diagnosis: personal(Schema.String, { category: "health", erased: "" }),
});

const healthSource = {
	aggregateType: "Patient",
	events: Schema.toCodecJson(HealthVisit),
	schemaVersion: 1,
	subject: "id",
};

const healthConfig = {
	...healthSource,
	tableName: "events",
	evolve: (_state: string, event: { readonly diagnosis?: string }) =>
		event.diagnosis ?? "",
	initial: () => "",
};

const protectedHealthConfig = {
	...healthConfig,
	protect: encrypted(),
	retention: {
		keepAtLeast: "6 years",
		after: "10 years",
		from: "last-event",
		then: "forget-subject",
	},
} as const;

describe.each([...asyncSqliteDrivers])(
	"async gdpr forget scrubs on %s",
	(_name, open) => {
		it("scrubs by default, and not with scrub false", async () => {
			for (const scrub of [true, false]) {
				const handle = await open();

				try {
					await handle.db.batch(
						[
							makeEventsTableSql(),
							makeEventTagsTableSql(),
							makeSnapshotsTableSql("snapshots"),
							makeSqliteTombstonesTableSql(),
							makeProjectionCheckpointsTableSql(),
						].map((sql) => ({ sql })),
					);

					const db = Layer.succeed(SqliteAsyncDatabase, handle.db);

					await Effect.runPromise(
						Effect.gen(function* () {
							yield* installSqliteAsyncSubjectKeys();
							yield* installSqliteAsyncErasure({ sources: [protectedConfig] });
						}).pipe(Effect.provide(db)),
					);

					const keys = layerSqliteAsyncSubjectKeys().pipe(
						Layer.provideMerge(Layer.merge(db, wrapLayer)),
					);

					const under = layerPrivacy(
						scrub ? gdpr() : gdpr({ scrub: false }),
					).pipe(Layer.provideMerge(keys));

					const full = Layer.mergeAll(under, keys, db);

					const out = await Effect.runPromise(
						Effect.gen(function* () {
							const erasure = yield* makeSqliteAsyncErasure({
								sources: [repositoryConfig],
							});

							const customers =
								yield* makeAsyncSQLiteRepository(repositoryConfig);

							yield* customers.save(
								"cus-1",
								0,
								[registered("cus-1", "Ada Lovelace", "ada@example.org")],
								metadata,
							);

							const before = (yield* Effect.tryPromise(() =>
								handle.db.all("SELECT payload FROM events"),
							)) as ReadonlyArray<{ readonly payload: string }>;

							const outcome = yield* erasure.forget("cus-1", forgetOptions);

							const after = (yield* Effect.tryPromise(() =>
								handle.db.all("SELECT payload FROM events"),
							)) as ReadonlyArray<{ readonly payload: string }>;

							return {
								before: JSON.stringify(before),
								outcome,
								after: JSON.stringify(after),
							};
						}).pipe(Effect.provide(full)),
					);

					expect(out.before).toContain("pd1.");
					expect(out.outcome.status).toBe("forgotten");

					if (scrub) {
						expect(out.after).not.toContain("pd1.");
					} else {
						expect(out.after).toContain("pd1.");
					}
				} finally {
					handle.close();
				}
			}
		});

		it("a per-call scrub false under gdpr() still scrubs", async () => {
			const handle = await open();

			try {
				await handle.db.batch(
					[
						makeEventsTableSql(),
						makeEventTagsTableSql(),
						makeSnapshotsTableSql("snapshots"),
						makeSqliteTombstonesTableSql(),
						makeProjectionCheckpointsTableSql(),
					].map((sql) => ({ sql })),
				);

				const db = Layer.succeed(SqliteAsyncDatabase, handle.db);

				await Effect.runPromise(
					Effect.gen(function* () {
						yield* installSqliteAsyncSubjectKeys();
						yield* installSqliteAsyncErasure({ sources: [protectedConfig] });
					}).pipe(Effect.provide(db)),
				);

				const keys = layerSqliteAsyncSubjectKeys().pipe(
					Layer.provideMerge(Layer.merge(db, wrapLayer)),
				);

				const under = layerPrivacy(gdpr()).pipe(Layer.provideMerge(keys));

				const full = Layer.mergeAll(under, keys, db);

				const after = await Effect.runPromise(
					Effect.gen(function* () {
						const customers =
							yield* makeAsyncSQLiteRepository(repositoryConfig);

						yield* customers.save(
							"cus-1",
							0,
							[registered("cus-1", "Ada Lovelace", "ada@example.org")],
							metadata,
						);

						const erasure = yield* makeSqliteAsyncErasure({
							sources: [protectedConfig],
						});

						yield* erasure.forget("cus-1", { ...forgetOptions, scrub: false });

						const rows = (yield* Effect.tryPromise(() =>
							handle.db.all("SELECT payload FROM events"),
						)) as ReadonlyArray<{ readonly payload: string }>;

						return JSON.stringify(rows);
					}).pipe(Effect.provide(full)),
				);

				expect(after).not.toContain("pd1.");
			} finally {
				handle.close();
			}
		});

		it("a deferred per-call scrub false is swept clean under gdpr(), and kept under scrub false", async () => {
			for (const scrub of [true, false]) {
				const handle = await open();

				try {
					await handle.db.batch(
						[
							makeEventsTableSql(),
							makeEventTagsTableSql(),
							makeSnapshotsTableSql("snapshots"),
							makeSqliteTombstonesTableSql(),
							makeProjectionCheckpointsTableSql(),
						].map((sql) => ({ sql })),
					);

					const db = Layer.succeed(SqliteAsyncDatabase, handle.db);

					await Effect.runPromise(
						Effect.gen(function* () {
							yield* installSqliteAsyncSubjectKeys();
							yield* installSqliteAsyncErasure({
								sources: [protectedHealthConfig as any],
							});
						}).pipe(Effect.provide(db)),
					);

					const keys = layerSqliteAsyncSubjectKeys().pipe(
						Layer.provideMerge(Layer.merge(db, wrapLayer)),
					);

					const under = layerPrivacy(
						scrub ? gdpr() : gdpr({ scrub: false }),
					).pipe(Layer.provideMerge(keys));

					const full = Layer.mergeAll(under, keys, db, TestClock.layer());

					const out: any = await Effect.runPromise(
						Effect.gen(function* () {
							yield* TestClock.setTime(Date.parse("2026-01-01T00:00:00.000Z"));

							const patients = yield* makeAsyncSQLiteRepository(
								healthConfig as any,
							);

							yield* patients.save(
								"pat-9",
								0,
								[{ _tag: "HealthVisit", id: "pat-9", diagnosis: "flu" }],
								metadata,
							);

							const erasure = yield* makeSqliteAsyncErasure({
								sources: [protectedHealthConfig as any],
							});

							const deferred = yield* erasure.forget("pat-9", {
								...forgetOptions,
								scrub: false,
							});

							const recorded = (yield* erasure.erasureRequests()).find(
								(entry) => entry.subject === "pat-9",
							);

							const early = yield* erasure.sweepRetention();

							yield* TestClock.setTime(Date.parse("2033-01-01T00:00:00.000Z"));

							const swept = yield* erasure.sweepRetention();

							const rows = (yield* Effect.tryPromise(() =>
								handle.db.all("SELECT payload FROM events"),
							)) as ReadonlyArray<{ readonly payload: string }>;

							return {
								deferred,
								recorded: recorded?.scrub,
								early,
								swept,
								after: JSON.stringify(rows),
							};
						}).pipe(Effect.provide(full)),
					);

					expect(out.deferred.status).toBe("deferred");

					// The request holds the effective scrub, not the per-call opt-out.
					expect(out.recorded).toBe(scrub ? true : undefined);
					expect(out.early).toEqual([]);
					expect(out.swept.length).toBeGreaterThan(0);

					if (scrub) {
						expect(out.after).not.toContain("pd1.");
					} else {
						expect(out.after).toContain("pd1.");
					}
				} finally {
					handle.close();
				}
			}
		});
	},
);

describe.each([...asyncSqliteDrivers])(
	"async hipaa follows the preset on %s",
	(_name, open) => {
		it("refuses outside withAccess, records inside, defers forget and seals", async () => {
			const handle = await open();

			try {
				await handle.db.batch(
					[
						makeEventsTableSql(),
						makeEventTagsTableSql(),
						makeSnapshotsTableSql("snapshots"),
						makeSqliteTombstonesTableSql(),
						makeProjectionCheckpointsTableSql(),
					].map((sql) => ({ sql })),
				);

				const db = Layer.succeed(SqliteAsyncDatabase, handle.db);

				await Effect.runPromise(
					Effect.gen(function* () {
						yield* installSqliteAsyncSubjectKeys();
						yield* installSqliteAsyncSubjectAccess();
						yield* installSqliteAsyncErasure({
							sources: [protectedHealthConfig as any],
						});
					}).pipe(Effect.provide(db)),
				);

				const keys = layerSqliteAsyncSubjectKeys().pipe(
					Layer.provideMerge(Layer.merge(db, wrapLayer)),
				);

				const under = layerPrivacy(hipaa({ keepAtLeast: "6 years" })).pipe(
					Layer.provideMerge(keys),
				);

				const access = layerSqliteAsyncAccessLog({ instance: "node-a" }).pipe(
					Layer.provide(db),
				);

				const Patients = Context.Service<any>("async-hipaa/Patients");

				const repository = Layer.effect(
					Patients,
					makeAsyncSQLiteRepository(healthConfig as any),
				);

				const full = repository.pipe(
					Layer.provideMerge(access),
					Layer.provideMerge(under),
					Layer.provideMerge(keys),
					Layer.provideMerge(db),
				);

				const out: any = await Effect.runPromise(
					Effect.gen(function* () {
						const patients = yield* Patients as any;

						yield* patients.save(
							"pat-1",
							0,
							[{ _tag: "HealthVisit", id: "pat-1", diagnosis: "flu" }],
							metadata,
						);

						const refused = yield* Effect.flip(patients.load("pat-1"));

						const chart = yield* withAccess(
							{ actor: "dr-7", purpose: "treatment" },
							patients.load("pat-1"),
						);

						const records = yield* accesses({ subject: "pat-1" });

						const erasure = yield* makeSqliteAsyncErasure({
							sources: [protectedHealthConfig as any],
						});

						const outcome = yield* erasure.forget("pat-1", forgetOptions);

						const corrected = yield* Effect.flip(
							erasure.correct("pat-1", {
								category: "health",
								value: "cold",
							} as any),
						);

						const missing = yield* Effect.exit(
							Effect.flatMap(Effect.service(PrivacySettings), (settings) =>
								settings.checkSealed(),
							),
						);

						yield* makeSqliteBatchLogSealer();

						const present = yield* Effect.exit(
							Effect.flatMap(Effect.service(PrivacySettings), (settings) =>
								settings.checkSealed(),
							),
						);

						return {
							refused,
							chart,
							records,
							outcome,
							corrected,
							missing,
							present,
						};
					}).pipe(Effect.provide(full)),
				);

				expect(out.refused._tag).toBe("AccessNotDeclared");
				expect(out.chart.state).toBe("flu");
				expect(
					out.records.map((record: any) => [record.actor, record.purpose]),
				).toEqual([["dr-7", "treatment"]]);
				expect(out.outcome.status).toBe("deferred");
				expect(
					String((out.corrected as { message: string }).message),
				).toContain("new event");
				expect(out.missing._tag).toBe("Failure");
				expect(out.present._tag).toBe("Success");
			} finally {
				handle.close();
			}
		});

		it("the batch bus refuses a dispatch without an actor under hipaa", async () => {
			const { makeBatchCommandBusLayer } =
				await import("@lemol/framework/monolith-sqlite");

			const { CommandBus } = await import("@lemol/framework/core");

			const handle = await open();

			try {
				await handle.db.batch(
					[
						makeEventsTableSql(),
						makeEventTagsTableSql(),
						makeSnapshotsTableSql("snapshots"),
						makeSqliteTombstonesTableSql(),
						makeProjectionCheckpointsTableSql(),
					].map((sql) => ({ sql })),
				);

				const db = Layer.succeed(SqliteAsyncDatabase, handle.db);

				await Effect.runPromise(
					Effect.gen(function* () {
						yield* installSqliteAsyncSubjectKeys();
						yield* installSqliteAsyncErasure({ sources: [protectedConfig] });
					}).pipe(Effect.provide(db)),
				);

				const keys = layerSqliteAsyncSubjectKeys().pipe(
					Layer.provideMerge(Layer.merge(db, wrapLayer)),
				);

				const under = layerPrivacy(hipaa({ keepAtLeast: "6 years" })).pipe(
					Layer.provideMerge(keys),
				);

				const bus = makeBatchCommandBusLayer({ workflows: {} });
				const full = bus.pipe(
					Layer.provideMerge(under),
					Layer.provideMerge(keys),
					Layer.provideMerge(db),
				);

				const refused = await Effect.runPromiseExit(
					Effect.gen(function* () {
						const dispatcher = (yield* CommandBus<any, never>()) as any;

						return yield* dispatcher.dispatch({ _tag: "Nope" } as any);
					}).pipe(Effect.provide(full)) as Effect.Effect<any, any, never>,
				);

				expect(refused._tag).toBe("Failure");

				const cause = String((refused as any).cause ?? refused);

				expect(cause).toContain("WorkflowInternalError");
				expect(cause).toContain("actor");
				expect(cause).toContain("HIPAA 45 CFR 164.312(b)");

				const passed = await Effect.runPromiseExit(
					Effect.gen(function* () {
						const dispatcher = (yield* CommandBus<any, never>()) as any;

						return yield* dispatcher.dispatch({ _tag: "Nope" } as any, {
							actor: "agent-7",
						});
					}).pipe(Effect.provide(full)) as Effect.Effect<any, any, never>,
				);

				expect(String((passed as any).cause ?? passed)).not.toContain(
					"A dispatch without an actor",
				);
			} finally {
				handle.close();
			}
		});

		it("the batch bus refuses a dispatch without a sealer, in any build order", async () => {
			const { makeBatchCommandBusLayer } =
				await import("@lemol/framework/monolith-sqlite");

			const { CommandBus } = await import("@lemol/framework/core");

			const handle = await open();

			try {
				await handle.db.batch(
					[
						makeEventsTableSql(),
						makeEventTagsTableSql(),
						makeSnapshotsTableSql("snapshots"),
						makeSqliteTombstonesTableSql(),
						makeProjectionCheckpointsTableSql(),
					].map((sql) => ({ sql })),
				);

				const db = Layer.succeed(SqliteAsyncDatabase, handle.db);

				await Effect.runPromise(
					Effect.gen(function* () {
						yield* installSqliteAsyncSubjectKeys();
						yield* installSqliteAsyncSubjectAccess();
						yield* installSqliteAsyncErasure({
							sources: [protectedHealthConfig as any],
						});
					}).pipe(Effect.provide(db)),
				);

				const keys = layerSqliteAsyncSubjectKeys().pipe(
					Layer.provideMerge(Layer.merge(db, wrapLayer)),
				);

				const under = layerPrivacy(hipaa({ keepAtLeast: "6 years" })).pipe(
					Layer.provideMerge(keys),
				);

				const access = layerSqliteAsyncAccessLog({
					instance: "node-a",
				}).pipe(Layer.provide(db));

				const seal = Layer.effectDiscard(
					Effect.gen(function* () {
						yield* makeSqliteBatchLogSealer();
					}),
				).pipe(Layer.provide(db));

				const Patients = Context.Service<any>("async-hipaa-sealed/Patients");

				const repository = Layer.effect(
					Patients,
					makeAsyncSQLiteRepository(healthConfig as any),
				);

				const bus = makeBatchCommandBusLayer({ workflows: {} });

				const withoutSealer = bus.pipe(
					Layer.provideMerge(repository),
					Layer.provideMerge(access),
					Layer.provideMerge(under),
					Layer.provideMerge(keys),
					Layer.provideMerge(db),
				);

				const siblingSealed = Layer.merge(bus, seal).pipe(
					Layer.provideMerge(repository),
					Layer.provideMerge(access),
					Layer.provideMerge(under),
					Layer.provideMerge(keys),
					Layer.provideMerge(db),
				);

				const missing = await Effect.runPromiseExit(
					Effect.gen(function* () {
						const dispatcher = (yield* CommandBus<any, never>()) as any;

						return yield* dispatcher.dispatch({ _tag: "Nope" } as any, {
							actor: "agent-7",
						});
					}).pipe(Effect.provide(withoutSealer)) as Effect.Effect<
						any,
						any,
						never
					>,
				);

				expect(missing._tag).toBe("Failure");
				expect(String((missing as any).cause ?? missing)).toContain("sealed");

				// The sealer beside the bus, not under it, still holds: the
				// check runs at dispatch, after every layer was built.
				const sibling = await Effect.runPromiseExit(
					Effect.gen(function* () {
						const dispatcher = (yield* CommandBus<any, never>()) as any;

						return yield* dispatcher.dispatch({ _tag: "Nope" } as any, {
							actor: "agent-7",
						});
					}).pipe(Effect.provide(siblingSealed)) as Effect.Effect<
						any,
						any,
						never
					>,
				);

				expect(String((sibling as any).cause ?? sibling)).not.toContain(
					"sealed",
				);
			} finally {
				handle.close();
			}
		});
	},
);
