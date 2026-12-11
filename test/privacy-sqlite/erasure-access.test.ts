import { afterAll, describe, expect, it } from "bun:test";
import { PrivacySettings } from "@lemol/framework/core";
import { personal } from "@lemol/framework/core";
import {
	SqliteDatabase,
	makeEventsTableSql,
	makeEventTagsTableSql,
	makeProjectionCheckpointsTableSql,
	makeSnapshotsTableSql,
	makeSQLiteRepository,
	makeSqliteTombstonesTableSql,
} from "@lemol/framework/eventstore-sqlite";
import { makeSqliteLogSealer } from "@lemol/framework/integrity-sqlite";
import {
	CommandBus,
	makeCommandBusLayer,
} from "@lemol/framework/monolith-sqlite";
import {
	accesses,
	encrypted,
	gdpr,
	hipaa,
	layerPrivacy,
	withAccess,
} from "@lemol/framework/privacy";
import {
	installSqliteErasure,
	installSqliteSubjectAccess,
	installSqliteSubjectKeys,
	layerSqliteAccessLog,
	layerSqliteSubjectKeys,
	makeSqliteErasure,
} from "@lemol/framework/privacy-sqlite";
import { Context, Effect, Layer, Result, Schema } from "effect";
import { type CustomerCommand, customerWorkflows } from "../support/access";
import {
	customerSource,
	evolveCustomer,
	initialCustomer,
	metadata,
	registered,
} from "../support/customer";
import { closeD1, sqliteDrivers } from "../support/sqlite";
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

describe.each([...sqliteDrivers])("gdpr forget scrubs on %s", (_name, open) => {
	const setup = async (preset: Parameters<typeof layerPrivacy>[0]) => {
		const handle = open();
		const db = Layer.succeed(SqliteDatabase, handle.db);

		handle.db.exec(makeEventsTableSql());
		handle.db.exec(makeEventTagsTableSql());
		handle.db.exec(makeSnapshotsTableSql("snapshots"));
		handle.db.exec(makeSqliteTombstonesTableSql());
		handle.db.exec(makeProjectionCheckpointsTableSql());

		await Effect.runPromise(
			Effect.gen(function* () {
				yield* installSqliteSubjectKeys();
				yield* installSqliteErasure({ sources: [protectedConfig] });
			}).pipe(Effect.provide(db)),
		);

		const keys = layerSqliteSubjectKeys().pipe(
			Layer.provideMerge(Layer.merge(db, wrapLayer)),
		);

		const under = layerPrivacy(preset).pipe(Layer.provideMerge(keys));
		const full = Layer.mergeAll(under, keys, db);

		const raw = () =>
			JSON.stringify(handle.db.all("SELECT payload FROM events"));

		return { handle, full, raw };
	};

	it("scrubs by default, leaving no ciphertext of the subject", async () => {
		const { handle, full, raw } = await setup(gdpr());

		try {
			const out = await Effect.runPromise(
				Effect.gen(function* () {
					const customers = yield* makeSQLiteRepository(repositoryConfig);

					Result.getOrThrow(
						customers.save(
							"cus-1",
							0,
							[registered("cus-1", "Ada Lovelace", "ada@example.org")],
							metadata,
						),
					);

					const before = yield* Effect.sync(raw);

					const erasure = yield* makeSqliteErasure({
						sources: [repositoryConfig],
					});

					const outcome = yield* erasure.forget("cus-1", forgetOptions);
					const verified = yield* erasure.verifyForgotten("cus-1");

					const after = yield* Effect.sync(raw);

					return { before, outcome, verified, after };
				}).pipe(Effect.provide(full)),
			);

			expect(out.before).toContain("pd1.");
			expect(out.outcome.status).toBe("forgotten");
			expect(out.verified.remaining).toEqual([]);
			expect(out.after).not.toContain("pd1.");
			expect(out.after).not.toContain("Ada Lovelace");
		} finally {
			handle.close();
		}
	});

	it("with scrub false, leaves the stored events as they were", async () => {
		const { handle, full, raw } = await setup(gdpr({ scrub: false }));

		try {
			const out = await Effect.runPromise(
				Effect.gen(function* () {
					const customers = yield* makeSQLiteRepository(repositoryConfig);

					Result.getOrThrow(
						customers.save(
							"cus-1",
							0,
							[registered("cus-1", "Ada Lovelace", "ada@example.org")],
							metadata,
						),
					);

					const erasure = yield* makeSqliteErasure({
						sources: [protectedConfig],
					});

					const outcome = yield* erasure.forget("cus-1", forgetOptions);
					const after = yield* Effect.sync(raw);

					return { outcome, after };
				}).pipe(Effect.provide(full)),
			);

			expect(out.outcome.status).toBe("forgotten");
			expect(out.after).toContain("pd1.");
		} finally {
			handle.close();
		}
	});
});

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

const Customers = Context.Service<any>("erasure-access/Customers");

const Bus = CommandBus<CustomerCommand, never>();

describe.each([...sqliteDrivers])(
	"hipaa reads dispatch forget and sealing on %s",
	(_name, open) => {
		const setup = async () => {
			const handle = open();
			const db = Layer.succeed(SqliteDatabase, handle.db);

			handle.db.exec(makeEventsTableSql());
			handle.db.exec(makeEventTagsTableSql());
			handle.db.exec(makeSnapshotsTableSql("snapshots"));
			handle.db.exec(makeSqliteTombstonesTableSql());
			handle.db.exec(makeProjectionCheckpointsTableSql());

			await Effect.runPromise(
				Effect.gen(function* () {
					yield* installSqliteSubjectKeys();
					yield* installSqliteSubjectAccess();
					yield* installSqliteErasure({
						sources: [protectedHealthConfig as any],
					});
				}).pipe(Effect.provide(db)),
			);

			const keys = layerSqliteSubjectKeys().pipe(
				Layer.provideMerge(Layer.merge(db, wrapLayer)),
			);

			const under = layerPrivacy(hipaa({ keepAtLeast: "6 years" })).pipe(
				Layer.provideMerge(keys),
			);

			const access = layerSqliteAccessLog({ instance: "node-a" }).pipe(
				Layer.provide(db),
			);

			const seal = Layer.effectDiscard(
				Effect.gen(function* () {
					yield* makeSqliteLogSealer();
				}),
			).pipe(Layer.provide(db));

			const repository = Layer.effect(
				Customers,
				makeSQLiteRepository(healthConfig as any),
			);

			const bus = makeCommandBusLayer({
				workflows: customerWorkflows(Customers as never),
			}).pipe(Layer.provideMerge(repository));

			const full = bus.pipe(
				Layer.provideMerge(repository),
				Layer.provideMerge(access),
				Layer.provideMerge(seal),
				Layer.provideMerge(under),
				Layer.provideMerge(keys),
				Layer.provideMerge(db),
			);

			return { handle, full };
		};

		const loadPatient = (patients: any, id: string) =>
			Effect.suspend(() => Effect.fromResult(patients.load(id)));

		const savePatient = (patients: any, id: string, diagnosis: string) =>
			Effect.sync(() =>
				Result.getOrThrow(
					patients.save(
						id,
						0,
						[{ _tag: "HealthVisit", id, diagnosis }],
						metadata,
					),
				),
			);

		it("refuses a load outside withAccess, and records one inside it", async () => {
			const { handle, full } = await setup();

			try {
				const out: any = await Effect.runPromise(
					Effect.gen(function* () {
						const patients = yield* Customers as any;

						yield* savePatient(patients, "pat-1", "flu");

						const refused = yield* Effect.flip(loadPatient(patients, "pat-1"));

						const chart = yield* withAccess(
							{ actor: "dr-7", purpose: "treatment" },
							loadPatient(patients, "pat-1"),
						);

						const records = yield* accesses({ subject: "pat-1" });

						return { refused, chart, records };
					}).pipe(Effect.provide(full)),
				);

				expect(out.refused._tag).toBe("AccessNotDeclared");
				expect(out.chart.state).toBe("flu");
				expect(
					out.records.map((record: any) => [record.actor, record.purpose]),
				).toEqual([["dr-7", "treatment"]]);
			} finally {
				handle.close();
			}
		});

		it("refuses a dispatch without an actor", async () => {
			const { handle, full } = await setup();

			try {
				const exit = await Effect.runPromiseExit(
					Effect.gen(function* () {
						const bus = yield* Bus;

						return yield* bus.dispatch({
							_tag: "ChangeEmail",
							id: "cus-1",
							email: "a@example.org",
						} as any);
					}).pipe(Effect.provide(full)),
				);

				expect(exit._tag).toBe("Failure");

				const failure = exit as unknown as { cause: unknown };

				expect(String(failure.cause)).toContain("WorkflowInternalError");
				expect(String(failure.cause)).toContain("actor");
				expect(String(failure.cause)).toContain("HIPAA 45 CFR 164.312(b)");
			} finally {
				handle.close();
			}
		});

		it("defers forget inside the minimum, and correct is a new event", async () => {
			const { handle, full } = await setup();

			try {
				const out: any = await Effect.runPromise(
					Effect.gen(function* () {
						const patients = yield* Customers as any;

						Result.getOrThrow(
							patients.save(
								"pat-1",
								0,
								[{ _tag: "HealthVisit", id: "pat-1", diagnosis: "flu" }],
								metadata,
							),
						);

						const erasure = yield* makeSqliteErasure({
							sources: [protectedHealthConfig as any],
						});

						const outcome = yield* erasure.forget("pat-1", forgetOptions);
						const corrected = yield* Effect.flip(
							erasure.correct("pat-1", {
								category: "health",
								value: "cold",
							} as any),
						);

						return { outcome, corrected };
					}).pipe(Effect.provide(full)),
				);

				expect(out.outcome.status).toBe("deferred");
				expect(
					String((out.corrected as unknown as { message: string }).message),
				).toContain("new event");
			} finally {
				handle.close();
			}
		});

		it("refuses a dispatch without a sealer, whatever the build order, and dispatches once one seals", async () => {
			const handle = open();
			const db = Layer.succeed(SqliteDatabase, handle.db);

			handle.db.exec(makeEventsTableSql());
			handle.db.exec(makeEventTagsTableSql());
			handle.db.exec(makeSnapshotsTableSql("snapshots"));
			handle.db.exec(makeSqliteTombstonesTableSql());
			handle.db.exec(makeProjectionCheckpointsTableSql());

			await Effect.runPromise(
				Effect.gen(function* () {
					yield* installSqliteSubjectKeys();
					yield* installSqliteSubjectAccess();
					yield* installSqliteErasure({
						sources: [protectedHealthConfig as any],
					});
				}).pipe(Effect.provide(db)),
			);

			const keys = layerSqliteSubjectKeys().pipe(
				Layer.provideMerge(Layer.merge(db, wrapLayer)),
			);

			const under = layerPrivacy(hipaa({ keepAtLeast: "6 years" })).pipe(
				Layer.provideMerge(keys),
			);

			const access = layerSqliteAccessLog({ instance: "node-a" }).pipe(
				Layer.provide(db),
			);

			const seal = Layer.effectDiscard(
				Effect.gen(function* () {
					yield* makeSqliteLogSealer();
				}),
			).pipe(Layer.provide(db));

			const repository = Layer.effect(
				Customers,
				makeSQLiteRepository(healthConfig as any),
			);

			// A workflow that succeeds, so a dispatch that passes the
			// preset's gates resolves to its aggregate id.
			const pingWorkflows = {
				Ping: {
					model: { repositoryService: Customers },
					runner: (command: { readonly id: string }) =>
						Effect.succeed({
							aggregate: { id: command.id, version: 0 },
							events: [],
						}),
				},
			} as never;

			const bus = makeCommandBusLayer({
				workflows: pingWorkflows,
			}).pipe(Layer.provideMerge(repository));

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

			const withSealer = bus.pipe(
				Layer.provideMerge(repository),
				Layer.provideMerge(access),
				Layer.provideMerge(seal),
				Layer.provideMerge(under),
				Layer.provideMerge(keys),
				Layer.provideMerge(db),
			);

			try {
				// No sealer: the graph still builds — the check runs at
				// dispatch — and the dispatch is refused for the sealed log.
				const missing = await Effect.runPromiseExit(
					Effect.gen(function* () {
						const dispatcher = yield* CommandBus<any, never>();

						return yield* dispatcher.dispatch(
							{ _tag: "Ping", id: "pat-1" } as any,
							{ actor: "dr-7" },
						);
					}).pipe(Effect.provide(withoutSealer)),
				);

				expect(missing._tag).toBe("Failure");
				expect(String((missing as any).cause ?? missing)).toContain("sealed");

				// A sealer merged beside the bus — build order aside — has
				// marked the database by dispatch time, so this dispatches.
				const sibling = await Effect.runPromiseExit(
					Effect.gen(function* () {
						const dispatcher = yield* CommandBus<any, never>();

						return yield* dispatcher.dispatch(
							{ _tag: "Ping", id: "pat-1" } as any,
							{ actor: "dr-7" },
						);
					}).pipe(Effect.provide(siblingSealed)),
				);

				expect(String((sibling as any).cause ?? sibling)).not.toContain(
					"sealed",
				);

				// A sealer wired under the bus dispatches too.
				const id = await Effect.runPromise(
					Effect.gen(function* () {
						const dispatcher = yield* CommandBus<any, never>();

						return yield* dispatcher.dispatch(
							{ _tag: "Ping", id: "pat-1" } as any,
							{ actor: "dr-7" },
						);
					}).pipe(Effect.provide(withSealer)),
				);

				expect(id).toBe("pat-1");
			} finally {
				handle.close();
			}
		});

		it("an access log that weakens the preset fails at start, naming the setting", async () => {
			const handle = open();
			const db = Layer.succeed(SqliteDatabase, handle.db);

			handle.db.exec(makeEventsTableSql());
			handle.db.exec(makeEventTagsTableSql());
			handle.db.exec(makeSnapshotsTableSql("snapshots"));
			handle.db.exec(makeSqliteTombstonesTableSql());
			handle.db.exec(makeProjectionCheckpointsTableSql());

			await Effect.runPromise(
				Effect.gen(function* () {
					yield* installSqliteSubjectKeys();
					yield* installSqliteSubjectAccess();
					yield* installSqliteErasure({
						sources: [protectedHealthConfig as any],
					});
				}).pipe(Effect.provide(db)),
			);

			const keys = layerSqliteSubjectKeys().pipe(
				Layer.provideMerge(Layer.merge(db, wrapLayer)),
			);

			const under = layerPrivacy(hipaa({ keepAtLeast: "6 years" })).pipe(
				Layer.provideMerge(keys),
			);

			// Built to weaken the preset: no required reader, no recorded
			// queries. The build fails with a finding, naming each setting.
			const weakened = layerSqliteAccessLog({
				instance: "node-a",
				requireAccess: false,
				record: { queries: false },
			}).pipe(Layer.provide(db));

			const full = weakened.pipe(
				Layer.provideMerge(under),
				Layer.provideMerge(keys),
				Layer.provideMerge(db),
			);

			try {
				const exit = await Effect.runPromiseExit(
					Effect.scoped(Layer.build(full)),
				);

				expect(exit._tag).toBe("Failure");

				const cause = String((exit as any).cause ?? exit);

				expect(cause).toContain("requireAccess");
				expect(cause).toContain("record.queries");
				expect(cause).toContain("HIPAA");
			} finally {
				handle.close();
			}
		});

		it("a per-call scrub false under gdpr() still scrubs", async () => {
			const handle = open();
			const db = Layer.succeed(SqliteDatabase, handle.db);

			handle.db.exec(makeEventsTableSql());
			handle.db.exec(makeEventTagsTableSql());
			handle.db.exec(makeSnapshotsTableSql("snapshots"));
			handle.db.exec(makeSqliteTombstonesTableSql());
			handle.db.exec(makeProjectionCheckpointsTableSql());

			await Effect.runPromise(
				Effect.gen(function* () {
					yield* installSqliteSubjectKeys();
					yield* installSqliteErasure({ sources: [protectedConfig] });
				}).pipe(Effect.provide(db)),
			);

			const keys = layerSqliteSubjectKeys().pipe(
				Layer.provideMerge(Layer.merge(db, wrapLayer)),
			);

			const under = layerPrivacy(gdpr()).pipe(Layer.provideMerge(keys));
			const full = Layer.mergeAll(under, keys, db);

			try {
				const after = await Effect.runPromise(
					Effect.gen(function* () {
						const customers = yield* makeSQLiteRepository(repositoryConfig);

						Result.getOrThrow(
							customers.save(
								"cus-1",
								0,
								[registered("cus-1", "Ada Lovelace", "ada@example.org")],
								metadata,
							),
						);

						const erasure = yield* makeSqliteErasure({
							sources: [protectedConfig],
						});

						yield* erasure.forget("cus-1", { ...forgetOptions, scrub: false });

						return JSON.stringify(handle.db.all("SELECT payload FROM events"));
					}).pipe(Effect.provide(full)),
				);

				expect(after).not.toContain("pd1.");
			} finally {
				handle.close();
			}
		});

		it("the sweeper completes a deferred gdpr request, scrubbing unless scrub is false", async () => {
			const { TestClock } = await import("effect/testing");

			for (const scrub of [true, false]) {
				const handle = open();
				const db = Layer.succeed(SqliteDatabase, handle.db);

				handle.db.exec(makeEventsTableSql());
				handle.db.exec(makeEventTagsTableSql());
				handle.db.exec(makeSnapshotsTableSql("snapshots"));
				handle.db.exec(makeSqliteTombstonesTableSql());
				handle.db.exec(makeProjectionCheckpointsTableSql());

				await Effect.runPromise(
					Effect.gen(function* () {
						yield* installSqliteSubjectKeys();
						yield* installSqliteErasure({
							sources: [protectedHealthConfig as any],
						});
					}).pipe(Effect.provide(db)),
				);

				const keys = layerSqliteSubjectKeys().pipe(
					Layer.provideMerge(Layer.merge(db, wrapLayer)),
				);

				const under = layerPrivacy(
					scrub ? gdpr() : gdpr({ scrub: false }),
				).pipe(Layer.provideMerge(keys));

				const full = Layer.mergeAll(under, keys, db, TestClock.layer());

				try {
					const out = await Effect.runPromise(
						Effect.gen(function* () {
							yield* TestClock.setTime(Date.parse("2026-01-01T00:00:00.000Z"));

							const patients = yield* makeSQLiteRepository(healthConfig as any);

							Result.getOrThrow(
								patients.save(
									"pat-1",
									0,
									[{ _tag: "HealthVisit", id: "pat-1", diagnosis: "flu" }],
									metadata,
								),
							);

							const erasure = yield* makeSqliteErasure({
								sources: [protectedHealthConfig as any],
							});

							const deferred = yield* erasure.forget("pat-1", forgetOptions);

							const early = yield* erasure.sweepRetention();

							yield* TestClock.setTime(Date.parse("2033-01-01T00:00:00.000Z"));

							const swept = yield* erasure.sweepRetention();
							const after = yield* Effect.sync(() =>
								JSON.stringify(handle.db.all("SELECT payload FROM events")),
							);

							return { deferred, early, swept, after };
						}).pipe(Effect.provide(full)),
					);

					expect(out.deferred.status).toBe("deferred");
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

		it("a preset emergency purpose is recorded", async () => {
			const handle = open();
			const db = Layer.succeed(SqliteDatabase, handle.db);

			handle.db.exec(makeEventsTableSql());
			handle.db.exec(makeEventTagsTableSql());
			handle.db.exec(makeSnapshotsTableSql("snapshots"));
			handle.db.exec(makeSqliteTombstonesTableSql());
			handle.db.exec(makeProjectionCheckpointsTableSql());

			await Effect.runPromise(
				Effect.gen(function* () {
					yield* installSqliteSubjectKeys();
					yield* installSqliteSubjectAccess();
					yield* installSqliteErasure({
						sources: [protectedHealthConfig as any],
					});
				}).pipe(Effect.provide(db)),
			);

			const keys = layerSqliteSubjectKeys().pipe(
				Layer.provideMerge(Layer.merge(db, wrapLayer)),
			);

			const under = layerPrivacy(
				hipaa({ keepAtLeast: "6 years", emergencyPurposes: ["break-glass"] }),
			).pipe(Layer.provideMerge(keys));

			const weakened = layerSqliteAccessLog({
				instance: "node-a",
			}).pipe(Layer.provide(db));

			const seal = Layer.effectDiscard(
				Effect.gen(function* () {
					yield* makeSqliteLogSealer();
				}),
			).pipe(Layer.provide(db));

			const repository = Layer.effect(
				Customers,
				makeSQLiteRepository(healthConfig as any),
			);

			const full = repository.pipe(
				Layer.provideMerge(weakened),
				Layer.provideMerge(seal),
				Layer.provideMerge(under),
				Layer.provideMerge(keys),
				Layer.provideMerge(db),
			);

			try {
				const out: any = await Effect.runPromise(
					Effect.gen(function* () {
						const patients = yield* Customers as any;

						yield* savePatient(patients, "pat-3", "flu");

						yield* withAccess(
							{ actor: "dr-7", purpose: "break-glass" },
							loadPatient(patients, "pat-3"),
						);

						return yield* accesses({ subject: "pat-3", emergency: true });
					}).pipe(Effect.provide(full)),
				);

				expect(out.map((record: any) => record.purpose)).toEqual([
					"break-glass",
				]);
				expect(out[0].emergency).toBe(true);
			} finally {
				handle.close();
			}
		});

		it("reads.keep exposes the preset minimum", async () => {
			const { pciDss } = await import("@lemol/framework/privacy");

			const handle = open();
			const db = Layer.succeed(SqliteDatabase, handle.db);

			const keys = layerSqliteSubjectKeys().pipe(
				Layer.provideMerge(Layer.merge(db, wrapLayer)),
			);

			const under = layerPrivacy(pciDss()).pipe(Layer.provideMerge(keys));
			const full = Layer.mergeAll(under, keys, db);

			const kept = await Effect.runPromise(
				Effect.flatMap(Effect.service(PrivacySettings), (settings) =>
					Effect.succeed(settings.readsKeep()),
				).pipe(Effect.provide(full)),
			);

			expect(kept).toBe("12 months");

			handle.close();
		});

		it("a dispatch with an actor passes, and without one fails with its clause", async () => {
			const { handle, full } = await setup();

			try {
				const refused = await Effect.runPromiseExit(
					Effect.gen(function* () {
						const bus = yield* Bus;

						return yield* bus.dispatch({
							_tag: "ChangeEmail",
							id: "cus-1",
							email: "a@example.org",
						} as any);
					}).pipe(Effect.provide(full)),
				);

				expect(refused._tag).toBe("Failure");

				const cause = String((refused as any).cause ?? refused);

				expect(cause).toContain("WorkflowInternalError");
				expect(cause).toContain("actor");
				expect(cause).toContain("HIPAA 45 CFR 164.312(b)");

				const passed = await Effect.runPromiseExit(
					Effect.gen(function* () {
						const bus = yield* Bus;

						return yield* bus.dispatch(
							{
								_tag: "ChangeEmail",
								id: "cus-1",
								email: "a@example.org",
							} as any,
							{ actor: "agent-7" },
						);
					}).pipe(Effect.provide(full)),
				);

				// The patient store cannot save a customer event, but it gets
				// past the actor gate: nothing about an actor refuses it.
				expect(String((passed as any).cause ?? passed)).not.toContain(
					"A dispatch without an actor",
				);
			} finally {
				handle.close();
			}
		});
	},
);
