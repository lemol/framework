import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import { PrivacySettings, personal } from "@lemol/framework/core";
import { CommandBus } from "@lemol/framework/core";
import {
	installPgEventStore,
	makePgRepository,
} from "@lemol/framework/eventstore-pg";
import {
	layerPgLogSealer,
	makePgLogSealer,
} from "@lemol/framework/integrity-pg";
import { makePgCommandBusLayer } from "@lemol/framework/monolith-pg";
import {
	accesses,
	encrypted,
	gdpr,
	hipaa,
	layerPrivacy,
	withAccess,
} from "@lemol/framework/privacy";
import {
	installPgErasure,
	installPgSubjectAccess,
	installPgSubjectKeys,
	layerPgAccessLog,
	layerPgSubjectKeys,
	makePgErasure,
} from "@lemol/framework/privacy-pg";
import { Context, Effect, Layer, Schema } from "effect";
import { SqlClient } from "effect/sql/SqlClient";
import { TestClock } from "effect/testing";
import type { CustomerCommand } from "../support/access";
import {
	customerSource,
	evolveCustomer,
	initialCustomer,
	metadata,
	registered,
} from "../support/customer";
import {
	type PgFixture,
	makePgFixture,
	pgAvailable,
	pgDrivers,
} from "../support/pg";
import { wrapLayer } from "../support/subject-keys-suite";

const repositoryConfig = {
	...customerSource,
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

const Patients = Context.Service<any>("pg-erasure-access/Patients");
const Bus = CommandBus<CustomerCommand, never>();

describe.skipIf(!pgAvailable).each([...pgDrivers])(
	"pg erasure access on %s",
	(driver) => {
		let pg: PgFixture;

		beforeEach(async () => {
			pg = await makePgFixture({ driver });
			await pg.run(installPgEventStore());
			await pg.run(installPgSubjectKeys());
			await pg.run(installPgSubjectAccess());
			await pg.run(installPgErasure({ sources: [protectedConfig as any] }));
			await pg.run(
				installPgErasure({ sources: [protectedHealthConfig as any] }),
			);
		});

		afterEach(() => pg.teardown());

		const keys = layerPgSubjectKeys().pipe(Layer.provideMerge(wrapLayer));

		it("under gdpr() forget scrubs by default, and not with scrub false", async () => {
			for (const [index, scrub] of [
				[0, true],
				[1, false],
			] as const) {
				const preset = scrub ? gdpr() : gdpr({ scrub: false });
				const id = scrub ? "cus-scrub" : "cus-plain";

				const node = await pg.node(
					layerPrivacy(preset).pipe(Layer.provideMerge(keys)),
				);

				const out: any = await node.run(
					Effect.gen(function* () {
						const customers = yield* makePgRepository(repositoryConfig as any);

						yield* customers.save(
							id,
							0,
							[registered(id, "Ada Lovelace", "ada@example.org")],
							metadata,
						);

						const sql = yield* Effect.service(SqlClient);

						const before = yield* sql<{
							readonly payload: string;
						}>`SELECT payload::text AS payload FROM events WHERE aggregate_id = ${id}`;

						const erasure = yield* makePgErasure({
							sources: [repositoryConfig as any],
						});

						const outcome = yield* erasure.forget(id, forgetOptions);
						const verified = yield* erasure.verifyForgotten(id);

						const after = yield* sql<{
							readonly payload: string;
						}>`SELECT payload::text AS payload FROM events WHERE aggregate_id = ${id}`;

						return {
							before: JSON.stringify(before),
							outcome,
							verified,
							after: JSON.stringify(after),
						};
					}),
				);

				expect(out.outcome.status).toBe("forgotten");
				expect(out.verified.remaining).toEqual([]);
				expect(out.before).toContain("pd1.");

				if (scrub) {
					expect(out.after).not.toContain("pd1.");
				} else {
					expect(out.after).toContain("pd1.");
				}

				await pg.closeNodes();

				void index;
			}
		});

		it("a per-call scrub false under gdpr() still scrubs", async () => {
			const node = await pg.node(
				layerPrivacy(gdpr()).pipe(Layer.provideMerge(keys)),
			);

			const out: any = await node.run(
				Effect.gen(function* () {
					const customers = yield* makePgRepository(repositoryConfig as any);

					yield* customers.save(
						"cus-percall",
						0,
						[registered("cus-percall", "Ada Lovelace", "ada@example.org")],
						metadata,
					);

					const erasure = yield* makePgErasure({
						sources: [protectedConfig as any],
					});

					const outcome = yield* erasure.forget("cus-percall", {
						...forgetOptions,
						scrub: false,
					});

					const sql = yield* Effect.service(SqlClient);

					const after = yield* sql<{
						readonly payload: string;
					}>`SELECT payload::text AS payload FROM events WHERE aggregate_id = ${"cus-percall"}`;

					return { outcome, after: JSON.stringify(after) };
				}),
			);

			expect(out.outcome.status).toBe("forgotten");
			expect(out.after).not.toContain("pd1.");

			await pg.closeNodes();
		});

		it("a deferred per-call scrub false is swept clean under gdpr(), and kept under scrub false", async () => {
			for (const scrub of [true, false]) {
				const preset = scrub ? gdpr() : gdpr({ scrub: false });
				const id = scrub ? "pat-9a" : "pat-9b";

				const under = layerPrivacy(preset).pipe(Layer.provideMerge(keys));

				const full = Layer.mergeAll(under, keys, TestClock.layer());

				const node = await pg.node(full);

				const out: any = await node.run(
					Effect.gen(function* () {
						yield* TestClock.setTime(Date.parse("2026-01-01T00:00:00.000Z"));

						const patients = yield* makePgRepository(healthConfig as any);

						yield* patients.save(
							id,
							0,
							[{ _tag: "HealthVisit", id: id, diagnosis: "flu" }],
							metadata,
						);

						const erasure = yield* makePgErasure({
							sources: [protectedHealthConfig as any],
						});

						const deferred = yield* erasure.forget(id, {
							...forgetOptions,
							scrub: false,
						});

						const sql = yield* Effect.service(SqlClient);

						const ledger = yield* sql<{
							readonly scrub: boolean;
						}>`SELECT scrub FROM erasure_requests WHERE subject = ${id}`;

						const recorded = (yield* erasure.erasureRequests()).find(
							(entry) => entry.subject === id,
						);

						const early = yield* erasure.sweepRetention();

						yield* TestClock.setTime(Date.parse("2033-01-01T00:00:00.000Z"));

						const swept = yield* erasure.sweepRetention();

						const after = yield* sql<{
							readonly payload: string;
						}>`SELECT payload::text AS payload FROM events WHERE aggregate_id = ${id}`;

						return {
							deferred,
							ledger: ledger[0]?.scrub,
							recorded: recorded?.scrub,
							early,
							swept,
							after: JSON.stringify(after),
						};
					}),
				);

				expect(out.deferred.status).toBe("deferred");

				// The ledger holds the effective scrub, not the per-call opt-out.
				expect(out.ledger).toBe(scrub);
				expect(out.recorded).toBe(scrub ? true : undefined);
				expect(out.early).toEqual([]);
				expect(out.swept.length).toBeGreaterThan(0);

				if (scrub) {
					expect(out.after).not.toContain("pd1.");
				} else {
					expect(out.after).toContain("pd1.");
				}

				await pg.closeNodes();
			}
		});

		it("under hipaa refuses outside withAccess, records inside, defers forget and seals", async () => {
			const under = layerPrivacy(hipaa({ keepAtLeast: "6 years" })).pipe(
				Layer.provideMerge(keys),
			);

			const access = layerPgAccessLog({ instance: "node-a" });

			const repository = Layer.effect(
				Patients,
				makePgRepository(healthConfig as any),
			);

			const full = repository.pipe(
				Layer.provideMerge(access),
				Layer.provideMerge(under),
				Layer.provideMerge(keys),
			);

			const node = await pg.node(full);

			const out: any = await node.run(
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

					const erasure = yield* makePgErasure({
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

					yield* makePgLogSealer();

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
				}),
			);

			expect(out.refused._tag).toBe("AccessNotDeclared");
			expect(out.chart.state).toBe("flu");
			expect(
				out.records.map((record: any) => [record.actor, record.purpose]),
			).toEqual([["dr-7", "treatment"]]);
			expect(out.outcome.status).toBe("deferred");
			expect(String((out.corrected as { message: string }).message)).toContain(
				"new event",
			);
			expect(out.missing._tag).toBe("Failure");
			expect(out.present._tag).toBe("Success");

			await pg.closeNodes();
		});

		it("under hipaa refuses a dispatch without an actor", async () => {
			const repository = Layer.effect(
				Patients,
				makePgRepository(healthConfig as any),
			);

			// A workflow that succeeds, so a dispatch that passes the
			// preset's gates resolves to its aggregate id.
			const pingWorkflows = {
				Ping: {
					model: { repositoryService: Patients },
					runner: (command: { readonly id: string }) =>
						Effect.succeed({
							aggregate: { id: command.id, version: 0 },
							events: [],
						}),
				},
			} as never;

			const bus = makePgCommandBusLayer({
				workflows: pingWorkflows,
			}).pipe(Layer.provideMerge(repository));

			const sealed = bus.pipe(
				Layer.provideMerge(repository),
				Layer.provideMerge(layerPgAccessLog({ instance: "node-a" })),
				Layer.provideMerge(layerPgLogSealer()),
				Layer.provideMerge(
					layerPrivacy(hipaa({ keepAtLeast: "6 years" })).pipe(
						Layer.provideMerge(keys),
					),
				),
				Layer.provideMerge(keys),
			);

			const node = await pg.node(sealed);

			const refused = await node.run(
				Effect.gen(function* () {
					const dispatcher = yield* Bus;

					return yield* dispatcher.dispatch({
						_tag: "Ping",
						id: "pat-1",
					} as any);
				}).pipe(Effect.exit),
			);

			expect(refused._tag).toBe("Failure");
			expect(String((refused as any).cause ?? refused)).toContain(
				"WorkflowInternalError",
			);
			expect(String((refused as any).cause ?? refused)).toContain("actor");
			expect(String((refused as any).cause ?? refused)).toContain(
				"HIPAA 45 CFR 164.312(b)",
			);

			// With an actor the dispatch passes the preset's gates and
			// resolves to the aggregate id.
			const id = await node.run(
				Effect.gen(function* () {
					const dispatcher = yield* Bus;

					return yield* dispatcher.dispatch(
						{ _tag: "Ping", id: "pat-1" } as any,
						{ actor: "dr-7" },
					);
				}),
			);

			expect(id).toBe("pat-1");

			await pg.closeNodes();
		});

		it("under hipaa refuses a pg dispatch without a sealer, in any build order", async () => {
			const repository = Layer.effect(
				Patients,
				makePgRepository(healthConfig as any),
			);

			const pingWorkflows = {
				Ping: {
					model: { repositoryService: Patients },
					runner: (command: { readonly id: string }) =>
						Effect.succeed({
							aggregate: { id: command.id, version: 0 },
							events: [],
						}),
				},
			} as never;

			const bus = makePgCommandBusLayer({
				workflows: pingWorkflows,
			}).pipe(Layer.provideMerge(repository));

			const privacy = layerPrivacy(hipaa({ keepAtLeast: "6 years" })).pipe(
				Layer.provideMerge(keys),
			);

			const withoutSealer = bus.pipe(
				Layer.provideMerge(repository),
				Layer.provideMerge(layerPgAccessLog({ instance: "node-a" })),
				Layer.provideMerge(privacy),
				Layer.provideMerge(keys),
			);

			// The sealer beside the bus, not under it: build order aside, it
			// has marked the database by the time the first command runs.
			const siblingSealed = Layer.merge(bus, layerPgLogSealer()).pipe(
				Layer.provideMerge(repository),
				Layer.provideMerge(layerPgAccessLog({ instance: "node-a" })),
				Layer.provideMerge(privacy),
				Layer.provideMerge(keys),
			);

			const bare = await pg.node(withoutSealer);

			const missing = await bare.run(
				Effect.gen(function* () {
					const dispatcher = yield* Bus;

					return yield* dispatcher.dispatch(
						{ _tag: "Ping", id: "pat-1" } as any,
						{ actor: "dr-7" },
					);
				}).pipe(Effect.exit),
			);

			expect(missing._tag).toBe("Failure");
			expect(String((missing as any).cause ?? missing)).toContain("sealed");

			const sibling = await pg.node(siblingSealed);

			const id = await sibling.run(
				Effect.gen(function* () {
					const dispatcher = yield* Bus;

					return yield* dispatcher.dispatch(
						{ _tag: "Ping", id: "pat-1" } as any,
						{ actor: "dr-7" },
					);
				}),
			);

			expect(id).toBe("pat-1");

			await pg.closeNodes();
		});
	},
);
