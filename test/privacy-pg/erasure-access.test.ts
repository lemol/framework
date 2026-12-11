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
import { type CustomerCommand, customerWorkflows } from "../support/access";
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
							sources: [protectedConfig as any],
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

			const bus = makePgCommandBusLayer({
				workflows: customerWorkflows(Patients as never),
			}).pipe(Layer.provideMerge(repository));

			const node = await pg.node(
				bus.pipe(
					Layer.provideMerge(repository),
					Layer.provideMerge(layerPgAccessLog({ instance: "node-a" })),
					Layer.provideMerge(layerPgLogSealer()),
					Layer.provideMerge(
						layerPrivacy(hipaa({ keepAtLeast: "6 years" })).pipe(
							Layer.provideMerge(keys),
						),
					),
					Layer.provideMerge(keys),
				),
			);

			const exit = await node.run(
				Effect.gen(function* () {
					const dispatcher = yield* Bus;

					return yield* dispatcher.dispatch({
						_tag: "ChangeEmail",
						id: "cus-1",
						email: "a@example.org",
					} as any);
				}).pipe(Effect.exit),
			);

			expect(exit._tag).toBe("Failure");
			expect(String((exit as any).cause ?? exit)).toContain("actor");

			await pg.closeNodes();
		});
	},
);
