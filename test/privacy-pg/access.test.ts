import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import { defineProjection, on } from "@lemol/framework/core";
import {
	layerPgQueues,
	makeCommandQueue,
	makeProcessManager,
	react,
} from "@lemol/framework/distributed-pg";
import {
	type PgRepository,
	installPgEventStore,
	installSchema,
	makePgEventSubjectsTableSql,
	makePgRepository,
} from "@lemol/framework/eventstore-pg";
import {
	PgCommandBus,
	installPgCommandBus,
	makePgCommandBusLayer,
} from "@lemol/framework/monolith-pg";
import {
	type AccessLogOptions,
	SubjectKeys,
	accesses,
	encrypted,
	recordAccess,
	withAccess,
} from "@lemol/framework/privacy";
import {
	installPgSubjectAccess,
	installPgSubjectKeys,
	layerPgAccessLog,
	layerPgSubjectKeys,
	makePgSubjectIndex,
} from "@lemol/framework/privacy-pg";
import {
	installPgSubscriptions,
	makePgProjector,
} from "@lemol/framework/utils-pg";
import { Context, Effect, Layer, Result } from "effect";
import { SqlClient } from "effect/sql/SqlClient";
import {
	ChangeEmail,
	type CustomerCommand,
	customerWorkflows,
	withoutIdAndAt,
} from "../support/access";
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
import {
	type PgFixture,
	makePgFixture,
	pgAvailable,
	pgDrivers,
} from "../support/pg";
import { wrapLayer } from "../support/subject-keys-suite";

const source = { ...customerSource, protect: encrypted() } as const;

type Customers = PgRepository<string, Customer, CustomerEvent>;

const Customers = Context.Service<Customers>("AccessCustomers");

const customersLive = Layer.effect(
	Customers,
	makePgRepository({
		...source,
		evolve: evolveCustomer,
		initial: initialCustomer,
	}),
);

const Bus = PgCommandBus<CustomerCommand, never>();

const emails = defineProjection({
	name: "emails",
	on: [on(source, { EmailChanged: () => Effect.void })],
	// Keeps nothing of a subject.
	forget: "nothing to do",
});

const clinician = { actor: "dr-7", purpose: "treatment" } as const;
const clerk = { actor: "clerk-2", purpose: "payment" } as const;

describe.skipIf(!pgAvailable).each([...pgDrivers])(
	"reads of protected data on Postgres through %s",
	(driver) => {
		let pg: PgFixture;

		// A fixture per test: the access table refuses to be emptied.
		beforeEach(async () => {
			pg = await makePgFixture({ driver });
			await pg.run(installPgEventStore());
			await pg.run(installPgCommandBus());
			await pg.run(installPgSubscriptions());
			await pg.run(installSchema(makePgEventSubjectsTableSql()));
			await pg.run(installPgSubjectKeys());
			await pg.run(installPgSubjectAccess());
		});

		afterEach(() => pg.teardown());

		const node = (options: AccessLogOptions = {}) =>
			pg.node(
				makePgCommandBusLayer({
					workflows: customerWorkflows(Customers),
				}).pipe(
					Layer.provideMerge(customersLive),
					Layer.provideMerge(
						layerPgAccessLog({ instance: "node-a", ...options }),
					),
					Layer.provideMerge(layerPgSubjectKeys()),
					Layer.provideMerge(wrapLayer),
					Layer.provideMerge(Layer.orDie(layerPgQueues())),
				),
			);

		const seed = Effect.gen(function* () {
			const customers = yield* Customers;

			yield* customers.save(
				"cus-1",
				0,
				[registered("cus-1", "Ada Lovelace", "ada@example.org")],
				metadata,
			);
			yield* customers.save(
				"cus-2",
				0,
				[
					registered("cus-2", "Bob", "bob@example.org"),
					{
						_tag: "CustomerReferred",
						id: "cus-2",
						referrerId: "cus-1",
						note: "met at the conference",
						referrerName: "Ada Lovelace",
						comment: "say hello",
					},
				],
				metadata,
			);
		});

		const load = (id: string) =>
			Effect.flatMap(Effect.service(Customers), (customers) =>
				customers.load(id),
			);

		it("records a load inside withAccess once per call, with its actor and purpose", async () => {
			const app = await node();

			const out = await app.run(
				Effect.gen(function* () {
					yield* seed;

					const chart = yield* withAccess(
						clinician,
						Effect.gen(function* () {
							const first = yield* load("cus-1");

							yield* load("cus-1");

							return first;
						}),
					);

					yield* withAccess(clerk, load("cus-1"));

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
			]);
			expect(Number.isNaN(Date.parse(out.records[0]!.at))).toBe(false);
			expect(out.records[0]!.at).toBe(
				new Date(out.records[0]!.at).toISOString(),
			);
		});

		it("records a read with no reader with no actor, and requires none by default", async () => {
			const app = await node();

			const records = await app.run(
				Effect.gen(function* () {
					yield* seed;
					yield* load("cus-1");

					return yield* accesses({ subject: "cus-1" });
				}),
			);

			expect(withoutIdAndAt(records)).toEqual([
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

		it("records a load from a snapshot and its tail once", async () => {
			const app = await node();

			const records = await app.run(
				Effect.gen(function* () {
					yield* seed;

					const snapshotting = yield* makePgRepository({
						...source,
						evolve: evolveCustomer,
						initial: initialCustomer,
						snapshots: { codec: CustomerState, schemaVersion: 1, every: 1 },
					});

					// Writes the snapshot, with the subject's fields sealed in it.
					yield* withAccess(clinician, snapshotting.load("cus-1"));
					yield* snapshotting.save(
						"cus-1",
						1,
						[{ _tag: "EmailChanged", id: "cus-1", email: "ada@new.example" }],
						metadata,
					);

					// Opens cus-1 in the snapshot and again in the event after it.
					yield* snapshotting.load("cus-1");

					return yield* accesses({ subject: "cus-1" });
				}),
			);

			expect(records.map((record) => record.actor)).toEqual(["dr-7", null]);
		});

		it("records nothing for a dispatch or a projector by default", async () => {
			const app = await node();

			const records = await app.run(
				Effect.gen(function* () {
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
					yield* bus.dispatch({
						_tag: "ChangeEmail",
						id: "cus-1",
						email: "ada@newer.example",
					});

					const projector = yield* makePgProjector(emails);

					yield* projector.rebuild;

					return yield* accesses({});
				}),
			);

			expect(records).toEqual([]);
		});

		it("records a dispatch and a projector when turned on", async () => {
			const app = await node({
				record: { dispatches: true, projectors: true },
			});

			const records = await app.run(
				Effect.gen(function* () {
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

					const projector = yield* makePgProjector(emails);

					yield* projector.rebuild;

					return yield* accesses({ subject: "cus-1" });
				}),
			);

			expect(
				withoutIdAndAt(records).map((record) => [
					record.kind,
					record.actor,
					record.what,
				]),
			).toEqual([
				["dispatch", "dr-7", { aggregate: ["Customer", "cus-1"] }],
				["projector", null, { aggregate: ["Customer", "cus-1"] }],
			]);
		});

		it("records nothing for a process manager by default, and its reads when turned on", async () => {
			// Each run follows the log from its start, under a name of its own.
			const exercise = (name: string) =>
				Effect.gen(function* () {
					const queue = yield* makeCommandQueue({ commands: ChangeEmail });
					const manager = yield* makeProcessManager({
						name,
						queue,
						on: [
							react<CustomerEvent, CustomerCommand>(source, {
								CustomerRegistered: () => [],
							}),
						],
					});

					yield* manager.catchUp;

					return yield* accesses({});
				});

			const quiet = await node();

			await quiet.run(seed);

			expect(await quiet.run(exercise("quiet"))).toEqual([]);

			const recording = await node({ record: { processManagers: true } });
			const records = await recording.run(exercise("recording"));

			expect(
				records.map((record) => [record.kind, record.subject, record.what]),
			).toEqual([
				["process-manager", "cus-1", { aggregate: ["Customer", "cus-1"] }],
				["process-manager", "cus-2", { aggregate: ["Customer", "cus-2"] }],
			]);
		});

		it("refuses a read outside withAccess when access is required, and hands back nothing", async () => {
			const app = await node({ requireAccess: true });

			const out = await app.run(
				Effect.gen(function* () {
					yield* seed;

					const index = yield* makePgSubjectIndex({ sources: [source] });

					return {
						load: yield* Effect.result(load("cus-1")),
						subjectEvents: yield* Effect.result(index.subjectEvents("cus-1")),
						recorded: yield* Effect.result(
							recordAccess("cus-1", { what: { readModel: "customers" } }),
						),
						allowed: yield* withAccess(clinician, load("cus-1")),
						records: yield* accesses({}),
					};
				}),
			);

			const refusals: ReadonlyArray<Result.Result<unknown, { _tag: string }>> =
				[out.load, out.subjectEvents, out.recorded];

			for (const refused of refusals) {
				expect(Result.isFailure(refused)).toBe(true);
				expect(
					Result.isFailure(refused) ? refused.failure._tag : undefined,
				).toBe("AccessNotDeclared");
			}

			expect(out.allowed.state.name).toBe("Ada Lovelace");
			expect(out.records.map((record) => record.actor)).toEqual(["dr-7"]);
		});

		it("records an emergency read whatever else is turned off, and lists it for review", async () => {
			const app = await node({
				emergencyPurposes: ["emergency"],
				record: { queries: false },
			});

			const out = await app.run(
				Effect.gen(function* () {
					yield* seed;

					const bus = yield* Bus;

					yield* withAccess(clinician, load("cus-1"));
					yield* withAccess(
						{ actor: "dr-9", purpose: "emergency" },
						load("cus-1"),
					);
					yield* withAccess(
						{ actor: "dr-9", purpose: "emergency" },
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
				withoutIdAndAt(out.emergency).map((record) => [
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

		it("lists for a subject the reads of other people's aggregates that hold their data", async () => {
			const app = await node();

			const out = await app.run(
				Effect.gen(function* () {
					yield* seed;
					yield* withAccess(clinician, load("cus-2"));

					return {
						ada: yield* accesses({ subject: "cus-1" }),
						bob: yield* accesses({ subject: "cus-2" }),
					};
				}),
			);

			expect(
				out.ada.map((record) => [record.subject, record.actor, record.what]),
			).toEqual([["cus-1", "dr-7", { aggregate: ["Customer", "cus-2"] }]]);
			expect(
				out.bob.map((record) => [record.subject, record.actor, record.what]),
			).toEqual([["cus-2", "dr-7", { aggregate: ["Customer", "cus-2"] }]]);
		});

		it("records an export, a read model read through recordAccess, and filters by actor, purpose and time", async () => {
			const app = await node();

			const out = await app.run(
				Effect.gen(function* () {
					yield* seed;

					const index = yield* makePgSubjectIndex({ sources: [source] });
					const before = new Date();

					yield* withAccess(
						{ actor: "dpo-1", purpose: "access-request" },
						index.exportSubject("cus-1"),
					);
					yield* withAccess(
						clerk,
						recordAccess("cus-1", { what: { readModel: "invoices" } }),
					);
					yield* withAccess(clinician, load("cus-1"));

					const after = new Date(Date.now() + 1000);

					return {
						exported: yield* accesses({ subject: "cus-1", actor: "dpo-1" }),
						billing: yield* accesses({ purpose: ["payment", "operations"] }),
						disclosures: yield* accesses({
							subject: "cus-1",
							purpose: ["access-request", "treatment"],
							from: before,
							to: after,
						}),
						later: yield* accesses({ subject: "cus-1", from: after }),
						earlier: yield* accesses({ subject: "cus-1", to: before }),
					};
				}),
			);

			expect(
				out.exported.map((record) => [record.subject, record.what]),
			).toEqual([["cus-1", { export: "cus-1" }]]);
			expect(
				out.billing.map((record) => [
					record.subject,
					record.actor,
					record.what,
				]),
			).toEqual([["cus-1", "clerk-2", { readModel: "invoices" }]]);
			expect(out.disclosures.map((record) => record.actor)).toEqual([
				"dpo-1",
				"dr-7",
			]);
			expect(out.later).toEqual([]);
			expect(out.earlier).toEqual([]);
		});

		it("keeps the record when the subject is forgotten, and refuses to change it", async () => {
			const app = await node();

			const out = await app.run(
				Effect.gen(function* () {
					yield* seed;
					yield* withAccess(clinician, load("cus-1"));

					const keys = yield* SubjectKeys;

					yield* keys.destroy("cus-1");

					// Its fields now read erased: nothing is opened, nothing recorded.
					yield* withAccess(clerk, load("cus-1"));

					const sql = yield* SqlClient;

					return {
						records: yield* accesses({ subject: "cus-1" }),
						update: yield* Effect.result(
							sql.unsafe("UPDATE subject_access SET actor = 'someone'"),
						),
						truncate: yield* Effect.result(
							sql.unsafe("TRUNCATE subject_access"),
						),
						remove: yield* Effect.result(
							sql.unsafe("DELETE FROM subject_access"),
						),
						after: yield* accesses({ subject: "cus-1" }),
					};
				}),
			);

			expect(out.records.map((record) => record.actor)).toEqual(["dr-7"]);
			expect(Result.isFailure(out.update)).toBe(true);
			expect(Result.isFailure(out.remove)).toBe(true);
			expect(Result.isFailure(out.truncate)).toBe(true);
			expect(out.after).toEqual(out.records);
		});
	},
);
