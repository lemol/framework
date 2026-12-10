import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import {
	type AggregateModel,
	decideWorkflow,
	defineProjection,
	isProcessingRestricted,
	isSubjectForgotten,
	on,
} from "@lemol/framework/core";
import {
	layerPgQueues,
	makeCommandQueue,
} from "@lemol/framework/distributed-pg";
import {
	type PgRepository,
	installPgEventStore,
	installSchema,
	makePgRepository,
} from "@lemol/framework/eventstore-pg";
import {
	PgCommandBus,
	installPgCommandBus,
	makePgCommandBusLayer,
} from "@lemol/framework/monolith-pg";
import { type SubjectKeys, encrypted } from "@lemol/framework/privacy";
import {
	installPgErasure,
	installPgSubjectKeys,
	layerPgSubjectKeys,
	makePgErasure,
	makePgSubjectIndex,
} from "@lemol/framework/privacy-pg";
import {
	installPgSubscriptions,
	makePgProjector,
} from "@lemol/framework/utils-pg";
import {
	Context,
	Effect,
	Fiber,
	Layer,
	Result,
	Schedule,
	Schema,
} from "effect";
import { SqlClient } from "effect/sql/SqlClient";
import {
	type Customer,
	type CustomerEvent,
	CustomerState,
	customerSource,
	evolveCustomer,
	initialCustomer,
	registered,
} from "../support/customer";
import { eventually } from "../support/eventually";
import {
	type PgDriverName,
	type PgFixture,
	makePgFixture,
	pgAvailable,
	pgDrivers,
} from "../support/pg";
import { wrapLayer } from "../support/subject-keys-suite";

const RegisterCustomer = Schema.TaggedStruct("RegisterCustomer", {
	id: Schema.String,
	name: Schema.String,
	email: Schema.String,
});

const SendOffer = Schema.TaggedStruct("SendOffer", {
	id: Schema.String,
	email: Schema.String,
});

const CorrectEmail = Schema.TaggedStruct("CorrectEmail", {
	id: Schema.String,
	email: Schema.String,
});

const CustomerCommand = Schema.Union([
	RegisterCustomer,
	SendOffer,
	CorrectEmail,
]);

type CustomerCommand = Schema.Schema.Type<typeof CustomerCommand>;

type CustomerError =
	| { readonly _tag: "AlreadyRegistered"; readonly id: string }
	| { readonly _tag: "NotFound"; readonly id: string };

const decideCustomer = (
	state: Customer,
	command: CustomerCommand,
): Result.Result<ReadonlyArray<CustomerEvent>, CustomerError> => {
	if (command._tag === "RegisterCustomer") {
		return state.active
			? Result.fail({ _tag: "AlreadyRegistered", id: state.id })
			: Result.succeed([registered(command.id, command.name, command.email)]);
	}

	return state.active
		? Result.succeed([
				{ _tag: "EmailChanged", id: command.id, email: command.email },
			])
		: Result.fail({ _tag: "NotFound", id: state.id });
};

const protectedCustomer = { ...customerSource, protect: encrypted() } as const;

const customerWithSnapshots = {
	...protectedCustomer,
	snapshots: { codec: CustomerState, schemaVersion: 1, every: 2 },
} as const;

type CustomerRepository = PgRepository<string, Customer, CustomerEvent>;

const CustomerRepository = Context.Service<CustomerRepository>(
	"test/restriction/CustomerRepository",
);

const CustomerRepositoryLive = Layer.effect(
	CustomerRepository,
	makePgRepository({
		...customerWithSnapshots,
		evolve: evolveCustomer,
		initial: initialCustomer,
	}),
);

const model: AggregateModel<
	string,
	Customer,
	CustomerEvent,
	CustomerError,
	CustomerCommand,
	CustomerRepository
> = {
	commands: CustomerCommand,
	events: protectedCustomer.events,
	evolve: evolveCustomer,
	decide: decideCustomer,
	repositoryService: CustomerRepository,
};

const workflows = {
	RegisterCustomer: decideWorkflow(
		model,
		RegisterCustomer,
		(command) => command.id,
	),
	SendOffer: decideWorkflow(model, SendOffer, (command) => command.id),
	CorrectEmail: decideWorkflow(model, CorrectEmail, (command) => command.id),
};

const Bus = PgCommandBus<CustomerCommand, CustomerError>();

const sqlClient = Effect.service(SqlClient);

const makeDirectory = (table: string) =>
	defineProjection({
		name: table,
		on: [
			on(protectedCustomer, {
				CustomerRegistered: (event) =>
					Effect.flatMap(
						sqlClient,
						(sql) =>
							sql`INSERT INTO ${sql(table)} (id, email, restricted) VALUES (${event.id}, ${event.email}, FALSE)`,
					),
				EmailChanged: (event) =>
					Effect.flatMap(
						sqlClient,
						(sql) =>
							sql`UPDATE ${sql(table)} SET email = ${event.email} WHERE id = ${event.id}`,
					),
			}),
		],
		forget: (subject) =>
			Effect.flatMap(
				sqlClient,
				(sql) => sql`DELETE FROM ${sql(table)} WHERE id = ${subject}`,
			),
		restrict: (subject) =>
			Effect.flatMap(
				sqlClient,
				(sql) =>
					sql`UPDATE ${sql(table)} SET restricted = TRUE WHERE id = ${subject}`,
			),
		liftRestriction: (subject) =>
			Effect.flatMap(
				sqlClient,
				(sql) =>
					sql`UPDATE ${sql(table)} SET restricted = FALSE WHERE id = ${subject}`,
			),
		reset: Effect.flatMap(sqlClient, (sql) => sql`TRUNCATE ${sql(table)}`),
		export: (subject) =>
			Effect.flatMap(
				sqlClient,
				(sql) =>
					sql<{
						readonly id: string;
						readonly email: string;
						readonly restricted: boolean;
					}>`SELECT id, email, restricted FROM ${sql(table)} WHERE id = ${subject}`,
			),
	});

const makeNodeLayer = (
	db: Layer.Layer<SqlClient>,
	inline: ReturnType<typeof makeDirectory>,
) =>
	makePgCommandBusLayer<
		CustomerCommand,
		CustomerError,
		CustomerRepository | SubjectKeys
	>({
		workflows,
		projections: [inline],
		allowWhenRestricted: ["CorrectEmail"],
	}).pipe(
		Layer.provideMerge(CustomerRepositoryLive),
		Layer.provideMerge(
			layerPgSubjectKeys({ cacheFor: "30 seconds" }).pipe(
				Layer.provideMerge(wrapLayer),
			),
		),
		Layer.provideMerge(db),
	);

describe.skipIf(!pgAvailable)("subject restriction on Postgres", () => {
	for (const driver of pgDrivers as ReadonlyArray<PgDriverName>) {
		describe(`driver: ${driver}`, () => {
			let fixture: PgFixture;

			beforeEach(async () => {
				fixture = await makePgFixture({ driver });
				await Effect.runPromise(
					Effect.gen(function* () {
						yield* installPgEventStore();
						yield* installPgCommandBus();
						yield* installPgSubscriptions();
						yield* installPgSubjectKeys();
						yield* installPgErasure({ sources: [customerWithSnapshots] });
						yield* installSchema([
							`CREATE TABLE IF NOT EXISTS inline_dir (id TEXT PRIMARY KEY, email TEXT NOT NULL, restricted BOOLEAN NOT NULL DEFAULT FALSE)`,
							`CREATE TABLE IF NOT EXISTS async_dir (id TEXT PRIMARY KEY, email TEXT NOT NULL, restricted BOOLEAN NOT NULL DEFAULT FALSE)`,
						]);
					}).pipe(Effect.provide(fixture.layer)),
				);
			});

			afterEach(async () => {
				await fixture.teardown();
			});

			it("refuses a restricted subject's command on three nodes, runs allowed and other subjects, lifts, and stays idempotent", async () => {
				const inlineDir = makeDirectory("inline_dir");

				await Effect.runPromise(
					Effect.scoped(
						Effect.gen(function* () {
							const node1 = yield* Layer.build(
								makeNodeLayer(fixture.layer, inlineDir),
							);

							const node2 = yield* Layer.build(
								makeNodeLayer(fixture.layer, inlineDir),
							);

							const node3 = yield* Layer.build(
								makeNodeLayer(fixture.layer, inlineDir),
							);

							const bus1 = Context.get(node1, Bus);
							const bus2 = Context.get(node2, Bus);
							const bus3 = Context.get(node3, Bus);

							// Register two customers and warm key caches across all three nodes.
							yield* bus1.dispatch({
								_tag: "RegisterCustomer",
								id: "cus-1",
								name: "Alice",
								email: "alice@example.com",
							});
							yield* bus2.dispatch({
								_tag: "RegisterCustomer",
								id: "cus-2",
								name: "Bob",
								email: "bob@example.com",
							});
							yield* bus3.dispatch({
								_tag: "SendOffer",
								id: "cus-1",
								email: "alice+warm@example.com",
							});

							const erasure = yield* makePgErasure({
								sources: [customerWithSnapshots],
								projections: [inlineDir],
							}).pipe(Effect.provide(node1));

							expect(yield* erasure.subjectStatus("cus-1")).toBe("active");

							// Restrict twice: only one marker is appended.
							const first = yield* erasure
								.restrict("cus-1", {
									reason: "accuracy contested",
									actor: "dpo-2",
								})
								.pipe(Effect.provide(node1));

							const second = yield* erasure
								.restrict("cus-1", {
									reason: "accuracy contested again",
									actor: "dpo-2",
								})
								.pipe(Effect.provide(node2));

							expect(first.appended).toBe(true);
							expect(second.appended).toBe(false);
							expect(second.restrictedAt).toBe(first.restrictedAt);
							expect(yield* erasure.subjectStatus("cus-1")).toBe("restricted");

							// All three nodes refuse a disallowed command with ProcessingRestricted.
							for (const bus of [bus1, bus2, bus3]) {
								const refused = yield* Effect.result(
									bus.dispatch({
										_tag: "SendOffer",
										id: "cus-1",
										email: "alice+offer@example.com",
									}),
								);

								expect(Result.isFailure(refused)).toBe(true);

								if (Result.isFailure(refused)) {
									expect(isProcessingRestricted(refused.failure)).toBe(true);

									if (isProcessingRestricted(refused.failure)) {
										expect(refused.failure.subject).toBe("cus-1");
									}
								}
							}

							// An allowed command still runs on a restricted subject.
							yield* bus2.dispatch({
								_tag: "CorrectEmail",
								id: "cus-1",
								email: "alice+corrected@example.com",
							});

							// Another subject's disallowed command still runs.
							yield* bus3.dispatch({
								_tag: "SendOffer",
								id: "cus-2",
								email: "bob+offer@example.com",
							});

							// Lifting restores dispatch; lifting twice appends one marker.
							const lifted1 = yield* erasure
								.liftRestriction("cus-1", {
									reason: "corrected",
									actor: "dpo-2",
								})
								.pipe(Effect.provide(node1));

							const lifted2 = yield* erasure
								.liftRestriction("cus-1", {
									reason: "corrected again",
									actor: "dpo-2",
								})
								.pipe(Effect.provide(node1));

							expect(lifted1.appended).toBe(true);
							expect(lifted2.appended).toBe(false);
							expect(yield* erasure.subjectStatus("cus-1")).toBe("active");

							yield* bus3.dispatch({
								_tag: "SendOffer",
								id: "cus-1",
								email: "alice+restored@example.com",
							});

							const sql = Context.get(node1, SqlClient);

							const markers = yield* sql<{
								readonly version: number;
								readonly event_type: string;
							}>`
								SELECT version, event_type FROM events
								WHERE aggregate_type = '$subject' AND aggregate_id = 'cus-1'
								ORDER BY version
							`;

							expect(
								markers.map((row) => [Number(row.version), row.event_type]),
							).toEqual([
								[1, "SubjectRestricted"],
								[2, "SubjectRestrictionLifted"],
							]);
						}),
					),
				);
			});

			it("flags a read model at the marker, clears it when lifted, rebuilds the same, and supports exportSubject and forget while restricted", async () => {
				const inlineDir = makeDirectory("inline_dir");
				const asyncDir = makeDirectory("async_dir");

				await Effect.runPromise(
					Effect.scoped(
						Effect.gen(function* () {
							const bus = yield* Effect.service(Bus);
							const sql = yield* SqlClient;
							const projector = yield* makePgProjector(asyncDir);

							const erasure = yield* makePgErasure({
								sources: [customerWithSnapshots],
								projections: [inlineDir],
							});

							const index = yield* makePgSubjectIndex({
								sources: [customerWithSnapshots],
								projections: [inlineDir],
							});

							yield* bus.dispatch({
								_tag: "RegisterCustomer",
								id: "cus-1",
								name: "Alice",
								email: "alice@example.com",
							});

							yield* projector.catchUp;

							const readRow = (table: string) =>
								sql<{
									readonly id: string;
									readonly email: string;
									readonly restricted: boolean;
								}>`SELECT id, email, restricted FROM ${sql(table)} WHERE id = 'cus-1'`;

							expect((yield* readRow("inline_dir"))[0]?.restricted).toBe(false);
							expect((yield* readRow("async_dir"))[0]?.restricted).toBe(false);

							yield* erasure.restrict("cus-1", {
								reason: "accuracy contested",
								actor: "dpo-2",
							});

							// Inline read model is flagged in the same transaction.
							expect((yield* readRow("inline_dir"))[0]?.restricted).toBe(true);

							// Behind-a-checkpoint read model is flagged at the marker.
							yield* projector.catchUp;
							expect((yield* readRow("async_dir"))[0]?.restricted).toBe(true);

							// Rebuild gives the same restricted flag.
							yield* projector.rebuild;
							expect((yield* readRow("async_dir"))[0]?.restricted).toBe(true);

							// exportSubject works on a restricted subject.
							const exported = yield* index.exportSubject("cus-1");

							expect(exported.events.length).toBe(1);
							expect(exported.events[0]?.data).toMatchObject({
								name: "Alice",
								email: "alice@example.com",
							});

							// Lift clears the flag, and rebuild gives the same.
							yield* erasure.liftRestriction("cus-1", {
								reason: "corrected",
								actor: "dpo-2",
							});

							expect((yield* readRow("inline_dir"))[0]?.restricted).toBe(false);
							yield* projector.catchUp;
							expect((yield* readRow("async_dir"))[0]?.restricted).toBe(false);
							yield* projector.rebuild;
							expect((yield* readRow("async_dir"))[0]?.restricted).toBe(false);

							// Restrict again, then forget while restricted.
							yield* erasure.restrict("cus-1", {
								reason: "dispute reopened",
								actor: "dpo-2",
							});
							expect(yield* erasure.subjectStatus("cus-1")).toBe("restricted");

							const forgotten = yield* erasure.forget("cus-1", {
								reason: "erasure request",
								actor: "dpo-2",
							});

							expect(forgotten.appended).toBe(true);
							expect(yield* erasure.subjectStatus("cus-1")).toBe("forgotten");

							// Restricting a forgotten subject fails with SubjectForgotten.
							const restrictForgotten = yield* Effect.result(
								erasure.restrict("cus-1", { reason: "too late", actor: "dpo" }),
							);

							expect(Result.isFailure(restrictForgotten)).toBe(true);

							if (Result.isFailure(restrictForgotten)) {
								expect(isSubjectForgotten(restrictForgotten.failure)).toBe(
									true,
								);
							}
						}).pipe(Effect.provide(makeNodeLayer(fixture.layer, inlineDir))),
					),
				);
			});

			it("rejects queued commands of a restricted subject and runs allowed ones", async () => {
				const inlineDir = makeDirectory("inline_dir");

				const layer = makeNodeLayer(fixture.layer, inlineDir).pipe(
					Layer.provideMerge(
						layerPgQueues({ pollInterval: "20 millis" }).pipe(
							Layer.provide(fixture.layer),
						),
					),
				);

				await Effect.runPromise(
					Effect.scoped(
						Effect.gen(function* () {
							const bus = yield* Effect.service(Bus);
							const erasure = yield* makePgErasure({
								sources: [customerWithSnapshots],
								projections: [inlineDir],
							});

							yield* bus.dispatch({
								_tag: "RegisterCustomer",
								id: "cus-1",
								name: "Alice",
								email: "alice@example.com",
							});

							yield* erasure.restrict("cus-1", {
								reason: "accuracy contested",
								actor: "dpo-2",
							});

							const queue = yield* makeCommandQueue({
								name: "customer_commands",
								commands: CustomerCommand,
								retrySchedule: Schedule.spaced("10 millis"),
							});

							const rejected: Array<{
								readonly tag: string;
								readonly errorTag: string;
							}> = [];

							const worker = yield* Effect.forkScoped(
								queue.work(bus, {
									onRejected: (command, error) =>
										Effect.sync(() => {
											rejected.push({
												tag: command._tag,
												errorTag: (error as { readonly _tag: string })._tag,
											});
										}),
								}),
							);

							yield* queue.enqueue({
								_tag: "SendOffer",
								id: "cus-1",
								email: "alice+offer@example.com",
							});
							yield* queue.enqueue({
								_tag: "CorrectEmail",
								id: "cus-1",
								email: "alice+fixed@example.com",
							});

							const repo = yield* Effect.service(CustomerRepository);

							yield* eventually(
								Effect.gen(function* () {
									const loaded = yield* repo.load("cus-1");

									return (
										rejected.length === 1 &&
										loaded.state.email === "alice+fixed@example.com"
									);
								}),
								(done) => done,
							);

							yield* Fiber.interrupt(worker);

							expect(rejected).toEqual([
								{ tag: "SendOffer", errorTag: "ProcessingRestricted" },
							]);
						}).pipe(Effect.provide(layer)),
					),
				);
			});
		});
	}
});
