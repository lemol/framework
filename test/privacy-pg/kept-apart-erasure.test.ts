import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import { isSubjectForgotten } from "@lemol/framework/core";
import { makeOutbox } from "@lemol/framework/distributed-pg";
import { layerPgQueues } from "@lemol/framework/distributed-pg";
import {
	installPgEventStore,
	makePgRepository,
} from "@lemol/framework/eventstore-pg";
import {
	keptApart,
	layerMemorySubjectKeyStore,
	layerSubjectKeys,
} from "@lemol/framework/privacy";
import {
	installPgErasure,
	installPgKeptValues,
	layerPgKeptValues,
	makePgErasure,
	makePgSubjectIndex,
} from "@lemol/framework/privacy-pg";
import { installPgSubscriptions } from "@lemol/framework/utils-pg";
import { Effect, Fiber, Layer, Result, Schema } from "effect";
import { SqlClient } from "effect/sql/SqlClient";
import {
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

const keptSource = { ...customerSource, protect: keptApart() } as const;

const customerConfig = {
	...keptSource,
	snapshots: { codec: CustomerState, schemaVersion: 1, every: 2 },
} as const;

const makeCustomerRepository = makePgRepository({
	...customerConfig,
	evolve: evolveCustomer,
	initial: initialCustomer,
});

const emailChanged = (id: string, email: string): CustomerEvent => ({
	_tag: "EmailChanged",
	id,
	email,
});

const forgetOptions = { reason: "erasure request", actor: "dpo" };

describe.skipIf(!pgAvailable).each([...pgDrivers])(
	"forget a kept-apart subject on Postgres through %s",
	(driver) => {
		let pg: PgFixture;

		beforeEach(async () => {
			pg = await makePgFixture({ driver });
			await pg.run(installPgEventStore());
			await pg.run(installPgKeptValues());
			await pg.run(installPgErasure({ sources: [customerConfig] }));
			await pg.run(installPgSubscriptions());
		});

		afterEach(() => pg.teardown());

		const valuesNode = () => pg.node(layerPgKeptValues());

		const seed = Effect.gen(function* () {
			const customers = yield* makeCustomerRepository;

			yield* customers.save(
				"cus-1",
				0,
				[registered("cus-1", "Alice", "alice@example.com")],
				metadata,
			);
			yield* customers.save(
				"cus-1",
				1,
				[emailChanged("cus-1", "alice+2@example.com")],
				metadata,
			);
			yield* customers.save(
				"cus-2",
				0,
				[registered("cus-2", "Bob", "bob@example.com")],
				metadata,
			);

			// Two events: the load writes a snapshot of cus-1.
			yield* customers.load("cus-1");
			yield* customers.load("cus-2");
		});

		it("deletes the subject's rows, loads erased, refuses appends, and leaves the other subject", async () => {
			const node = await valuesNode();

			const out = await node.run(
				Effect.gen(function* () {
					yield* seed;

					const sql = yield* SqlClient;
					const erasure = yield* makePgErasure({
						sources: [customerConfig],
					});

					const before = yield* sql<{ readonly subject: string }>`
						SELECT DISTINCT subject FROM personal_values ORDER BY subject
					`;

					const verifiedBefore = yield* erasure.verifyForgotten("cus-1");

					const forgotten = yield* erasure.forget("cus-1", forgetOptions);

					const after = yield* sql<{ readonly subject: string }>`
						SELECT DISTINCT subject FROM personal_values ORDER BY subject
					`;

					const customers = yield* makeCustomerRepository;
					const alice = yield* customers.load("cus-1");
					const bob = yield* customers.load("cus-2");

					const write = yield* Effect.result(
						customers.save(
							"cus-1",
							alice.version,
							[emailChanged("cus-1", "alice+3@example.com")],
							metadata,
						),
					);

					// A snapshot written afterwards reads as erased.
					const resnapshot = yield* customers.load("cus-1");

					const verified = yield* erasure.verifyForgotten("cus-1");

					return {
						before: before.map((row) => row.subject),
						verifiedBefore: verifiedBefore.remaining.length,
						forgotten,
						after: after.map((row) => row.subject),
						alice: alice.state,
						bob: bob.state,
						writeForgotten:
							Result.isFailure(write) && isSubjectForgotten(write.failure),
						resnapshot: resnapshot.state,
						verified: verified.remaining,
					};
				}),
			);

			expect(out.before).toContain("cus-1");
			expect(out.before).toContain("cus-2");
			expect(out.verifiedBefore).toBeGreaterThan(0);
			expect(out.forgotten.subject).toBe("cus-1");
			expect(out.forgotten.appended).toBe(true);
			expect(out.after).not.toContain("cus-1");
			expect(out.after).toContain("cus-2");
			expect(out.alice).toMatchObject({
				name: "",
				email: "erased@invalid.example",
			});
			expect(out.bob).toMatchObject({
				name: "Bob",
				email: "bob@example.com",
			});
			expect(out.writeForgotten).toBe(true);
			expect(out.resnapshot).toMatchObject({
				name: "",
				email: "erased@invalid.example",
			});
			expect(out.verified).toEqual([]);
		});

		it("refuses a racing append, or erases it with the rest", async () => {
			const node = await valuesNode();

			const out = await node.run(
				Effect.gen(function* () {
					yield* seed;

					const erasure = yield* makePgErasure({
						sources: [customerConfig],
					});

					const customers = yield* makeCustomerRepository;

					const appending = yield* Effect.forkChild(
						Effect.result(
							customers.save(
								"cus-1",
								2,
								[emailChanged("cus-1", "alice+race@example.com")],
								metadata,
							),
						),
					);

					const forgetting = yield* Effect.forkChild(
						erasure.forget("cus-1", forgetOptions),
					);

					const write = yield* Fiber.join(appending);
					const forgotten = yield* Fiber.join(forgetting);
					const alice = yield* customers.load("cus-1");
					const verified = yield* erasure.verifyForgotten("cus-1");

					return {
						writeForgotten:
							Result.isFailure(write) && isSubjectForgotten(write.failure),
						forgotten: forgotten.appended,
						alice: alice.state,
						verified: verified.remaining,
					};
				}),
			);

			// Either the append lost and is refused, or it won and its rows
			// went with the rest: the load reads erased either way.
			expect(out.alice).toMatchObject({
				name: "",
				email: "erased@invalid.example",
			});
			expect(out.verified).toEqual([]);

			if (!out.writeForgotten) {
				// The append committed before the marker: it is erased too.
				expect(out.forgotten).toBe(true);
			}
		});

		it("reports a values row left for a forgotten subject", async () => {
			const node = await valuesNode();

			const out = await node.run(
				Effect.gen(function* () {
					yield* seed;

					const sql = yield* SqlClient;
					const erasure = yield* makePgErasure({
						sources: [customerConfig],
					});

					yield* erasure.forget("cus-1", forgetOptions);

					const empty = yield* erasure.verifyForgotten("cus-1");

					// Put one row back by hand.
					yield* sql`
						INSERT INTO personal_values (owner, subject, aggregate_type, aggregate_id, fields)
						VALUES ('put-back', 'cus-1', 'Customer', 'cus-1', '{"x": {"value": "Alice", "category": "name", "path": "name", "label": "name"}}'::jsonb)
					`;

					const putBack = yield* erasure.verifyForgotten("cus-1");

					return {
						empty: empty.remaining,
						putBack: putBack.remaining,
					};
				}),
			);

			expect(out.empty).toEqual([]);
			expect(out.putBack.length).toBeGreaterThan(0);
			expect(out.putBack[0]?.kind).toBe("event");
		});

		it("lets a restricted and lifted subject append and snapshot under keptApart", async () => {
			const node = await valuesNode();

			const out = await node.run(
				Effect.gen(function* () {
					yield* seed;

					const customers = yield* makeCustomerRepository;
					const erasure = yield* makePgErasure({
						sources: [customerConfig],
					});

					const restricted = yield* erasure.restrict("cus-1", {
						reason: "accuracy contested",
						actor: "dpo",
					});

					// Restriction holds commands, not writes: the subject
					// still appends, and its snapshot still reads back.
					yield* customers.save(
						"cus-1",
						2,
						[emailChanged("cus-1", "alice+3@example.com")],
						metadata,
					);
					yield* customers.save(
						"cus-1",
						3,
						[emailChanged("cus-1", "alice+4@example.com")],
						metadata,
					);

					const loaded = yield* customers.load("cus-1");

					const lifted = yield* erasure.liftRestriction("cus-1", {
						reason: "verified",
						actor: "dpo",
					});

					yield* customers.save(
						"cus-1",
						loaded.version,
						[emailChanged("cus-1", "alice+5@example.com")],
						metadata,
					);

					const after = yield* customers.load("cus-1");

					return {
						restricted,
						lifted,
						loaded: loaded.state,
						after: after.state,
					};
				}),
			);

			expect(out.restricted.appended).toBe(true);
			expect(out.lifted.appended).toBe(true);
			expect(out.loaded).toMatchObject({
				name: "Alice",
				email: "alice+4@example.com",
			});
			expect(out.after).toMatchObject({
				name: "Alice",
				email: "alice+5@example.com",
			});
		});

		it("restricts, lifts and reports status without subject keys", async () => {
			const node = await valuesNode();

			const out = await node.run(
				Effect.gen(function* () {
					yield* seed;

					const erasure = yield* makePgErasure({
						sources: [customerConfig],
					});

					const before = yield* erasure.subjectStatus("cus-1");

					const restricted = yield* erasure.restrict("cus-1", {
						reason: "accuracy contested",
						actor: "dpo",
					});

					const during = yield* erasure.subjectStatus("cus-1");

					const lifted = yield* erasure.liftRestriction("cus-1", {
						reason: "verified",
						actor: "dpo",
					});

					const active = yield* erasure.subjectStatus("cus-1");

					yield* erasure.forget("cus-1", forgetOptions);
					const after = yield* erasure.subjectStatus("cus-1");

					const late = yield* Effect.result(
						erasure.restrict("cus-1", {
							reason: "too late",
							actor: "dpo",
						}),
					);

					return {
						before,
						restricted,
						during,
						lifted,
						active,
						after,
						lateForgotten:
							Result.isFailure(late) && isSubjectForgotten(late.failure),
					};
				}),
			);

			expect(out.before).toBe("active");
			expect(out.restricted.appended).toBe(true);
			expect(out.during).toBe("restricted");
			expect(out.lifted.appended).toBe(true);
			expect(out.active).toBe("active");
			expect(out.after).toBe("forgotten");
			expect(out.lateForgotten).toBe(true);
		});

		it("needs no subject keys, and refuses to be made without kept values", async () => {
			const node = await valuesNode();

			const out = await node.run(
				Effect.gen(function* () {
					// No SubjectKeys in context: a kept-apart erasure still works.
					const erasure = yield* makePgErasure({
						sources: [customerConfig],
					});

					yield* seed;
					const forgotten = yield* erasure.forget("cus-1", forgetOptions);
					const verified = yield* erasure.verifyForgotten("cus-1");

					return { forgotten, verified: verified.remaining };
				}),
			);

			expect(out.forgotten.subject).toBe("cus-1");
			expect(out.verified).toEqual([]);

			// Without KeptValues the erasure cannot be made.
			const bare = await pg.node(Layer.empty);
			const made = await bare.run(
				Effect.result(
					makePgErasure({ sources: [customerConfig] }) as Effect.Effect<
						unknown,
						unknown,
						SqlClient
					>,
				),
			);

			expect(Result.isFailure(made)).toBe(true);

			await bare.dispose();
		});

		it("keeps an event saved from a queued command's data apart and erases it", async () => {
			const node = await pg.node(
				layerPgKeptValues().pipe(
					Layer.provideMerge(
						Layer.orDie(layerPgQueues({ pollInterval: "20 millis" })),
					),
				),
			);

			const Register = Schema.Struct({
				id: Schema.String,
				name: Schema.String,
				email: Schema.String,
			});

			const registrations = makeOutbox({
				name: "registrations",
				schema: Register,
			});

			const out = await node.run(
				Effect.gen(function* () {
					const sql = yield* SqlClient;
					const outbox = yield* registrations;
					const customers = yield* makeCustomerRepository;
					const erasure = yield* makePgErasure({
						sources: [customerConfig],
					});

					const command = {
						id: "cus-9",
						name: "Carol",
						email: "carol@example.com",
					};

					// No worker runs here: the command waits in the queue,
					// which holds it in plaintext as under encryption, while
					// its data is saved as an event through the kept-apart
					// repository.
					const queued = yield* outbox.publish(command);

					const storedCommand = yield* sql<{ readonly element: string }>`
						SELECT element FROM effect_queue WHERE queue_name = 'registrations' ORDER BY sequence
					`;

					yield* customers.save(
						command.id,
						0,
						[registered(command.id, command.name, command.email)],
						metadata,
					);

					const stored = yield* sql<{ readonly payload: string }>`
						SELECT payload::text AS payload FROM events
						WHERE aggregate_type = 'Customer' AND aggregate_id = 'cus-9'
						ORDER BY version LIMIT 1
					`;

					yield* erasure.forget("cus-9", forgetOptions);

					const erased = yield* customers.load("cus-9");
					const verified = yield* erasure.verifyForgotten("cus-9");

					return {
						queued,
						storedCommand: storedCommand[0]?.element ?? "",
						stored: stored[0]?.payload ?? "",
						erased: erased.state,
						verified: verified.remaining,
					};
				}),
			);

			expect(out.queued).toBeDefined();
			expect(out.storedCommand).toContain("Carol");
			expect(out.stored).not.toContain("Carol");
			expect(out.stored).toContain("pv1.KEPT.");
			expect(out.erased).toMatchObject({
				name: "",
				email: "erased@invalid.example",
			});
			expect(out.verified).toEqual([]);
		});

		it("reads the subject index and the export under keptApart", async () => {
			// The index types still ask for SubjectKeys; kept-apart never
			// consults them, so an in-memory store satisfies the type.
			const { wrapLayer } = await import("../support/subject-keys-suite");

			const node = await pg.node(
				layerPgKeptValues().pipe(
					Layer.provideMerge(
						layerSubjectKeys().pipe(
							Layer.provideMerge(layerMemorySubjectKeyStore()),
							Layer.provideMerge(wrapLayer),
						),
					),
				),
			);

			const out = await node.run(
				Effect.gen(function* () {
					yield* seed;

					const index = yield* makePgSubjectIndex({
						sources: [keptSource],
					});

					const events = yield* index.subjectEvents("cus-1");
					const aggregates = yield* index.aggregatesOf("cus-1");
					const exported = yield* index.exportSubject("cus-1");

					const erasure = yield* makePgErasure({
						sources: [customerConfig],
					});

					yield* erasure.forget("cus-1", forgetOptions);

					const after = yield* index.subjectEvents("cus-1");

					return {
						events: events.map((event) => event.type),
						erased: events.flatMap((event) => event.erased),
						aggregates,
						exportedEvents: exported.events.length,
						afterErased: after.flatMap((event) => event.erased),
					};
				}),
			);

			expect(out.events).toContain("CustomerRegistered");
			expect(out.aggregates).toContainEqual(["Customer", "cus-1"]);
			expect(out.exportedEvents).toBeGreaterThan(0);
			// After forget the index still reads, with erased values reported.
			expect(out.afterErased.length).toBeGreaterThan(0);
		});
	},
);
