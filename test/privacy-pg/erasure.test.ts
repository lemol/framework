import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import {
	defineProjection,
	forgottenSource,
	isSubjectForgotten,
	on,
} from "@lemol/framework/core";
import {
	layerPgQueues,
	makeCommandQueue,
	makeProcessManager,
	react,
} from "@lemol/framework/distributed-pg";
import {
	installPgEventStore,
	installSchema,
	makePgRepository,
} from "@lemol/framework/eventstore-pg";
import { installPgCommandBus } from "@lemol/framework/monolith-pg";
import { type ErasureRequest, encrypted } from "@lemol/framework/privacy";
import {
	installPgErasure,
	installPgSubjectKeys,
	layerPgSubjectKeys,
	makePgErasure,
} from "@lemol/framework/privacy-pg";
import {
	installPgSubscriptions,
	makePgProjector,
} from "@lemol/framework/utils-pg";
import {
	Deferred,
	Duration,
	Effect,
	Fiber,
	Layer,
	Result,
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
	metadata,
	registered,
} from "../support/customer";
import {
	type PgDriverName,
	type PgFixture,
	makePgFixture,
	pgAvailable,
	pgDrivers,
} from "../support/pg";
import { wrapLayer } from "../support/subject-keys-suite";

const protectedCustomer = { ...customerSource, protect: encrypted() } as const;

const emailChanged = (id: string, email: string): CustomerEvent => ({
	_tag: "EmailChanged",
	id,
	email,
});

const CUSTOMERS_SQL =
	"CREATE TABLE customers (id TEXT PRIMARY KEY, name TEXT NOT NULL, email TEXT NOT NULL)";

const sqlClient = Effect.service(SqlClient);

/**
 * A read model that copies names and emails, and deletes a subject's row at
 * the marker. `gate` holds the email change of `cus-1` after it was decoded.
 */
const makeCustomers = (name: string, gate?: Effect.Effect<void> | undefined) =>
	defineProjection({
		name,
		on: [
			on(protectedCustomer, {
				CustomerRegistered: (event) =>
					Effect.flatMap(
						sqlClient,
						(sql) =>
							sql`INSERT INTO customers (id, name, email) VALUES (${event.id}, ${event.name}, ${event.email})`,
					),
				EmailChanged: (event) =>
					Effect.flatMap(
						event.id === "cus-1" && gate !== undefined ? gate : Effect.void,
						() =>
							Effect.flatMap(
								sqlClient,
								(sql) =>
									sql`UPDATE customers SET email = ${event.email} WHERE id = ${event.id}`,
							),
					),
			}),
		],
		forget: (subject) =>
			Effect.flatMap(
				sqlClient,
				(sql) => sql`DELETE FROM customers WHERE id = ${subject}`,
			),
		reset: Effect.flatMap(sqlClient, (sql) => sql`DELETE FROM customers`),
	});

const readCustomers = Effect.flatMap(
	sqlClient,
	(sql) =>
		sql<{
			readonly id: string;
			readonly name: string;
			readonly email: string;
		}>`SELECT id, name, email FROM customers ORDER BY id`,
);

const holdsAda = (
	rows: ReadonlyArray<{ readonly name: string; readonly email: string }>,
) => rows.some((row) => row.name === "Ada" || row.email.includes("ada"));

const makeCustomerRepository = makePgRepository({
	...protectedCustomer,
	evolve: evolveCustomer,
	initial: initialCustomer,
	snapshots: { codec: CustomerState, schemaVersion: 1, every: 2 },
});

const keysLayer = (cacheFor: Duration.Input = "1 hour") =>
	layerPgSubjectKeys({ cacheFor, notifications: false }).pipe(
		Layer.provideMerge(wrapLayer),
	);

const forgetOptions = { reason: "erasure request 17", actor: "dpo-2" };

const isForgotten = (customer: Customer) =>
	customer.name === "" && customer.email === "erased@invalid.example";

const seed = Effect.gen(function* () {
	const customers = yield* makeCustomerRepository;

	yield* customers.save(
		"cus-1",
		0,
		[registered("cus-1", "Ada", "ada@example.org")],
		metadata,
	);
	yield* customers.save(
		"cus-1",
		1,
		[emailChanged("cus-1", "ada+2@example.org")],
		metadata,
	);
	yield* customers.save(
		"cus-2",
		0,
		[registered("cus-2", "Bob", "bob@example.org")],
		metadata,
	);
	yield* customers.save(
		"cus-2",
		1,
		[emailChanged("cus-2", "bob+2@example.org")],
		metadata,
	);

	// Two events each: the loads write a snapshot of each customer.
	yield* customers.load("cus-1");
	yield* customers.load("cus-2");

	return customers;
});

const snapshotIds = Effect.flatMap(sqlClient, (sql) =>
	Effect.map(
		sql<{
			readonly aggregate_id: string;
		}>`SELECT aggregate_id FROM snapshots ORDER BY aggregate_id`,
		(rows) => rows.map((row) => row.aggregate_id),
	),
);

const markerCount = (subject: string) =>
	Effect.flatMap(sqlClient, (sql) =>
		Effect.map(
			sql<{
				readonly count: string;
			}>`SELECT count(*)::text AS count FROM events WHERE aggregate_type = '$subject' AND aggregate_id = ${subject}`,
			(rows) => Number(rows[0]?.count ?? 0),
		),
	);

const install = (pg: PgFixture) =>
	pg.run(
		Effect.gen(function* () {
			yield* installPgEventStore();
			yield* installPgSubjectKeys();
			yield* installPgErasure();
			yield* installPgSubscriptions();
			yield* installPgCommandBus();
			yield* installSchema([CUSTOMERS_SQL]);
		}),
	);

describe.skipIf(!pgAvailable)("forget on Postgres", () => {
	for (const driver of pgDrivers) {
		describe(`through ${driver}`, () => {
			let pg: PgFixture;

			beforeEach(async () => {
				pg = await makePgFixture({ driver: driver as PgDriverName });
				await install(pg);
			});

			afterEach(() => pg.teardown());

			it("erases the snapshot, refuses an append and leaves another subject whole", async () => {
				const node = await pg.node(keysLayer());

				const result = await node.run(
					Effect.gen(function* () {
						const customers = yield* seed;
						const erasure = yield* makePgErasure({
							sources: [protectedCustomer],
						});

						const before = yield* snapshotIds;
						const forgotten = yield* erasure.forget("cus-1", forgetOptions);
						const after = yield* snapshotIds;

						const alice = yield* customers.load("cus-1");
						const bob = yield* customers.load("cus-2");

						const write = yield* Effect.result(
							customers.save(
								"cus-1",
								alice.version,
								[emailChanged("cus-1", "ada+3@example.org")],
								metadata,
							),
						);

						return { before, forgotten, after, alice, bob, write };
					}),
				);

				expect(result.before).toEqual(["cus-1", "cus-2"]);
				expect(result.forgotten).toMatchObject({
					subject: "cus-1",
					appended: true,
					snapshotsDeleted: 1,
				});
				expect(result.after).toEqual(["cus-2"]);
				expect(isForgotten(result.alice.state)).toBe(true);
				expect(result.alice.version).toBe(2);
				expect(result.bob.state).toMatchObject({
					name: "Bob",
					email: "bob+2@example.org",
				});
				expect(result.bob.version).toBe(2);
				expect(Result.isFailure(result.write)).toBe(true);
				expect(
					Result.isFailure(result.write) &&
						isSubjectForgotten(result.write.failure),
				).toBe(true);
			});

			it("appends one marker however often it runs, and the ledger keeps the first date", async () => {
				const node = await pg.node(keysLayer());

				const result = await node.run(
					Effect.gen(function* () {
						yield* seed;
						const erasure = yield* makePgErasure({
							sources: [protectedCustomer],
						});

						const first = yield* erasure.forget("cus-1", forgetOptions);
						const second = yield* erasure.forget("cus-1", forgetOptions);
						const markers = yield* markerCount("cus-1");
						const met = yield* erasure.erasureRequests({ status: "met" });

						return { first, second, markers, met };
					}),
				);

				expect(result.first.appended).toBe(true);
				expect(result.second).toMatchObject({
					appended: false,
					snapshotsDeleted: 0,
					forgottenAt: result.first.forgottenAt,
				});
				expect(result.markers).toBe(1);
				expect(result.met.map((entry) => entry.subject)).toEqual(["cus-1"]);
			});

			it("runs an inline projection's forget in the forgetting transaction", async () => {
				const node = await pg.node(keysLayer());
				const inline = makeCustomers("customers_inline");

				const rows = await node.run(
					Effect.gen(function* () {
						yield* seed;

						const projector = yield* makePgProjector(inline);

						yield* projector.catchUp;

						const erasure = yield* makePgErasure({
							sources: [protectedCustomer],
							projections: [inline],
						});

						yield* erasure.forget("cus-1", forgetOptions);

						// Read before any projector reaches the marker.
						return yield* readCustomers;
					}),
				);

				expect(rows.map((row) => row.id)).toEqual(["cus-2"]);
			});

			it("rolls the whole forget back when an inline projection fails", async () => {
				const node = await pg.node(keysLayer());

				const failing = defineProjection({
					name: "failing",
					on: [on(protectedCustomer, {})],
					forget: () => Effect.fail({ _tag: "Refused" } as const),
				});

				const result = await node.run(
					Effect.gen(function* () {
						const customers = yield* seed;
						const erasure = yield* makePgErasure({
							sources: [protectedCustomer],
							projections: [failing],
						});

						const forgotten = yield* Effect.result(
							erasure.forget("cus-1", forgetOptions),
						);

						const markers = yield* markerCount("cus-1");
						const snapshots = yield* snapshotIds;
						const alice = yield* customers.load("cus-1");

						return { forgotten, markers, snapshots, alice };
					}),
				);

				expect(Result.isFailure(result.forgotten)).toBe(true);
				expect(result.markers).toBe(0);
				expect(result.snapshots).toEqual(["cus-1", "cus-2"]);
				expect(result.alice.state.name).toBe("Ada");
			});

			it("leaves no value in a read model whose projector decoded the last event before the key went, and none after a rebuild", async () => {
				const node = await pg.node(keysLayer());

				const result = await node.run(
					Effect.gen(function* () {
						yield* seed;

						const reached = yield* Deferred.make<void>();
						const release = yield* Deferred.make<void>();

						const gate = Effect.flatMap(
							Deferred.succeed(reached, undefined),
							() => Deferred.await(release),
						);

						const projection = makeCustomers("customers_behind", gate);
						const projector = yield* makePgProjector(projection);

						const erasure = yield* makePgErasure({
							sources: [protectedCustomer],
						});

						// Registered, then held on the email change it already
						// decoded with the live key.
						const running = yield* Effect.forkChild(projector.catchUp);

						yield* Deferred.await(reached);
						yield* erasure.forget("cus-1", forgetOptions);
						yield* Deferred.succeed(release, undefined);
						yield* Fiber.join(running);

						// The marker may land past the page the projector held.
						yield* projector.catchUp;

						const caughtUp = yield* readCustomers;

						yield* projector.rebuild;

						const rebuilt = yield* readCustomers;

						return { caughtUp, rebuilt };
					}),
				);

				expect(holdsAda(result.caughtUp)).toBe(false);
				expect(result.caughtUp.map((row) => row.id)).toEqual(["cus-2"]);
				expect(holdsAda(result.rebuilt)).toBe(false);
				expect(result.rebuilt.map((row) => row.id)).toEqual(["cus-2"]);
			});

			it("refuses an append for the subject on every node, whatever key each holds in memory", async () => {
				const nodes = await Promise.all(
					[1, 2, 3].map(() => pg.node(keysLayer("1 hour"))),
				);

				await nodes[0]!.run(Effect.asVoid(seed));

				// Each node writes once, so each holds the key in memory.
				const versions = [2, 3, 4];

				for (const [position, node] of nodes.entries()) {
					await node.run(
						Effect.flatMap(makeCustomerRepository, (customers) =>
							customers.save(
								"cus-1",
								versions[position]!,
								[emailChanged("cus-1", `ada+${position}@example.org`)],
								metadata,
							),
						),
					);
				}

				await nodes[1]!.run(
					Effect.flatMap(
						makePgErasure({ sources: [protectedCustomer] }),
						(erasure) => erasure.forget("cus-1", forgetOptions),
					),
				);

				const writes = await Promise.all(
					nodes.map((node) =>
						node.run(
							Effect.flatMap(makeCustomerRepository, (customers) =>
								Effect.result(
									customers.save(
										"cus-1",
										5,
										[emailChanged("cus-1", "ada+late@example.org")],
										metadata,
									),
								),
							),
						),
					),
				);

				for (const write of writes) {
					expect(
						Result.isFailure(write) && isSubjectForgotten(write.failure),
					).toBe(true);
				}

				const tail = await pg.run(
					Effect.flatMap(
						sqlClient,
						(sql) =>
							sql<{ readonly aggregate_type: string }>`
							SELECT aggregate_type FROM events ORDER BY transaction_id DESC, global_seq DESC LIMIT 1
						`,
					),
				);

				expect(tail[0]?.aggregate_type).toBe("$subject");
			});

			it("tells a process manager once, which answers with one command", async () => {
				const node = await pg.node(
					keysLayer().pipe(
						Layer.provideMerge(
							Layer.orDie(layerPgQueues({ pollInterval: "20 millis" })),
						),
					),
				);

				const NotifyPartner = Schema.TaggedStruct("NotifyPartner", {
					subject: Schema.String,
				});

				const queued = await node.run(
					Effect.gen(function* () {
						const sql = yield* SqlClient;

						yield* seed;

						const queue = yield* makeCommandQueue({ commands: NotifyPartner });
						const manager = yield* makeProcessManager({
							name: "partners",
							queue,
							on: [
								react(forgottenSource, {
									SubjectForgotten: (event) => [
										{ _tag: "NotifyPartner", subject: event.subject } as const,
									],
								}),
							],
						});

						const erasure = yield* makePgErasure({
							sources: [protectedCustomer],
						});

						yield* erasure.forget("cus-1", forgetOptions);
						yield* erasure.forget("cus-1", forgetOptions);
						yield* manager.catchUp;
						yield* manager.reset();
						yield* manager.catchUp;

						return yield* sql<{
							readonly element: string;
						}>`SELECT element FROM effect_queue ORDER BY sequence`;
					}),
				);

				expect(queued).toHaveLength(1);
				expect(queued[0]?.element).toContain('"subject":"cus-1"');
			});

			it("keeps a ledger of requests: open with their age, then met", async () => {
				const node = await pg.node(keysLayer());

				const result = await node.run(
					Effect.gen(function* () {
						yield* seed;

						const erasure = yield* makePgErasure({
							sources: [protectedCustomer],
						});

						const receivedAt = new Date(Date.now() - 20 * 24 * 3600 * 1000);

						yield* erasure.requestErasure("cus-1", { receivedAt });
						yield* erasure.requestErasure("cus-2");

						// A second request keeps the first date.
						yield* erasure.requestErasure("cus-1");

						const open = yield* erasure.erasureRequests({ status: "open" });

						yield* erasure.forget("cus-1", forgetOptions);

						const stillOpen = yield* erasure.erasureRequests({
							status: "open",
						});

						const met = yield* erasure.erasureRequests({ status: "met" });

						return { receivedAt, open, stillOpen, met };
					}),
				);

				expect(result.open.map((entry) => entry.subject)).toEqual([
					"cus-1",
					"cus-2",
				]);
				expect(result.open[0]?.requestedAt).toBe(
					result.receivedAt.toISOString(),
				);
				expect(Duration.toDays(result.open[0]!.age)).toBeGreaterThanOrEqual(20);
				expect(result.stillOpen.map((entry) => entry.subject)).toEqual([
					"cus-2",
				]);
				expect(result.met).toHaveLength(1);
				expect(result.met[0]).toMatchObject({
					subject: "cus-1",
					requestedAt: result.receivedAt.toISOString(),
				});
				expect(result.met[0]?.forgottenAt).toBeDefined();
				expect(Object.keys(result.met[0]!).toSorted()).toEqual([
					"age",
					"forgottenAt",
					"requestedAt",
					"subject",
				]);
			});

			it("verifies nothing remains, and names a snapshot put back by hand", async () => {
				const node = await pg.node(keysLayer());

				const result = await node.run(
					Effect.gen(function* () {
						const sql = yield* SqlClient;
						const customers = yield* seed;

						const erasure = yield* makePgErasure({
							sources: [protectedCustomer],
						});

						const kept = yield* sql<{
							readonly payload: string;
						}>`SELECT payload::text AS payload FROM snapshots WHERE aggregate_id = 'cus-1'`;

						const before = yield* erasure.verifyForgotten("cus-1");

						yield* erasure.forget("cus-1", forgetOptions);

						// A load after the forget writes a snapshot of erased values.
						yield* customers.load("cus-1");

						const after = yield* erasure.verifyForgotten("cus-1");

						yield* sql`DELETE FROM snapshots WHERE aggregate_id = 'cus-1'`;
						yield* sql`
							INSERT INTO snapshots (aggregate_type, aggregate_id, version, schema_version, payload, created_at)
							VALUES ('Customer', 'cus-1', 2, 1, ${kept[0]!.payload}::jsonb, now())
						`;

						const putBack = yield* erasure.verifyForgotten("cus-1");

						return { before, after, putBack };
					}),
				);

				expect(result.before.remaining.map((entry) => entry.kind)).toEqual([
					"event",
					"event",
					"snapshot",
				]);
				expect(result.after.remaining).toEqual([]);
				expect(result.after.request?.forgottenAt).toBeDefined();
				expect(result.putBack.remaining).toEqual([
					{
						kind: "snapshot",
						table: "snapshots",
						aggregate: ["Customer", "cus-1"],
					},
				]);
			});

			it("names every event of a source with no protection: forgetting cannot reach them", async () => {
				const node = await pg.node(keysLayer());

				const result = await node.run(
					Effect.gen(function* () {
						const plain = yield* makePgRepository({
							...customerSource,
							evolve: evolveCustomer,
							initial: initialCustomer,
						});

						yield* plain.save(
							"cus-1",
							0,
							[registered("cus-1", "Ada", "ada@example.org")],
							metadata,
						);

						const erasure = yield* makePgErasure({
							sources: [customerSource],
						});

						yield* erasure.forget("cus-1", forgetOptions);

						return yield* erasure.verifyForgotten("cus-1");
					}),
				);

				expect(result.remaining).toEqual([
					expect.objectContaining({
						kind: "event",
						aggregate: ["Customer", "cus-1"],
					}),
				]);
			});

			it("records a subject never seen, and no key can be made for it after", async () => {
				const node = await pg.node(keysLayer());

				const result = await node.run(
					Effect.gen(function* () {
						const customers = yield* makeCustomerRepository;
						const erasure = yield* makePgErasure({
							sources: [protectedCustomer],
						});

						const forgotten = yield* erasure.forget("cus-9", forgetOptions);
						const markers = yield* markerCount("cus-9");

						const write = yield* Effect.result(
							customers.save(
								"cus-9",
								0,
								[registered("cus-9", "Eve", "eve@example.org")],
								metadata,
							),
						);

						return { forgotten, markers, write };
					}),
				);

				expect(result.forgotten.appended).toBe(true);
				expect(result.markers).toBe(1);
				expect(
					Result.isFailure(result.write) &&
						isSubjectForgotten(result.write.failure),
				).toBe(true);
			});

			it("hands each entry to onForgotten, and reapplies it after a restore brings the key back", async () => {
				const kept: Array<ErasureRequest> = [];

				const node = await pg.node(keysLayer());

				const result = await node.run(
					Effect.gen(function* () {
						const sql = yield* SqlClient;
						const customers = yield* seed;

						const erasure = yield* makePgErasure({
							sources: [protectedCustomer],
							onForgotten: (request) => Effect.sync(() => kept.push(request)),
						});

						// What a backup taken now holds.
						const keyRows = yield* sql<{
							readonly version: number;
							readonly wrapped: string;
						}>`SELECT version, encode(wrapped_key, 'hex') AS wrapped FROM subject_keys WHERE subject = 'cus-1'`;

						yield* erasure.forget("cus-1", forgetOptions);

						// The restore: the key is back, the marker and the entry gone.
						for (const row of keyRows) {
							yield* sql`
								UPDATE subject_keys SET wrapped_key = decode(${row.wrapped}, 'hex'), destroyed_at = NULL
								WHERE subject = 'cus-1' AND version = ${row.version}
							`;
						}

						yield* sql`DELETE FROM events WHERE aggregate_type = '$subject'`;
						yield* sql`DELETE FROM erasure_requests`;

						// A fresh node: nothing cached from before.
						const restored = (yield* customers.load("cus-1")).state.name;

						const reapplied = yield* erasure.reapplyErasures([...kept]);
						const markers = yield* markerCount("cus-1");
						const verified = yield* erasure.verifyForgotten("cus-1");

						return { restored, reapplied, markers, verified };
					}),
				);

				expect(kept.map((entry) => entry.subject)).toEqual(["cus-1", "cus-1"]);
				expect(result.restored).toBe("Ada");
				expect(result.reapplied).toBe(1);
				expect(result.markers).toBe(1);
				expect(result.verified.remaining).toEqual([]);
			});
		});
	}
});
