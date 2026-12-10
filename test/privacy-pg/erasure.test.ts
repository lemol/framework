import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import { createHash } from "node:crypto";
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
	makePgTaggedEventStore,
} from "@lemol/framework/eventstore-pg";
import { installPgCommandBus } from "@lemol/framework/monolith-pg";
import {
	type ErasureRequest,
	SubjectKeyStore,
	encrypted,
} from "@lemol/framework/privacy";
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
	Cause,
	Deferred,
	Duration,
	Effect,
	Exit,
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
	CustomerEventUndeclaredCodec,
	CustomerEventV2Codec,
	CustomerState,
	customerSource,
	customerUpcastersV2,
	evolveCustomer,
	initialCustomer,
	metadata,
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
import { makeTelemetry } from "../support/telemetry";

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

/** The source as the erasure is given it: with its snapshots' codec. */
const customerConfig = {
	...protectedCustomer,
	snapshots: { codec: CustomerState, schemaVersion: 1, every: 2 },
} as const;

const makeCustomerRepository = makePgRepository({
	...customerConfig,
	evolve: evolveCustomer,
	initial: initialCustomer,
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
			yield* installPgErasure({ sources: [customerConfig] });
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
							sources: [customerConfig],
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
							sources: [customerConfig],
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
							sources: [customerConfig],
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
							sources: [customerConfig],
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
							sources: [customerConfig],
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
						makePgErasure({ sources: [customerConfig] }),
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
							sources: [customerConfig],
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
							sources: [customerConfig],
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
					status: "done",
					requestedAt: result.receivedAt.toISOString(),
				});
				expect(result.met[0]?.forgottenAt).toBeDefined();
				expect(Object.keys(result.met[0]!).toSorted()).toEqual([
					"age",
					"deferredUntil",
					"forgottenAt",
					"requestedAt",
					"status",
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
							sources: [customerConfig],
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
							VALUES ('Customer', 'cus-1', 2, 1, ${kept[0]!.payload}::text::jsonb, now())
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
						reason: "sealed",
					},
				]);
			});

			it("refuses to be made over a source with declared fields and no protection", async () => {
				const node = await pg.node(keysLayer());

				const made = await node.run(
					Effect.result(makePgErasure({ sources: [customerSource] })),
				);

				expect(Result.isFailure(made)).toBe(true);
				expect(Result.isFailure(made) && made.failure.message).toMatch(
					/Customer declares personal fields and is not protected/,
				);
			});

			it("logs one warning at start for a source with declared fields and no retention rule", async () => {
				const node = await pg.node(keysLayer());

				const rule = {
					after: "7 years",
					from: "last-event",
					then: "forget-subject",
				} as const;

				const unretained = makeTelemetry();

				await node.run(
					makePgErasure({ sources: [customerConfig] }).pipe(
						Effect.provide(unretained.layer),
					),
				);

				const unretainedWarnings = unretained.logs.filter(
					(log) => log.level === "Warn",
				);

				expect(unretainedWarnings).toHaveLength(1);
				expect(unretainedWarnings[0]?.message).toBe(
					"Customer declares personal fields and has no retention rule",
				);

				const retained = makeTelemetry();

				await node.run(
					makePgErasure({
						sources: [{ ...customerConfig, retention: rule }],
					}).pipe(Effect.provide(retained.layer)),
				);

				expect(
					retained.logs.filter((log) => log.level === "Warn"),
				).toHaveLength(0);

				const byCategory = makeTelemetry();

				await node.run(
					makePgErasure({
						sources: [customerConfig],
						retention: {
							name: rule,
							contact: rule,
							identifier: rule,
							"free-text": rule,
						},
					}).pipe(Effect.provide(byCategory.layer)),
				);

				expect(
					byCategory.logs.filter((log) => log.level === "Warn"),
				).toHaveLength(0);
			});

			it("refuses a malformed retention rule at start as a typed DataError", async () => {
				const node = await pg.node(keysLayer());

				const badCategory = await node.run(
					Effect.result(
						makePgErasure({
							sources: [customerConfig],
							retention: {
								name: {
									after: "7 centuries" as "7 years",
									from: "event",
									then: "archive",
								},
							},
						}),
					),
				);

				expect(Result.isFailure(badCategory)).toBe(true);
				expect(Result.isFailure(badCategory) && badCategory.failure._tag).toBe(
					"StorageError",
				);
				expect(
					Result.isFailure(badCategory) && badCategory.failure.message,
				).toMatch(/invalid retention rule/);

				const badSource = await node.run(
					Effect.result(
						makePgErasure({
							sources: [
								{
									...customerConfig,
									retention: {
										after: "1 year",
										from: "event",
										then: "tombstone" as "archive",
									},
								},
							],
						}),
					),
				);

				expect(Result.isFailure(badSource)).toBe(true);
				expect(Result.isFailure(badSource) && badSource.failure._tag).toBe(
					"StorageError",
				);
				expect(
					Result.isFailure(badSource) && badSource.failure.message,
				).toMatch(/invalid retention rule/);
			});

			it("names an event written in the clear before its source was protected, and a readable snapshot put back", async () => {
				const node = await pg.node(keysLayer());

				const result = await node.run(
					Effect.gen(function* () {
						const sql = yield* SqlClient;

						yield* seed;

						// Written before the source was protected: in the clear.
						const plain = yield* makePgRepository({
							...customerSource,
							evolve: evolveCustomer,
							initial: initialCustomer,
						});

						yield* plain.save(
							"cus-3",
							0,
							[registered("cus-3", "Cy", "cy@example.org")],
							metadata,
						);

						const customers = yield* makeCustomerRepository;

						yield* customers.save(
							"cus-3",
							1,
							[emailChanged("cus-3", "cy+2@example.org")],
							metadata,
						);

						const erasure = yield* makePgErasure({
							sources: [customerConfig],
						});

						yield* erasure.forget("cus-3", forgetOptions);
						yield* erasure.forget("cus-1", forgetOptions);

						const legacy = yield* erasure.verifyForgotten("cus-3");

						const [key] = yield* sql<{
							readonly key_id: string;
						}>`SELECT key_id FROM subject_keys WHERE subject = 'cus-1'`;

						// In the clear, and a name that only looks sealed.
						yield* sql`
							INSERT INTO snapshots (aggregate_type, aggregate_id, version, schema_version, payload, created_at)
							VALUES ('Customer', 'cus-1', 2, 1, ${JSON.stringify({
								id: "cus-1",
								name: "Ada",
								email: "ada@example.org",
								active: true,
							})}::text::jsonb, now())
						`;

						const readable = yield* erasure.verifyForgotten("cus-1");

						yield* sql`
							UPDATE snapshots SET payload = ${JSON.stringify({
								id: "cus-1",
								name: `Ada pd1.A256GCM.${key!.key_id}.1.`,
								email: "erased@invalid.example",
								active: true,
							})}::text::jsonb WHERE aggregate_id = 'cus-1'
						`;

						const lookalike = yield* erasure.verifyForgotten("cus-1");

						return { legacy, readable, lookalike };
					}),
				);

				expect(result.legacy.remaining).toEqual([
					expect.objectContaining({
						kind: "event",
						aggregate: ["Customer", "cus-3"],
						reason: "readable",
					}),
				]);
				expect(result.readable.remaining).toEqual([
					{
						kind: "snapshot",
						table: "snapshots",
						aggregate: ["Customer", "cus-1"],
						reason: "readable",
					},
				]);
				expect(result.lookalike.remaining).toEqual([
					expect.objectContaining({ kind: "snapshot", reason: "readable" }),
				]);
			});

			it("indexes a log written before its index, and forgets what it finds there", async () => {
				const node = await pg.node(keysLayer());

				const result = await node.run(
					Effect.gen(function* () {
						const sql = yield* SqlClient;

						// An old store: no index, no coverage.
						yield* sql`DROP TABLE events_subjects, events_subjects_coverage`;

						const customers = yield* seed;

						yield* customers.save(
							"cus-2",
							2,
							[
								{
									_tag: "CustomerReferred",
									id: "cus-2",
									referrerId: "cus-1",
									note: "met at a fair",
									referrerName: "Ada",
									comment: "",
								},
							],
							metadata,
						);

						const erasure = yield* makePgErasure({
							sources: [customerConfig],
						});

						const before = yield* Effect.result(
							erasure.forget("cus-1", forgetOptions),
						);

						const markersBefore = yield* markerCount("cus-1");

						yield* installPgErasure({ sources: [customerConfig] });

						const indexed = yield* sql<{
							readonly aggregate_id: string;
							readonly subject: string;
							readonly paths: string;
						}>`
							SELECT e.aggregate_id, x.subject, x.paths::text AS paths
							FROM events_subjects x JOIN events e ON e.event_id = x.event_id
							WHERE x.subject = 'cus-1' ORDER BY e.global_seq
						`;

						const forgotten = yield* erasure.forget("cus-1", forgetOptions);
						const snapshots = yield* snapshotIds;
						const verified = yield* erasure.verifyForgotten("cus-1");

						// Run again, it changes nothing.
						yield* installPgErasure({ sources: [customerConfig] });

						return {
							before,
							markersBefore,
							indexed,
							forgotten,
							snapshots,
							verified,
						};
					}),
				);

				expect(Result.isFailure(result.before)).toBe(true);
				expect(
					Result.isFailure(result.before) && result.before.failure.message,
				).toMatch(/not known to cover the log/);
				expect(result.markersBefore).toBe(0);
				expect(
					result.indexed.map((row) => [
						row.aggregate_id,
						JSON.parse(row.paths) as unknown,
					]),
				).toEqual([
					["cus-1", ["name", "email", "since"]],
					["cus-1", ["email"]],
					["cus-2", ["referrerName"]],
				]);
				// Both aggregates the index names lose their snapshot.
				expect(result.forgotten.snapshotsDeleted).toBe(2);
				expect(result.snapshots).toEqual([]);
				expect(result.verified.remaining).toEqual([]);
			});

			it("refuses to forget over a source the index was not swept for, until it is", async () => {
				const node = await pg.node(keysLayer());

				const result = await node.run(
					Effect.gen(function* () {
						const sql = yield* SqlClient;

						yield* sql`DROP TABLE events_subjects, events_subjects_coverage`;
						yield* seed;

						// Installed, but with the customer left out.
						yield* installPgErasure({ sources: [] });

						const erasure = yield* makePgErasure({
							sources: [customerConfig],
						});

						const before = yield* Effect.result(
							erasure.forget("cus-1", forgetOptions),
						);

						const verifiedBefore = yield* Effect.result(
							erasure.verifyForgotten("cus-1"),
						);

						yield* installPgErasure({ sources: [customerConfig] });

						const forgotten = yield* erasure.forget("cus-1", forgetOptions);

						return {
							before,
							verifiedBefore,
							markers: yield* markerCount("cus-1"),
							forgotten,
							snapshots: yield* snapshotIds,
							verified: yield* erasure.verifyForgotten("cus-1"),
						};
					}),
				);

				expect(
					Result.isFailure(result.before) && result.before.failure.message,
				).toMatch(/not known to cover the log for Customer/);
				expect(
					Result.isFailure(result.verifiedBefore) &&
						result.verifiedBefore.failure.message,
				).toMatch(/not known to cover the log for Customer/);
				expect(result.markers).toBe(1);
				expect(result.forgotten.snapshotsDeleted).toBe(1);
				expect(result.snapshots).toEqual(["cus-2"]);
				expect(result.verified.remaining).toEqual([]);
			});

			it("sweeps a source again when its declarations change, reading old events through its upcasters", async () => {
				const node = await pg.node(keysLayer());

				const customerConfigV2 = {
					...customerConfig,
					events: CustomerEventV2Codec,
					schemaVersion: 2,
					upcasters: customerUpcastersV2,
				} as const;

				const result = await node.run(
					Effect.gen(function* () {
						const sql = yield* SqlClient;

						yield* seed;

						const erasure = yield* makePgErasure({
							sources: [customerConfigV2],
						});

						// Covered under version 1's declarations, not these.
						const before = yield* Effect.result(
							erasure.forget("cus-1", forgetOptions),
						);

						const unreadable = yield* Effect.result(
							installPgErasure({
								sources: [{ ...customerConfigV2, upcasters: {} }],
							}),
						);

						yield* installPgErasure({ sources: [customerConfigV2] });

						const indexed = yield* sql<{ readonly paths: string }>`
							SELECT x.paths::text AS paths
							FROM events_subjects x JOIN events e ON e.event_id = x.event_id
							WHERE x.subject = 'cus-1' ORDER BY e.global_seq
						`;

						const forgotten = yield* erasure.forget("cus-1", forgetOptions);
						const verified = yield* erasure.verifyForgotten("cus-1");

						// A version-1 event put back by hand, in the clear: the
						// next install indexes it through the upcaster, and the
						// evidence reads it the same way.
						const eventId = crypto.randomUUID();

						yield* sql`
							INSERT INTO events (event_id, aggregate_type, aggregate_id, version, event_type, schema_version, payload, metadata, occurred_at)
							VALUES (${eventId}::uuid, 'Customer', 'cus-1', 3, 'EmailChanged', 1,
								${JSON.stringify({ _tag: "EmailChanged", id: "cus-1", email: "ada@example.org" })}::text::jsonb,
								'{}'::jsonb, now())
						`;

						yield* installPgErasure({ sources: [customerConfigV2] });

						return {
							before,
							unreadable,
							indexed: indexed.map((row) => JSON.parse(row.paths) as unknown),
							forgotten,
							verified,
							putBack: yield* erasure.verifyForgotten("cus-1"),
							eventId,
						};
					}),
				);

				expect(
					Result.isFailure(result.before) && result.before.failure.message,
				).toMatch(/not known to cover the log.*Customer/);
				expect(
					Result.isFailure(result.unreadable) &&
						result.unreadable.failure.message,
				).toMatch(/Failed to install the erasure/);
				expect(result.indexed).toEqual([
					["name", "email", "since"],
					["contactEmail"],
				]);
				expect(result.forgotten.snapshotsDeleted).toBe(1);
				expect(result.verified.remaining).toEqual([]);
				expect(result.putBack.remaining).toEqual([
					{
						kind: "event",
						eventId: result.eventId,
						aggregate: ["Customer", "cus-1"],
						reason: "readable",
					},
				]);
			});

			it("indexes, when installed again, what a node still writing without the declarations left", async () => {
				const node = await pg.node(keysLayer());

				const result = await node.run(
					Effect.gen(function* () {
						yield* seed;

						// A node that has not taken the declarations yet.
						const stale = yield* makePgRepository({
							...customerSource,
							events: CustomerEventUndeclaredCodec,
							evolve: evolveCustomer,
							initial: initialCustomer,
						});

						yield* stale.save(
							"cus-3",
							0,
							[registered("cus-3", "Cy", "cy@example.org")],
							metadata,
						);

						const customers = yield* makeCustomerRepository;

						yield* customers.save(
							"cus-3",
							1,
							[emailChanged("cus-3", "cy+2@example.org")],
							metadata,
						);

						yield* installPgErasure({ sources: [customerConfig] });

						const erasure = yield* makePgErasure({
							sources: [customerConfig],
						});

						yield* erasure.forget("cus-3", forgetOptions);

						return {
							verified: yield* erasure.verifyForgotten("cus-3"),
							loaded: (yield* customers.load("cus-3")).state,
						};
					}),
				);

				expect(result.loaded.name).toBe("Cy");
				expect(result.verified.remaining).toEqual([
					expect.objectContaining({
						kind: "event",
						aggregate: ["Customer", "cus-3"],
						reason: "readable",
					}),
				]);
			});

			it("tells a partitioned process manager once, in the subject's own lane", async () => {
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

				const reactions: Array<number> = [];

				const result = await node.run(
					Effect.gen(function* () {
						const sql = yield* SqlClient;

						yield* seed;

						const queue = yield* makeCommandQueue({ commands: NotifyPartner });
						const lanes = yield* Effect.forEach([0, 1], (index) =>
							makeProcessManager({
								name: "partners",
								queue,
								partition: { index, count: 2 },
								on: [
									react(forgottenSource, {
										SubjectForgotten: (event) => {
											reactions.push(index);

											return [
												{
													_tag: "NotifyPartner",
													subject: event.subject,
												} as const,
											];
										},
									}),
								],
							}),
						);

						const erasure = yield* makePgErasure({
							sources: [customerConfig],
						});

						yield* erasure.forget("cus-1", forgetOptions);
						yield* lanes[0]!.catchUp;
						// What the queue's cleanup does to delivered commands.
						yield* sql`DELETE FROM effect_queue`;
						yield* lanes[1]!.catchUp;

						return yield* sql<{
							readonly count: string;
						}>`SELECT count(*)::text AS count FROM effect_queue`;
					}),
				);

				const lane =
					Number.parseInt(
						createHash("md5").update("cus-1").digest("hex").slice(0, 8),
						16,
					) % 2;

				expect(reactions).toEqual([lane]);
				expect(Number(result[0]?.count)).toBe(lane === 1 ? 1 : 0);
			});

			it("refuses forget inside a caller's transaction, before it writes or tells anyone", async () => {
				const told: Array<string> = [];
				const node = await pg.node(keysLayer());

				const result = await node.run(
					Effect.gen(function* () {
						const sql = yield* SqlClient;
						const customers = yield* seed;

						const erasure = yield* makePgErasure({
							sources: [customerConfig],
							onForgotten: (request) =>
								Effect.sync(() => told.push(request.subject)),
						});

						const nested = yield* Effect.result(
							sql.withTransaction(erasure.forget("cus-1", forgetOptions)),
						);

						return {
							nested,
							markers: yield* markerCount("cus-1"),
							met: yield* erasure.erasureRequests({ status: "met" }),
							alice: (yield* customers.load("cus-1")).state.name,
						};
					}),
				);

				expect(
					Result.isFailure(result.nested) && result.nested.failure.message,
				).toMatch(/transaction of its own/);
				expect(result.markers).toBe(0);
				expect(result.met).toEqual([]);
				expect(result.alice).toBe("Ada");
				expect(told).toEqual([]);
			});

			it("refuses keys stored through another client", async () => {
				const node = await pg.node(keysLayer());

				const made = await node.run(
					Effect.gen(function* () {
						const store = yield* SubjectKeyStore;

						return yield* Effect.result(
							makePgErasure({ sources: [customerConfig] }).pipe(
								Effect.provideService(SubjectKeyStore, {
									...store,
									transactionBinding: {},
								}),
							),
						);
					}),
				);

				expect(Result.isFailure(made) && made.failure.message).toMatch(
					/through the erasure's own SqlClient/,
				);
			});

			it("keeps the marker's stream to itself", async () => {
				const node = await pg.node(keysLayer());

				const result = await node.run(
					Effect.gen(function* () {
						const sql = yield* SqlClient;
						const customers = yield* seed;

						const repository = yield* Effect.exit(
							makePgRepository({
								...customerSource,
								aggregateType: "$subject",
								evolve: evolveCustomer,
								initial: initialCustomer,
							}),
						);

						const tagged = yield* Effect.exit(
							makePgTaggedEventStore({
								...customerSource,
								aggregateType: "$subject",
							}),
						);

						// What a writer that went around the refusal would leave.
						yield* sql`
							INSERT INTO events (event_id, aggregate_type, aggregate_id, version, event_type, schema_version, payload, metadata, occurred_at)
							VALUES (gen_random_uuid(), '$subject', 'cus-1', 1, 'CustomerRegistered', 1,
								${JSON.stringify({ _tag: "CustomerRegistered", subject: "cus-1" })}::text::jsonb, '{}'::jsonb, now())
						`;

						const erasure = yield* makePgErasure({
							sources: [customerConfig],
						});

						const forgotten = yield* Effect.result(
							erasure.forget("cus-1", forgetOptions),
						);

						return {
							repository,
							tagged,
							forgotten,
							met: yield* erasure.erasureRequests({ status: "met" }),
							alice: (yield* customers.load("cus-1")).state.name,
						};
					}),
				);

				for (const exit of [result.repository, result.tagged] as ReadonlyArray<
					Exit.Exit<unknown, unknown>
				>) {
					expect(Exit.isFailure(exit)).toBe(true);
					expect(
						Exit.isFailure(exit) && String(Cause.squash(exit.cause)),
					).toMatch(/\$subject is an aggregate type the framework keeps/);
				}

				expect(
					Result.isFailure(result.forgotten) &&
						result.forgotten.failure.message,
				).toMatch(/not the framework's marker/);
				expect(result.met).toEqual([]);
				expect(result.alice).toBe("Ada");
			});

			it("feeds a version still building from its projector, and inline once it has gone live", async () => {
				const node = await pg.node(keysLayer());

				const result = await node.run(
					Effect.gen(function* () {
						const sql = yield* SqlClient;

						yield* sql`CREATE TABLE forgets (subject TEXT NOT NULL)`;
						yield* seed;

						const observed = defineProjection({
							name: "observed",
							version: 2,
							on: [on(protectedCustomer, {})],
							forget: (subject) =>
								Effect.flatMap(
									sqlClient,
									(client) =>
										client`INSERT INTO forgets (subject) VALUES (${subject})`,
								),
							reset: Effect.flatMap(
								sqlClient,
								(client) => client`DELETE FROM forgets`,
							),
						});

						const count = Effect.map(
							sql<{
								readonly subject: string;
							}>`SELECT subject FROM forgets ORDER BY subject`,
							(rows) => rows.map((row) => row.subject),
						);

						const projector = yield* makePgProjector(observed);

						yield* projector.catchUp;

						const erasure = yield* makePgErasure({
							sources: [customerConfig],
							projections: [observed],
						});

						yield* erasure.forget("cus-1", forgetOptions);

						const building = yield* count;

						yield* projector.catchUp;

						const caughtUp = yield* count;

						yield* projector.goLive;
						yield* erasure.forget("cus-2", forgetOptions);

						const inline = yield* count;

						yield* projector.catchUp;

						return {
							building,
							caughtUp,
							inline,
							after: yield* count,
						};
					}),
				);

				expect(result.building).toEqual([]);
				expect(result.caughtUp).toEqual(["cus-1"]);
				expect(result.inline).toEqual(["cus-1", "cus-2"]);
				expect(result.after).toEqual(["cus-1", "cus-2"]);
			});

			it("reaches the marker in every partition, after each one's own events", async () => {
				const node = await pg.node(keysLayer());

				const laneOf = (id: string) =>
					Number.parseInt(
						createHash("md5").update(id).digest("hex").slice(0, 8),
						16,
					) % 2;

				// The referral lives in an aggregate of another lane than its subject's.
				const holder = ["cus-2", "cus-3", "cus-4", "cus-5", "cus-6"].find(
					(id) => laneOf(id) !== laneOf("cus-1"),
				)!;

				const result = await node.run(
					Effect.gen(function* () {
						const sql = yield* SqlClient;

						yield* sql`CREATE TABLE referrals (customer_id TEXT PRIMARY KEY, referrer_id TEXT NOT NULL, referrer_name TEXT NOT NULL)`;

						const customers = yield* makeCustomerRepository;

						yield* customers.save(
							"cus-1",
							0,
							[registered("cus-1", "Ada", "ada@example.org")],
							metadata,
						);
						yield* customers.save(
							holder,
							0,
							[
								registered(holder, "Bob", "bob@example.org"),
								{
									_tag: "CustomerReferred",
									id: holder,
									referrerId: "cus-1",
									note: "",
									referrerName: "Ada",
									comment: "",
								},
							],
							metadata,
						);

						const referrals = defineProjection({
							name: "referrals",
							on: [
								on(protectedCustomer, {
									CustomerReferred: (event) =>
										Effect.flatMap(
											sqlClient,
											(client) =>
												client`INSERT INTO referrals VALUES (${event.id}, ${event.referrerId}, ${event.referrerName})`,
										),
								}),
							],
							forget: (subject) =>
								Effect.flatMap(
									sqlClient,
									(client) =>
										client`DELETE FROM referrals WHERE referrer_id = ${subject} OR customer_id = ${subject}`,
								),
						});

						const lanes = yield* Effect.forEach([0, 1], (index) =>
							makePgProjector(referrals, {
								partition: { index, count: 2 },
							}),
						);

						const erasure = yield* makePgErasure({
							sources: [customerConfig],
						});

						yield* erasure.forget("cus-1", forgetOptions);

						// The subject's own lane reaches the marker first; the
						// referral's lane is behind, and reads it after.
						yield* lanes[laneOf("cus-1")]!.catchUp;
						yield* lanes[laneOf(holder)]!.catchUp;

						return yield* sql<{
							readonly customer_id: string;
							readonly referrer_name: string;
						}>`SELECT customer_id, referrer_name FROM referrals`;
					}),
				);

				expect(result).toEqual([]);
			});

			it("records a subject never seen, and no key can be made for it after", async () => {
				const node = await pg.node(keysLayer());

				const result = await node.run(
					Effect.gen(function* () {
						const customers = yield* makeCustomerRepository;
						const erasure = yield* makePgErasure({
							sources: [customerConfig],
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

			for (const park of ["aggregate", "event"] as const) {
				it(`forgets again what a ${park === "aggregate" ? "parked aggregate's" : "dead letter's"} retry writes after the marker went by`, async () => {
					const node = await pg.node(keysLayer());

					const result = await node.run(
						Effect.gen(function* () {
							const sql = yield* SqlClient;

							yield* sql`CREATE TABLE referrals (customer_id TEXT PRIMARY KEY, referrer_id TEXT NOT NULL, referrer_name TEXT NOT NULL)`;

							const customers = yield* makeCustomerRepository;

							yield* customers.save(
								"cus-1",
								0,
								[registered("cus-1", "Ada", "ada@example.org")],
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
										note: "",
										referrerName: "Ada",
										comment: "",
									},
								],
								metadata,
							);

							let poisoned = true;

							const referrals = defineProjection({
								name: "referrals",
								on: [
									on(protectedCustomer, {
										CustomerReferred: (event) =>
											poisoned
												? Effect.fail(new Error("not yet"))
												: Effect.flatMap(
														sqlClient,
														(client) =>
															client`INSERT INTO referrals VALUES (${event.id}, ${event.referrerId}, ${event.referrerName})`,
													),
									}),
								],
								forget: (subject) =>
									Effect.flatMap(
										sqlClient,
										(client) =>
											client`DELETE FROM referrals WHERE referrer_id = ${subject} OR customer_id = ${subject}`,
									),
							});

							const projector = yield* makePgProjector(referrals);

							const running = yield* Effect.forkChild(
								projector.run({
									pollInterval: "10 millis",
									retrySchedule: Schedule.spaced("2 millis"),
									deadLetterAfter: 2,
									park,
								}),
							);

							const parked = yield* eventually(
								park === "aggregate"
									? Effect.map(projector.parked, (list) => list.map(() => ""))
									: Effect.map(projector.deadLetters, (list) =>
											list.map((letter) => letter.eventId),
										),
								(list) => list.length === 1,
							);

							const erasure = yield* makePgErasure({
								sources: [customerConfig],
							});

							yield* erasure.forget("cus-1", forgetOptions);

							// The marker goes by while cus-2 waits.
							yield* projector.catchUp;
							yield* Fiber.interrupt(running);

							poisoned = false;

							const retried =
								park === "aggregate"
									? yield* projector.retryParked("Customer", "cus-2")
									: yield* projector.retryDeadLetter(parked[0]!);

							const rows = yield* sql<{
								readonly customer_id: string;
								readonly referrer_id: string;
							}>`SELECT customer_id, referrer_id FROM referrals`;

							return { parked: parked.length, retried, rows };
						}),
					);

					expect(result.parked).toBe(1);
					expect(result.retried).toBe(true);
					expect(result.rows).toEqual([]);
				});
			}

			it("hands each entry to onForgotten, and reapplies it with its own dates after a restore from before the request", async () => {
				const kept: Array<ErasureRequest> = [];

				const node = await pg.node(keysLayer());

				const result = await node.run(
					Effect.gen(function* () {
						const sql = yield* SqlClient;
						const customers = yield* seed;

						const erasure = yield* makePgErasure({
							sources: [customerConfig],
							onForgotten: (request) => Effect.sync(() => kept.push(request)),
						});

						// What a backup taken now holds: the key, and no request.
						const keyRows = yield* sql<{
							readonly version: number;
							readonly wrapped: string;
						}>`SELECT version, encode(wrapped_key, 'hex') AS wrapped FROM subject_keys WHERE subject = 'cus-1'`;

						const receivedAt = new Date(Date.now() - 20 * 24 * 3600 * 1000);

						yield* erasure.requestErasure("cus-1", { receivedAt });
						yield* erasure.forget("cus-1", forgetOptions);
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

						const restored = (yield* customers.load("cus-1")).state.name;

						const reapplied = yield* erasure.reapplyErasures([kept[0]!]);
						const markers = yield* markerCount("cus-1");
						const verified = yield* erasure.verifyForgotten("cus-1");

						return { receivedAt, restored, reapplied, markers, verified };
					}),
				);

				// Told after each forget, the same entry each time.
				expect(kept).toHaveLength(3);
				expect(kept[1]).toEqual(kept[0]!);
				expect(kept[0]?.requestedAt).toBe(result.receivedAt.toISOString());
				expect(result.restored).toBe("Ada");
				expect(result.reapplied).toBe(1);
				expect(result.markers).toBe(1);
				expect(result.verified.remaining).toEqual([]);
				// The ledger holds the request's dates, not the replay's.
				expect(result.verified.request).toMatchObject({
					subject: "cus-1",
					requestedAt: kept[0]!.requestedAt,
					forgottenAt: kept[0]!.forgottenAt,
				});
				expect(kept[2]).toMatchObject({
					requestedAt: kept[0]!.requestedAt,
					forgottenAt: kept[0]!.forgottenAt,
				});
			});
		});
	}
});
