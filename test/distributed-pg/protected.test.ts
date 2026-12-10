import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import {
	type BusError,
	isSubjectForgotten,
	personal,
} from "@lemol/framework/core";
import {
	type MessageInfo,
	layerPgQueues,
	makeCommandQueue,
	makeOutbox,
	makeProcessManager,
	react,
} from "@lemol/framework/distributed-pg";
import {
	installPgEventStore,
	makePgRepository,
} from "@lemol/framework/eventstore-pg";
import {
	type PgCommandBus,
	installPgCommandBus,
} from "@lemol/framework/monolith-pg";
import { SubjectKeys, encrypted, keptApart } from "@lemol/framework/privacy";
import {
	installPgErasure,
	installPgKeptValues,
	layerPgKeptValues,
	installPgSubjectKeys,
	layerPgSubjectKeys,
	makePgErasure,
} from "@lemol/framework/privacy-pg";
import { installPgSubscriptions } from "@lemol/framework/utils-pg";
import {
	Cause,
	Duration,
	Deferred,
	Effect,
	Exit,
	Layer,
	Result,
	Schedule,
	Schema,
} from "effect";
import * as PersistedQueue from "effect/persistence/PersistedQueue";
import { SqlClient } from "effect/sql/SqlClient";
import {
	customerSource,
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

const RegisterCustomer = Schema.TaggedStruct("RegisterCustomer", {
	id: Schema.String,
	name: personal(Schema.String, {
		category: "name",
		subject: "id",
		erased: "",
	}),
});

const DeactivateCustomer = Schema.TaggedStruct("DeactivateCustomer", {
	id: Schema.String,
});

const Command = Schema.Union([RegisterCustomer, DeactivateCustomer]);

type Command = typeof Command.Type;

const Welcome = Schema.Struct({
	customerId: Schema.String,
	email: personal(Schema.String, {
		category: "contact",
		subject: "customerId",
		erased: "",
	}),
});

const Transfer = Schema.Struct({
	fromId: Schema.String,
	fromName: personal(Schema.String, {
		category: "name",
		subject: "fromId",
		erased: "",
	}),
	toId: Schema.String,
	toName: personal(Schema.String, {
		category: "name",
		subject: "toId",
		erased: "",
	}),
});

const protectedCustomer = { ...customerSource, protect: encrypted() } as const;

const forgetOptions = { reason: "erasure request 34", actor: "dpo-1" };

const keysLayer = layerPgSubjectKeys({
	cacheFor: "1 hour",
	notifications: false,
}).pipe(Layer.provideMerge(wrapLayer));

const queuesLayer = Layer.orDie(layerPgQueues({ pollInterval: "20 millis" }));

const nodeLayer = queuesLayer.pipe(Layer.provideMerge(keysLayer));

/**
 * The keys of a node whose worker stops in `open` until `release`: it has
 * taken a message and not yet read it. `taken` says it got there.
 */
const gatedKeys = (
	taken: Deferred.Deferred<void>,
	release: Deferred.Deferred<void>,
) =>
	Layer.effect(
		SubjectKeys,
		Effect.map(Effect.service(SubjectKeys), (keys) => ({
			...keys,
			open: (keyId: string, version: number) =>
				Deferred.succeed(taken, undefined).pipe(
					Effect.andThen(Deferred.await(release)),
					Effect.andThen(keys.open(keyId, version)),
				),
		})),
	).pipe(Layer.provideMerge(keysLayer));

const commands = makeCommandQueue({
	commands: Command,
	protect: encrypted(),
	retrySchedule: Schedule.spaced("10 millis"),
});

const welcomes = makeOutbox({
	name: "welcomes",
	schema: Welcome,
	protect: encrypted(),
	retrySchedule: Schedule.spaced("10 millis"),
});

/** A bus that records what reaches it and answers the command's id. */
const recordingBus = (seen: Array<Command>): PgCommandBus<Command> => ({
	dispatch: (command: Command) =>
		Effect.sync(() => {
			seen.push(command);

			return command.id;
		}),
});

const sqlClient = Effect.service(SqlClient);

const queueRows = Effect.flatMap(
	sqlClient,
	(sql) =>
		sql<{
			readonly queue_name: string;
			readonly id: string;
			readonly element: string;
			readonly state: string;
		}>`SELECT queue_name, id, element, state FROM effect_queue ORDER BY sequence`,
);

const scheduledRows = Effect.flatMap(
	sqlClient,
	(sql) =>
		sql<{
			readonly queue_name: string;
			readonly id: string;
			readonly element: string;
			readonly state: string;
		}>`SELECT queue_name, id, element, state FROM effect_queue_scheduled ORDER BY id`,
);

const indexRows = Effect.flatMap(
	sqlClient,
	(sql) =>
		sql<{
			readonly subject: string;
			readonly queue_name: string;
			readonly id: string;
		}>`SELECT subject, queue_name, id FROM effect_queue_subjects ORDER BY subject, id`,
);

const install = (pg: PgFixture) =>
	pg.run(
		Effect.gen(function* () {
			yield* installPgEventStore();
			yield* installPgSubjectKeys();
			yield* installPgKeptValues();
			yield* installPgErasure({ sources: [protectedCustomer] });
			yield* installPgSubscriptions();
			yield* installPgCommandBus();
		}),
	);

describe.skipIf(!pgAvailable)("protected queues on Postgres", () => {
	it("refuses a declared field that names no subject", async () => {
		const Anonymous = Schema.Struct({
			name: personal(Schema.String, { category: "name", erased: "" }),
		});

		const pg = await makePgFixture();

		try {
			const node = await pg.node(nodeLayer);

			const made = await node.run(
				Effect.gen(function* () {
					const unnamed = yield* Effect.exit(
						makeOutbox({
							name: "anonymous",
							schema: Anonymous,
							protect: encrypted(),
						}),
					);

					return { unnamed };
				}),
			);

			expect(Exit.isFailure(made.unnamed)).toBe(true);
			expect(
				Exit.isFailure(made.unnamed) && Cause.pretty(made.unnamed.cause),
			).toContain("names no subject");
		} finally {
			await pg.teardown();
		}
	});

	for (const driver of pgDrivers) {
		describe(`through ${driver}`, () => {
			let pg: PgFixture;

			beforeEach(async () => {
				pg = await makePgFixture({ driver: driver as PgDriverName });
				await install(pg);
			});

			afterEach(() => pg.teardown());

			it("keeps outbox values under the message owner until delivery", async () => {
				const node = await pg.node(
					queuesLayer.pipe(Layer.provideMerge(layerPgKeptValues())),
				);

				const delivered: Array<string> = [];

				await node.run(
					Effect.gen(function* () {
						const outbox = yield* makeOutbox({
							name: "kept-welcomes",
							schema: Welcome,
							protect: keptApart(),
						});

						const sql = yield* SqlClient;

						yield* Effect.result(
							sql.withTransaction(
								Effect.andThen(
									outbox.publish(
										{ customerId: "cus-1", email: "rollback@example.org" },
										{ id: "rollback" },
									),
									Effect.fail("rollback"),
								),
							),
						);
						expect(yield* sql`SELECT owner FROM personal_values`).toEqual([]);
						yield* outbox.publish(
							{ customerId: "cus-1", email: "ada@example.org" },
							{ id: "w-1" },
						);
						yield* outbox.publish(
							{ customerId: "cus-2", email: "other@example.org" },
							{ id: "w-1" },
						);
						yield* outbox.publish(
							{ customerId: "cus-1", email: "later@example.org" },
							{ id: "cancel", deliverAt: new Date(Date.now() + 3600000) },
						);
						expect(yield* outbox.cancel("cancel")).toBe(true);
						const rows = yield* sql<{
							readonly owner: string;
						}>`SELECT owner FROM personal_values`;

						expect(rows.map((row) => row.owner)).toEqual([
							"message:kept-welcomes:w-1",
						]);
						const stored = [...(yield* queueRows), ...(yield* scheduledRows)];

						expect(stored.map((row) => row.id).toSorted()).toEqual([
							"cancel",
							"w-1",
						]);

						for (const row of stored) {
							expect(row.element).not.toContain("@example.org");
						}

						yield* Effect.forkScoped(
							outbox.relay((message) =>
								Effect.sync(() => delivered.push(message.email)),
							),
						);
						expect(
							yield* eventually(
								sql<{
									readonly count: string;
								}>`SELECT count(*)::text AS count FROM personal_values`,
								(rows) => rows[0]?.count === "0",
							),
						).toEqual([{ count: "0" }]);
					}).pipe(Effect.scoped),
				);

				expect(delivered).toEqual(["ada@example.org"]);
			});

			it("a cleanup in a process that never made the queue prunes a failed message's values", async () => {
				const maker = await pg.node(
					queuesLayer.pipe(Layer.provideMerge(layerPgKeptValues())),
				);

				const owners = Effect.flatMap(sqlClient, (sql) =>
					sql<{
						readonly owner: string;
					}>`SELECT owner FROM personal_values ORDER BY owner`.pipe(
						Effect.map((rows) => rows.map((row) => row.owner)),
					),
				);

				await maker.run(
					Effect.gen(function* () {
						const outbox = yield* makeOutbox({
							name: "kept-failing",
							schema: Welcome,
							protect: keptApart(),
							maxAttempts: 1,
						});

						for (const id of ["w-1", "w-2"]) {
							yield* outbox.publish(
								{ customerId: "cus-1", email: `${id}@example.org` },
								{ id },
							);
						}

						yield* Effect.forkScoped(
							outbox.relay(() => Effect.fail("unreachable")),
						);
						expect(
							yield* eventually(queueRows, (rows) =>
								rows.every((row) => row.state === "failed"),
							),
						).toHaveLength(2);
					}).pipe(Effect.scoped),
				);
				await maker.dispose();

				const maintenance = await pg.node(queuesLayer);

				await maintenance.run(
					Effect.gen(function* () {
						const store = yield* PersistedQueue.PersistedQueueStore;

						expect(yield* owners).toEqual([
							"message:kept-failing:w-1",
							"message:kept-failing:w-2",
						]);
						yield* store.cleanup({
							timeToLive: Duration.zero,
							failedTimeToLive: Duration.zero,
						});
						expect(yield* queueRows).toEqual([]);
						expect(yield* owners).toEqual([]);
					}),
				);
			});

			it("forgetting one subject of a message deletes every row the message owns", async () => {
				const node = await pg.node(
					queuesLayer.pipe(Layer.provideMerge(layerPgKeptValues())),
				);

				await node.run(
					Effect.gen(function* () {
						const sql = yield* SqlClient;
						const outbox = yield* makeOutbox({
							name: "transfers",
							schema: Transfer,
							protect: keptApart(),
						});

						const rows = () =>
							sql<{
								readonly owner: string;
								readonly subject: string;
							}>`SELECT owner, subject FROM personal_values ORDER BY owner, subject`;

						const transfer = (fromId: string, toId: string) => ({
							fromId,
							fromName: "Ada",
							toId,
							toName: "Grace",
						});

						yield* outbox.publish(transfer("cus-1", "cus-2"), { id: "t-1" });
						yield* outbox.publish(transfer("cus-1", "cus-3"), {
							id: "t-2",
							deliverAt: new Date(Date.now() + 3600000),
						});
						yield* outbox.publish(transfer("cus-4", "cus-2"), { id: "t-3" });
						expect(yield* rows()).toEqual([
							{ owner: "message:transfers:t-1", subject: "cus-1" },
							{ owner: "message:transfers:t-1", subject: "cus-2" },
							{ owner: "message:transfers:t-2", subject: "cus-1" },
							{ owner: "message:transfers:t-2", subject: "cus-3" },
							{ owner: "message:transfers:t-3", subject: "cus-2" },
							{ owner: "message:transfers:t-3", subject: "cus-4" },
						]);
						const erasure = yield* makePgErasure({
							sources: [{ ...customerSource, protect: keptApart() }],
							queues: {},
						});

						yield* erasure.forget("cus-1", forgetOptions);
						expect(yield* rows()).toEqual([
							{ owner: "message:transfers:t-3", subject: "cus-2" },
							{ owner: "message:transfers:t-3", subject: "cus-4" },
						]);
						expect(yield* erasure.verifyForgotten("cus-1")).toMatchObject({
							remaining: [],
						});
						// t-3, its queued row and its kept row, is all that is left of cus-2.
						const left = (yield* erasure.verifyForgotten("cus-2")).remaining;

						expect(
							left.map((found) => ({
								kind: found.kind,
								id: "id" in found ? found.id : undefined,
							})),
						).toEqual([
							{ kind: "message", id: "t-3" },
							{ kind: "message", id: "t-3" },
						]);
					}),
				);
			});

			it("keeps a failed message's values until the cleanup prunes it", async () => {
				const node = await pg.node(
					queuesLayer.pipe(Layer.provideMerge(layerPgKeptValues())),
				);

				await node.run(
					Effect.gen(function* () {
						const sql = yield* SqlClient;
						const store = yield* PersistedQueue.PersistedQueueStore;
						const outbox = yield* makeOutbox({
							name: "kept-failing",
							schema: Welcome,
							protect: keptApart(),
							maxAttempts: 1,
						});

						const owners = () =>
							sql<{
								readonly owner: string;
							}>`SELECT owner FROM personal_values`.pipe(
								Effect.map((rows) => rows.map((row) => row.owner)),
							);

						yield* outbox.publish(
							{ customerId: "cus-1", email: "ada@example.org" },
							{ id: "w-1" },
						);
						yield* Effect.forkScoped(
							outbox.relay(() => Effect.fail("unreachable")),
						);
						yield* eventually(queueRows, (rows) =>
							rows.some((row) => row.state === "failed"),
						);
						expect(yield* owners()).toEqual(["message:kept-failing:w-1"]);
						yield* store.cleanup({
							timeToLive: Duration.zero,
							failedTimeToLive: Duration.zero,
						});
						expect(yield* queueRows).toEqual([]);
						expect(yield* owners()).toEqual([]);
					}).pipe(Effect.scoped),
				);
			});

			it("keeps command values transactionally and removes cancelled and forgotten values", async () => {
				const node = await pg.node(
					queuesLayer.pipe(Layer.provideMerge(layerPgKeptValues())),
				);

				const seen: Array<Command> = [];

				await node.run(
					Effect.gen(function* () {
						const sql = yield* SqlClient;
						const queue = yield* makeCommandQueue({
							commands: Command,
							protect: keptApart(),
						});

						const command = {
							_tag: "RegisterCustomer",
							id: "cus-1",
							name: "Ada",
						} as const;

						const rows = () =>
							sql<{
								readonly owner: string;
							}>`SELECT owner FROM personal_values ORDER BY owner`;

						yield* Effect.result(
							sql.withTransaction(
								Effect.andThen(
									queue.enqueue(command, { id: "rollback" }),
									Effect.fail("rollback"),
								),
							),
						);
						expect(yield* rows()).toEqual([]);
						yield* queue.enqueue(command, { id: "one" });
						yield* queue.enqueue({ ...command, name: "Other" }, { id: "one" });
						expect((yield* rows()).map((row) => row.owner)).toEqual([
							"message:commands:one",
						]);
						yield* queue.enqueue(command, {
							id: "later",
							deliverAt: new Date(Date.now() + 3600000),
						});
						const stored = [...(yield* queueRows), ...(yield* scheduledRows)];

						expect(stored.map((row) => row.id).toSorted()).toEqual([
							"later",
							"one",
						]);

						for (const row of stored) {
							expect(row.element).not.toContain("Ada");
						}

						expect(yield* queue.cancel("later")).toBe(true);
						yield* queue.enqueue(command, {
							id: "cancel",
							deliverAt: new Date(Date.now() + 3600000),
						});
						expect(yield* queue.cancel("cancel")).toBe(true);
						expect((yield* rows()).map((row) => row.owner)).toEqual([
							"message:commands:one",
						]);
						yield* Effect.forkScoped(queue.work(recordingBus(seen)));
						yield* eventually(rows(), (found) => found.length === 0);
						yield* queue.enqueue(
							{ ...command, id: "cus-2" },
							{ id: "forgotten", deliverAt: new Date(Date.now() + 3600000) },
						);
						const erasure = yield* makePgErasure({
							sources: [{ ...customerSource, protect: keptApart() }],
							queues: {},
						});

						expect((yield* rows()).map((row) => row.owner)).toEqual([
							"message:commands:forgotten",
						]);
						expect(
							(yield* erasure.verifyForgotten("cus-2")).remaining.map(
								(left) => left.kind,
							),
						).toContain("message");
						yield* erasure.forget("cus-2", forgetOptions);
						expect((yield* erasure.verifyForgotten("cus-2")).remaining).toEqual(
							[],
						);
						expect(yield* rows()).toEqual([]);
					}).pipe(Effect.scoped),
				);

				expect(seen).toEqual([
					{ _tag: "RegisterCustomer", id: "cus-1", name: "Ada" },
				]);
			});

			it("stores a queued command's declared fields sealed, and a worker on another node dispatches it", async () => {
				const producer = await pg.node(nodeLayer);
				const worker = await pg.node(nodeLayer);
				const seen: Array<Command> = [];

				await producer.run(
					Effect.gen(function* () {
						const queue = yield* commands;

						yield* queue.enqueue(
							{ _tag: "RegisterCustomer", id: "cus-1", name: "Ada Lovelace" },
							{ id: "c-1", actor: "clerk-1" },
						);
					}),
				);

				const stored = await pg.run(queueRows);

				expect(stored).toHaveLength(1);
				expect(stored[0]?.element).not.toContain("Ada Lovelace");
				expect(stored[0]?.element).toContain('"id":"cus-1"');
				expect(stored[0]?.element).toContain('"name":"pd1.A256GCM.');
				expect(await pg.run(indexRows)).toEqual([
					{ subject: "cus-1", queue_name: "commands", id: "c-1" },
				]);

				await worker.run(
					Effect.gen(function* () {
						const queue = yield* commands;

						yield* Effect.forkScoped(queue.work(recordingBus(seen)));
						yield* eventually(
							Effect.sync(() => seen.length),
							(count) => count >= 1,
						);
					}).pipe(Effect.scoped),
				);

				expect(seen).toEqual([
					{ _tag: "RegisterCustomer", id: "cus-1", name: "Ada Lovelace" },
				]);
			});

			it("seals an outbox message, scheduled or not, and delivers it in the clear", async () => {
				const node = await pg.node(nodeLayer);
				const delivered: Array<typeof Welcome.Type> = [];

				const stored = await node.run(
					Effect.gen(function* () {
						const outbox = yield* welcomes;

						yield* outbox.publish(
							{ customerId: "cus-1", email: "ada@example.org" },
							{ id: "w-1" },
						);
						yield* outbox.publish(
							{ customerId: "cus-2", email: "bob@example.org" },
							{ id: "w-2", deliverAt: new Date(Date.now() + 3_600_000) },
						);

						return {
							waiting: yield* queueRows,
							scheduled: yield* scheduledRows,
						};
					}),
				);

				expect(stored.waiting[0]?.element).not.toContain("ada@example.org");
				expect(stored.scheduled[0]?.element).not.toContain("bob@example.org");

				await node.run(
					Effect.gen(function* () {
						const outbox = yield* welcomes;

						yield* Effect.forkScoped(
							outbox.relay((message) =>
								Effect.sync(() => delivered.push(message)),
							),
						);
						yield* eventually(
							Effect.sync(() => delivered.length),
							(count) => count >= 1,
						);
					}).pipe(Effect.scoped),
				);

				expect(delivered).toEqual([
					{ customerId: "cus-1", email: "ada@example.org" },
				]);
			});

			it("forget removes the subject's waiting, scheduled and failed messages, and leaves another's", async () => {
				const node = await pg.node(nodeLayer);

				const result = await node.run(
					Effect.gen(function* () {
						const sql = yield* SqlClient;
						const queue = yield* commands;
						const outbox = yield* welcomes;

						yield* queue.enqueue(
							{ _tag: "RegisterCustomer", id: "cus-1", name: "Ada" },
							{ id: "c-1" },
						);
						yield* queue.enqueue(
							{ _tag: "RegisterCustomer", id: "cus-1", name: "Ada" },
							{ id: "c-2", deliverAt: new Date(Date.now() + 3_600_000) },
						);
						yield* queue.enqueue(
							{ _tag: "RegisterCustomer", id: "cus-1", name: "Ada" },
							{ id: "c-3" },
						);
						yield* queue.enqueue(
							{ _tag: "RegisterCustomer", id: "cus-2", name: "Bob" },
							{ id: "c-4" },
						);
						yield* outbox.publish(
							{ customerId: "cus-1", email: "ada@example.org" },
							{ id: "w-1" },
						);

						// A message that failed for good, with its failure text.
						yield* sql`
							UPDATE effect_queue SET state = 'failed', last_failure = 'Ada was refused'
							WHERE id = 'c-3'
						`;

						const erasure = yield* makePgErasure({
							sources: [protectedCustomer],
						});

						const before = yield* erasure.verifyForgotten("cus-1");

						yield* erasure.forget("cus-1", forgetOptions);

						const verified = yield* erasure.verifyForgotten("cus-1");

						return {
							before,
							verified,
							waiting: yield* queueRows,
							scheduled: yield* scheduledRows,
							index: yield* indexRows,
						};
					}),
				);

				expect(
					result.before.remaining
						.filter((each) => each.kind === "message")
						.map((each) => each.kind === "message" && each.id)
						.toSorted(),
				).toEqual(["c-1", "c-2", "c-3", "w-1"]);
				expect(result.verified.remaining).toEqual([]);
				expect(result.waiting.map((row) => row.id)).toEqual(["c-4"]);
				expect(result.scheduled).toEqual([]);
				expect(result.index).toEqual([
					{ subject: "cus-2", queue_name: "commands", id: "c-4" },
				]);
			});

			it("a worker that had already taken a message resolves it as rejected without dispatching", async () => {
				const producer = await pg.node(nodeLayer);
				const taken = Deferred.makeUnsafe<void>();
				const release = Deferred.makeUnsafe<void>();
				const worker = await pg.node(
					queuesLayer.pipe(Layer.provideMerge(gatedKeys(taken, release))),
				);

				const seen: Array<Command> = [];
				const rejected: Array<{
					readonly command: Command;
					readonly error: BusError<never>;
					readonly info: MessageInfo;
				}> = [];

				await producer.run(
					Effect.flatMap(commands, (queue) =>
						queue.enqueue(
							{ _tag: "RegisterCustomer", id: "cus-1", name: "Ada" },
							{ id: "c-1" },
						),
					),
				);

				const working = worker.run(
					Effect.gen(function* () {
						const queue = yield* commands;

						yield* Effect.forkScoped(
							queue.work(recordingBus(seen), {
								onRejected: (command, error, info) =>
									Effect.sync(() => rejected.push({ command, error, info })),
							}),
						);
						yield* eventually(
							Effect.sync(() => rejected.length),
							(count) => count >= 1,
						);
						yield* Effect.sleep("100 millis");
					}).pipe(Effect.scoped),
				);

				await Effect.runPromise(Deferred.await(taken));

				const verified = await producer.run(
					Effect.gen(function* () {
						const erasure = yield* makePgErasure({
							sources: [protectedCustomer],
						});

						yield* erasure.forget("cus-1", forgetOptions);

						return yield* erasure.verifyForgotten("cus-1");
					}),
				);

				await Effect.runPromise(Deferred.succeed(release, undefined));
				await working;

				expect(verified.remaining).toEqual([]);
				expect(seen).toEqual([]);
				expect(rejected).toHaveLength(1);
				expect(rejected[0]?.command).toEqual({
					_tag: "RegisterCustomer",
					id: "cus-1",
					name: "",
				});
				expect(isSubjectForgotten(rejected[0]?.error)).toBe(true);
				expect(rejected[0]?.info.id).toBe("c-1");
				expect(await pg.run(queueRows)).toEqual([]);
			});

			it("a message whose key is gone is done, not dispatched and not retried", async () => {
				const node = await pg.node(nodeLayer);
				const seen: Array<Command> = [];
				const rejected: Array<BusError<never>> = [];

				const rows = await node.run(
					Effect.gen(function* () {
						const queue = yield* commands;
						const keys = yield* SubjectKeys;

						yield* queue.enqueue(
							{ _tag: "RegisterCustomer", id: "cus-1", name: "Ada" },
							{ id: "c-1" },
						);
						yield* queue.enqueue(
							{ _tag: "RegisterCustomer", id: "cus-2", name: "Bob" },
							{ id: "c-2" },
						);

						// The key alone, as a forget on another node leaves it
						// for a message it had not yet deleted.
						yield* keys.destroy("cus-1");

						yield* Effect.forkScoped(
							queue.work(recordingBus(seen), {
								onRejected: (_command, error) =>
									Effect.sync(() => rejected.push(error)),
							}),
						);
						yield* eventually(
							Effect.sync(() => seen.length + rejected.length),
							(count) => count >= 2,
						);
						yield* Effect.sleep("100 millis");

						return yield* Effect.flatMap(
							sqlClient,
							(sql) =>
								sql<{
									readonly id: string;
									readonly state: string;
									readonly attempts: number;
								}>`SELECT id, state, attempts FROM effect_queue ORDER BY id`,
						);
					}).pipe(Effect.scoped),
				);

				expect(seen).toEqual([
					{ _tag: "RegisterCustomer", id: "cus-2", name: "Bob" },
				]);
				expect(rejected).toHaveLength(1);
				expect(isSubjectForgotten(rejected[0])).toBe(true);
				expect(
					rows.map((row) => [row.id, row.state, Number(row.attempts)]),
				).toEqual([
					["c-1", "completed", 1],
					["c-2", "completed", 1],
				]);
			});

			it("a relay tells onForgotten of a message whose key is gone, and delivers the rest", async () => {
				const node = await pg.node(nodeLayer);
				const delivered: Array<string> = [];
				const forgotten: Array<{
					readonly message: typeof Welcome.Type;
					readonly id: string;
					readonly tag: string;
				}> = [];

				const rows = await node.run(
					Effect.gen(function* () {
						const outbox = yield* welcomes;
						const keys = yield* SubjectKeys;

						yield* outbox.publish(
							{ customerId: "cus-1", email: "ada@example.org" },
							{ id: "w-1" },
						);
						yield* outbox.publish(
							{ customerId: "cus-2", email: "bob@example.org" },
							{ id: "w-2" },
						);
						yield* keys.destroy("cus-1");

						yield* Effect.forkScoped(
							outbox.relay(
								(message) => Effect.sync(() => delivered.push(message.email)),
								{
									onForgotten: (message, error, info) =>
										Effect.sync(() =>
											forgotten.push({ message, id: info.id, tag: error._tag }),
										),
								},
							),
						);
						yield* eventually(
							Effect.sync(() => delivered.length + forgotten.length),
							(count) => count >= 2,
						);
						yield* Effect.sleep("100 millis");

						return yield* queueRows;
					}).pipe(Effect.scoped),
				);

				expect(delivered).toEqual(["bob@example.org"]);
				expect(forgotten).toEqual([
					{
						message: { customerId: "cus-1", email: "" },
						id: "w-1",
						tag: "SubjectForgotten",
					},
				]);
				expect(rows.map((row) => [row.id, row.state])).toEqual([
					["w-1", "completed"],
					["w-2", "completed"],
				]);
			});

			it("refuses to enqueue a command for a subject forgotten by an erasure that knows only the queue", async () => {
				const node = await pg.node(nodeLayer);

				const result = await node.run(
					Effect.gen(function* () {
						const queue = yield* commands;

						// No source is encrypted: the queue alone says there
						// is a key to destroy.
						const erasure = yield* makePgErasure({
							sources: [],
							queues: { encrypted: true },
						});

						yield* erasure.forget("cus-1", forgetOptions);

						const refused = yield* Effect.result(
							queue.enqueue(
								{ _tag: "RegisterCustomer", id: "cus-1", name: "Ada" },
								{ id: "c-1" },
							),
						);

						return { refused, rows: yield* queueRows };
					}),
				);

				expect(Result.isFailure(result.refused)).toBe(true);
				expect(
					Result.isFailure(result.refused) &&
						isSubjectForgotten(result.refused.failure),
				).toBe(true);
				expect(result.rows).toEqual([]);
			});

			it("a process manager's command carries its protection through the queue", async () => {
				const node = await pg.node(nodeLayer);
				const seen: Array<Command> = [];

				const stored = await node.run(
					Effect.gen(function* () {
						const customers = yield* makePgRepository({
							...protectedCustomer,
							evolve: evolveCustomer,
							initial: initialCustomer,
						});

						const queue = yield* commands;
						const manager = yield* makeProcessManager({
							name: "onboarding",
							queue,
							on: [
								react(protectedCustomer, {
									CustomerRegistered: (event) => [
										{
											_tag: "RegisterCustomer",
											id: event.id,
											name: event.name,
										} as const,
									],
								}),
							],
						});

						yield* customers.save(
							"cus-1",
							0,
							[registered("cus-1", "Ada Lovelace", "ada@example.org")],
							metadata,
						);
						yield* manager.catchUp;

						const rows = yield* queueRows;

						yield* Effect.forkScoped(queue.work(recordingBus(seen)));
						yield* eventually(
							Effect.sync(() => seen.length),
							(count) => count >= 1,
						);

						return rows;
					}).pipe(Effect.scoped),
				);

				expect(stored).toHaveLength(1);
				expect(stored[0]?.element).not.toContain("Ada Lovelace");
				expect(seen).toEqual([
					{ _tag: "RegisterCustomer", id: "cus-1", name: "Ada Lovelace" },
				]);
			});
		});
	}
});
