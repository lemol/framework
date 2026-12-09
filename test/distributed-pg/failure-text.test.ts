import { afterAll, afterEach, beforeAll, describe, expect, it } from "bun:test";
import {
	layerPgQueues,
	makeCommandQueue,
	makeOutbox,
} from "@lemol/framework/distributed-pg";
import {
	installPgEventStore,
	installSchema,
	makePgRepository,
} from "@lemol/framework/eventstore-pg";
import {
	PgCommandBus,
	installPgCommandBus,
	makePgCommandBusLayer,
} from "@lemol/framework/monolith-pg";
import {
	Cause,
	Context,
	Effect,
	Layer,
	Result,
	Schedule,
	Schema,
} from "effect";
import * as PersistedQueue from "effect/persistence/PersistedQueue";
import { SqlClient } from "effect/sql/SqlClient";
import { eventually } from "../support/eventually";
import { type PgFixture, makePgFixture, pgAvailable } from "../support/pg";
import { makeTelemetry } from "../support/telemetry";

class RegisterEmail extends Schema.Class<RegisterEmail>("RegisterEmail")({
	_tag: Schema.Literal("RegisterEmail"),
	id: Schema.String,
	email: Schema.String,
}) {}

const EmailCommand = Schema.Union([RegisterEmail]);

type EmailCommand = typeof EmailCommand.Type;

class EmailRejected {
	readonly _tag = "EmailRejected";
	constructor(readonly message: string) {}
}

describe.skipIf(!pgAvailable)("failureText on Postgres queues", () => {
	let pg: PgFixture;

	beforeAll(async () => {
		pg = await makePgFixture();
		await pg.run(installPgEventStore());
		await pg.run(installPgCommandBus());
		await pg.run(
			installSchema([
				`CREATE TABLE outbox_emails (
					id TEXT PRIMARY KEY,
					email TEXT NOT NULL CONSTRAINT outbox_emails_email_key UNIQUE
				)`,
			]),
		);
	});

	afterEach(async () => {
		await pg.closeNodes();
		await pg.run(
			Effect.flatMap(
				Effect.service(SqlClient),
				(sql) => sql`TRUNCATE outbox_emails`,
			),
		);
	});

	afterAll(() => pg.teardown());

	it("sanitizes outbox last_failure and logs under safe while passing full cause to onFailure", async () => {
		const email = `ada-${crypto.randomUUID()}@example.org`;
		const queueName = `outbox-safe-${crypto.randomUUID()}`;
		const telemetry = makeTelemetry();
		const seenCauses: Array<string> = [];

		const node = await pg.node(
			Layer.mergeAll(
				layerPgQueues({ pollInterval: "10 millis" }),
				telemetry.layer,
			),
		);

		const lastFailure = await node.run(
			Effect.scoped(
				Effect.gen(function* () {
					const sql = yield* SqlClient;

					yield* sql`INSERT INTO outbox_emails (id, email) VALUES ('existing', ${email})`;

					const outbox = yield* makeOutbox({
						name: queueName,
						schema: Schema.Struct({
							id: Schema.String,
							email: Schema.String,
						}),
						maxAttempts: 1,
						retrySchedule: Schedule.spaced("5 millis"),
					});

					const messageId = yield* outbox.publish({
						id: "dup",
						email,
					});

					yield* Effect.forkScoped(
						outbox.relay(
							(msg) =>
								sql`INSERT INTO outbox_emails (id, email) VALUES (${msg.id}, ${msg.email})`,
							{
								failureText: "safe",
								onFailure: (cause) =>
									Effect.sync(() => {
										seenCauses.push(Cause.pretty(cause));
									}),
							},
						),
					);

					const row = yield* eventually(
						sql<{
							readonly state: string;
							readonly last_failure: string | null;
						}>`
							SELECT state, last_failure FROM effect_queue
							WHERE queue_name = ${queueName} AND id = ${messageId}
						`.pipe(Effect.map((rows) => rows[0])),
						(found) => found?.state === "failed",
					);

					return row?.last_failure ?? "";
				}),
			),
		);

		expect(lastFailure).toContain("23505");
		expect(lastFailure).toContain("outbox_emails_email_key");
		expect(lastFailure).not.toContain(email);

		for (const log of telemetry.logs) {
			expect(log.message).not.toContain(email);
			expect(log.cause).not.toContain(email);
		}

		expect(seenCauses.length).toBeGreaterThan(0);
		expect(seenCauses[0]).toContain("outbox_emails_email_key");
	});

	it("sanitizes rejected command warnings under safe", async () => {
		const email = `ada-${crypto.randomUUID()}@example.org`;
		const queueName = `cmd-safe-${crypto.randomUUID()}`;
		const telemetry = makeTelemetry();

		const Repo =
			Context.Service<
				import("@lemol/framework/eventstore-pg").PgRepository<
					string,
					Record<string, never>,
					EmailCommand
				>
			>("EmailRepo");

		const Bus = PgCommandBus<EmailCommand, EmailRejected>();

		const app = makePgCommandBusLayer<EmailCommand, EmailRejected, never>({
			workflows: {
				RegisterEmail: {
					model: {
						commands: RegisterEmail,
						events: EmailCommand,
						evolve: (s) => s,
						decide: (_s, command) =>
							Result.fail(
								new EmailRejected(`duplicate email ${command.email}`),
							),
						repositoryService: Repo,
					},
					runner: (command) =>
						Effect.fail(new EmailRejected(`duplicate email ${command.email}`)),
				},
			},
		}).pipe(
			Layer.provideMerge(
				Layer.effect(
					Repo,
					makePgRepository({
						aggregateType: "Email",
						events: EmailCommand,
						schemaVersion: 1,
						evolve: (s: Record<string, never>) => s,
						initial: () => ({}),
					}),
				),
			),
		);

		const node = await pg.node(
			Layer.mergeAll(
				app,
				layerPgQueues({ pollInterval: "10 millis" }),
				telemetry.layer,
			),
		);

		await node.run(
			Effect.scoped(
				Effect.gen(function* () {
					const bus = yield* Effect.service(Bus);
					const commands = yield* makeCommandQueue({
						name: queueName,
						commands: EmailCommand,
						maxAttempts: 1,
					});

					const id = yield* commands.enqueue(
						new RegisterEmail({
							_tag: "RegisterEmail",
							id: "c-1",
							email,
						}),
					);

					yield* Effect.forkScoped(commands.work(bus, { failureText: "safe" }));

					yield* eventually(
						Effect.sync(() =>
							telemetry.logs.some((log) =>
								log.message.includes(`Command ${id} was rejected`),
							),
						),
						Boolean,
					);
				}),
			),
		);

		const rejection = telemetry.logs.find((log) =>
			log.message.includes("was rejected"),
		);

		expect(rejection).toBeDefined();
		expect(rejection?.message).toContain("EmailRejected");
		expect(rejection?.message).not.toContain(email);
		expect(rejection?.cause).not.toContain(email);
	});

	it("formats outbox decode failures under safe, delivers following rows, and reports full cause to onFailure", async () => {
		const malformed = "ada@example.org";
		const valid = "grace@good.example";
		const queueName = `outbox-decode-safe-${crypto.randomUUID()}`;
		const telemetry = makeTelemetry();
		const delivered: Array<string> = [];
		const seenFailures: Array<{
			readonly pretty: string;
			readonly message: string | undefined;
			readonly id: string;
			readonly attempts: number;
		}> = [];

		const strictEmail = Schema.String.pipe(
			Schema.check(
				Schema.makeFilter((value) =>
					value.endsWith("@good.example")
						? undefined
						: `invalid address ${value}`,
				),
			),
		);

		const node = await pg.node(
			Layer.mergeAll(
				layerPgQueues({ pollInterval: "10 millis" }),
				telemetry.layer,
			),
		);

		const result = await node.run(
			Effect.scoped(
				Effect.gen(function* () {
					const sql = yield* SqlClient;

					const producer = yield* makeOutbox({
						name: queueName,
						schema: Schema.String,
						maxAttempts: 3,
						retrySchedule: Schedule.spaced("5 millis"),
					});

					const consumer = yield* makeOutbox({
						name: queueName,
						schema: strictEmail,
						maxAttempts: 3,
						retrySchedule: Schedule.spaced("5 millis"),
					});

					const badId = yield* producer.publish(malformed);
					const goodId = yield* producer.publish(valid);

					yield* Effect.forkScoped(
						consumer.relay(
							(msg) =>
								Effect.sync(() => {
									delivered.push(msg);
								}),
							{
								failureText: "safe",
								onFailure: (cause, message, info) =>
									Effect.sync(() => {
										seenFailures.push({
											pretty: Cause.pretty(cause),
											message,
											id: info.id,
											attempts: info.attempts,
										});
									}),
							},
						),
					);

					yield* eventually(
						Effect.sync(() => delivered.length),
						(count) => count === 1,
					);

					const badRow = yield* eventually(
						sql<{
							readonly state: string;
							readonly attempts: number;
							readonly last_failure: string | null;
						}>`
							SELECT state, attempts, last_failure FROM effect_queue
							WHERE queue_name = ${queueName} AND id = ${badId}
						`.pipe(Effect.map((rows) => rows[0])),
						(found) => found?.state === "failed",
					);

					const goodRow = yield* eventually(
						sql<{
							readonly state: string;
						}>`
							SELECT state FROM effect_queue
							WHERE queue_name = ${queueName} AND id = ${goodId}
						`.pipe(Effect.map((rows) => rows[0])),
						(found) => found?.state === "completed",
					);

					return { badId, badRow, goodRow };
				}),
			),
		);

		expect(delivered).toEqual([valid]);
		expect(result.goodRow?.state).toBe("completed");
		expect(result.badRow?.state).toBe("failed");
		expect(result.badRow?.attempts).toBe(1);
		expect(result.badRow?.last_failure).toBe("SchemaError");
		expect(result.badRow?.last_failure).not.toContain(malformed);

		expect(seenFailures).toHaveLength(1);
		expect(seenFailures[0]?.id).toBe(result.badId);
		expect(seenFailures[0]?.attempts).toBe(1);
		expect(seenFailures[0]?.message).toBeUndefined();
		expect(seenFailures[0]?.pretty).toContain(malformed);

		for (const log of telemetry.logs) {
			expect(log.message).not.toContain(malformed);
			expect(log.cause).not.toContain(malformed);
		}
	});

	it("stores custom empty and multiline failureText verbatim after a retry", async () => {
		const cases = [
			{ label: "empty", text: "" },
			{ label: "multiline", text: "first line\nsecond line\nthird line" },
		] as const;

		for (const each of cases) {
			const queueName = `outbox-verbatim-${each.label}-${crypto.randomUUID()}`;
			const node = await pg.node(layerPgQueues({ pollInterval: "10 millis" }));

			const stored = await node.run(
				Effect.scoped(
					Effect.gen(function* () {
						const sql = yield* SqlClient;

						const outbox = yield* makeOutbox({
							name: queueName,
							schema: Schema.String,
							maxAttempts: 2,
							retrySchedule: Schedule.spaced("5 millis"),
						});

						const messageId = yield* outbox.publish("payload");
						let retryLastFailure: string | null | undefined;

						yield* Effect.forkScoped(
							outbox.relay(
								(_msg, info) =>
									Effect.gen(function* () {
										if (info.attempts === 2) {
											const rows = yield* sql<{
												readonly last_failure: string | null;
											}>`
												SELECT last_failure FROM effect_queue
												WHERE queue_name = ${queueName} AND id = ${messageId}
											`;

											retryLastFailure = rows[0]?.last_failure;
										}

										return yield* Effect.fail(
											new Error("secret ada@example.org"),
										);
									}),
								{
									failureText: () => each.text,
								},
							),
						);

						const finalRow = yield* eventually(
							sql<{
								readonly state: string;
								readonly attempts: number;
								readonly last_failure: string | null;
							}>`
								SELECT state, attempts, last_failure FROM effect_queue
								WHERE queue_name = ${queueName} AND id = ${messageId}
							`.pipe(Effect.map((rows) => rows[0])),
							(found) => found?.state === "failed",
						);

						return {
							retryLastFailure,
							finalLastFailure: finalRow?.last_failure,
							attempts: finalRow?.attempts,
						};
					}),
				),
			);

			expect(stored.attempts).toBe(2);
			expect(stored.retryLastFailure).toBe(each.text);
			expect(stored.finalLastFailure).toBe(each.text);
		}
	});

	it("calls onFailure once with the original cause on terminal command rejection without retrying", async () => {
		const email = `ada-${crypto.randomUUID()}@example.org`;
		const queueName = `cmd-terminal-${crypto.randomUUID()}`;
		let dispatches = 0;
		let rejectedCount = 0;
		const rejectionError = new EmailRejected(`duplicate email ${email}`);
		const secondaryDefect = new Error(`secondary defect ${email}`);
		const seenFailures: Array<{
			readonly cause: Cause.Cause<unknown>;
			readonly command: EmailCommand | undefined;
			readonly id: string;
			readonly attempts: number;
		}> = [];

		const bus: PgCommandBus<EmailCommand, EmailRejected> = {
			dispatch: () =>
				Effect.suspend(() => {
					dispatches += 1;

					return Effect.failCause(
						Cause.combine(
							Cause.fail(rejectionError),
							Cause.die(secondaryDefect),
						),
					);
				}),
		};

		const node = await pg.node(layerPgQueues({ pollInterval: "10 millis" }));

		const row = await node.run(
			Effect.scoped(
				Effect.gen(function* () {
					const sql = yield* SqlClient;
					const commands = yield* makeCommandQueue({
						name: queueName,
						commands: EmailCommand,
						maxAttempts: 3,
						retrySchedule: Schedule.spaced("5 millis"),
					});

					const id = yield* commands.enqueue(
						new RegisterEmail({
							_tag: "RegisterEmail",
							id: "c-terminal",
							email,
						}),
					);

					yield* Effect.forkScoped(
						commands.work(bus, {
							failureText: "safe",
							onRejected: () =>
								Effect.sync(() => {
									rejectedCount += 1;
								}),
							onFailure: (cause, command, info) =>
								Effect.sync(() => {
									seenFailures.push({
										cause,
										command,
										id: info.id,
										attempts: info.attempts,
									});
								}),
						}),
					);

					const found = yield* eventually(
						sql<{
							readonly state: string;
							readonly attempts: number;
						}>`
							SELECT state, attempts FROM effect_queue
							WHERE queue_name = ${queueName} AND id = ${id}
						`.pipe(Effect.map((rows) => rows[0])),
						(entry) => entry?.state === "completed",
					);

					yield* Effect.sleep("50 millis");

					return { id, ...found };
				}),
			),
		);

		expect(dispatches).toBe(1);
		expect(rejectedCount).toBe(1);
		expect(row.state).toBe("completed");
		expect(row.attempts).toBe(1);
		expect(seenFailures).toHaveLength(1);
		expect(seenFailures[0]?.id).toBe(row.id);
		expect(seenFailures[0]?.attempts).toBe(1);
		expect(seenFailures[0]?.command?.email).toBe(email);

		const reasons = seenFailures[0]?.cause.reasons ?? [];

		expect(reasons).toHaveLength(2);
		expect(
			reasons.some(
				(reason) =>
					Cause.isFailReason(reason) && reason.error === rejectionError,
			),
		).toBe(true);
		expect(
			reasons.some(
				(reason) =>
					Cause.isDieReason(reason) && reason.defect === secondaryDefect,
			),
		).toBe(true);
	});

	it("keeps retryable command failures retrying with onFailure per attempt and onRejected on the last attempt", async () => {
		const email = `ada-${crypto.randomUUID()}@example.org`;
		const queueName = `cmd-retryable-${crypto.randomUUID()}`;
		let dispatches = 0;
		const rejectedAttempts: Array<number> = [];
		const failureAttempts: Array<{
			readonly attempts: number;
			readonly pretty: string;
		}> = [];

		const Repo =
			Context.Service<
				import("@lemol/framework/eventstore-pg").PgRepository<
					string,
					Record<string, never>,
					EmailCommand
				>
			>("EmailRepoRetryable");

		const Bus = PgCommandBus<EmailCommand, EmailRejected>();

		const app = makePgCommandBusLayer<EmailCommand, EmailRejected, never>({
			workflows: {
				RegisterEmail: {
					model: {
						commands: RegisterEmail,
						events: EmailCommand,
						evolve: (s) => s,
						decide: (_s, command) =>
							Result.fail(
								new EmailRejected(`transient email ${command.email}`),
							),
						repositoryService: Repo,
					},
					runner: (command) =>
						Effect.suspend(() => {
							dispatches += 1;

							return Effect.fail(
								new EmailRejected(`transient email ${command.email}`),
							);
						}),
				},
			},
		}).pipe(
			Layer.provideMerge(
				Layer.effect(
					Repo,
					makePgRepository({
						aggregateType: "Email",
						events: EmailCommand,
						schemaVersion: 1,
						evolve: (s: Record<string, never>) => s,
						initial: () => ({}),
					}),
				),
			),
		);

		const node = await pg.node(
			Layer.mergeAll(app, layerPgQueues({ pollInterval: "10 millis" })),
		);

		const row = await node.run(
			Effect.scoped(
				Effect.gen(function* () {
					const sql = yield* SqlClient;
					const bus = yield* Effect.service(Bus);
					const commands = yield* makeCommandQueue({
						name: queueName,
						commands: EmailCommand,
						maxAttempts: 2,
						retrySchedule: Schedule.spaced("5 millis"),
					});

					const id = yield* commands.enqueue(
						new RegisterEmail({
							_tag: "RegisterEmail",
							id: "c-retry",
							email,
						}),
					);

					yield* Effect.forkScoped(
						commands.work(bus, {
							retryWhen: () => true,
							failureText: "safe",
							onRejected: (_command, _error, info) =>
								Effect.sync(() => {
									rejectedAttempts.push(info.attempts);
								}),
							onFailure: (cause, _command, info) =>
								Effect.sync(() => {
									failureAttempts.push({
										attempts: info.attempts,
										pretty: Cause.pretty(cause),
									});
								}),
						}),
					);

					return yield* eventually(
						sql<{
							readonly state: string;
							readonly attempts: number;
							readonly last_failure: string | null;
						}>`
							SELECT state, attempts, last_failure FROM effect_queue
							WHERE queue_name = ${queueName} AND id = ${id}
						`.pipe(Effect.map((rows) => rows[0])),
						(entry) => entry?.state === "failed",
					);
				}),
			),
		);

		expect(dispatches).toBe(2);
		expect(row?.state).toBe("failed");
		expect(row?.attempts).toBe(2);
		expect(row?.last_failure).toBe("EmailRejected");
		expect(row?.last_failure).not.toContain(email);
		expect(rejectedAttempts).toEqual([2]);
		expect(failureAttempts.map((f) => f.attempts)).toEqual([1, 2]);
		expect(failureAttempts[0]?.pretty).toContain(email);
		expect(failureAttempts[1]?.pretty).toContain(email);
	});

	it("preserves safe failure text when composed with Effect's PersistedQueue.layerStoreSql", async () => {
		const email = `ada-${crypto.randomUUID()}@example.org`;
		const queueName = `outbox-direct-sql-${crypto.randomUUID()}`;
		const telemetry = makeTelemetry();
		const delivered: Array<string> = [];

		const node = await pg.node(
			Layer.mergeAll(
				PersistedQueue.layer.pipe(
					Layer.provide(
						PersistedQueue.layerStoreSql({ pollInterval: "10 millis" }),
					),
				),
				telemetry.layer,
			),
		);

		const result = await node.run(
			Effect.scoped(
				Effect.gen(function* () {
					const sql = yield* SqlClient;

					const outbox = yield* makeOutbox({
						name: queueName,
						schema: Schema.String,
						maxAttempts: 2,
						retrySchedule: Schedule.spaced("1 second"),
					});

					const badId = yield* outbox.publish("fail-me");
					const goodId = yield* outbox.publish("ok");

					yield* Effect.forkScoped(
						outbox.relay(
							(msg) =>
								msg === "fail-me"
									? Effect.fail(new Error(`private ${email}`))
									: Effect.sync(() => {
											delivered.push(msg);
										}),
							{ failureText: "safe" },
						),
					);

					yield* eventually(
						Effect.sync(() => delivered.length),
						(count) => count === 1,
					);

					const badRow = yield* eventually(
						sql<{
							readonly state: string;
							readonly attempts: number;
							readonly last_failure: string | null;
						}>`
							SELECT state, attempts, last_failure FROM effect_queue
							WHERE queue_name = ${queueName} AND id = ${badId}
						`.pipe(Effect.map((rows) => rows[0])),
						(found) => found?.last_failure !== null,
					);

					const goodRow = yield* eventually(
						sql<{ readonly state: string }>`
							SELECT state FROM effect_queue
							WHERE queue_name = ${queueName} AND id = ${goodId}
						`.pipe(Effect.map((rows) => rows[0])),
						(found) => found?.state === "completed",
					);

					return { badRow, goodRow };
				}),
			),
		);

		expect(delivered).toEqual(["ok"]);
		expect(result.goodRow?.state).toBe("completed");
		expect(result.badRow?.last_failure).toContain("Error");
		expect(result.badRow?.last_failure).not.toContain(email);

		for (const log of telemetry.logs) {
			expect(log.message).not.toContain(email);
			expect(log.cause).not.toContain(email);
		}
	});

	it("permanently fails schema and JSON decode errors even when onFailure self-interrupts", async () => {
		const malformed = "ada@example.org";
		const valid = "grace@good.example";
		const queueName = `outbox-decode-interrupt-${crypto.randomUUID()}`;
		const delivered: Array<string> = [];
		let reports = 0;

		const strictEmail = Schema.String.pipe(
			Schema.check(
				Schema.makeFilter((value) =>
					value.endsWith("@good.example")
						? undefined
						: `invalid address ${value}`,
				),
			),
		);

		const node = await pg.node(layerPgQueues({ pollInterval: "10 millis" }));

		const result = await node.run(
			Effect.scoped(
				Effect.gen(function* () {
					const sql = yield* SqlClient;

					const producer = yield* makeOutbox({
						name: queueName,
						schema: Schema.String,
						maxAttempts: 3,
						retrySchedule: Schedule.spaced("5 millis"),
					});

					const consumer = yield* makeOutbox({
						name: queueName,
						schema: strictEmail,
						maxAttempts: 3,
						retrySchedule: Schedule.spaced("5 millis"),
					});

					const schemaBadId = yield* producer.publish(malformed);
					const jsonBadId = `json-bad-${crypto.randomUUID()}`;

					yield* sql`
						INSERT INTO effect_queue (id, queue_name, element, state, attempts, visible_at, created_at, updated_at)
						VALUES (${jsonBadId}, ${queueName}, ${`{broken ${malformed}`}, 'pending', 0, NOW(), NOW(), NOW())
					`;

					const goodId = yield* producer.publish(valid);

					yield* Effect.forkScoped(
						consumer.relay(
							(msg) =>
								Effect.sync(() => {
									delivered.push(msg);
								}),
							{
								failureText: "safe",
								onFailure: () =>
									Effect.suspend(() => {
										reports += 1;

										return Effect.interrupt;
									}),
							},
						),
					);

					yield* eventually(
						Effect.sync(() => delivered.length),
						(count) => count === 1,
					);

					const schemaBadRow = yield* eventually(
						sql<{
							readonly state: string;
							readonly attempts: number;
							readonly acquired_by: string | null;
							readonly last_failure: string | null;
						}>`
							SELECT state, attempts, acquired_by, last_failure FROM effect_queue
							WHERE queue_name = ${queueName} AND id = ${schemaBadId}
						`.pipe(Effect.map((rows) => rows[0])),
						(found) => found?.state === "failed",
					);

					const jsonBadRow = yield* eventually(
						sql<{
							readonly state: string;
							readonly attempts: number;
							readonly acquired_by: string | null;
							readonly last_failure: string | null;
						}>`
							SELECT state, attempts, acquired_by, last_failure FROM effect_queue
							WHERE queue_name = ${queueName} AND id = ${jsonBadId}
						`.pipe(Effect.map((rows) => rows[0])),
						(found) => found?.state === "failed",
					);

					const goodRow = yield* eventually(
						sql<{ readonly state: string }>`
							SELECT state FROM effect_queue
							WHERE queue_name = ${queueName} AND id = ${goodId}
						`.pipe(Effect.map((rows) => rows[0])),
						(found) => found?.state === "completed",
					);

					return { schemaBadRow, jsonBadRow, goodRow };
				}),
			),
		);

		expect(reports).toBe(2);
		expect(delivered).toEqual([valid]);
		expect(result.goodRow?.state).toBe("completed");
		expect(result.schemaBadRow?.state).toBe("failed");
		expect(result.schemaBadRow?.attempts).toBe(1);
		expect(result.schemaBadRow?.acquired_by).toBeNull();
		expect(result.schemaBadRow?.last_failure).toBe("SchemaError");
		expect(result.jsonBadRow?.state).toBe("failed");
		expect(result.jsonBadRow?.attempts).toBe(1);
		expect(result.jsonBadRow?.acquired_by).toBeNull();
		expect(result.jsonBadRow?.last_failure).toBe("SyntaxError");
		expect(result.jsonBadRow?.last_failure).not.toContain(malformed);
	});

	it("completes terminal command rejection without redispatch when onFailure self-interrupts", async () => {
		const email = `ada-${crypto.randomUUID()}@example.org`;
		const queueName = `cmd-terminal-interrupt-${crypto.randomUUID()}`;
		let dispatches = 0;
		let rejected = 0;
		let reports = 0;

		const bus: PgCommandBus<EmailCommand, EmailRejected> = {
			dispatch: (command) =>
				Effect.suspend(() => {
					dispatches += 1;

					return Effect.fail(new EmailRejected(`duplicate ${command.email}`));
				}),
		};

		const node = await pg.node(layerPgQueues({ pollInterval: "10 millis" }));

		const row = await node.run(
			Effect.gen(function* () {
				const sql = yield* SqlClient;
				const commands = yield* makeCommandQueue({
					name: queueName,
					commands: EmailCommand,
					maxAttempts: 3,
					retrySchedule: Schedule.spaced("5 millis"),
				});

				const id = yield* commands.enqueue(
					new RegisterEmail({
						_tag: "RegisterEmail",
						id: "c-int",
						email,
					}),
				);

				yield* Effect.scoped(
					Effect.gen(function* () {
						yield* Effect.forkScoped(
							commands.work(bus, {
								failureText: "safe",
								onRejected: () =>
									Effect.sync(() => {
										rejected += 1;
									}),
								onFailure: () =>
									Effect.suspend(() => {
										reports += 1;

										return Effect.interrupt;
									}),
							}),
						);

						yield* eventually(
							sql<{ readonly state: string }>`
								SELECT state FROM effect_queue
								WHERE queue_name = ${queueName} AND id = ${id}
							`.pipe(Effect.map((rows) => rows[0])),
							(found) => found?.state === "completed",
						);
					}),
				);

				// Start a second scoped worker to confirm the command is never redispatched.
				yield* Effect.scoped(
					Effect.gen(function* () {
						yield* Effect.forkScoped(
							commands.work(bus, {
								failureText: "safe",
								onRejected: () =>
									Effect.sync(() => {
										rejected += 1;
									}),
								onFailure: () =>
									Effect.sync(() => {
										reports += 1;
									}),
							}),
						);

						yield* Effect.sleep("60 millis");
					}),
				);

				return yield* sql<{
					readonly state: string;
					readonly attempts: number;
					readonly acquired_by: string | null;
				}>`
					SELECT state, attempts, acquired_by FROM effect_queue
					WHERE queue_name = ${queueName} AND id = ${id}
				`.pipe(Effect.map((rows) => rows[0]));
			}),
		);

		expect(dispatches).toBe(1);
		expect(rejected).toBe(1);
		expect(reports).toBe(1);
		expect(row?.state).toBe("completed");
		expect(row?.attempts).toBe(1);
		expect(row?.acquired_by).toBeNull();
	});

	it("evaluates custom failureText once per failed delivery and isolates throwing formatters", async () => {
		const queueName = `outbox-formatter-once-${crypto.randomUUID()}`;
		const telemetry = makeTelemetry();
		let formatterCalls = 0;

		const node = await pg.node(
			Layer.mergeAll(
				layerPgQueues({ pollInterval: "10 millis" }),
				telemetry.layer,
			),
		);

		const stored = await node.run(
			Effect.scoped(
				Effect.gen(function* () {
					const sql = yield* SqlClient;
					const outbox = yield* makeOutbox({
						name: queueName,
						schema: Schema.String,
						maxAttempts: 1,
						retrySchedule: Schedule.spaced("5 millis"),
					});

					const id = yield* outbox.publish("payload");

					yield* Effect.forkScoped(
						outbox.relay(() => Effect.fail(new Error("boom")), {
							failureText: () => `formatted-${++formatterCalls}`,
						}),
					);

					return yield* eventually(
						sql<{
							readonly state: string;
							readonly last_failure: string | null;
						}>`
							SELECT state, last_failure FROM effect_queue
							WHERE queue_name = ${queueName} AND id = ${id}
						`.pipe(Effect.map((rows) => rows[0])),
						(found) => found?.state === "failed",
					);
				}),
			),
		);

		expect(formatterCalls).toBe(1);
		expect(stored?.last_failure).toBe("formatted-1");
		expect(
			telemetry.logs.some((log) =>
				log.message.includes(`Delivery from ${queueName} failed: formatted-1`),
			),
		).toBe(true);

		// A throwing formatter must not skip acknowledgement or block following rows.
		const throwingQueue = `outbox-formatter-throw-${crypto.randomUUID()}`;
		const delivered: Array<string> = [];
		const seenCauses: Array<string> = [];
		const secret = `ada-${crypto.randomUUID()}@example.org`;

		const throwResult = await node.run(
			Effect.scoped(
				Effect.gen(function* () {
					const sql = yield* SqlClient;
					const outbox = yield* makeOutbox({
						name: throwingQueue,
						schema: Schema.String,
						maxAttempts: 1,
						retrySchedule: Schedule.spaced("5 millis"),
					});

					const badId = yield* outbox.publish("bad");
					const goodId = yield* outbox.publish("good");

					yield* Effect.forkScoped(
						outbox.relay(
							(msg) =>
								msg === "bad"
									? Effect.fail(new Error(`delivery ${secret}`))
									: Effect.sync(() => {
											delivered.push(msg);
										}),
							{
								failureText: () => {
									throw new Error(`formatter ${secret}`);
								},
								onFailure: (cause) =>
									Effect.sync(() => {
										seenCauses.push(Cause.pretty(cause));
									}),
							},
						),
					);

					yield* eventually(
						Effect.sync(() => delivered.length),
						(count) => count === 1,
					);

					const badRow = yield* eventually(
						sql<{
							readonly state: string;
							readonly attempts: number;
							readonly acquired_by: string | null;
							readonly last_failure: string | null;
						}>`
							SELECT state, attempts, acquired_by, last_failure FROM effect_queue
							WHERE queue_name = ${throwingQueue} AND id = ${badId}
						`.pipe(Effect.map((rows) => rows[0])),
						(found) => found?.state === "failed",
					);

					const goodRow = yield* eventually(
						sql<{ readonly state: string }>`
							SELECT state FROM effect_queue
							WHERE queue_name = ${throwingQueue} AND id = ${goodId}
						`.pipe(Effect.map((rows) => rows[0])),
						(found) => found?.state === "completed",
					);

					return { badRow, goodRow };
				}),
			),
		);

		expect(delivered).toEqual(["good"]);
		expect(throwResult.goodRow?.state).toBe("completed");
		expect(throwResult.badRow?.state).toBe("failed");
		expect(throwResult.badRow?.attempts).toBe(1);
		expect(throwResult.badRow?.acquired_by).toBeNull();
		expect(throwResult.badRow?.last_failure).toBe("Error");
		expect(throwResult.badRow?.last_failure).not.toContain(secret);
		expect(seenCauses).toHaveLength(1);
		expect(seenCauses[0]).toContain(`delivery ${secret}`);
	});

	it("does not misclassify a delivery handler error tagged like PersistedQueue DeadLetter as a decode failure", async () => {
		const secret = `ada-${crypto.randomUUID()}@example.org`;
		const queueName = `outbox-deadletter-collision-${crypto.randomUUID()}`;
		const seenReports: Array<{
			readonly message: string | undefined;
			readonly attempts: number;
		}> = [];

		const node = await pg.node(layerPgQueues({ pollInterval: "10 millis" }));

		const row = await node.run(
			Effect.scoped(
				Effect.gen(function* () {
					const sql = yield* SqlClient;
					const outbox = yield* makeOutbox({
						name: queueName,
						schema: Schema.String,
						maxAttempts: 2,
						retrySchedule: Schedule.spaced("5 millis"),
					});

					const id = yield* outbox.publish("payload");

					yield* Effect.forkScoped(
						outbox.relay(
							() =>
								Effect.fail({
									_tag: "~effect/persistence/PersistedQueue/DeadLetter",
									cause: Cause.fail(new Error(`private ${secret}`)),
								}),
							{
								failureText: "safe",
								onFailure: (_cause, message, info) =>
									Effect.sync(() => {
										seenReports.push({ message, attempts: info.attempts });
									}),
							},
						),
					);

					return yield* eventually(
						sql<{
							readonly state: string;
							readonly attempts: number;
							readonly last_failure: string | null;
						}>`
							SELECT state, attempts, last_failure FROM effect_queue
							WHERE queue_name = ${queueName} AND id = ${id}
						`.pipe(Effect.map((rows) => rows[0])),
						(found) => found?.state === "failed",
					);
				}),
			),
		);

		expect(row?.state).toBe("failed");
		expect(row?.attempts).toBe(2);
		expect(row?.last_failure).not.toContain(secret);
		expect(seenReports).toEqual([
			{ message: "payload", attempts: 1 },
			{ message: "payload", attempts: 2 },
		]);
	});

	it("preserves single-error retry propagation on mixed-cause retryable command failures", async () => {
		const queueName = `cmd-retry-mixed-${crypto.randomUUID()}`;
		const busyError = new EmailRejected("busy");
		const seenCauses: Array<Cause.Cause<unknown>> = [];

		const bus: PgCommandBus<EmailCommand, EmailRejected> = {
			dispatch: () =>
				Effect.failCause(
					Cause.combine(
						Cause.fail(busyError),
						Cause.die(new Error("second reason")),
					),
				),
		};

		const node = await pg.node(layerPgQueues({ pollInterval: "10 millis" }));

		const row = await node.run(
			Effect.scoped(
				Effect.gen(function* () {
					const sql = yield* SqlClient;
					const commands = yield* makeCommandQueue({
						name: queueName,
						commands: EmailCommand,
						maxAttempts: 1,
						retrySchedule: Schedule.spaced("5 millis"),
					});

					const id = yield* commands.enqueue(
						new RegisterEmail({
							_tag: "RegisterEmail",
							id: "c-mixed",
							email: "ada@example.org",
						}),
					);

					yield* Effect.forkScoped(
						commands.work(bus, {
							retryWhen: () => true,
							failureText: "safe",
							onFailure: (cause) =>
								Effect.sync(() => {
									seenCauses.push(cause);
								}),
						}),
					);

					return yield* eventually(
						sql<{
							readonly state: string;
							readonly attempts: number;
							readonly last_failure: string | null;
						}>`
							SELECT state, attempts, last_failure FROM effect_queue
							WHERE queue_name = ${queueName} AND id = ${id}
						`.pipe(Effect.map((rows) => rows[0])),
						(found) => found?.state === "failed",
					);
				}),
			),
		);

		expect(row?.state).toBe("failed");
		expect(row?.attempts).toBe(1);
		expect(row?.last_failure).toBe("EmailRejected");
		expect(seenCauses).toHaveLength(1);
		expect(seenCauses[0]?.reasons).toHaveLength(1);
		expect(
			seenCauses[0]?.reasons[0] !== undefined &&
				Cause.isFailReason(seenCauses[0].reasons[0]) &&
				seenCauses[0].reasons[0].error === busyError,
		).toBe(true);
	});
});
