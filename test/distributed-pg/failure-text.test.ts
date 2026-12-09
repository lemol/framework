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
	Option,
	Result,
	Schedule,
	Schema,
} from "effect";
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
		const telemetry = makeTelemetry();
		let dispatches = 0;
		const seenFailures: Array<{
			readonly error: unknown;
			readonly pretty: string;
			readonly command: EmailCommand | undefined;
			readonly id: string;
			readonly attempts: number;
		}> = [];

		const Repo =
			Context.Service<
				import("@lemol/framework/eventstore-pg").PgRepository<
					string,
					Record<string, never>,
					EmailCommand
				>
			>("EmailRepoTerminal");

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
						Effect.suspend(() => {
							dispatches += 1;

							return Effect.fail(
								new EmailRejected(`duplicate email ${command.email}`),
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
			Layer.mergeAll(
				app,
				layerPgQueues({ pollInterval: "10 millis" }),
				telemetry.layer,
			),
		);

		const row = await node.run(
			Effect.scoped(
				Effect.gen(function* () {
					const sql = yield* SqlClient;
					const bus = yield* Effect.service(Bus);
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
							onFailure: (cause, command, info) =>
								Effect.sync(() => {
									const found = Cause.findErrorOption(cause);

									seenFailures.push({
										error: Option.isSome(found) ? found.value : undefined,
										pretty: Cause.pretty(cause),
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
		expect(row.state).toBe("completed");
		expect(row.attempts).toBe(1);
		expect(seenFailures).toHaveLength(1);
		expect(seenFailures[0]?.id).toBe(row.id);
		expect(seenFailures[0]?.attempts).toBe(1);
		expect(seenFailures[0]?.command?.email).toBe(email);
		expect(seenFailures[0]?.error).toBeInstanceOf(EmailRejected);
		expect(seenFailures[0]?.pretty).toContain(email);

		const rejection = telemetry.logs.find((log) =>
			log.message.includes("was rejected"),
		);

		expect(rejection).toBeDefined();
		expect(rejection?.message).not.toContain(email);
		expect(rejection?.cause).not.toContain(email);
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
});
