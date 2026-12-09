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
});
