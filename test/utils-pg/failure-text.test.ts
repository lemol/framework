import { afterAll, afterEach, beforeAll, describe, expect, it } from "bun:test";
import { createHmac } from "node:crypto";
import { defineProjection, formatFailure, on } from "@lemol/framework/core";
import {
	installPgEventStore,
	installSchema,
	makePgRepository,
} from "@lemol/framework/eventstore-pg";
import {
	installPgSubscriptions,
	makePgProjector,
} from "@lemol/framework/utils-pg";
import { Cause, Effect, Schedule, Schema } from "effect";
import { SqlClient } from "effect/sql/SqlClient";
import { eventually } from "../support/eventually";
import { type PgFixture, makePgFixture, pgAvailable } from "../support/pg";
import { makeTelemetry } from "../support/telemetry";

class CustomerRegistered extends Schema.Class<CustomerRegistered>(
	"CustomerRegistered",
)({
	_tag: Schema.Literal("CustomerRegistered"),
	id: Schema.String,
	email: Schema.String,
}) {}

const CustomerEventCodec = Schema.Union([CustomerRegistered]);

type CustomerEvent = typeof CustomerEventCodec.Type;

const customerSource = {
	aggregateType: "Customer",
	events: CustomerEventCodec,
	schemaVersion: 1,
} as const;

const customerRepoConfig = {
	aggregateType: "Customer",
	events: CustomerEventCodec,
	schemaVersion: 1,
	evolve: (state: { readonly email?: string }, event: CustomerEvent) => ({
		email: event.email,
	}),
	initial: () => ({}),
} as const;

const metadata = {
	correlationId: "corr-1",
	causationId: null,
	actor: null,
};

describe.skipIf(!pgAvailable)("failureText on Postgres consumers", () => {
	let pg: PgFixture;

	beforeAll(async () => {
		pg = await makePgFixture();
		await pg.run(installPgEventStore());
		await pg.run(installPgSubscriptions());
		await pg.run(
			installSchema([
				`CREATE TABLE customers (
					id TEXT PRIMARY KEY,
					email TEXT NOT NULL CONSTRAINT customers_email_key UNIQUE
				)`,
			]),
		);
	});

	afterEach(async () => {
		await pg.closeNodes();
		await pg.run(
			Effect.flatMap(
				Effect.service(SqlClient),
				(sql) => sql`TRUNCATE customers`,
			),
		);
	});

	afterAll(() => pg.teardown());

	it("preserves real unique constraint names and omits check constraint names", async () => {
		const errors = await pg.run(
			Effect.gen(function* () {
				const sql = yield* SqlClient;

				yield* sql.unsafe(
					'CREATE TABLE diagnostic_names (email text CONSTRAINT " email:primary " UNIQUE, other text CONSTRAINT "unknown" UNIQUE, value int CONSTRAINT "email check:test" CHECK (value > 0))',
				);

				yield* sql`INSERT INTO diagnostic_names VALUES ('ada@example.org', 'first', 1)`;

				const spaced = yield* Effect.flip(
					sql`INSERT INTO diagnostic_names VALUES ('ada@example.org', 'second', 1)`,
				);

				const unknown = yield* Effect.flip(
					sql`INSERT INTO diagnostic_names VALUES ('other', 'first', 1)`,
				);

				const check = yield* Effect.flip(
					sql`INSERT INTO diagnostic_names VALUES ('third', 'third', -1)`,
				);

				return { spaced, unknown, check };
			}),
		);

		expect(formatFailure(Cause.fail(errors.spaced), "safe")).toBe(
			"SqlError 23505  email:primary ",
		);
		expect(formatFailure(Cause.fail(errors.unknown), "safe")).toBe(
			"SqlError 23505 unknown",
		);
		expect(formatFailure(Cause.fail(errors.check), "safe")).toBe(
			"SqlError 23514",
		);
	});

	it("keeps SQLSTATE and constraint name without the value in last_error, dead letter, parked aggregate and logs under safe", async () => {
		const email = `ada-${crypto.randomUUID()}@example.org`;
		const firstId = `cus-1-${crypto.randomUUID()}`;
		const secondId = `cus-2-${crypto.randomUUID()}`;
		const subDeadLetter = `customers-dl-${crypto.randomUUID()}`;
		const subParked = `customers-pk-${crypto.randomUUID()}`;
		const subFull = `customers-full-${crypto.randomUUID()}`;

		const projection = defineProjection({
			name: "customers_unique",
			on: [
				on(customerSource, {
					CustomerRegistered: (event) =>
						Effect.flatMap(
							Effect.service(SqlClient),
							(sql) =>
								sql`INSERT INTO customers (id, email) VALUES (${event.id}, ${event.email})`,
						),
				}),
			],
		});

		// Write two customers with the same email address.
		await pg.run(
			Effect.gen(function* () {
				const repo = yield* makePgRepository(customerRepoConfig);

				yield* repo.save(
					firstId,
					0,
					[
						new CustomerRegistered({
							_tag: "CustomerRegistered",
							id: firstId,
							email,
						}),
					],
					metadata,
				);
				yield* repo.save(
					secondId,
					0,
					[
						new CustomerRegistered({
							_tag: "CustomerRegistered",
							id: secondId,
							email,
						}),
					],
					metadata,
				);
			}),
		);

		// 1. Failing without deadLetterAfter: check subscription_checkpoints.last_error
		const subLastErr = `customers-err-${crypto.randomUUID()}`;
		const errTelemetry = makeTelemetry();

		const lastError = await pg.run(
			Effect.scoped(
				Effect.gen(function* () {
					const projector = yield* makePgProjector(projection, {
						name: subLastErr,
					});

					yield* Effect.forkScoped(
						projector.run({
							failureText: "safe",
							retrySchedule: Schedule.spaced("10 millis"),
							pollInterval: "10 millis",
						}),
					);

					const status = yield* eventually(
						projector.status,
						(s) => s.lastError !== undefined,
					);

					return status.lastError!;
				}),
			).pipe(Effect.provide(errTelemetry.layer)),
		);

		expect(lastError).toContain("23505");
		expect(lastError).toContain("customers_email_key");
		expect(lastError).not.toContain(email);

		for (const log of errTelemetry.logs) {
			expect(log.message).not.toContain(email);
			expect(log.cause).not.toContain(email);
		}

		// 2. Dead letter under failureText: "safe" + onFailure hook
		await pg.run(
			Effect.flatMap(
				Effect.service(SqlClient),
				(sql) => sql`TRUNCATE customers`,
			),
		);

		const dlTelemetry = makeTelemetry();
		const seenCauses: Array<{
			readonly causeText: string;
			readonly eventId: string | undefined;
		}> = [];

		const dlResult = await pg.run(
			Effect.scoped(
				Effect.gen(function* () {
					const projector = yield* makePgProjector(projection, {
						name: subDeadLetter,
					});

					yield* Effect.forkScoped(
						projector.run({
							deadLetterAfter: 2,
							park: "event",
							failureText: "safe",
							retrySchedule: Schedule.spaced("5 millis"),
							pollInterval: "10 millis",
							onFailure: (cause, event) =>
								Effect.sync(() => {
									seenCauses.push({
										causeText: Cause.pretty(cause),
										eventId: event?.eventId,
									});
								}),
						}),
					);

					yield* eventually(projector.deadLetters, (rows) => rows.length === 1);

					const letters = yield* projector.deadLetters;

					return { letters };
				}),
			).pipe(Effect.provide(dlTelemetry.layer)),
		);

		const letter = dlResult.letters[0]!;

		expect(letter.error).toContain("23505");
		expect(letter.error).toContain("customers_email_key");
		expect(letter.error).not.toContain(email);

		const dlWarnings = dlTelemetry.logs.filter((log) => log.level === "Warn");

		expect(dlWarnings.length).toBeGreaterThan(0);

		for (const log of dlTelemetry.logs) {
			expect(log.message).not.toContain(email);
			expect(log.cause).not.toContain(email);
		}

		expect(
			dlWarnings.some(
				(log) =>
					log.message.includes("23505") &&
					log.message.includes("customers_email_key"),
			),
		).toBe(true);

		// onFailure still receives the full cause and the event.
		expect(seenCauses.length).toBeGreaterThan(0);
		expect(seenCauses.every((entry) => entry.eventId === letter.eventId)).toBe(
			true,
		);
		expect(
			seenCauses.some((entry) =>
				entry.causeText.includes("customers_email_key"),
			),
		).toBe(true);

		// 3. Parked aggregate under failureText: "safe" + aggregateId: "hashed"
		await pg.run(
			Effect.flatMap(
				Effect.service(SqlClient),
				(sql) => sql`TRUNCATE customers`,
			),
		);

		const pkTelemetry = makeTelemetry();
		const traceKey = "parking-trace-key";
		const secondHash = createHmac("sha256", traceKey)
			.update(secondId)
			.digest("hex");

		const parkingLogs = () =>
			pkTelemetry.logs.filter((log) =>
				log.message.includes(`Subscription ${subParked} parked aggregate`),
			);

		const pkResult = await pg.run(
			Effect.scoped(
				Effect.gen(function* () {
					const projector = yield* makePgProjector(projection, {
						name: subParked,
					});

					yield* Effect.forkScoped(
						projector.run({
							deadLetterAfter: 2,
							park: "aggregate",
							failureText: "safe",
							retrySchedule: Schedule.spaced("5 millis"),
							pollInterval: "10 millis",
						}),
					);

					yield* eventually(projector.parked, (rows) => rows.length === 1);
					// The line is logged just after the row commits.
					yield* eventually(
						Effect.sync(parkingLogs),
						(logs) => logs.length === 1,
					);

					const status = yield* projector.status;
					const parked = yield* projector.parked;

					return { status, parked };
				}),
			).pipe(
				Effect.provide(
					pg.store({ aggregateId: "hashed", aggregateIdKey: traceKey }),
				),
				Effect.provide(pkTelemetry.layer),
			),
		);

		const parked = pkResult.parked[0]!;

		expect(parked.aggregateId).toBe(secondId);
		expect(parked.error).toContain("23505");
		expect(parked.error).toContain("customers_email_key");
		expect(parked.error).not.toContain(email);

		// The parking line names the aggregate by its keyed hash, not its id.
		const [parkingLog] = parkingLogs();

		expect(parkingLogs()).toHaveLength(1);
		expect(parkingLog?.message).toContain(
			`parked aggregate Customer ${secondHash} at version`,
		);

		for (const log of pkTelemetry.logs) {
			expect(log.message).not.toContain(email);
			expect(log.cause).not.toContain(email);
			expect(log.message).not.toContain(secondId);
		}

		// 3. Default / failureText: "full" preserves today's Cause.pretty output
		await pg.run(
			Effect.flatMap(
				Effect.service(SqlClient),
				(sql) => sql`TRUNCATE customers`,
			),
		);

		const fullResult = await pg.run(
			Effect.scoped(
				Effect.gen(function* () {
					const projector = yield* makePgProjector(projection, {
						name: subFull,
					});

					yield* Effect.forkScoped(
						projector.run({
							deadLetterAfter: 2,
							park: "aggregate",
							failureText: "full",
							retrySchedule: Schedule.spaced("5 millis"),
							pollInterval: "10 millis",
						}),
					);

					yield* eventually(projector.parked, (rows) => rows.length === 1);

					return yield* projector.parked;
				}),
			),
		);

		expect(fullResult[0]?.error).toContain("SqlError");
		expect(fullResult[0]?.error).toContain("customers_email_key");
	});

	it("keeps a handler's thrown Error as its class name and a tagged error as its tag under safe", async () => {
		const email = `grace-${crypto.randomUUID()}@example.org`;
		const id = `cus-throw-${crypto.randomUUID()}`;
		const subThrow = `customers-throw-${crypto.randomUUID()}`;
		const subTagged = `customers-tagged-${crypto.randomUUID()}`;
		const subCustom = `customers-custom-${crypto.randomUUID()}`;

		await pg.run(
			Effect.gen(function* () {
				const repo = yield* makePgRepository(customerRepoConfig);

				yield* repo.save(
					id,
					0,
					[
						new CustomerRegistered({
							_tag: "CustomerRegistered",
							id,
							email,
						}),
					],
					metadata,
				);
			}),
		);

		const throwing = defineProjection({
			name: "throwing_handler",
			on: [
				on(customerSource, {
					CustomerRegistered: (event) =>
						Effect.sync(() => {
							if (event.id === id) {
								throw new Error(`no such customer ${event.email}`);
							}
						}),
				}),
			],
		});

		const taggedFailing = defineProjection({
			name: "tagged_handler",
			on: [
				on(customerSource, {
					CustomerRegistered: (event) =>
						event.id === id
							? Effect.fail({
									_tag: "CustomerNotFound" as const,
									message: `no such customer ${event.email}`,
								})
							: Effect.void,
				}),
			],
		});

		const telemetry = makeTelemetry();

		const [thrownParked, taggedParked, customParked] = await pg.run(
			Effect.scoped(
				Effect.gen(function* () {
					const p1 = yield* makePgProjector(throwing, { name: subThrow });
					const p2 = yield* makePgProjector(taggedFailing, { name: subTagged });
					const p3 = yield* makePgProjector(throwing, { name: subCustom });

					yield* Effect.forkScoped(
						p1.run({
							deadLetterAfter: 2,
							park: "aggregate",
							failureText: "safe",
							retrySchedule: Schedule.spaced("5 millis"),
							pollInterval: "10 millis",
						}),
					);
					yield* Effect.forkScoped(
						p2.run({
							deadLetterAfter: 2,
							park: "aggregate",
							failureText: "safe",
							retrySchedule: Schedule.spaced("5 millis"),
							pollInterval: "10 millis",
						}),
					);
					yield* Effect.forkScoped(
						p3.run({
							deadLetterAfter: 2,
							park: "aggregate",
							failureText: () => "redacted-by-app",
							retrySchedule: Schedule.spaced("5 millis"),
							pollInterval: "10 millis",
						}),
					);

					yield* eventually(p1.parked, (rows) => rows.length === 1);
					yield* eventually(p2.parked, (rows) => rows.length === 1);
					yield* eventually(p3.parked, (rows) => rows.length === 1);

					return [
						(yield* p1.parked)[0]!,
						(yield* p2.parked)[0]!,
						(yield* p3.parked)[0]!,
					] as const;
				}),
			).pipe(Effect.provide(telemetry.layer)),
		);

		expect(thrownParked.error).toBe("Error");
		expect(thrownParked.error).not.toContain(email);

		expect(taggedParked.error).toBe("CustomerNotFound");
		expect(taggedParked.error).not.toContain(email);

		expect(customParked.error).toBe("redacted-by-app");

		for (const log of telemetry.logs) {
			expect(log.message).not.toContain(email);
			expect(log.cause).not.toContain(email);
		}
	});
});
