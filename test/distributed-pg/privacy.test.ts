import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import { personal, PolicyViolation } from "@lemol/framework/core";
import { layerPgQueues, makeOutbox } from "@lemol/framework/distributed-pg";
import { installPgEventStore } from "@lemol/framework/eventstore-pg";
import { installPgCommandBus } from "@lemol/framework/monolith-pg";
import { describePrivacy, gdpr, layerPrivacy } from "@lemol/framework/privacy";
import {
	installPgSubjectKeys,
	layerPgSubjectKeys,
} from "@lemol/framework/privacy-pg";
import { Cause, Effect, Exit, Layer, Schedule, Schema } from "effect";
import { SqlClient } from "effect/sql/SqlClient";
import { eventually } from "../support/eventually";
import { type PgFixture, makePgFixture, pgAvailable } from "../support/pg";
import { wrapLayer } from "../support/subject-keys-suite";

/** A message whose email is declared. */
const Welcome = Schema.Struct({
	id: Schema.String,
	email: personal(Schema.String, {
		category: "contact",
		erased: "",
		subject: "id",
	}),
});

const email = "ada@example.org";

const defectOf = (exit: Exit.Exit<unknown, unknown>): unknown =>
	Exit.isFailure(exit) ? Cause.squash(exit.cause) : undefined;

describe.skipIf(!pgAvailable)("queues under layerPrivacy on Postgres", () => {
	let pg: PgFixture;

	beforeEach(async () => {
		pg = await makePgFixture();
		await pg.run(installPgEventStore());
		await pg.run(installPgCommandBus());
		await pg.run(installPgSubjectKeys());
	});

	afterEach(() => pg.teardown());

	const keys = layerPgSubjectKeys().pipe(Layer.provideMerge(wrapLayer));
	const queues = layerPgQueues({ pollInterval: "10 millis" });

	/** Publishes one message, relays it to a failing delivery, and answers its last failure. */
	const fails = (options: {
		readonly failureText?: "full" | undefined;
		readonly failureTextReason?: string | undefined;
	}) =>
		Effect.scoped(
			Effect.gen(function* () {
				const sql = yield* SqlClient;
				const name = `welcome-${crypto.randomUUID()}`;

				const outbox = yield* makeOutbox({
					name,
					schema: Welcome,
					maxAttempts: 1,
					retrySchedule: Schedule.spaced("5 millis"),
				});

				const id = yield* outbox.publish({ id: "mem-1", email });

				yield* Effect.forkScoped(
					outbox.relay(
						(message) =>
							Effect.sync(() => {
								throw new Error(`cannot welcome ${message.email}`);
							}),
						options,
					),
				);

				const row = yield* eventually(
					sql<{
						readonly state: string;
						readonly last_failure: string | null;
					}>`
						SELECT state, last_failure FROM effect_queue
						WHERE queue_name = ${name} AND id = ${id}
					`.pipe(Effect.map((rows) => rows[0])),
					(found) => found?.state === "failed",
				);

				return { name, lastFailure: row?.last_failure ?? "" };
			}),
		);

	it("under gdpr() and nothing else, a relay of declared messages keeps no value in its failure", async () => {
		const node = await pg.node(
			Layer.mergeAll(
				queues,
				layerPrivacy(gdpr()).pipe(Layer.provideMerge(keys)),
			),
		);

		const { lastFailure } = await node.run(fails({}));

		expect(lastFailure).not.toBe("");
		expect(lastFailure).not.toContain(email);
	});

	it("with no layerPrivacy, the relay keeps the full text, as before", async () => {
		const node = await pg.node(Layer.mergeAll(queues, keys));

		const { lastFailure } = await node.run(fails({}));

		expect(lastFailure).toContain(email);
	});

	it("under gdpr(), full failure text on a relay fails when it starts without a reason, and is listed as an override with one", async () => {
		const node = await pg.node(
			Layer.mergeAll(
				queues,
				layerPrivacy(gdpr()).pipe(Layer.provideMerge(keys)),
			),
		);

		const refused = await node.run(
			Effect.scoped(
				Effect.flatMap(
					makeOutbox({ name: "loud", schema: Welcome }),
					(outbox) => outbox.relay(() => Effect.void, { failureText: "full" }),
				),
			).pipe(Effect.exit),
		);

		expect(defectOf(refused)).toBeInstanceOf(PolicyViolation);
		expect((defectOf(refused) as PolicyViolation).findings).toMatchObject([
			{
				rule: "failure-text",
				source: "loud",
				schema: "queue",
				path: "failureText",
				clause: "GDPR Art. 5(1)(f)",
			},
		]);

		const reason = "the mail provider is inside the processing agreement";
		const { name, lastFailure } = await node.run(
			fails({ failureText: "full", failureTextReason: reason }),
		);

		expect(lastFailure).toContain(email);

		const described = await node.run(describePrivacy());

		expect(described.filter((entry) => entry.from === "override")).toEqual([
			expect.objectContaining({
				setting: "failure-text",
				value: "full",
				place: name,
				reason,
			}),
		]);
	});
});
