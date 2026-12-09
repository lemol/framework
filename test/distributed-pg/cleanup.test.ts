import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import { layerPgQueues, makeOutbox } from "@lemol/framework/distributed-pg";
import { Effect, Layer, Schema } from "effect";
import { SqlClient } from "effect/sql/SqlClient";
import { eventually } from "../support/eventually";
import { type PgFixture, makePgFixture, pgAvailable } from "../support/pg";

const Note = Schema.Struct({ text: Schema.String });

/** Rows of the queue table, by queue and state. */
const states = Effect.gen(function* () {
	const sql = yield* SqlClient;

	const rows = yield* sql<{
		readonly queue: string;
		readonly state: string;
		readonly count: string;
	}>`
		SELECT queue_name AS queue, state, count(*)::text AS count
		FROM effect_queue GROUP BY queue_name, state
	`;

	return Object.fromEntries(
		rows.map((row) => [`${row.queue} ${row.state}`, Number(row.count)]),
	);
});

describe.skipIf(!pgAvailable)("layerPgQueues cleanup", () => {
	let pg: PgFixture;

	beforeEach(async () => {
		pg = await makePgFixture();
	});

	afterEach(() => pg.teardown());

	it("prunes completed messages and keeps dead letters and pending ones", async () => {
		const node = await pg.node(
			Layer.orDie(
				layerPgQueues({
					pollInterval: "20 millis",
					cleanup: { olderThan: "1 second", every: "100 millis" },
				}),
			),
		);

		const result = await node.run(
			Effect.gen(function* () {
				const notes = yield* makeOutbox({
					name: "notes",
					schema: Note,
					maxAttempts: 1,
				});

				const idle = yield* makeOutbox({ name: "idle", schema: Note });

				for (const text of ["a", "b", "c", "d", "fail"]) {
					yield* notes.publish({ text }, { id: text });
				}

				yield* idle.publish({ text: "waiting" });

				yield* Effect.forkScoped(
					notes.relay((note) =>
						note.text === "fail" ? Effect.fail("refused") : Effect.void,
					),
				);

				return yield* eventually(
					states,
					(counts) =>
						counts["notes completed"] === undefined &&
						counts["notes failed"] === 1,
				);
			}).pipe(Effect.scoped),
		);

		expect(result).toEqual({
			"notes failed": 1,
			"idle pending": 1,
		});
	}, 15_000);

	it("prunes nothing unless asked to, and a week by default when asked", async () => {
		const writer = await pg.node(
			Layer.orDie(layerPgQueues({ pollInterval: "20 millis" })),
		);

		await writer.run(
			Effect.gen(function* () {
				const notes = yield* makeOutbox({ name: "notes", schema: Note });

				yield* notes.publish({ text: "a" });
				yield* Effect.forkScoped(notes.relay(() => Effect.void));

				yield* eventually(states, (counts) => counts["notes completed"] === 1);
			}).pipe(Effect.scoped),
		);

		await writer.dispose();

		// Completed eight days ago: past the default week, inside Effect's own
		// default of 30 days.
		await pg.run(
			Effect.flatMap(
				Effect.service(SqlClient),
				(sql) =>
					sql`UPDATE effect_queue SET updated_at = updated_at - interval '8 days'`,
			),
		);

		for (const cleanup of [undefined, false] as const) {
			const node = await pg.node(
				Layer.orDie(layerPgQueues({ pollInterval: "20 millis", cleanup })),
			);

			// A cleanup layer prunes as it starts; give it longer than that.
			await node.run(Effect.sleep("300 millis"));
			await node.dispose();

			expect(await pg.run(states)).toEqual({ "notes completed": 1 });
		}

		const enabled = await pg.node(
			Layer.orDie(layerPgQueues({ pollInterval: "20 millis", cleanup: true })),
		);

		const left = await enabled.run(
			eventually(states, (counts) => Object.keys(counts).length === 0),
		);

		expect(left).toEqual({});
	}, 15_000);

	it("prunes moved and cancelled scheduled rows, and keeps pending ones", async () => {
		const scheduledStates = Effect.gen(function* () {
			const sql = yield* SqlClient;

			const rows = yield* sql<{
				readonly state: string;
				readonly count: string;
			}>`
				SELECT state, count(*)::text AS count
				FROM effect_queue_scheduled GROUP BY state
			`;

			return Object.fromEntries(
				rows.map((row) => [row.state, Number(row.count)]),
			);
		});

		const node = await pg.node(
			Layer.orDie(
				layerPgQueues({
					pollInterval: "20 millis",
					cleanup: { olderThan: "1 second", every: "100 millis" },
				}),
			),
		);

		const result = await node.run(
			Effect.gen(function* () {
				const notes = yield* makeOutbox({ name: "notes", schema: Note });
				const now = Date.now();

				yield* notes.publish(
					{ text: "due" },
					{ id: "moved-row", deliverAt: new Date(now - 1000) },
				);
				yield* notes.publish(
					{ text: "cancel-me" },
					{ id: "cancelled-row", deliverAt: new Date(now + 60_000) },
				);
				yield* notes.publish(
					{ text: "still-waiting" },
					{ id: "pending-row", deliverAt: new Date(now + 60_000) },
				);

				yield* notes.cancel("cancelled-row");
				yield* Effect.forkScoped(notes.relay(() => Effect.void));

				yield* eventually(
					scheduledStates,
					(counts) =>
						counts.moved === 1 &&
						counts.cancelled === 1 &&
						counts.pending === 1,
				);

				return yield* eventually(
					scheduledStates,
					(counts) =>
						counts.moved === undefined &&
						counts.cancelled === undefined &&
						counts.pending === 1,
				);
			}).pipe(Effect.scoped),
		);

		expect(result).toEqual({ pending: 1 });
	}, 15_000);

	it("validates cleanup retention and interval options", () => {
		expect(() => layerPgQueues({ cleanup: { olderThan: -1 } })).toThrow(
			RangeError,
		);
		expect(() => layerPgQueues({ cleanup: { every: 0 } })).toThrow(RangeError);
		expect(() =>
			layerPgQueues({ cleanup: { every: Number.POSITIVE_INFINITY } }),
		).toThrow(RangeError);
		expect(() =>
			layerPgQueues({ cleanup: { olderThan: Number.POSITIVE_INFINITY } }),
		).not.toThrow();
	});
});
