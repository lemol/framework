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

	it("prunes nothing unless asked to", async () => {
		const node = await pg.node(
			Layer.orDie(layerPgQueues({ pollInterval: "20 millis" })),
		);

		const result = await node.run(
			Effect.gen(function* () {
				const notes = yield* makeOutbox({ name: "notes", schema: Note });

				yield* notes.publish({ text: "a" });
				yield* Effect.forkScoped(notes.relay(() => Effect.void));

				yield* eventually(states, (counts) => counts["notes completed"] === 1);

				// Older than any retention the test above sets, and still there.
				yield* Effect.sleep("1500 millis");

				return yield* states;
			}).pipe(Effect.scoped),
		);

		expect(result).toEqual({ "notes completed": 1 });
	}, 15_000);
});
