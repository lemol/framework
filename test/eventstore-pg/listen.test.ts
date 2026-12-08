import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import {
	EventNotifications,
	installPgEventStore,
	makePgRepository,
} from "@lemol/framework/eventstore-pg";
import { Effect } from "effect";
import { SqlClient } from "effect/sql/SqlClient";
import {
	type Counter,
	type CounterEvent,
	counted,
	counterConfig,
	metadata,
} from "../support/counter";
import {
	type PgFixture,
	listening,
	makePgFixture,
	pgAvailable,
} from "../support/pg";

describe.skipIf(!pgAvailable)("layerEventNotifications", () => {
	let pg: PgFixture;

	beforeAll(async () => {
		pg = await makePgFixture();
		await pg.run(installPgEventStore());
	});

	afterAll(() => pg.teardown());

	const repository = makePgRepository<string, Counter, CounterEvent>(
		counterConfig,
	);

	it("never signals when nothing listens, leaving consumers to poll", async () => {
		const outcome = await pg.run(
			Effect.gen(function* () {
				const notifications = yield* EventNotifications;

				expect(yield* notifications.count).toBe(0);

				return yield* notifications
					.changedSince(0)
					.pipe(Effect.timeoutOption("50 millis"));
			}),
		);

		expect(outcome._tag).toBe("None");
	});

	it("signals a listener on another connection pool when events are appended", async () => {
		const listener = await pg.node(listening);

		// Connecting counts as a signal, since anything sent before it was missed.
		const before = await listener.run(
			Effect.gen(function* () {
				const notifications = yield* EventNotifications;

				yield* notifications.changedSince(0);

				return yield* notifications.count;
			}).pipe(Effect.timeout("5 seconds")),
		);

		expect(before).toBeGreaterThanOrEqual(1);

		const quiet = await listener.run(
			Effect.flatMap(EventNotifications, (notifications) =>
				notifications
					.changedSince(before)
					.pipe(Effect.timeoutOption("100 millis")),
			),
		);

		expect(quiet._tag).toBe("None");

		await pg.run(
			Effect.flatMap(repository, (repo) =>
				repo.save("n1", 0, [counted("n1", 1n)], metadata),
			),
		);

		const after = await listener.run(
			Effect.gen(function* () {
				const notifications = yield* EventNotifications;

				yield* notifications.changedSince(before);

				return yield* notifications.count;
			}).pipe(Effect.timeout("5 seconds")),
		);

		expect(after).toBeGreaterThan(before);
	});

	it("stays silent for a write that rolls back", async () => {
		const listener = await pg.node(listening);

		const before = await listener.run(
			Effect.gen(function* () {
				const notifications = yield* EventNotifications;

				yield* notifications.changedSince(0);

				return yield* notifications.count;
			}).pipe(Effect.timeout("5 seconds")),
		);

		await pg.run(
			Effect.gen(function* () {
				const sql = yield* SqlClient;
				const repo = yield* repository;

				yield* Effect.result(
					sql.withTransaction(
						Effect.andThen(
							repo.save("n2", 0, [counted("n2", 1n)], metadata),
							Effect.fail("rejected"),
						),
					),
				);
			}),
		);

		const heard = await listener.run(
			Effect.flatMap(EventNotifications, (notifications) =>
				notifications
					.changedSince(before)
					.pipe(Effect.timeoutOption("150 millis")),
			),
		);

		expect(heard._tag).toBe("None");
	});
});
