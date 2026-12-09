import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import { KeyDestroyNotifications, SubjectKeys } from "@lemol/framework/privacy";
import {
	installPgSubjectKeys,
	layerPgKeyDestroyNotifications,
	layerPgSubjectKeys,
} from "@lemol/framework/privacy-pg";
import { DateTime, Deferred, Effect, Layer, Queue } from "effect";
import { SqlClient } from "effect/sql/SqlClient";
import {
	type PgFixture,
	makePgFixture,
	pgAvailable,
	pgDrivers,
} from "../support/pg";
import { wrapLayer } from "../support/subject-keys-suite";

describe.skipIf(!pgAvailable).each([...pgDrivers])(
	"destroy notifications on Postgres through %s",
	(driver) => {
		let pg: PgFixture;

		beforeEach(async () => {
			pg = await makePgFixture({ driver });
			await pg.run(installPgSubjectKeys());
		});

		afterEach(() => pg.teardown());

		/** A node that only listens, and hands over what it hears. */
		const listener = async () => {
			const heard = Effect.runSync(Queue.unbounded<string>());
			const listening = Effect.runSync(Deferred.make<void>());

			// The subscription lives in the node's scope, as long as the node.
			const subscribed = Layer.effectDiscard(
				Effect.flatMap(
					Effect.service(KeyDestroyNotifications),
					(notifications) =>
						notifications.subscribe(
							(subject) => Queue.offer(heard, subject).pipe(Effect.asVoid),
							Deferred.succeed(listening, undefined).pipe(Effect.asVoid),
						),
				),
			).pipe(Layer.provide(layerPgKeyDestroyNotifications()));

			const node = await pg.node(subscribed);

			await node.run(
				Deferred.await(listening).pipe(Effect.timeout("5 seconds")),
			);

			return {
				next: () =>
					node.run(Queue.take(heard).pipe(Effect.timeout("2 seconds"))),
				size: () => node.run(Queue.size(heard)),
			};
		};

		const keysNode = () =>
			pg.node(
				layerPgSubjectKeys({ cacheFor: "1 hour" }).pipe(
					Layer.provideMerge(wrapLayer),
				),
			);

		it("a destroy on one node reaches every other node at once, not after the cache bound", async () => {
			const others = [await listener(), await listener()];
			const keys = await keysNode();

			await keys.run(
				Effect.gen(function* () {
					const subjectKeys = yield* SubjectKeys;

					yield* subjectKeys.keyFor("cus-1");
					yield* subjectKeys.destroy("cus-1");
				}),
			);

			for (const other of others) {
				expect(await other.next()).toBe("cus-1");
			}
		});

		it("a sweeper's destroy notifies, once", async () => {
			const other = await listener();
			const keys = await keysNode();

			await keys.run(
				Effect.flatMap(SubjectKeys, (k) =>
					k.keyFor("cus-old", {
						expiresAt: DateTime.subtract(DateTime.nowUnsafe(), { hours: 1 }),
					}),
				),
			);

			await keys.run(Effect.flatMap(SubjectKeys, (k) => k.sweepExpired()));
			await keys.run(Effect.flatMap(SubjectKeys, (k) => k.sweepExpired()));

			expect(await other.next()).toBe("cus-old");
			await Bun.sleep(200);
			expect(await other.size()).toBe(0);
		});

		it("a destroy whose transaction rolls back notifies nobody", async () => {
			const other = await listener();
			const keys = await keysNode();

			await keys.run(
				Effect.gen(function* () {
					const sql = yield* SqlClient;
					const subjectKeys = yield* SubjectKeys;

					yield* subjectKeys.keyFor("cus-kept");

					yield* sql
						.withTransaction(
							Effect.andThen(
								subjectKeys.destroy("cus-kept"),
								Effect.fail("changed my mind" as const),
							),
						)
						.pipe(Effect.ignore);

					yield* subjectKeys.destroy("cus-gone");
				}),
			);

			expect(await other.next()).toBe("cus-gone");

			const status = await keys.run(
				Effect.flatMap(SubjectKeys, (k) => k.status("cus-kept")),
			);

			expect(status.state).toBe("active");
		});
	},
);
