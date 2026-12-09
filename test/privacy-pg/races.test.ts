import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import { SubjectKeyStore, SubjectKeys } from "@lemol/framework/privacy";
import {
	installPgSubjectKeys,
	layerPgSubjectKeys,
} from "@lemol/framework/privacy-pg";
import { Deferred, Effect, Layer } from "effect";
import { SqlClient } from "effect/sql/SqlClient";
import {
	type PgFixture,
	makePgFixture,
	pgAvailable,
	pgDrivers,
} from "../support/pg";
import { wrapLayer } from "../support/subject-keys-suite";

/**
 * The races the contract suite cannot pin down by timing alone: one side's
 * transaction is held open while the other runs.
 */
describe.skipIf(!pgAvailable).each([...pgDrivers])(
	"wrapped-key races on Postgres through %s",
	(driver) => {
		let pg: PgFixture;

		beforeEach(async () => {
			pg = await makePgFixture({ driver });
			await pg.run(installPgSubjectKeys());
		});

		afterEach(() => pg.teardown());

		const keysNode = () =>
			pg.node(
				layerPgSubjectKeys({ cacheFor: "1 hour" }).pipe(
					Layer.provideMerge(wrapLayer),
				),
			);

		/** Runs `effect` in a transaction that stays open until released. */
		const heldOpen = <A, E>(
			node: Awaited<ReturnType<typeof keysNode>>,
			effect: Effect.Effect<A, E, SubjectKeys | SubjectKeyStore>,
		) => {
			const written = Effect.runSync(Deferred.make<void>());
			const release = Effect.runSync(Deferred.make<void>());

			const done = node.run(
				Effect.flatMap(Effect.service(SqlClient), (sql) =>
					sql.withTransaction(
						Effect.gen(function* () {
							const result = yield* effect;

							yield* Deferred.succeed(written, undefined);
							yield* Deferred.await(release);

							return result;
						}),
					),
				),
			);

			return {
				written: () => Effect.runPromise(Deferred.await(written)),
				release: () => Effect.runSync(Deferred.succeed(release, undefined)),
				done,
			};
		};

		const destroyIn = (
			node: Awaited<ReturnType<typeof keysNode>>,
			subject: string,
		) => {
			let finished = false;

			const done = node
				.run(Effect.flatMap(SubjectKeys, (keys) => keys.destroy(subject)))
				.then(() => {
					finished = true;
				});

			return { finished: () => finished, done };
		};

		const liveVersions = (
			node: Awaited<ReturnType<typeof keysNode>>,
			subject: string,
		) =>
			node.run(
				Effect.map(
					Effect.flatMap(SubjectKeyStore, (store) => store.versions(subject)),
					(rows) =>
						rows
							.filter((row) => row.destroyedAt === undefined)
							.map((row) => row.version),
				),
			);

		it("a destroy waits for a rotation in flight, and destroys the version it wrote", async () => {
			const rotator = await keysNode();
			const eraser = await keysNode();

			await rotator.run(Effect.flatMap(SubjectKeys, (k) => k.keyFor("cus-1")));

			const rotation = heldOpen(
				rotator,
				Effect.flatMap(SubjectKeys, (k) => k.rotateSubject("cus-1")),
			);

			await rotation.written();

			const destroy = destroyIn(eraser, "cus-1");

			await Bun.sleep(300);

			expect(destroy.finished()).toBe(false);

			rotation.release();
			await rotation.done;
			await destroy.done;

			expect(await liveVersions(eraser, "cus-1")).toEqual([]);
		});

		it("a destroy of a subject being minted waits for the mint, and destroys it", async () => {
			const minter = await keysNode();
			const eraser = await keysNode();

			const mint = heldOpen(
				minter,
				Effect.flatMap(SubjectKeys, (k) => k.keyFor("cus-2")),
			);

			await mint.written();

			const destroy = destroyIn(eraser, "cus-2");

			await Bun.sleep(300);

			expect(destroy.finished()).toBe(false);

			mint.release();
			await mint.done;
			await destroy.done;

			expect(await liveVersions(eraser, "cus-2")).toEqual([]);

			const status = await eraser.run(
				Effect.flatMap(SubjectKeys, (k) => k.status("cus-2")),
			);

			expect(status.state).toBe("destroyed");
		});

		it("a rotation after a destroy in flight writes no new version", async () => {
			const rotator = await keysNode();
			const eraser = await keysNode();

			await rotator.run(Effect.flatMap(SubjectKeys, (k) => k.keyFor("cus-3")));

			const destroy = heldOpen(
				eraser,
				Effect.flatMap(SubjectKeys, (k) => k.destroy("cus-3")),
			);

			await destroy.written();

			const rotation = rotator.run(
				Effect.flatMap(SubjectKeys, (k) =>
					Effect.flip(k.rotateSubject("cus-3")),
				),
			);

			destroy.release();
			await destroy.done;

			expect((await rotation)._tag).toBe("SubjectForgotten");
			expect(await liveVersions(eraser, "cus-3")).toEqual([]);
		});
	},
);
