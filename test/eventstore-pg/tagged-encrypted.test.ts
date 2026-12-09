import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import {
	installPgEventStore,
	makePgTaggedEventStore,
} from "@lemol/framework/eventstore-pg";
import { SubjectKeys, encrypted } from "@lemol/framework/privacy";
import {
	installPgSubjectKeys,
	layerPgSubjectKeys,
} from "@lemol/framework/privacy-pg";
import { Effect, Layer } from "effect";
import { SqlClient } from "effect/sql/SqlClient";
import { customerSource, registered } from "../support/customer";
import {
	type PgFixture,
	makePgFixture,
	pgAvailable,
	pgDrivers,
} from "../support/pg";
import { wrapLayer } from "../support/subject-keys-suite";
describe.skipIf(!pgAvailable).each([...pgDrivers])(
	"protected tagged events on %s",
	(driver) => {
		let pg: PgFixture;
		beforeEach(async () => {
			pg = await makePgFixture({ driver });
			await pg.run(installPgEventStore());
			await pg.run(installPgSubjectKeys());
		});
		afterEach(() => pg.teardown());
		it("stores ciphertext and reads erased fields", async () => {
			const node = await pg.node(
				layerPgSubjectKeys().pipe(Layer.provideMerge(wrapLayer)),
			);

			await node.run(
				Effect.gen(function* () {
					const store = yield* makePgTaggedEventStore({
						...customerSource,
						protect: encrypted(),
					});

					yield* store.appendIf([
						{
							event: registered("a", "Secret Name", "secret@example.com"),
							tags: ["customer"],
						},
					]);
					const sql = yield* SqlClient;
					const raw = JSON.stringify(yield* sql`SELECT payload FROM events`);

					expect(raw).not.toContain("Secret Name");
					expect(raw).not.toContain("2026-01-02T03:04:05.000Z");
					expect(raw).not.toContain("secret@example.com");
					const keys = yield* SubjectKeys;

					yield* keys.destroy("a");
					const result = yield* store.query({
						items: [{ tags: ["customer"] }],
					});

					expect(result.events[0]?.event).toEqual({
						_tag: "CustomerRegistered",
						id: "a",
						name: "",
						email: "erased@invalid.example",
						since: new Date(0),
					});
					expect(result.events[0]?.stored?.erased?.toSorted()).toEqual([
						"email",
						"name",
						"registeredAt",
					]);
				}),
			);
		});
	},
);
