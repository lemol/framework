import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import {
	type PayloadTransform,
	forgotten,
	isSubjectForgotten,
	storageError,
} from "@lemol/framework/core";
import {
	installPgEventStore,
	makePgRepository,
} from "@lemol/framework/eventstore-pg";
import { SubjectKeys } from "@lemol/framework/privacy";
import {
	installPgSubjectKeys,
	layerPgSubjectKeys,
} from "@lemol/framework/privacy-pg";
import { Deferred, Effect, Layer, Schema } from "effect";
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
	makePgFixture,
	pgAvailable,
	pgDrivers,
} from "../support/pg";
import { wrapLayer } from "../support/subject-keys-suite";

const xor = (bytes: Uint8Array, key: Uint8Array): Uint8Array =>
	bytes.map((byte, index) => byte ^ (key[index % key.length] ?? 0));

const Sealed = Schema.Struct({
	sealed: Schema.String,
	keyId: Schema.String,
	version: Schema.Number,
});

interface Hooks {
	/** Runs in the append's transaction, once the subject's key is in hand. */
	readonly afterKey?: (() => Effect.Effect<void>) | undefined;
	/** Fails the append of this aggregate after its key is made. */
	readonly failFor?: string | undefined;
}

/**
 * The payload sealed under its aggregate's key: the transform an application
 * writes over `SubjectKeys`, enough to show what an append does with it.
 */
const sealedUnder = (
	keys: SubjectKeys,
	hooks: Hooks = {},
): PayloadTransform => ({
	encode: (json, context) =>
		Effect.gen(function* () {
			const key = yield* keys.keyFor(context.aggregateId);

			yield* hooks.afterKey?.() ?? Effect.void;

			if (hooks.failFor === context.aggregateId) {
				return yield* Effect.fail(storageError("Refused", undefined));
			}

			return {
				sealed: Buffer.from(
					xor(new TextEncoder().encode(JSON.stringify(json)), key.key),
				).toString("base64"),
				keyId: key.keyId,
				version: key.version,
			};
		}).pipe(
			Effect.catchTag("SubjectForgotten", () => Effect.succeed(forgotten)),
			Effect.catchTag("KeyWrapError", (error) =>
				Effect.fail(storageError("Failed to unwrap", error)),
			),
		),
	decode: (payload) =>
		Effect.gen(function* () {
			const sealed = Schema.decodeUnknownSync(Sealed)(payload);
			const key = yield* keys.open(sealed.keyId, sealed.version);

			return JSON.parse(
				new TextDecoder().decode(
					xor(Buffer.from(sealed.sealed, "base64"), key),
				),
			) as Schema.Json;
		}).pipe(
			Effect.catchTag("SubjectForgotten", () => Effect.succeed(forgotten)),
			Effect.catchTag("KeyWrapError", (error) =>
				Effect.fail(storageError("Failed to unwrap", error)),
			),
		),
});

const repository = (hooks?: Hooks) =>
	Effect.flatMap(Effect.service(SubjectKeys), (keys) =>
		makePgRepository<string, Counter, CounterEvent>({
			...counterConfig,
			payload: sealedUnder(keys, hooks),
		}),
	);

const appendOne = (aggregate: string, version: number, hooks?: Hooks) =>
	Effect.flatMap(repository(hooks), (repo) =>
		repo.append(aggregate, version, [counted(aggregate, 1n)], metadata),
	);

const outcome = <A, E, R>(effect: Effect.Effect<A, E, R>) =>
	effect.pipe(
		Effect.as("success"),
		Effect.catch((error) =>
			Effect.succeed(
				isSubjectForgotten(error)
					? "SubjectForgotten"
					: ((error as { readonly _tag?: string })._tag ?? "error"),
			),
		),
	);

describe.skipIf(!pgAvailable).each([...pgDrivers])(
	"subject keys at append time on Postgres through %s",
	(driver) => {
		let pg: PgFixture;

		beforeEach(async () => {
			pg = await makePgFixture({ driver });
			await pg.run(installPgEventStore());
			await pg.run(installPgSubjectKeys());
		});

		afterEach(() => pg.teardown());

		const keysNode = (options: { readonly notifications?: boolean } = {}) =>
			pg.node(
				layerPgSubjectKeys({ cacheFor: "1 hour", ...options }).pipe(
					Layer.provideMerge(wrapLayer),
				),
			);

		it("a key minted by an append commits with it, or not at all", async () => {
			const node = await keysNode();

			const result = await node.run(
				Effect.gen(function* () {
					const keys = yield* SubjectKeys;

					const failed = yield* outcome(
						appendOne("cus-1", 0, { failFor: "cus-1" }),
					);

					const afterFailure = (yield* keys.status("cus-1")).state;

					yield* appendOne("cus-1", 0);

					const afterSuccess = (yield* keys.status("cus-1")).state;
					const loaded = yield* Effect.flatMap(repository(), (repo) =>
						repo.load("cus-1"),
					);

					return {
						failed,
						afterFailure,
						afterSuccess,
						total: loaded.state.total,
					};
				}),
			);

			expect(result).toEqual({
				failed: "StorageError",
				afterFailure: "unknown",
				afterSuccess: "active",
				total: 1n,
			});
		});

		it("an append holds its subject's key until it commits, so a destroy waits for it", async () => {
			const writer = await keysNode();
			const eraser = await keysNode();

			await writer.run(appendOne("cus-2", 0));

			const keyed = Effect.runSync(Deferred.make<void>());
			const release = Effect.runSync(Deferred.make<void>());

			const appending = writer.run(
				appendOne("cus-2", 1, {
					afterKey: () =>
						Effect.andThen(
							Deferred.succeed(keyed, undefined),
							Deferred.await(release),
						),
				}),
			);

			await Effect.runPromise(Deferred.await(keyed));

			let destroyed = false;

			const destroying = eraser
				.run(Effect.flatMap(SubjectKeys, (keys) => keys.destroy("cus-2")))
				.then(() => {
					destroyed = true;
				});

			await Bun.sleep(300);

			expect(destroyed).toBe(false);

			Effect.runSync(Deferred.succeed(release, undefined));

			const written = await appending;

			await destroying;

			expect(written.map((event) => event.version)).toEqual([2]);

			const after = await writer.run(
				outcome(Effect.flatMap(repository(), (repo) => repo.load("cus-2"))),
			);

			expect(after).toBe("SubjectForgotten");
		});

		it("a node whose cache still holds a destroyed key cannot append with it", async () => {
			// Neither node hears the other: only the row stands between them.
			const writer = await keysNode({ notifications: false });
			const eraser = await keysNode({ notifications: false });

			await writer.run(appendOne("cus-3", 0));
			await eraser.run(
				Effect.flatMap(SubjectKeys, (keys) => keys.destroy("cus-3")),
			);

			const result = await writer.run(
				Effect.gen(function* () {
					const sql = yield* SqlClient;
					const append = yield* outcome(appendOne("cus-3", 1));

					const rows = yield* sql<{ readonly count: number }>`
						SELECT count(*)::int AS count FROM events WHERE aggregate_id = 'cus-3'
					`;

					return { append, events: rows[0]?.count };
				}),
			);

			expect(result).toEqual({ append: "SubjectForgotten", events: 1 });
		});
	},
);

describe.skipIf(!pgAvailable)("a key store on a client of its own", () => {
	let app: PgFixture;
	let keysDatabase: PgFixture;

	beforeEach(async () => {
		app = await makePgFixture();
		keysDatabase = await makePgFixture();
		await app.run(installPgEventStore());
		await keysDatabase.run(installPgSubjectKeys());
	});

	afterEach(async () => {
		await app.teardown();
		await keysDatabase.teardown();
	});

	it("keeps its keys apart from the events, made before the append", async () => {
		const node = await app.node(
			layerPgSubjectKeys({ cacheFor: "1 hour" }).pipe(
				Layer.provideMerge(wrapLayer),
				Layer.provide(keysDatabase.layer),
			),
		);

		const result = await node.run(
			Effect.gen(function* () {
				const sql = yield* SqlClient;
				const keys = yield* SubjectKeys;

				yield* appendOne("cus-1", 0);

				const failed = yield* outcome(
					appendOne("cus-2", 0, { failFor: "cus-2" }),
				);

				const tables = yield* sql<{ readonly name: string }>`
					SELECT table_name AS name FROM information_schema.tables
					WHERE table_schema = ${app.schema} AND table_name = 'subject_keys'
				`;

				return {
					failed,
					appTables: tables.length,
					first: (yield* keys.status("cus-1")).state,
					// Made on the keys' own client, so the failed append kept it.
					second: (yield* keys.status("cus-2")).state,
				};
			}),
		);

		const held = await keysDatabase.run(
			Effect.gen(function* () {
				const sql = yield* SqlClient;

				const rows = yield* sql<{ readonly subject: string }>`
					SELECT subject FROM subject_keys ORDER BY subject
				`;

				return rows.map((row) => row.subject);
			}),
		);

		expect(result).toEqual({
			failed: "StorageError",
			appTables: 0,
			first: "active",
			second: "active",
		});
		expect(held).toEqual(["cus-1", "cus-2"]);
	});
});
