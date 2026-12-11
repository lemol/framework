import { describe, expect, it } from "bun:test";
import { aggregateIdFormatterOf } from "@lemol/framework/core";
import { type D1DatabaseLike, layerD1 } from "@lemol/framework/eventstore-d1";
import {
	type DurableObjectStorageLike,
	layerDurableObject,
} from "@lemol/framework/eventstore-do";
import {
	SqliteAsyncDatabase,
	SqliteDatabase,
} from "@lemol/framework/eventstore-sqlite";
import * as bunSqlite from "@lemol/framework/eventstore-sqlite/bun-sqlite";
import * as nodeSqlite from "@lemol/framework/eventstore-sqlite/node-sqlite";
import * as sqlJs from "@lemol/framework/eventstore-sqlite/sql-js";
import { Effect, type Layer } from "effect";

const id = "ada@example.org";

/** Builds `store` afresh, in a runtime of its own, and hashes `id` with it. */
const hashOnce = (
	store: Layer.Layer<SqliteDatabase | SqliteAsyncDatabase>,
): Promise<readonly [string | undefined, string | undefined]> =>
	Effect.runPromise(
		Effect.gen(function* () {
			const db = yield* SqliteDatabase;
			const asyncDb = yield* SqliteAsyncDatabase;

			return [
				aggregateIdFormatterOf(db).format(id),
				aggregateIdFormatterOf(asyncDb).format(id),
			] as const;
		}).pipe(Effect.provide(store)),
	);

const hashAsyncOnce = (
	store: Layer.Layer<SqliteAsyncDatabase>,
): Promise<string | undefined> =>
	Effect.runPromise(
		Effect.map(Effect.service(SqliteAsyncDatabase), (db) =>
			aggregateIdFormatterOf(db).format(id),
		).pipe(Effect.provide(store)),
	);

// Never reached: building the layer only wraps the binding.
const d1 = {} as D1DatabaseLike;
const storage = {} as DurableObjectStorageLike;

describe("a store layer's random aggregate-id key", () => {
	it.each([
		["bun:sqlite", bunSqlite.layerSqlite],
		["node:sqlite", nodeSqlite.layerSqlite],
		["sql.js", sqlJs.layerSqlite],
	] as const)(
		"is made once per %s layer, not once per build",
		async (_name, layerSqlite) => {
			const store = layerSqlite({ dbPath: ":memory:", aggregateId: "hashed" });
			const [first, firstAsync] = await hashOnce(store);
			const [second, secondAsync] = await hashOnce(store);
			const [other] = await hashOnce(
				layerSqlite({ dbPath: ":memory:", aggregateId: "hashed" }),
			);

			expect(first).toMatch(/^[0-9a-f]{64}$/);
			expect(firstAsync).toBe(first);
			expect(second).toBe(first);
			expect(secondAsync).toBe(first);
			expect(other).not.toBe(first);
		},
	);

	it("is made once per layerDurableObject, not once per build", async () => {
		const store = layerDurableObject(storage, { aggregateId: "hashed" });
		const [first, firstAsync] = await hashOnce(store);
		const [second] = await hashOnce(store);
		const [other] = await hashOnce(
			layerDurableObject(storage, { aggregateId: "hashed" }),
		);

		expect(first).toMatch(/^[0-9a-f]{64}$/);
		expect(firstAsync).toBe(first);
		expect(second).toBe(first);
		expect(other).not.toBe(first);
	});

	it("is made once per layerD1, not once per build", async () => {
		const store = layerD1(d1, { aggregateId: "hashed" });
		const first = await hashAsyncOnce(store);
		const second = await hashAsyncOnce(store);
		const other = await hashAsyncOnce(layerD1(d1, { aggregateId: "hashed" }));

		expect(first).toMatch(/^[0-9a-f]{64}$/);
		expect(second).toBe(first);
		expect(other).not.toBe(first);
	});
});
