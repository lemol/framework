import { Database } from "bun:sqlite";
import { unlinkSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { DatabaseSync } from "node:sqlite";
import {
	type D1DatabaseLike,
	makeD1Database,
} from "@lemol/framework/eventstore-d1";
import { makeLibsqlDatabase } from "@lemol/framework/eventstore-libsql";
import type {
	SqliteAsyncDatabase,
	SqliteConnectOptions,
	SqliteDatabase,
} from "@lemol/framework/eventstore-sqlite";
import {
	layerSqlite as layerBunSqlite,
	makeBunSqliteAsyncDatabase,
	makeBunSqliteDatabase,
} from "@lemol/framework/eventstore-sqlite/bun-sqlite";
import {
	layerSqlite as layerNodeSqlite,
	makeNodeSqliteAsyncDatabase,
	makeNodeSqliteDatabase,
} from "@lemol/framework/eventstore-sqlite/node-sqlite";
import { createClient } from "@libsql/client";
import type { Layer } from "effect";
import { Miniflare } from "miniflare";

export interface SqliteHandle {
	readonly db: SqliteDatabase;
	readonly asyncDb: SqliteAsyncDatabase;
	readonly close: () => void;
}

export type SqliteDriver = readonly [
	name: string,
	open: () => SqliteHandle,
	layer: (
		options: SqliteConnectOptions,
	) => Layer.Layer<SqliteDatabase | SqliteAsyncDatabase>,
];

/** Every SQLite driver, each opening a fresh database in memory. */
export const sqliteDrivers: ReadonlyArray<SqliteDriver> = [
	[
		"bun:sqlite",
		() => {
			const raw = new Database(":memory:");

			return {
				db: makeBunSqliteDatabase(raw),
				asyncDb: makeBunSqliteAsyncDatabase(raw),
				close: () => raw.close(),
			};
		},
		layerBunSqlite,
	],
	[
		"node:sqlite",
		() => {
			const raw = new DatabaseSync(":memory:");

			return {
				db: makeNodeSqliteDatabase(raw),
				asyncDb: makeNodeSqliteAsyncDatabase(raw),
				close: () => raw.close(),
			};
		},
		layerNodeSqlite,
	],
];

let miniflare: Miniflare | undefined;

/**
 * A real D1, run locally by Miniflare on the runtime Cloudflare deploys. One
 * instance serves the whole test run; each call hands the database back empty.
 */
export const openD1 = async (): Promise<D1DatabaseLike> => {
	miniflare ??= new Miniflare({
		modules: true,
		script: "export default { fetch() { return new Response(null) } }",
		d1Databases: { DB: "framework-tests" },
	});

	const d1 = (await miniflare.getD1Database("DB")) as unknown as D1DatabaseLike;

	const tables = await d1
		.prepare(
			"SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%' AND name NOT LIKE '_cf_%'",
		)
		.all<{ readonly name: string }>();

	for (const table of tables.results ?? []) {
		// IF EXISTS: dropping a virtual table drops its shadow tables with it.
		await d1.prepare(`DROP TABLE IF EXISTS "${table.name}"`).run();
	}

	return d1;
};

export const closeD1 = async (): Promise<void> => {
	await miniflare?.dispose();
	miniflare = undefined;
};

export type AsyncSqliteDriver = readonly [
	name: string,
	open: () => Promise<{
		readonly db: SqliteAsyncDatabase;
		readonly close: () => void;
	}>,
];

/** Everything that answers as `SqliteAsyncDatabase`, D1 included. */
export const asyncSqliteDrivers: ReadonlyArray<AsyncSqliteDriver> = [
	...sqliteDrivers.map(([name, open]): AsyncSqliteDriver => [
		name,
		async () => {
			const handle = open();

			return { db: handle.asyncDb, close: handle.close };
		},
	]),
	[
		"Cloudflare D1",
		async () => ({ db: makeD1Database(await openD1()), close: () => {} }),
	],
	["libSQL", openLibsql],
];

/** A libSQL database on a local file, with no network. */
export async function openLibsql(): Promise<{
	readonly db: SqliteAsyncDatabase;
	readonly close: () => void;
}> {
	const path = join(
		tmpdir(),
		`framework-libsql-tests-${process.pid}-${Math.floor(Math.random() * 1_000_000_000)}.db`,
	);

	const client = createClient({ url: `file:${path}`, intMode: "bigint" });

	return {
		db: makeLibsqlDatabase(client),
		close: () => {
			client.close();

			try {
				unlinkSync(path);
			} catch {}
		},
	};
}
