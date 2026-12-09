import { join } from "node:path";
import type {
	BatchStatement,
	BatchStatementResult,
} from "@lemol/framework/core";
import type { SqliteAsyncDatabase } from "@lemol/framework/eventstore-sqlite";
import { Miniflare } from "miniflare";

let miniflare: Miniflare | undefined;
let nextId = 0;

const start = async (): Promise<Miniflare> => {
	if (miniflare !== undefined) return miniflare;

	const built = await Bun.build({
		entrypoints: [join(import.meta.dir, "do-worker.ts")],
		target: "browser",
		format: "esm",
		external: ["cloudflare:workers"],
	});

	if (!built.success || built.outputs[0] === undefined) {
		throw new AggregateError(built.logs, "Could not bundle the test DO worker");
	}

	miniflare = new Miniflare({
		modules: true,
		script: await built.outputs[0].text(),
		compatibilityDate: "2026-01-01",
		durableObjects: {
			TEST_DO: { className: "TestSqlDO", useSQLite: true },
		},
	});

	return miniflare;
};

const reviveError = (payload: {
	readonly name?: string;
	readonly message?: string;
	readonly code?: string;
}): Error => {
	const error =
		payload.name === "RangeError"
			? new RangeError(payload.message ?? "")
			: new Error(payload.message ?? "");

	if (payload.code !== undefined) {
		Object.assign(error, { code: payload.code });
	}

	return error;
};

export interface DurableObjectTestHandle {
	readonly asyncDb: SqliteAsyncDatabase;
	readonly call: <T = unknown>(path: string, body?: unknown) => Promise<T>;
}

/**
 * A fresh SQLite-backed Durable Object in Miniflare. One Miniflare instance
 * serves the test run; each call gets a distinct object id and empty storage.
 */
export const openDurableObject = async (): Promise<DurableObjectTestHandle> => {
	const mf = await start();
	const id = `do-${++nextId}`;

	const call = async <T = unknown>(
		path: string,
		body?: unknown,
	): Promise<T> => {
		const response = await mf.dispatchFetch(
			`http://do.test${path}?do=${encodeURIComponent(id)}`,
			{
				method: "POST",
				headers: { "content-type": "application/json" },
				body: JSON.stringify(body ?? {}),
			},
		);

		const data = (await response.json()) as {
			readonly error?: {
				readonly name?: string;
				readonly message?: string;
				readonly code?: string;
			};
		};

		if (!response.ok && data.error !== undefined) {
			throw reviveError(data.error);
		}

		return data as T;
	};

	const asyncDb: SqliteAsyncDatabase = {
		all: async <T = unknown>(
			sql: string,
			...params: ReadonlyArray<unknown>
		) => {
			const data = await call<{ readonly result: ReadonlyArray<T> }>("/all", {
				sql,
				params,
			});

			return data.result;
		},
		get: async <T = unknown>(
			sql: string,
			...params: ReadonlyArray<unknown>
		) => {
			const data = await call<{
				readonly found: boolean;
				readonly result: T | null;
			}>("/get", { sql, params });

			return data.found ? (data.result as T) : undefined;
		},
		exec: async (sql: string) => {
			await call("/exec", { sql });
		},
		batch: async (
			statements: ReadonlyArray<BatchStatement>,
		): Promise<ReadonlyArray<BatchStatementResult>> => {
			const data = await call<{
				readonly result: ReadonlyArray<BatchStatementResult>;
			}>("/batch", { statements });

			return data.result;
		},
	};

	return { asyncDb, call };
};

export const closeDurableObject = async (): Promise<void> => {
	await miniflare?.dispose();
	miniflare = undefined;
};
