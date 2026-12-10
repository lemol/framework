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

interface DurableObjectDispatchResponse {
	readonly ok: boolean;
	readonly json: () => Promise<unknown>;
}

type DurableObjectDispatcher = (
	url: string,
	init: {
		readonly method: string;
		readonly headers: Record<string, string>;
		readonly body: string;
	},
) => Promise<DurableObjectDispatchResponse>;

const CONNECTION_RESET_CODES: ReadonlySet<string> = new Set([
	"ECONNRESET",
	"ECONNREFUSED",
	"EPIPE",
	"ETIMEDOUT",
	"UND_ERR_SOCKET",
	"UND_ERR_CONNECT",
	"UND_ERR_CONNECT_TIMEOUT",
	"UND_ERR_HEADERS_TIMEOUT",
	"UND_ERR_BODY_TIMEOUT",
]);

const CONNECTION_RESET_PATTERN =
	/ECONNRESET|socket hang up|fetch failed|connection reset|connection refused|broken pipe|terminated|other side closed|network connection lost/i;

/**
 * Whether a failure of the dispatch itself is a dropped connection to the
 * local workerd. A reset carries a transport code or message somewhere down
 * its cause chain. It never sees an answer from the object: callers classify
 * only dispatch and body-read failures with it, so an assertion or a 400
 * payload can never be mistaken for a reset no matter what its message says.
 */
export const isConnectionResetError = (error: unknown): boolean => {
	let current: unknown = error;
	const seen = new Set<unknown>();

	while (typeof current === "object" && current !== null) {
		if (seen.has(current)) {
			return false;
		}

		seen.add(current);

		const { code, message } = current as {
			readonly code?: unknown;
			readonly message?: unknown;
		};

		if (typeof code === "string" && CONNECTION_RESET_CODES.has(code)) {
			return true;
		}

		if (typeof message === "string" && CONNECTION_RESET_PATTERN.test(message)) {
			return true;
		}

		current = (current as { readonly cause?: unknown }).cause;
	}

	return false;
};

const postToObject = (
	dispatch: DurableObjectDispatcher,
	id: string,
	path: string,
	body: unknown,
): Promise<DurableObjectDispatchResponse> =>
	dispatch(`http://do.test${path}?do=${encodeURIComponent(id)}`, {
		method: "POST",
		headers: { "content-type": "application/json" },
		body: JSON.stringify(body ?? {}),
	});

const readCallPayload = <T>(
	response: DurableObjectDispatchResponse,
	data: unknown,
): T => {
	const error = (
		data as {
			readonly error?: {
				readonly name?: string;
				readonly message?: string;
				readonly code?: string;
			};
		}
	).error;

	if (!response.ok && error !== undefined) {
		throw reviveError(error);
	}

	return data as T;
};

/**
 * A caller that survives one dropped connection to the local workerd, for the
 * self-contained `/check/*` calls of `handle.call`: each check builds its own
 * tables on whichever object answers it, so a fresh object is a clean retry
 * with nothing to replay. Only a failure of the dispatch itself (no HTTP
 * answer, or a body that cannot be read) is classified with
 * `isConnectionResetError` and retried. The revived answer payload is
 * checked outside that `try`, so an answer from the object, including a 400
 * whose message happens to match the reset pattern, is thrown as-is and
 * never retried.
 */
export const makeDurableObjectCaller = (
	dispatch: DurableObjectDispatcher,
	objectId: string,
	mintFreshId: () => string,
): DurableObjectTestHandle["call"] => {
	const attempt = (
		id: string,
		path: string,
		body: unknown,
	): Promise<{
		readonly response: DurableObjectDispatchResponse;
		readonly data: unknown;
	}> =>
		postToObject(dispatch, id, path, body).then(async (response) => ({
			response,
			data: await response.json(),
		}));

	return async <T = unknown>(path: string, body?: unknown): Promise<T> => {
		let first: Awaited<ReturnType<typeof attempt>>;

		try {
			first = await attempt(objectId, path, body);
		} catch (error) {
			if (!isConnectionResetError(error)) {
				throw error;
			}

			const second = await attempt(mintFreshId(), path, body);

			return readCallPayload<T>(second.response, second.data);
		}

		return readCallPayload<T>(first.response, first.data);
	};
};

/**
 * One shot at the object, with no retry. The `asyncDb` calls form a stateful
 * sequence on a single object (create, then write, then read), so replaying
 * one statement on a fresh object would swap the transport reset for a
 * misleading SQL failure on empty storage. A dropped connection surfaces
 * as-is; `isConnectionResetError` tells it apart from a failed assertion.
 */
export const makeDurableObjectSingleCall = (
	dispatch: DurableObjectDispatcher,
	objectId: string,
): DurableObjectTestHandle["call"] => {
	return async <T = unknown>(path: string, body?: unknown): Promise<T> => {
		const response = await postToObject(dispatch, objectId, path, body);

		return readCallPayload<T>(response, await response.json());
	};
};

/**
 * A fresh SQLite-backed Durable Object in Miniflare. One Miniflare instance
 * serves the test run; each call gets a distinct object id and empty storage.
 */
/** The shared Miniflare's dispatch, for a test that calls an object with no retry. */
export const durableObjectDispatcher =
	async (): Promise<DurableObjectDispatcher> => {
		const mf = await start();

		return (url, init) => mf.dispatchFetch(url, init);
	};

export const openDurableObject = async (): Promise<DurableObjectTestHandle> => {
	const dispatch = await durableObjectDispatcher();
	const id = `do-${++nextId}`;

	const call = makeDurableObjectCaller(dispatch, id, () => `do-${++nextId}`);

	// Stateful, unlike the self-contained checks above: one statement going
	// again on a fresh object would read empty storage, so no retry here.
	const single = makeDurableObjectSingleCall(dispatch, id);

	const asyncDb: SqliteAsyncDatabase = {
		all: async <T = unknown>(
			sql: string,
			...params: ReadonlyArray<unknown>
		) => {
			const data = await single<{ readonly result: ReadonlyArray<T> }>("/all", {
				sql,
				params,
			});

			return data.result;
		},
		get: async <T = unknown>(
			sql: string,
			...params: ReadonlyArray<unknown>
		) => {
			const data = await single<{
				readonly found: boolean;
				readonly result: T | null;
			}>("/get", { sql, params });

			return data.found ? (data.result as T) : undefined;
		},
		exec: async (sql: string) => {
			await single("/exec", { sql });
		},
		batch: async (
			statements: ReadonlyArray<BatchStatement>,
		): Promise<ReadonlyArray<BatchStatementResult>> => {
			const data = await single<{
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
