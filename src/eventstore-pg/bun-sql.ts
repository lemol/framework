import { SQL } from "bun";
import { Effect, type Layer, Redacted, type Scope } from "effect";
import type { SqlClient } from "effect/sql/SqlClient";
import {
	type PgConnectOptions,
	PgDriver,
	type PgRows,
	type PgSession,
	layerPgDriver,
} from "./driver";

const sessionOver = (sql: {
	readonly unsafe: (text: string, values?: Array<any>) => PromiseLike<unknown>;
}): PgSession => ({
	// Without parameters Bun sends the text as it is, which is what transaction
	// control and multi-statement DDL need.
	query: async (text, params) =>
		(await (params.length === 0
			? sql.unsafe(text)
			: sql.unsafe(text, params as Array<any>))) as PgRows,
});

/**
 * Bun's built-in Postgres client as a driver. Nothing to install: it comes
 * with the runtime. The pool is closed with the scope.
 */
export const makeBunSqlDriver = (
	options: PgConnectOptions,
): Effect.Effect<PgDriver, never, Scope.Scope> =>
	Effect.map(
		Effect.acquireRelease(
			Effect.sync(
				() =>
					new SQL({
						url: Redacted.isRedacted(options.url)
							? Redacted.value(options.url)
							: options.url,
						// `int8` as `bigint`, as the framework expects of a driver.
						bigint: true,
						...(options.maxConnections === undefined
							? {}
							: { max: options.maxConnections }),
						...(options.schema === undefined
							? {}
							: { connection: { search_path: options.schema } }),
					}),
			),
			(sql) => Effect.promise(() => sql.close().catch(() => undefined)),
		),
		(sql): PgDriver => ({
			...sessionOver(sql),
			reserve: async () => {
				const reserved = await sql.reserve();

				return {
					...sessionOver(reserved),
					release: () => reserved.release(),
				};
			},
			listen: (channel, onNotify, onListening) =>
				sql.listen(channel, onNotify, onListening),
		}),
	);

/**
 * Postgres through Bun's built-in client. The Effect driver exports a
 * `layerPg` that takes the same options, so changing drivers is changing the
 * module this is imported from.
 */
export const layerPg = (
	options: PgConnectOptions,
): Layer.Layer<SqlClient | PgDriver> =>
	layerPgDriver(makeBunSqlDriver(options), options);
