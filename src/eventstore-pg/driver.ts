import {
	type ObservabilityOptions,
	bindAggregateIdFormatter,
	makeAggregateIdFormatter,
} from "@lemol/framework/core";
import {
	Context,
	Effect,
	Layer,
	type Redacted,
	type Scope,
	Stream,
} from "effect";
import * as Reactivity from "effect/reactivity/Reactivity";
import * as SqlClient from "effect/sql/SqlClient";
import type { Connection } from "effect/sql/SqlConnection";
import {
	AuthenticationError,
	AuthorizationError,
	ConnectionError,
	ConstraintError,
	DeadlockError,
	LockTimeoutError,
	SerializationError,
	SqlError,
	type SqlErrorReason,
	SqlSyntaxError,
	StatementTimeoutError,
	UniqueViolation,
	UnknownError,
} from "effect/sql/SqlError";
import * as Statement from "effect/sql/Statement";
import { PgListener } from "./listener";
import {
	type ListenOptions,
	layerEventNotificationsFrom,
} from "./notifications";

/**
 * Rows as objects keyed by column. If the driver reports the command a
 * statement completed as, pass it along: Postgres answers `COMMIT` with
 * `ROLLBACK` when the transaction had already failed, and that tag is the
 * only way to tell.
 */
export type PgRows = ReadonlyArray<object> & {
	readonly command?: string | undefined;
};

/** One connection's worth of a driver, or a pool that picks one per call. */
export interface PgSession {
	/** Runs one statement with positional parameters (`$1`, `$2`, …). */
	readonly query: (
		sql: string,
		params: ReadonlyArray<unknown>,
	) => Promise<PgRows>;
}

export interface PgReservedSession extends PgSession {
	readonly release: () => void | Promise<void>;
}

/**
 * The little a Postgres driver has to do for the framework. Everything else —
 * statements, transactions, savepoints, error types — is built on top, as an
 * Effect `SqlClient`, so the same modules run on any driver that fits this.
 *
 * What the framework expects of the values a driver returns: `int8` as
 * `bigint`, `int4` as `number`, `timestamptz` as `Date`, `jsonb` parsed.
 */
export interface PgDriver extends PgSession {
	/** Takes one connection out of the pool, for a transaction to run on. */
	readonly reserve: () => Promise<PgReservedSession>;
	/**
	 * Subscribes to a channel. `onNotify` is given each notification's
	 * payload. `onListening` is to be called each time the subscription is
	 * established, the first time and after a reconnect. A driver without this
	 * leaves consumers on polling.
	 */
	readonly listen?:
		| ((
				channel: string,
				onNotify: (payload: string) => void,
				onListening: () => void,
		  ) => Promise<{ readonly unlisten: () => Promise<unknown> }>)
		| undefined;
	/**
	 * Reads the SQLSTATE and the constraint out of what `query` rejects with.
	 * By default they are taken from a five-character `code` or `errno`, and
	 * from `constraint`, which covers the drivers in common use.
	 */
	readonly describeError?:
		| ((error: unknown) => {
				readonly sqlState?: string | undefined;
				readonly constraint?: string | undefined;
		  })
		| undefined;
}

export const PgDriver = Context.Service<PgDriver>(
	"@lemol/framework/eventstore-pg/PgDriver",
);

const SQL_STATE = /^[0-9A-Z]{5}$/;

const describeError = (error: unknown) => {
	const fields = (error ?? {}) as {
		readonly code?: unknown;
		readonly errno?: unknown;
		readonly constraint?: unknown;
	};

	const sqlState = [fields.code, fields.errno].find(
		(value): value is string =>
			typeof value === "string" && SQL_STATE.test(value),
	);

	return {
		sqlState,
		constraint:
			typeof fields.constraint === "string" ? fields.constraint : undefined,
	};
};

/** The driver's failure as the error every module already knows how to read. */
const classify = (
	driver: PgDriver,
	operation: string,
	cause: unknown,
): SqlError => {
	const { sqlState, constraint } = (driver.describeError ?? describeError)(
		cause,
	);

	const props = {
		cause,
		message: cause instanceof Error ? cause.message : String(cause),
		operation,
	};

	const reason = (): SqlErrorReason => {
		if (sqlState === undefined) return new UnknownError(props);

		if (sqlState.startsWith("08")) return new ConnectionError(props);

		if (sqlState.startsWith("28")) return new AuthenticationError(props);

		if (sqlState === "42501") return new AuthorizationError(props);

		if (sqlState.startsWith("42")) return new SqlSyntaxError(props);

		if (sqlState === "23505") {
			return new UniqueViolation({
				...props,
				constraint: constraint?.trim() || "unknown",
			});
		}

		if (sqlState.startsWith("23")) return new ConstraintError(props);

		if (sqlState === "40P01") return new DeadlockError(props);

		if (sqlState === "40001") return new SerializationError(props);

		if (sqlState === "55P03") return new LockTimeoutError(props);

		if (sqlState === "57014") return new StatementTimeoutError(props);

		return new UnknownError(props);
	};

	return new SqlError({ reason: reason() });
};

const escape = Statement.defaultEscape('"');

const compiler = Statement.makeCompiler({
	dialect: "pg",
	placeholder: (index) => `$${index}`,
	onIdentifier: escape,
	onRecordUpdate: (placeholders, alias, columns, values, returning) => [
		`(values ${placeholders}) AS ${alias}${columns}${returning ? ` RETURNING ${returning[0]}` : ""}`,
		returning ? values.flat().concat(returning[1]) : values.flat(),
	],
	onCustom: () => ["", []],
});

const connectionOver = (driver: PgDriver, session: PgSession): Connection => {
	const run = (sql: string, params: ReadonlyArray<unknown>) =>
		Effect.tryPromise({
			try: () => session.query(sql, params),
			catch: (cause) => classify(driver, "execute", cause),
		});

	const rows: Connection["execute"] = (sql, params, transformRows) =>
		Effect.map(run(sql, params), (result) =>
			transformRows ? transformRows(result) : result,
		);

	const values: Connection["executeValues"] = (sql, params) =>
		Effect.map(run(sql, params), (result) =>
			result.map((row) => Object.values(row)),
		);

	return {
		execute: rows,
		executeUnprepared: rows,
		executeRaw: run,
		executeValues: values,
		executeValuesUnprepared: values,
		executeStream: (sql, params, transformRows) =>
			Stream.fromIterableEffect(rows(sql, params, transformRows)),
	};
};

/** Postgres answers `COMMIT` with `ROLLBACK` when the transaction had failed. */
const commit = (connection: Connection): Effect.Effect<void, SqlError> =>
	Effect.flatMap(connection.executeRaw("COMMIT", []), (result) =>
		(result as PgRows).command === "ROLLBACK"
			? Effect.fail(
					new SqlError({
						reason: new UnknownError({
							cause: new Error("COMMIT rolled back an aborted transaction"),
							message: "COMMIT rolled back an aborted transaction",
							operation: "commit",
						}),
					}),
				)
			: Effect.void,
	);

/** An Effect `SqlClient` over a driver. */
export const makePgDriverClient = (
	driver: PgDriver,
): Effect.Effect<SqlClient.SqlClient, never, Reactivity.Reactivity> =>
	SqlClient.make({
		acquirer: Effect.succeed(connectionOver(driver, driver)),
		transactionAcquirer: Effect.map(
			Effect.acquireRelease(
				Effect.tryPromise({
					try: () => driver.reserve(),
					catch: (cause) => classify(driver, "reserve", cause),
				}),
				(session) =>
					Effect.ignore(Effect.tryPromise(async () => session.release())),
			),
			(session) => connectionOver(driver, session),
		),
		compiler,
		commit,
		// The name `SqlClient.driver` reports: this module, whichever `PgDriver`
		// (Bun's, or one the caller brings) runs under it.
		driver: "@lemol/framework/eventstore-pg",
		spanAttributes: [["db.system.name", "postgresql"]],
	});

export interface PgDriverLayerOptions
	extends ListenOptions, ObservabilityOptions {
	/** Wake consumers through `LISTEN`, when the driver can. Defaults to true. */
	readonly notifications?: boolean | undefined;
}

/** What every driver's `layerPg` takes, so that they are interchangeable. */
export interface PgConnectOptions extends PgDriverLayerOptions {
	readonly url: string | Redacted.Redacted<string>;
	/** The `search_path` of every connection. */
	readonly schema?: string | undefined;
	readonly maxConnections?: number | undefined;
}

/**
 * `EventNotifications` through the driver in context, for an application that
 * assembles its layers by hand. `layerPgDriver` already includes it.
 */
export const layerPgDriverNotifications = (
	options: ListenOptions = {},
): Layer.Layer<never, never, PgDriver | SqlClient.SqlClient> =>
	layerEventNotificationsFrom<PgDriver>(
		(channel, signal) =>
			Effect.flatMap(Effect.service(PgDriver), (driver) => {
				const listen = driver.listen;

				// Nothing to hear from: the default never signals either.
				if (listen === undefined) return Effect.never;

				const wake = () => {
					Effect.runFork(signal);
				};

				return Effect.andThen(
					Effect.acquireRelease(
						Effect.tryPromise(() => listen(channel, wake, wake)),
						(subscription) =>
							Effect.ignore(Effect.tryPromise(() => subscription.unlisten())),
					),
					Effect.never,
				);
			}),
		options,
	);

/**
 * `PgListener` through the driver in context, for an application that
 * assembles its layers by hand. `layerPgDriver` already includes it. A driver
 * that cannot listen hears nothing, as the default does.
 */
export const layerPgDriverListener: Layer.Layer<never, never, PgDriver> =
	Layer.effect(
		PgListener,
		Effect.map(Effect.service(PgDriver), (driver): PgListener => ({
			listen: (channel, onPayload, onListening) => {
				const listen = driver.listen;

				if (listen === undefined) return Effect.never;

				return Effect.andThen(
					Effect.acquireRelease(
						Effect.tryPromise(() =>
							listen(
								channel,
								(payload) => {
									Effect.runFork(onPayload(payload));
								},
								() => {
									Effect.runFork(onListening);
								},
							),
						),
						(subscription) =>
							Effect.ignore(Effect.tryPromise(() => subscription.unlisten())),
					),
					Effect.never,
				);
			},
		})),
	);

/**
 * Everything the Postgres modules need, from one driver: the `SqlClient` they
 * query through, and — if the driver can listen — the notifications that spare
 * consumers their polling interval.
 */
export const layerPgDriver = <E, R>(
	acquire: Effect.Effect<PgDriver, E, R>,
	options: PgDriverLayerOptions = {},
): Layer.Layer<SqlClient.SqlClient | PgDriver, E, Exclude<R, Scope.Scope>> => {
	// One policy and one key for the store, made once with the layer: every
	// build of it hashes alike.
	const formatId = makeAggregateIdFormatter(options);

	const client = Layer.effect(
		SqlClient.SqlClient,
		Effect.flatMap(Effect.service(PgDriver), (driver) =>
			Effect.map(makePgDriverClient(driver), (client) =>
				bindAggregateIdFormatter(client, formatId),
			),
		),
	).pipe(Layer.provide(Reactivity.layer));

	const notifications =
		options.notifications === false
			? Layer.empty
			: layerPgDriverNotifications(options);

	return Layer.provideMerge(
		Layer.mergeAll(
			client,
			Layer.provide(notifications, client),
			layerPgDriverListener,
		),
		Layer.effect(PgDriver, acquire),
	) as Layer.Layer<SqlClient.SqlClient | PgDriver, E, Exclude<R, Scope.Scope>>;
};
