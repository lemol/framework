import * as Pg from "@effect/sql-pg/PgClient";
import { layerObservability } from "@lemol/framework/core";
import { Effect, Layer, Queue, Redacted } from "effect";
import type { SqlClient } from "effect/sql/SqlClient";
import type { SqlError } from "effect/sql/SqlError";
import type { PgConnectOptions } from "./driver";
import {
	type ListenOptions,
	layerEventNotificationsFrom,
} from "./notifications";

/**
 * `EventNotifications` through Effect's Postgres client, for an application
 * that builds its own `PgClient` layer. `layerPg` already includes it.
 */
export const layerEventNotifications = (
	options: ListenOptions = {},
): Layer.Layer<never, never, Pg.PgClient | SqlClient> =>
	layerEventNotificationsFrom<Pg.PgClient>(
		Effect.fnUntraced(function* (channel, signal) {
			const pg = yield* Pg.PgClient;
			const notifications = yield* pg.listen(channel);

			yield* signal;

			return yield* Effect.forever(
				Effect.andThen(Queue.take(notifications), signal),
			);
		}),
		options,
	);

/**
 * Postgres through `@effect/sql-pg`, Effect's own client. The Bun driver
 * exports a `layerPg` that takes the same options, so changing drivers is
 * changing the module this is imported from.
 */
export const layerPg = (
	options: PgConnectOptions,
): Layer.Layer<SqlClient | Pg.PgClient, SqlError> => {
	const base = (
		options.notifications === false
			? Layer.empty
			: layerEventNotifications(options)
	).pipe(
		Layer.provideMerge(
			Pg.layer({
				url: Redacted.isRedacted(options.url)
					? options.url
					: Redacted.make(options.url),
				...(options.maxConnections === undefined
					? {}
					: { maxConnections: options.maxConnections }),
				...(options.schema === undefined
					? {}
					: { startupParameters: { search_path: options.schema } }),
			}),
		),
	);

	return options.aggregateId === undefined
		? base
		: Layer.merge(base, layerObservability(options));
};
