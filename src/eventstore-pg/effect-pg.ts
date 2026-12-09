import * as Pg from "@effect/sql-pg/PgClient";
import {
	bindAggregateIdFormatter,
	makeAggregateIdFormatter,
} from "@lemol/framework/core";
import { Context, Effect, Layer, Queue, Redacted } from "effect";
import { SqlClient } from "effect/sql/SqlClient";
import type { SqlError } from "effect/sql/SqlError";
import type { PgConnectOptions } from "./driver";
import { PgListener } from "./listener";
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
 * `PgListener` through Effect's Postgres client, for an application that
 * builds its own `PgClient` layer. `layerPg` already includes it.
 */
export const layerPgListener: Layer.Layer<never, never, Pg.PgClient> =
	Layer.effect(
		PgListener,
		Effect.map(Effect.service(Pg.PgClient), (pg): PgListener => ({
			listen: (channel, onPayload, onListening) =>
				Effect.gen(function* () {
					const notifications = yield* pg.listen(channel);

					yield* onListening;

					return yield* Effect.forever(
						Effect.flatMap(Queue.take(notifications), (notification) =>
							onPayload(notification.payload),
						),
					);
				}),
		})),
	);

/**
 * Postgres through `@effect/sql-pg`, Effect's own client. The Bun driver
 * exports a `layerPg` that takes the same options, so changing drivers is
 * changing the module this is imported from.
 */
export const layerPg = (
	options: PgConnectOptions,
): Layer.Layer<SqlClient | Pg.PgClient, SqlError> => {
	// One policy and one key for the store, made once with the layer: every
	// build of it hashes alike.
	const formatId = makeAggregateIdFormatter(options);

	return Layer.merge(
		options.notifications === false
			? Layer.empty
			: layerEventNotifications(options),
		layerPgListener,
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
		// The store's policy, bound to the client its repositories and
		// consumers read it from when they are built.
		Layer.tap((context) =>
			Effect.sync(() => {
				bindAggregateIdFormatter(Context.get(context, SqlClient), formatId);
			}),
		),
	);
};
