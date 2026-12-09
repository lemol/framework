import { PgListener, quoteIdentifier } from "@lemol/framework/eventstore-pg";
import { KeyDestroyNotifications } from "@lemol/framework/privacy";
import { Effect, Layer, Schedule } from "effect";
import { SqlClient } from "effect/sql/SqlClient";
import { DEFAULT_SUBJECT_KEYS_TABLE } from "./schema";

export interface PgKeyDestroyNotificationsOptions {
	/** The wrapped-key table; `subject_keys` by default. */
	readonly table?: string | undefined;
	/** How to space out attempts to listen again after the connection drops. */
	readonly reconnect?: Schedule.Schedule<unknown> | undefined;
}

const defaultReconnect = Schedule.min([
	Schedule.exponential("250 millis"),
	Schedule.spaced("15 seconds"),
]);

/**
 * Destroys, heard through `LISTEN` on the key table's channel, so every
 * instance drops a destroyed key from its cache at once instead of after
 * `cacheFor`. It listens through the `PgListener` of the client in context:
 * the key store's own, when the keys live apart.
 *
 * Nothing is sent from here: the Postgres store notifies in the transaction
 * that destroys, so a destroy that rolls back tells nobody. A listener that
 * (re)connects may have missed some, and has every key dropped.
 */
export const layerPgKeyDestroyNotifications = (
	options: PgKeyDestroyNotificationsOptions = {},
): Layer.Layer<never, never, SqlClient> =>
	Layer.effect(
		KeyDestroyNotifications,
		Effect.gen(function* () {
			const sql = (yield* SqlClient).withoutTransforms();
			const listener = yield* PgListener;
			const table = quoteIdentifier(
				options.table ?? DEFAULT_SUBJECT_KEYS_TABLE,
			);

			const notifications: KeyDestroyNotifications = {
				notify: () => Effect.void,
				subscribe: (onDestroy, onReset = Effect.void) => {
					const round = Effect.scoped(
						Effect.gen(function* () {
							const rows = yield* sql<{ readonly channel: string | null }>`
								SELECT 'fw_keys_' || md5(n.nspname || '.' || c.relname) AS channel
								FROM pg_class c
								JOIN pg_namespace n ON n.oid = c.relnamespace
								WHERE c.oid = to_regclass(${table})
							`;

							const channel = rows[0]?.channel;

							// Ordinary on a first start, before the table is installed.
							if (!channel) return yield* Effect.sleep("250 millis");

							return yield* listener.listen(channel, onDestroy, onReset);
						}),
					);

					return round.pipe(
						Effect.tapError((error) =>
							Effect.logWarning(
								"Lost the key destroy listener; keys stay cached for cacheFor",
								error,
							),
						),
						Effect.retry(options.reconnect ?? defaultReconnect),
						Effect.ignore,
						Effect.andThen(Effect.sleep("250 millis")),
						Effect.forever,
						Effect.annotateLogs({ module: "@lemol/framework/privacy-pg" }),
						Effect.forkScoped,
						Effect.asVoid,
					);
				},
			};

			return notifications;
		}),
	);
