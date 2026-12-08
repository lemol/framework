import {
	Cause,
	Context,
	Effect,
	Layer,
	Schedule,
	type Scope,
	Stream,
	SubscriptionRef,
} from "effect";
import { SqlClient } from "effect/sql/SqlClient";
import { DEFAULT_EVENTS_TABLE, quoteIdentifier } from "./schema";

/**
 * A hint that the log may have grown, so a consumer need not wait out its
 * polling interval. It is only ever a hint: a consumer that never hears one
 * still finds every event by polling.
 *
 * The counter exists to close the gap between "found nothing" and "started
 * waiting": a consumer notes the count before it reads, and afterwards waits
 * for the count to pass that, so a signal that lands in between is not lost.
 */
export interface EventNotifications {
	readonly count: Effect.Effect<number>;
	/** Suspends until the count has moved past `since`. */
	readonly changedSince: (since: number) => Effect.Effect<void>;
}

/** Defaults to never signalling, which leaves consumers on polling alone. */
export const EventNotifications = Context.Reference<EventNotifications>(
	"@lemol/framework/eventstore-pg/EventNotifications",
	{
		defaultValue: () => ({
			count: Effect.succeed(0),
			changedSince: () => Effect.never,
		}),
	},
);

export interface ListenOptions {
	readonly eventsTable?: string | undefined;
	/** How to space out attempts to listen again after the connection drops. */
	readonly reconnect?: Schedule.Schedule<unknown> | undefined;
}

/**
 * How one driver listens. It subscribes to `channel` and runs `signal` on
 * every notification, and once each time the subscription is established —
 * what was sent while nothing listened is gone, so connecting is itself a
 * reason to look. It keeps running for as long as the subscription is alive,
 * and ends, either way, when it is lost.
 */
export type Listen<R> = (
	channel: string,
	signal: Effect.Effect<void>,
) => Effect.Effect<unknown, unknown, R | Scope.Scope>;

const defaultReconnect = Schedule.min([
	Schedule.exponential("250 millis"),
	Schedule.spaced("15 seconds"),
]);

/**
 * Feeds `EventNotifications` from `LISTEN` on the channel the events table's
 * trigger notifies, through whichever driver `listen` speaks for. It holds one
 * subscription for as long as the layer lives, however many consumers wait on
 * it, and a subscription that is lost is taken up again, forever.
 */
export const layerEventNotificationsFrom = <R>(
	listen: Listen<R>,
	options: ListenOptions = {},
): Layer.Layer<never, never, Exclude<R, Scope.Scope> | SqlClient> =>
	Layer.effect(
		EventNotifications,
		Effect.gen(function* () {
			const sql = (yield* SqlClient).withoutTransforms();
			const count = yield* SubscriptionRef.make(0);
			const table = options.eventsTable ?? DEFAULT_EVENTS_TABLE;

			const round = Effect.scoped(
				Effect.gen(function* () {
					// The trigger derives the channel from the table's schema, so
					// resolve the name the way a query would.
					const rows = yield* sql<{ readonly channel: string | null }>`
						SELECT 'es_' || md5(n.nspname || '.' || c.relname) AS channel
						FROM pg_class c
						JOIN pg_namespace n ON n.oid = c.relnamespace
						WHERE c.oid = to_regclass(${quoteIdentifier(table)})
					`;

					const channel = rows[0]?.channel;

					// Ordinary on a first start, where this layer is built before the
					// schema is installed: look again shortly, without complaint.
					if (!channel) return yield* Effect.sleep("250 millis");

					let established = false;

					const signal = Effect.andThen(
						Effect.sync(() => {
							established = true;
						}),
						SubscriptionRef.update(count, (n) => n + 1),
					);

					// Losing a listener that was working ends this round without an
					// error, so the next one starts its backoff from the beginning.
					yield* listen(channel, signal).pipe(
						Effect.catchCause((cause) =>
							Cause.hasInterruptsOnly(cause) || !established
								? Effect.failCause(cause)
								: Effect.logWarning(
										"Lost the event notification listener",
										cause,
									),
						),
					);
				}),
			);

			yield* round.pipe(
				Effect.tapError((error) =>
					Effect.logWarning(
						"Could not start the event notification listener",
						error,
					),
				),
				Effect.retry(options.reconnect ?? defaultReconnect),
				Effect.ignore,
				Effect.andThen(Effect.sleep("250 millis")),
				Effect.forever,
				Effect.annotateLogs({ module: "@lemol/framework/eventstore-pg" }),
				Effect.forkScoped,
			);

			return {
				count: SubscriptionRef.get(count),
				changedSince: (since) =>
					SubscriptionRef.changes(count).pipe(
						Stream.filter((current) => current > since),
						Stream.runHead,
						Effect.asVoid,
					),
			};
		}),
	) as Layer.Layer<never, never, Exclude<R, Scope.Scope> | SqlClient>;
