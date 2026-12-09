import { Context, Effect, type Scope } from "effect";

/**
 * `LISTEN` on a channel, with each notification's payload, through whichever
 * driver the application connects with. Both drivers' `layerPg` provide it; a
 * module that needs to hear who a notification is about, and not only that
 * one came, reads it beside `SqlClient` and never imports a driver.
 */
export interface PgListener {
	/**
	 * Listens on `channel` for as long as the scope lives. Runs `onPayload` for
	 * every notification, and `onListening` each time the subscription is
	 * established — the first time and after a reconnect — since what was sent
	 * while nothing listened is gone. Ends, failing, when the subscription is
	 * lost and the driver does not take it up again.
	 */
	readonly listen: (
		channel: string,
		onPayload: (payload: string) => Effect.Effect<void>,
		onListening: Effect.Effect<void>,
	) => Effect.Effect<never, unknown, Scope.Scope>;
}

/** Defaults to hearing nothing, which leaves a listener on its own bounds. */
export const PgListener = Context.Reference<PgListener>(
	"@lemol/framework/eventstore-pg/PgListener",
	{ defaultValue: () => ({ listen: () => Effect.never }) },
);
