import { Effect } from "effect";

/**
 * Looks until `check` holds, for about five seconds, and resolves to what it
 * saw last. Other transactions anywhere in the cluster move the horizon, so
 * Postgres tests wait for a state instead of asserting the first one they see.
 */
export const eventually = <A, E, R>(
	effect: Effect.Effect<A, E, R>,
	check: (value: A) => boolean,
): Effect.Effect<A, E, R> =>
	Effect.gen(function* () {
		for (let attempt = 0; ; attempt++) {
			const value = yield* effect;

			if (check(value) || attempt >= 200) return value;

			yield* Effect.sleep("25 millis");
		}
	});
