/**
 * Per-subject keys on Postgres: the wrapped-key table, its store and the
 * notifications that tell every instance of a destroy at once.
 *
 * The table lives beside the events by default, reached through the
 * application's `SqlClient`: a key is made in the transaction of the append
 * that first uses it, and every backup of the data is then a backup of the
 * keys — a restore brings a forgotten subject back until the erasures are
 * applied again. Provide this layer a client of its own, on another database,
 * to give the keys a backup retention as short as the erasure deadline; a key
 * is then made before the append, and committed whether the append is or not.
 *
 * @module privacy-pg
 */
import {
	type KeyWrap,
	SubjectKeyStore,
	type SubjectKeys,
	type SubjectKeysOptions,
	layerSubjectKeys,
} from "@lemol/framework/privacy";
import { Layer } from "effect";
import type { SqlClient } from "effect/sql/SqlClient";
import {
	type PgKeyDestroyNotificationsOptions,
	layerPgKeyDestroyNotifications,
} from "./notifications";
import { type PgSubjectKeyStoreOptions, layerPgSubjectKeyStore } from "./store";

export * from "./schema";
export * from "./store";
export * from "./notifications";
export * from "./subjects";
export * from "./access";
export * from "./kept-apart";

export interface PgSubjectKeysOptions
	extends
		SubjectKeysOptions,
		PgSubjectKeyStoreOptions,
		PgKeyDestroyNotificationsOptions {
	/**
	 * Hear destroys through `LISTEN`, so a destroyed key leaves every cache at
	 * once. Defaults to true; without it, `cacheFor` is the whole of the delay.
	 */
	readonly notifications?: boolean | undefined;
}

/**
 * `SubjectKeys` on Postgres, with the store it reads, over the `SqlClient`
 * in context — the application's unless this layer is given another.
 */
export const layerPgSubjectKeys = (
	options: PgSubjectKeysOptions = {},
): Layer.Layer<SubjectKeys | SubjectKeyStore, never, SqlClient | KeyWrap> =>
	layerSubjectKeys(options).pipe(
		Layer.provideMerge(layerPgSubjectKeyStore(options)),
		Layer.provide(
			options.notifications === false
				? Layer.empty
				: layerPgKeyDestroyNotifications(options),
		),
	);
export * from "./erasure";
export * from "./find-values";
