/** How the Postgres examples connect, and get a clean schema to work in. */
import type { ObservabilityOptions } from "@lemol/framework/core";
import { layerPg as layerBunSql } from "@lemol/framework/eventstore-pg/bun-sql";
import { layerPg as layerEffectPg } from "@lemol/framework/eventstore-pg/effect-pg";
import { Effect, Layer } from "effect";
import { SqlClient } from "effect/sql/SqlClient";

export const databaseUrl =
	process.env.DATABASE_URL ??
	process.env.FRAMEWORK_PG_URL ??
	"postgres://localhost:5432/fw";

// Changing drivers is changing which module `layerPg` comes from: Effect's own
// client (`@effect/sql-pg`), or the one built into Bun, with nothing to install.
export const layerPg =
	process.env.PG_DRIVER === "bun" ? layerBunSql : layerEffectPg;

/**
 * The schema an example works in: its own name, and `EXAMPLE_SCHEMA_SUFFIX`
 * when one is set, so runs sharing a database never drop each other's.
 */
export const exampleSchema = (name: string): string => {
	const suffix = process.env.EXAMPLE_SCHEMA_SUFFIX;

	return suffix === undefined || suffix === "" ? name : `${name}_${suffix}`;
};

/** Empties a schema, so an example can be run again against the same database. */
export const resetSchema = (name: string): Effect.Effect<void, unknown> =>
	Effect.gen(function* () {
		const sql = yield* SqlClient;
		const schema = exampleSchema(name);

		yield* sql.unsafe(`DROP SCHEMA IF EXISTS "${schema}" CASCADE`);
		yield* sql.unsafe(`CREATE SCHEMA "${schema}"`);
	}).pipe(
		Effect.provide(
			layerPg({ url: databaseUrl, maxConnections: 1, notifications: false }),
		),
	);

/**
 * A connection pool on that schema, with LISTEN/NOTIFY wake-ups, and how
 * its spans name an aggregate.
 */
export const layerSchema = (
	name: string,
	observability: ObservabilityOptions = {},
): Layer.Layer<SqlClient, unknown> =>
	layerPg({
		...observability,
		url: databaseUrl,
		schema: exampleSchema(name),
		maxConnections: 10,
	});

/** Both: a pool on a schema that starts empty. */
export const layerExampleDatabase = (
	schema: string,
	observability: ObservabilityOptions = {},
): Layer.Layer<SqlClient, unknown> =>
	Layer.unwrap(
		Effect.as(resetSchema(schema), layerSchema(schema, observability)),
	);
