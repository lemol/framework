import type { ObservabilityOptions } from "@lemol/framework/core";
import { layerPgDriverNotifications } from "@lemol/framework/eventstore-pg";
import { layerPg as layerBunSql } from "@lemol/framework/eventstore-pg/bun-sql";
import {
	layerEventNotifications,
	layerPg as layerEffectPg,
} from "@lemol/framework/eventstore-pg/effect-pg";
import { Effect, Layer, ManagedRuntime } from "effect";
import { SqlClient } from "effect/sql/SqlClient";

/**
 * The database the Postgres suites run against. Each fixture works in a schema
 * of its own, so suites and files can run side by side in one database.
 */
const explicitUrl = process.env.FRAMEWORK_PG_URL;

export const pgUrl = explicitUrl ?? "postgres://localhost:5432/fw";

/**
 * Which driver the suites run on: `effect` (the default) or `bun`. Every
 * suite is written against `SqlClient` alone, so the same tests hold for both.
 */
export type PgDriverName = "effect" | "bun";

export const pgDrivers: ReadonlyArray<PgDriverName> = ["effect", "bun"];

const driverFromEnv = process.env.FRAMEWORK_PG_DRIVER ?? "effect";

if (driverFromEnv !== "effect" && driverFromEnv !== "bun") {
	throw new Error(
		`FRAMEWORK_PG_DRIVER must be effect or bun, not ${driverFromEnv}`,
	);
}

export const pgDriver: PgDriverName = driverFromEnv;

/**
 * The client layer of one schema. Both drivers also provide `PgListener`,
 * which a suite that listens reads beside `SqlClient`.
 */
export const pgClientLayer = (
	schema?: string,
	driver: PgDriverName = pgDriver,
	observability: ObservabilityOptions = {},
): Layer.Layer<SqlClient, unknown> =>
	(driver === "bun" ? layerBunSql : layerEffectPg)({
		url: pgUrl,
		schema,
		maxConnections: 8,
		// A suite that wants notifications adds `listening` itself.
		notifications: false,
		...observability,
	});

/**
 * `EventNotifications` through the driver under test. It leans on a service
 * the fixture's layer provides beside `SqlClient` — which one depends on the
 * driver, so the type does not say.
 */
export const listening = (pgDriver === "bun"
	? layerPgDriverNotifications()
	: layerEventNotifications()) as unknown as Layer.Layer<
	never,
	never,
	SqlClient
>;

const reachable = await Effect.runPromise(
	Effect.gen(function* () {
		const sql = yield* SqlClient;

		yield* sql`SELECT 1`;

		return true;
	}).pipe(
		Effect.provide(pgClientLayer()),
		Effect.timeout("5 seconds"),
		Effect.catchCause(() => Effect.succeed(false)),
	),
);

if (!reachable && explicitUrl !== undefined) {
	throw new Error(`FRAMEWORK_PG_URL is set but ${explicitUrl} is unreachable`);
}

if (!reachable) {
	console.warn(
		`Postgres is not reachable at ${pgUrl}; its suites are skipped. Set FRAMEWORK_PG_URL to run them.`,
	);
}

/** False only when no database was asked for and the default one is absent. */
export const pgAvailable = reachable;

export type PgServices = SqlClient;

export interface PgNode<R = never> {
	readonly run: <A, E>(
		effect: Effect.Effect<A, E, PgServices | R>,
	) => Promise<A>;
	readonly dispose: () => Promise<void>;
}

export interface PgFixture extends PgNode {
	readonly schema: string;
	/** The client layer, for building a node with more on top of it. */
	readonly layer: Layer.Layer<PgServices>;
	/**
	 * A store of its own on the same schema, through the driver under test,
	 * with `aggregateId` and its key set as the driver's layer takes them.
	 * Its connections close with the effect it is provided to.
	 */
	readonly store: (
		observability: ObservabilityOptions,
	) => Layer.Layer<PgServices>;
	/**
	 * Another process's worth of state on the same schema: its own connection
	 * pool and its own copies of whatever the layer builds.
	 */
	readonly node: <R, E>(
		layer: Layer.Layer<R, E, PgServices>,
	) => Promise<PgNode<R>>;
	/**
	 * Closes the nodes made so far, and their connections with them. A suite
	 * that makes a node per test on one fixture calls this between tests, or
	 * the pools add up to more connections than the server allows.
	 */
	readonly closeNodes: () => Promise<void>;
	readonly teardown: () => Promise<void>;
}

export interface PgFixtureOptions {
	/** The driver this fixture's nodes run on; `FRAMEWORK_PG_DRIVER` by default. */
	readonly driver?: PgDriverName | undefined;
}

export async function makePgFixture(
	options: PgFixtureOptions = {},
): Promise<PgFixture> {
	const schema = `t_${crypto.randomUUID().replaceAll("-", "")}`;
	const admin = ManagedRuntime.make(pgClientLayer());

	await admin.runPromise(
		Effect.gen(function* () {
			const sql = yield* SqlClient;

			yield* sql.unsafe(`CREATE SCHEMA "${schema}"`);
		}),
	);

	const layer = Layer.orDie(pgClientLayer(schema, options.driver));
	const nodes: Array<PgNode<any>> = [];

	const node = async <R, E>(
		extra: Layer.Layer<R, E, PgServices>,
	): Promise<PgNode<R>> => {
		const runtime = ManagedRuntime.make(Layer.provideMerge(extra, layer));

		const created: PgNode<R> = {
			run: (effect) => runtime.runPromise(effect),
			dispose: () => runtime.dispose(),
		};

		nodes.push(created);

		return created;
	};

	const main = await node(Layer.empty);

	const closeNodes = async () => {
		const extra = nodes.splice(1);

		await Promise.all(extra.map((each) => each.dispose()));
	};

	return {
		...main,
		schema,
		layer,
		store: (observability) =>
			Layer.orDie(pgClientLayer(schema, options.driver, observability)),
		node,
		closeNodes,
		teardown: async () => {
			await Promise.all(nodes.map((each) => each.dispose()));
			await admin.runPromise(
				Effect.gen(function* () {
					const sql = yield* SqlClient;

					yield* sql.unsafe(`DROP SCHEMA IF EXISTS "${schema}" CASCADE`);
				}),
			);
			await admin.dispose();
		},
	};
}
