import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import {
	SpanAttributes,
	Spans,
	aggregateIdFormatterOf,
} from "@lemol/framework/core";
import {
	EventNotifications,
	type PgConnectOptions,
	type PgDriver,
	installPgEventStore,
	layerPgDriver,
	makePgRepository,
} from "@lemol/framework/eventstore-pg";
import {
	layerPg as layerBunSql,
	makeBunSqlDriver,
} from "@lemol/framework/eventstore-pg/bun-sql";
import { layerPg as layerEffectPg } from "@lemol/framework/eventstore-pg/effect-pg";
import { Effect, Layer, ManagedRuntime } from "effect";
import { SqlClient } from "effect/sql/SqlClient";
import {
	type Counter,
	type CounterEvent,
	counted,
	counterConfig,
	metadata,
} from "../support/counter";
import {
	type PgFixture,
	makePgFixture,
	pgAvailable,
	pgUrl,
} from "../support/pg";
import { makeTelemetry } from "../support/telemetry";

type Connect = (
	options: PgConnectOptions,
) => Layer.Layer<SqlClient, unknown, never>;

/** A driver written by hand, as an application with its own client would. */
const layerHandwritten: Connect = (options) =>
	layerPgDriver(
		Effect.map(makeBunSqlDriver(options), (driver): PgDriver => ({
			query: driver.query,
			reserve: driver.reserve,
			describeError: (error) => ({
				sqlState: (error as { readonly errno?: string }).errno,
				constraint: (error as { readonly constraint?: string }).constraint,
			}),
		})),
		options,
	);

const drivers: ReadonlyArray<readonly [string, Connect, boolean]> = [
	["effect-pg", layerEffectPg, true],
	["bun-sql", layerBunSql, true],
	["a handwritten driver", layerHandwritten, false],
];

describe.skipIf(!pgAvailable).each(drivers)(
	"Postgres through %s",
	(_name, connect, listens) => {
		let pg: PgFixture;
		let runtime: ManagedRuntime.ManagedRuntime<SqlClient, unknown>;

		const run = <A, E>(effect: Effect.Effect<A, E, SqlClient>) =>
			runtime.runPromise(effect);

		const counters = makePgRepository<string, Counter, CounterEvent>(
			counterConfig,
		);

		beforeAll(async () => {
			pg = await makePgFixture();
			runtime = ManagedRuntime.make(
				connect({ url: pgUrl, schema: pg.schema, maxConnections: 4 }),
			);

			// Before the driver under test connects, so its listener finds the table.
			await pg.run(installPgEventStore());
			await run(
				Effect.gen(function* () {
					const sql = yield* SqlClient;

					yield* sql`CREATE TABLE things (id INTEGER PRIMARY KEY, name TEXT CONSTRAINT things_name UNIQUE)`;
				}),
			);
		});

		afterAll(async () => {
			await runtime.dispose();
			await pg.teardown();
		});

		it("returns the values the framework expects of a driver", async () => {
			const row = await run(
				Effect.gen(function* () {
					const sql = yield* SqlClient;

					const rows = yield* sql<Record<string, unknown>>`
						SELECT ${7}::int4 AS small,
							${9007199254740993n}::int8 AS big,
							${new Date("2026-01-02T03:04:05.000Z")}::timestamptz AS at,
							${JSON.stringify({ a: [1, "b"] })}::text::jsonb AS doc,
							pg_current_xact_id()::text AS xid,
							${null}::text AS nothing,
							${true}::boolean AS flag
					`;

					return rows[0];
				}),
			);

			expect(row?.small).toBe(7);
			expect(row?.big).toBe(9007199254740993n);
			expect(row?.at).toEqual(new Date("2026-01-02T03:04:05.000Z"));
			expect(row?.doc).toEqual({ a: [1, "b"] });
			expect(typeof row?.xid).toBe("string");
			expect(row?.nothing).toBeNull();
			expect(row?.flag).toBe(true);
		});

		it("names the constraint a unique violation broke", async () => {
			const error = await run(
				Effect.gen(function* () {
					const sql = yield* SqlClient;

					yield* sql`INSERT INTO things (id, name) VALUES (1, 'one')`;

					return yield* Effect.flip(
						sql`INSERT INTO things (id, name) VALUES (2, 'one')`,
					);
				}),
			);

			expect(error.reason._tag).toBe("UniqueViolation");
			expect((error.reason as { constraint?: string }).constraint).toBe(
				"things_name",
			);
		});

		it("tells a syntax error from a broken constraint", async () => {
			const tags = await run(
				Effect.gen(function* () {
					const sql = yield* SqlClient;
					const syntax = yield* Effect.flip(sql.unsafe("SELEKT 1"));

					const constraint = yield* Effect.flip(
						sql`INSERT INTO things (id, name) VALUES (${null}, 'none')`,
					);

					return [syntax.reason._tag, constraint.reason._tag];
				}),
			);

			expect(tags).toEqual(["SqlSyntaxError", "ConstraintError"]);
		});

		it("keeps a transaction on one connection, and undoes it on failure", async () => {
			const names = await run(
				Effect.gen(function* () {
					const sql = yield* SqlClient;

					yield* sql.withTransaction(
						Effect.gen(function* () {
							yield* sql`INSERT INTO things (id, name) VALUES (10, 'kept')`;

							// A nested transaction is a savepoint: it alone is undone.
							yield* Effect.ignore(
								sql.withTransaction(
									Effect.andThen(
										sql`INSERT INTO things (id, name) VALUES (11, 'inner')`,
										Effect.fail("undo the savepoint"),
									),
								),
							);
						}),
					);

					yield* Effect.ignore(
						sql.withTransaction(
							Effect.andThen(
								sql`INSERT INTO things (id, name) VALUES (12, 'lost')`,
								Effect.fail("undo it all"),
							),
						),
					);

					const rows = yield* sql<{ readonly name: string }>`
						SELECT name FROM things WHERE id >= 10 ORDER BY id
					`;

					return rows.map((row) => row.name);
				}),
			);

			expect(names).toEqual(["kept"]);
		});

		it("fails a commit that Postgres turned into a rollback", async () => {
			const outcome = await run(
				Effect.gen(function* () {
					const sql = yield* SqlClient;

					// The failure is swallowed, so nothing but the server knows the
					// transaction is already lost. The client reports it as a defect.
					const result = yield* Effect.exit(
						sql.withTransaction(
							Effect.andThen(
								sql`INSERT INTO things (id, name) VALUES (20, 'gone')`,
								Effect.ignore(sql.unsafe("SELECT 1 / 0")),
							),
						),
					);

					const rows = yield* sql`SELECT 1 FROM things WHERE id = 20`;

					return [result._tag, rows.length];
				}),
			);

			expect(outcome).toEqual(["Failure", 0]);
		});

		it("runs the event store, whichever driver is underneath", async () => {
			const loaded = await run(
				Effect.gen(function* () {
					const repository = yield* counters;

					yield* repository.save(
						"driver-1",
						0,
						[counted("driver-1", 2n), counted("driver-1", 3n)],
						metadata,
					);

					const conflict = yield* Effect.flip(
						repository.save("driver-1", 0, [counted("driver-1", 1n)], metadata),
					);

					return [yield* repository.load("driver-1"), conflict._tag] as const;
				}),
			);

			expect(loaded[0].state.total).toBe(5n);
			expect(loaded[0].version).toBe(2);
			expect(loaded[1]).toBe("ConcurrencyConflict");
		});

		it(
			listens
				? "wakes consumers when events are appended"
				: "leaves consumers on polling when it cannot listen",
			async () => {
				const heard = await run(
					Effect.gen(function* () {
						const repository = yield* counters;
						const notifications = yield* EventNotifications;

						if (listens) yield* notifications.changedSince(0);

						const before = yield* notifications.count;

						yield* repository.save(
							"driver-2",
							0,
							[counted("driver-2", 1n)],
							metadata,
						);

						return yield* notifications
							.changedSince(before)
							.pipe(Effect.timeoutOption(listens ? "5 seconds" : "200 millis"));
					}),
				);

				expect(heard._tag).toBe(listens ? "Some" : "None");
			},
		);

		it("hashes aggregate.id on spans when configured on the store layer", async () => {
			const telemetry = makeTelemetry();
			const id = `ada-${crypto.randomUUID()}@example.org`;
			const scoped = ManagedRuntime.make(
				Layer.mergeAll(
					connect({
						url: pgUrl,
						schema: pg.schema,
						notifications: false,
						aggregateId: "hashed",
					}),
					telemetry.layer,
				),
			);

			try {
				await scoped.runPromise(
					Effect.gen(function* () {
						const repository = yield* counters;

						yield* repository.save(id, 0, [counted(id, 1n)], metadata);
						yield* repository.load(id);
					}),
				);
			} finally {
				await scoped.dispose();
			}

			const [append] = telemetry.named(Spans.append);
			const [load] = telemetry.named(Spans.load);

			expect(append).toBeDefined();
			expect(load).toBeDefined();

			for (const span of telemetry.spans) {
				for (const value of span.attributes.values()) {
					expect(String(value)).not.toContain(id);
				}
			}

			const appendHash = append?.attributes.get(SpanAttributes.aggregateId);
			const loadHash = load?.attributes.get(SpanAttributes.aggregateId);

			expect(typeof appendHash).toBe("string");
			expect(appendHash).toBe(loadHash);
		});

		it("makes the random hash key once per store layer, not once per build", async () => {
			const id = "ada@example.org";

			const store = () =>
				connect({
					url: pgUrl,
					schema: pg.schema,
					notifications: false,
					aggregateId: "hashed",
				});

			// Each call builds `layer` afresh, in a runtime of its own.
			const hashOnce = (layer: Layer.Layer<SqlClient, unknown, never>) =>
				Effect.runPromise(
					Effect.map(Effect.service(SqlClient), (client) =>
						aggregateIdFormatterOf(client).format(id),
					).pipe(Effect.provide(layer)),
				);

			const layer = store();
			const first = await hashOnce(layer);
			const second = await hashOnce(layer);
			const other = await hashOnce(store());

			expect(first).toMatch(/^[0-9a-f]{64}$/);
			expect(second).toBe(first);
			expect(other).not.toBe(first);
		});
	},
);
