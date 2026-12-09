import { describe, expect, it } from "bun:test";
import {
	CommandBus,
	type EventListener,
	SpanAttributes,
	Spans,
	defineProjection,
	layerObservability,
	on,
	storageError,
} from "@lemol/framework/core";
import {
	AsyncSQLiteRepository,
	SQLiteRepository,
	SqliteAsyncDatabase,
	SqliteDatabase,
} from "@lemol/framework/eventstore-sqlite";
import {
	makeBatchCommandBusLayer,
	makeCommandBusLayer,
} from "@lemol/framework/monolith-sqlite";
import {
	execute,
	makeSqliteBatchProjector,
	makeSqliteEventStoreSchemaSql,
	makeSqliteProjector,
} from "@lemol/framework/utils-sqlite";
import { Context, Effect, Layer, Result } from "effect";
import {
	type Counter,
	type CounterCommand,
	type CounterEvent,
	CounterEventCodec,
	counted,
	counterConfig,
	counterWorkflows,
} from "../support/counter";
import { sqliteDrivers } from "../support/sqlite";
import { makeTelemetry } from "../support/telemetry";

const counterSource = {
	aggregateType: "Counter",
	events: CounterEventCodec,
	schemaVersion: 1,
} as const;

let refuse = false;

const totals = defineProjection({
	name: "totals",
	on: [
		on(counterSource, {
			Counted: (event) =>
				refuse
					? Effect.fail({ _tag: "Refused" } as const)
					: execute(
							"INSERT INTO totals (id, total) VALUES (?, ?) ON CONFLICT (id) DO UPDATE SET total = total + excluded.total",
							event.id,
							Number(event.amount),
						),
		}),
	],
});

const schema = [
	...makeSqliteEventStoreSchemaSql(),
	"CREATE TABLE totals (id TEXT PRIMARY KEY, total INTEGER NOT NULL)",
];

describe.each(sqliteDrivers)("telemetry on %s", (_name, open) => {
	const setUp = () => {
		const handle = open();

		for (const statement of schema) handle.db.exec(statement);

		return handle;
	};

	it("traces a dispatch and counts what it committed and what conflicted", async () => {
		const handle = setUp();
		const telemetry = makeTelemetry();
		const Repository =
			Context.Service<SQLiteRepository<string, Counter, CounterEvent>>(
				"Repository",
			);

		const Bus = CommandBus<CounterCommand>();

		const app = makeCommandBusLayer({
			workflows: counterWorkflows(Repository),
		}).pipe(
			Layer.provideMerge(
				Layer.succeed(
					Repository,
					new SQLiteRepository(handle.db, {
						...counterConfig,
						tableName: "events",
					}),
				),
			),
		);

		const conflict = await Effect.runPromise(
			Effect.gen(function* () {
				const bus = yield* Effect.service(Bus);

				yield* bus.dispatch({ _tag: "Increment", id: "a", amount: 2n });

				return yield* Effect.flip(bus.dispatch({ _tag: "Stale", id: "a" }));
			}).pipe(
				// The layer is built inside a request's span, as in a server.
				Effect.provide(app),
				Effect.withSpan("request"),
				Effect.provide(telemetry.layer),
			),
		);

		handle.close();

		expect(conflict).toMatchObject({ _tag: "ConcurrencyConflict" });

		const [dispatch] = telemetry.named(Spans.dispatch);
		const [load] = telemetry.named(Spans.load);
		const [append] = telemetry.named(Spans.append);

		expect(dispatch?.attributes.get("command")).toBe("Increment");
		expect(load?.attributes.get("aggregate.type")).toBe("Counter");
		expect(load?.attributes.get("aggregate.id")).toBe("a");
		expect(append?.attributes.get("event.count")).toBe(1);
		expect(append?.attributes.get("aggregate.version")).toBe(0);
		expect(telemetry.within(load!, dispatch!)).toBe(true);
		expect(telemetry.within(append!, dispatch!)).toBe(true);

		expect(
			telemetry.value("framework_events_appended", {
				aggregate_type: "Counter",
			}),
		).toBe(1);
		expect(
			telemetry.value("framework_dispatch_conflicts", { command: "Stale" }),
		).toBe(1);
		expect(
			telemetry.value("framework_dispatch_conflicts", { command: "Increment" }),
		).toBe(0);
	});

	it("traces a projector's batches and counts what they handled and what failed", async () => {
		const handle = setUp();
		const telemetry = makeTelemetry();
		const repository = new SQLiteRepository(handle.db, {
			...counterConfig,
			tableName: "events",
		});

		Result.getOrThrow(
			repository.save("a", 0, [counted("a", 1n), counted("a", 2n)], {
				correlationId: "c",
				causationId: null,
				actor: null,
			}),
		);

		const program = Effect.gen(function* () {
			const projector = yield* makeSqliteProjector(totals, { batchSize: 10 });

			yield* projector.catchUp;

			Result.getOrThrow(
				repository.save("a", 2, [counted("a", 3n)], {
					correlationId: "c",
					causationId: null,
					actor: null,
				}),
			);
			refuse = true;

			const failed = yield* Effect.flip(projector.catchUp);

			refuse = false;

			return failed;
		}).pipe(
			Effect.provideService(SqliteDatabase, handle.db),
			Effect.provide(telemetry.layer),
		);

		const failed = await Effect.runPromise(program);

		handle.close();

		expect(failed).toEqual({ _tag: "Refused" });

		const [first] = telemetry.named(Spans.step);

		expect(first?.attributes.get("subscription")).toBe("totals");
		expect(first?.attributes.get("event.count")).toBe(2);
		expect(first?.attributes.get("outcome")).toBe("processed");
		expect(
			telemetry.value("framework_subscription_events_handled", {
				subscription: "totals",
			}),
		).toBe(2);
		expect(
			telemetry.value("framework_subscription_batches_failed", {
				subscription: "totals",
			}),
		).toBe(1);
	});

	it("counts nothing an inline projection handled in a dispatch that rolled back", async () => {
		const handle = setUp();
		const telemetry = makeTelemetry();

		const Repository =
			Context.Service<SQLiteRepository<string, Counter, CounterEvent>>(
				"Repository",
			);

		const Bus = CommandBus<CounterCommand>();

		const program = Effect.gen(function* () {
			const projector = yield* makeSqliteProjector(totals);

			const app = makeCommandBusLayer({
				workflows: counterWorkflows(Repository),
				transactionalListeners: [
					// `totals` can refuse; this test never makes it.
					projector.inline as unknown as EventListener<unknown, never>,
					() => Effect.fail(storageError("a later listener fails", undefined)),
				],
			}).pipe(
				Layer.provideMerge(
					Layer.succeed(
						Repository,
						new SQLiteRepository(handle.db, {
							...counterConfig,
							tableName: "events",
						}),
					),
				),
			);

			return yield* Effect.flip(
				Effect.flatMap(Effect.service(Bus), (bus) =>
					bus.dispatch({ _tag: "Increment", id: "a", amount: 2n }),
				).pipe(Effect.provide(app)),
			);
		}).pipe(
			Effect.provideService(SqliteDatabase, handle.db),
			Effect.provide(telemetry.layer),
		);

		const failed = await Effect.runPromise(program);

		handle.close();

		expect(failed).toMatchObject({ _tag: "StorageError" });
		expect(
			telemetry.named(Spans.project)[0]?.attributes.get("event.count"),
		).toBe(1);
		expect(
			telemetry.value("framework_subscription_events_handled", {
				subscription: "totals",
			}),
		).toBe(0);
		expect(
			telemetry.value("framework_events_appended", {
				aggregate_type: "Counter",
			}),
		).toBe(0);
	});

	it("counts no failed batch for an inline projection that fails in a dispatch", async () => {
		const handle = setUp();
		const telemetry = makeTelemetry();

		const Repository =
			Context.Service<SQLiteRepository<string, Counter, CounterEvent>>(
				"Repository",
			);

		const Bus = CommandBus<CounterCommand>();

		const program = Effect.gen(function* () {
			const projector = yield* makeSqliteProjector(totals);

			const app = makeCommandBusLayer({
				workflows: counterWorkflows(Repository),
				transactionalListeners: [
					projector.inline as unknown as EventListener<unknown, never>,
				],
			}).pipe(
				Layer.provideMerge(
					Layer.succeed(
						Repository,
						new SQLiteRepository(handle.db, {
							...counterConfig,
							tableName: "events",
						}),
					),
				),
			);

			refuse = true;

			return yield* Effect.flip(
				Effect.flatMap(Effect.service(Bus), (bus) =>
					bus.dispatch({ _tag: "Increment", id: "a", amount: 2n }),
				).pipe(Effect.provide(app)),
			).pipe(Effect.ensuring(Effect.sync(() => (refuse = false))));
		}).pipe(
			Effect.provideService(SqliteDatabase, handle.db),
			Effect.provide(telemetry.layer),
		);

		const failed = await Effect.runPromise(program);

		handle.close();

		expect(failed as unknown).toEqual({ _tag: "Refused" });
		expect(
			telemetry.value("framework_subscription_batches_failed", {
				subscription: "totals",
			}),
		).toBe(0);
	});

	it("traces a dispatch committed as one batch, and its batch projector", async () => {
		const handle = setUp();
		const telemetry = makeTelemetry();
		const Repository =
			Context.Service<AsyncSQLiteRepository<string, Counter, CounterEvent>>(
				"AsyncRepository",
			);

		const Bus = CommandBus<CounterCommand>();

		const app = makeBatchCommandBusLayer({
			workflows: counterWorkflows(Repository),
			db: handle.asyncDb,
		}).pipe(
			Layer.provideMerge(
				Layer.succeed(
					Repository,
					new AsyncSQLiteRepository(handle.asyncDb, {
						...counterConfig,
						tableName: "events",
					}),
				),
			),
		);

		const conflict = await Effect.runPromise(
			Effect.gen(function* () {
				const bus = yield* Effect.service(Bus);

				yield* bus.dispatch({ _tag: "Increment", id: "a", amount: 2n });

				const refused = yield* Effect.flip(
					bus.dispatch({ _tag: "Stale", id: "a" }),
				);

				const projector = yield* makeSqliteBatchProjector(totals);

				yield* projector.catchUp;

				return refused;
			}).pipe(
				Effect.provide(app),
				Effect.provideService(SqliteAsyncDatabase, handle.asyncDb),
				Effect.withSpan("request"),
				Effect.provide(telemetry.layer),
			),
		);

		handle.close();

		expect(conflict).toMatchObject({ _tag: "ConcurrencyConflict" });

		const [dispatch] = telemetry.named(Spans.dispatch);
		const [load] = telemetry.named(Spans.load);
		const [commit] = telemetry.named(Spans.commit);
		const [step] = telemetry.named(Spans.step);

		expect(dispatch?.attributes.get("command")).toBe("Increment");
		expect(load?.attributes.get("aggregate.type")).toBe("Counter");
		expect(telemetry.within(load!, dispatch!)).toBe(true);
		expect(telemetry.within(commit!, dispatch!)).toBe(true);
		expect(
			telemetry.named(Spans.append)[0]?.attributes.get("event.count"),
		).toBe(1);
		expect(step?.attributes.get("event.count")).toBe(1);

		expect(
			telemetry.value("framework_events_appended", {
				aggregate_type: "Counter",
			}),
		).toBe(1);
		expect(
			telemetry.value("framework_dispatch_conflicts", { command: "Stale" }),
		).toBe(1);
		expect(
			telemetry.value("framework_subscription_events_handled", {
				subscription: "totals",
			}),
		).toBe(1);
	});

	it("hashes or omits aggregate.id on sync and async SQLite spans", async () => {
		const id = "ada@example.org";
		const handle = setUp();
		const syncTelemetry = makeTelemetry();
		const asyncTelemetry = makeTelemetry();
		const omitTelemetry = makeTelemetry();

		const SyncRepo =
			Context.Service<SQLiteRepository<string, Counter, CounterEvent>>(
				"SyncRepo",
			);

		const AsyncRepo =
			Context.Service<AsyncSQLiteRepository<string, Counter, CounterEvent>>(
				"AsyncRepo",
			);

		const Bus = CommandBus<CounterCommand>();

		const syncApp = makeCommandBusLayer({
			workflows: counterWorkflows(SyncRepo),
		}).pipe(
			Layer.provideMerge(
				Layer.succeed(
					SyncRepo,
					new SQLiteRepository(handle.db, {
						...counterConfig,
						tableName: "events",
					}),
				),
			),
		);

		const asyncApp = makeBatchCommandBusLayer({
			workflows: counterWorkflows(AsyncRepo),
		}).pipe(
			Layer.provideMerge(
				Layer.succeed(
					AsyncRepo,
					new AsyncSQLiteRepository(handle.asyncDb, {
						...counterConfig,
						tableName: "events",
					}),
				),
			),
		);

		await Effect.runPromise(
			Effect.gen(function* () {
				const bus = yield* Effect.service(Bus);

				yield* bus.dispatch({ _tag: "Increment", id, amount: 1n });
				yield* bus.dispatch({ _tag: "Increment", id, amount: 2n });
			}).pipe(
				Effect.provide(syncApp),
				Effect.provide(layerObservability({ aggregateId: "hashed" })),
				Effect.provide(syncTelemetry.layer),
			),
		);

		await Effect.runPromise(
			Effect.gen(function* () {
				const bus = yield* Effect.service(Bus);

				yield* bus.dispatch({ _tag: "Increment", id, amount: 3n });
			}).pipe(
				Effect.provide(asyncApp),
				Effect.provideService(SqliteAsyncDatabase, handle.asyncDb),
				Effect.provide(layerObservability({ aggregateId: "hashed" })),
				Effect.provide(asyncTelemetry.layer),
			),
		);

		await Effect.runPromise(
			Effect.gen(function* () {
				const bus = yield* Effect.service(Bus);

				yield* bus.dispatch({ _tag: "Increment", id, amount: 4n });
			}).pipe(
				Effect.provide(syncApp),
				Effect.provide(layerObservability({ aggregateId: "omit" })),
				Effect.provide(omitTelemetry.layer),
			),
		);

		handle.close();

		for (const telemetry of [syncTelemetry, asyncTelemetry]) {
			const loads = telemetry.named(Spans.load);
			const appends = telemetry.named(Spans.append);

			expect(loads.length).toBeGreaterThan(0);
			expect(appends.length).toBeGreaterThan(0);

			for (const span of telemetry.spans) {
				for (const value of span.attributes.values()) {
					expect(String(value)).not.toContain(id);
				}
			}

			const loadHash = loads[0]?.attributes.get(SpanAttributes.aggregateId);
			const appendHash = appends[0]?.attributes.get(SpanAttributes.aggregateId);

			expect(typeof loadHash).toBe("string");
			expect(loadHash).toBe(appendHash);
		}

		for (const span of [
			...omitTelemetry.named(Spans.load),
			...omitTelemetry.named(Spans.append),
		]) {
			expect(span.attributes.has(SpanAttributes.aggregateId)).toBe(false);
		}
	});
});
