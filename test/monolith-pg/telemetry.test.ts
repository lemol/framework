import { afterAll, afterEach, beforeAll, describe, expect, it } from "bun:test";
import {
	SpanAttributes,
	Spans,
	defineProjection,
	eventHandler,
	on,
} from "@lemol/framework/core";
import { layerPgQueues, makeOutbox } from "@lemol/framework/distributed-pg";
import {
	type PgRepository,
	installPgEventStore,
	installSchema,
	makePgRepository,
} from "@lemol/framework/eventstore-pg";
import {
	PgCommandBus,
	installPgCommandBus,
	makePgCommandBusLayer,
} from "@lemol/framework/monolith-pg";
import {
	installPgSubscriptions,
	makePgSubscription,
} from "@lemol/framework/utils-pg";
import { Context, Effect, Layer, Schedule, Schema } from "effect";
import { SqlClient } from "effect/sql/SqlClient";
import {
	type Counter,
	type CounterCommand,
	type CounterEvent,
	Counted,
	CounterEventCodec,
	counted,
	counterConfig,
	counterWorkflows,
	metadata,
} from "../support/counter";
import { eventually } from "../support/eventually";
import { type PgFixture, makePgFixture, pgAvailable } from "../support/pg";
import { makeTelemetry } from "../support/telemetry";

const Repository =
	Context.Service<PgRepository<string, Counter, CounterEvent>>("Repository");

const Bus = PgCommandBus<CounterCommand>();

const totals = defineProjection({
	name: "totals",
	on: [
		on(
			{ aggregateType: "Counter", events: CounterEventCodec, schemaVersion: 1 },
			{
				Counted: (event) =>
					Effect.flatMap(
						Effect.service(SqlClient),
						(sql) =>
							sql`INSERT INTO totals (id, total) VALUES (${event.id}, ${event.amount.toString()}::bigint)
								ON CONFLICT (id) DO UPDATE SET total = totals.total + excluded.total`,
					),
			},
		),
	],
});

describe.skipIf(!pgAvailable)("telemetry on Postgres", () => {
	let pg: PgFixture;

	beforeAll(async () => {
		pg = await makePgFixture();
		await pg.run(installPgEventStore());
		await pg.run(installPgCommandBus());
		await pg.run(installPgSubscriptions());
		await pg.run(
			installSchema([
				"CREATE TABLE totals (id TEXT PRIMARY KEY, total BIGINT NOT NULL)",
			]),
		);
	});

	afterEach(() => pg.closeNodes());

	afterAll(() => pg.teardown());

	it("traces a dispatch, and counts what it committed, its conflicts and its retries", async () => {
		const telemetry = makeTelemetry();
		const id = `c-${crypto.randomUUID()}`;

		const app = makePgCommandBusLayer({
			workflows: counterWorkflows(Repository),
			projections: [totals],
			eventHandlers: [eventHandler(Counted, "Counted", () => Effect.void)],
			conflictRetry: Schedule.recurs(2),
		}).pipe(
			Layer.provideMerge(
				Layer.effect(Repository, makePgRepository(counterConfig)),
			),
		);

		const seen = await pg.run(
			Effect.gen(function* () {
				const sql = yield* SqlClient;
				const bus = yield* Effect.service(Bus);

				yield* bus.dispatch(
					{ _tag: "Increment", id, amount: 2n },
					{ correlationId: "c-1" },
				);

				const conflict = yield* Effect.flip(
					bus.dispatch({ _tag: "Stale", id }),
				);

				// Run twice: each run's first attempt is no retry.
				const again = bus.dispatch({ _tag: "Increment", id, amount: 1n });

				yield* again;
				yield* again;

				// Inside a caller's transaction that rolls back: nothing committed.
				yield* sql
					.withTransaction(
						Effect.andThen(
							bus.dispatch({ _tag: "Increment", id, amount: 5n }),
							Effect.fail("abort" as const),
						),
					)
					.pipe(Effect.ignore);

				return { conflict };
			}).pipe(
				// The layer is built inside a request's span, as in a server.
				Effect.provide(app),
				Effect.withSpan("request"),
				Effect.provide(telemetry.layer),
			),
		);

		expect(seen.conflict).toMatchObject({ _tag: "ConcurrencyConflict" });

		const [dispatch] = telemetry.named(Spans.dispatch);
		const [load] = telemetry.named(Spans.load);
		const [append] = telemetry.named(Spans.append);
		const [project] = telemetry.named(Spans.project);
		const [handle] = telemetry.named(Spans.handle);

		expect(dispatch?.attributes.get("command")).toBe("Increment");
		expect(dispatch?.attributes.get("correlation.id")).toBe("c-1");
		expect(dispatch?.attributes.get("event.count")).toBe(1);
		expect(load?.attributes.get("aggregate.type")).toBe("Counter");
		expect(load?.attributes.get("aggregate.id")).toBe(id);
		expect(append?.attributes.get("event.count")).toBe(1);
		expect(append?.attributes.get("aggregate.version")).toBe(0);
		expect(project?.attributes.get("projection")).toBe("totals");
		expect(project?.attributes.get("event.type")).toBe("Counted");
		expect(handle?.attributes.get("event.type")).toBe("Counted");

		for (const span of [load, append, project, handle]) {
			expect(telemetry.within(span!, dispatch!)).toBe(true);
		}

		expect(
			telemetry.value("framework_events_appended", {
				aggregate_type: "Counter",
			}),
		).toBe(3);
		expect(
			telemetry.value("framework_dispatch_conflicts", { command: "Stale" }),
		).toBe(3);
		expect(
			telemetry.value("framework_dispatch_retries", { command: "Stale" }),
		).toBe(2);
		expect(
			telemetry.value("framework_dispatch_retries", { command: "Increment" }),
		).toBe(0);
	});

	it("counts on a dispatch's span what it stored, and nothing for a repeat", async () => {
		const telemetry = makeTelemetry();
		const id = `c-${crypto.randomUUID()}`;
		const key = `k-${crypto.randomUUID()}`;

		const app = makePgCommandBusLayer({
			workflows: counterWorkflows(Repository),
		}).pipe(
			Layer.provideMerge(
				Layer.effect(Repository, makePgRepository(counterConfig)),
			),
		);

		await pg.run(
			Effect.gen(function* () {
				const bus = yield* Effect.service(Bus);
				const increment = { _tag: "Increment", id, amount: 2n } as const;

				yield* bus.dispatch(increment, { idempotencyKey: key });
				yield* bus.dispatch(increment, { idempotencyKey: key });
			}).pipe(Effect.provide(app), Effect.provide(telemetry.layer)),
		);

		expect(
			telemetry
				.named(Spans.dispatch)
				.map((span) => span.attributes.get("event.count")),
		).toEqual([1, 0]);
	});

	it("traces a subscription's batches, and counts what it handled, failed and parked", async () => {
		const telemetry = makeTelemetry();
		const aggregateType = `Counter-${crypto.randomUUID()}`;
		const name = `sub-${crypto.randomUUID()}`;
		const by = { subscription: name };

		const handled = await pg.run(
			Effect.scoped(
				Effect.gen(function* () {
					const repository = yield* makePgRepository({
						...counterConfig,
						aggregateType,
					});

					const subscription = yield* makePgSubscription({
						name,
						filter: { aggregateTypes: [aggregateType] },
						// An amount of 13 is poison.
						handle: (event) =>
							(event.payload as { amount: string }).amount === "13"
								? Effect.fail("poison" as const)
								: Effect.void,
					});

					yield* repository.append(
						"a",
						0,
						[counted("a", 1n), counted("a", 2n)],
						metadata,
					);

					const first = yield* subscription.step();

					yield* repository.append(
						"a",
						2,
						[counted("a", 13n), counted("a", 3n)],
						metadata,
					);
					yield* Effect.forkScoped(
						subscription.run({
							pollInterval: "10 millis",
							retrySchedule: Schedule.spaced("1 millis"),
							deadLetterAfter: 2,
						}),
					);
					yield* eventually(
						Effect.sync(() =>
							telemetry.value("framework_subscription_events_handled", by),
						),
						(count) => count === 3,
					);

					return first;
				}),
			).pipe(Effect.provide(telemetry.layer)),
		);

		expect(handled).toEqual({ status: "processed", events: 2, caughtUp: true });

		const [step] = telemetry.named(Spans.step);

		expect(step?.attributes.get("subscription")).toBe(name);
		expect(step?.attributes.get("outcome")).toBe("processed");
		expect(step?.attributes.get("event.count")).toBe(2);
		expect(telemetry.value("framework_subscription_events_handled", by)).toBe(
			3,
		);
		expect(
			telemetry.value("framework_subscription_batches_failed", by),
		).toBeGreaterThanOrEqual(2);
		expect(telemetry.value("framework_subscription_dead_letters", by)).toBe(1);
	});

	it("counts no events a step handled in a transaction that rolled back", async () => {
		const telemetry = makeTelemetry();
		const aggregateType = `Counter-${crypto.randomUUID()}`;
		const name = `sub-${crypto.randomUUID()}`;
		const by = { subscription: name };

		const counts = await pg.run(
			Effect.gen(function* () {
				const sql = yield* SqlClient;

				const repository = yield* makePgRepository({
					...counterConfig,
					aggregateType,
				});

				const subscription = yield* makePgSubscription({
					name,
					filter: { aggregateTypes: [aggregateType] },
					handle: () => Effect.void,
				});

				yield* repository.append(
					"a",
					0,
					[counted("a", 1n), counted("a", 2n)],
					metadata,
				);

				// The step's own savepoint commits; the transaction around it
				// does not.
				yield* Effect.flip(
					sql.withTransaction(
						Effect.andThen(subscription.step(), Effect.fail("rolled back")),
					),
				);

				const rolledBack = telemetry.value(
					"framework_subscription_events_handled",
					by,
				);

				const committed = yield* subscription.step();

				return { rolledBack, committed };
			}).pipe(Effect.provide(telemetry.layer)),
		);

		expect(counts.rolledBack).toBe(0);
		expect(counts.committed).toEqual({
			status: "processed",
			events: 2,
			caughtUp: true,
		});
		expect(telemetry.value("framework_subscription_events_handled", by)).toBe(
			2,
		);
	});

	it("traces each delivery from an outbox, and samples how deep the queue is", async () => {
		const telemetry = makeTelemetry();
		const queue = `notes-${crypto.randomUUID()}`;

		const node = await pg.node(
			Layer.orDie(layerPgQueues({ pollInterval: "10 millis" })).pipe(
				Layer.provideMerge(telemetry.layer),
			),
		);

		const seen = await node.run(
			Effect.scoped(
				Effect.gen(function* () {
					const outbox = yield* makeOutbox({
						name: queue,
						schema: Schema.String,
					});

					yield* outbox.publish("one", { id: "m-1" });
					yield* outbox.publish("two", { id: "m-2" });

					const waiting = yield* outbox.depth;
					const gaugeWaiting = telemetry.value("framework_queue_depth", {
						queue,
					});

					yield* Effect.forkScoped(
						outbox.relay(() => Effect.void, { sampleInterval: "10 millis" }),
					);
					yield* eventually(
						Effect.sync(() =>
							telemetry.value("framework_queue_depth", { queue }),
						),
						(depth) =>
							depth === 0 && telemetry.named(Spans.deliver).length === 2,
					);

					return { waiting, gaugeWaiting };
				}),
			),
		);

		expect(seen).toEqual({ waiting: 2, gaugeWaiting: 2 });

		const delivered = telemetry.named(Spans.deliver);

		expect(
			delivered.map((span) => span.attributes.get("message.id")).toSorted(),
		).toEqual(["m-1", "m-2"]);
		expect(delivered[0]?.attributes.get("queue")).toBe(queue);
		expect(delivered[0]?.attributes.get("message.attempts")).toBe(1);
		expect(telemetry.value("framework_queue_depth", { queue })).toBe(0);
	});

	describe("aggregate.id", () => {
		const app = (identifier = "CommandBus", Repo = Repository) =>
			makePgCommandBusLayer(
				{ workflows: counterWorkflows(Repo) },
				identifier,
			).pipe(
				Layer.provideMerge(Layer.effect(Repo, makePgRepository(counterConfig))),
			);

		const dispatchTwice = (id: string) =>
			Effect.gen(function* () {
				const bus = yield* Effect.service(Bus);

				yield* bus.dispatch({ _tag: "Increment", id, amount: 1n });
				yield* bus.dispatch({ _tag: "Increment", id, amount: 2n });
			});

		const expectHashed = (
			telemetry: ReturnType<typeof makeTelemetry>,
			id: string,
		) => {
			const loads = telemetry.named(Spans.load);
			const appends = telemetry.named(Spans.append);

			expect(loads.length).toBe(2);
			expect(appends.length).toBe(2);

			for (const span of telemetry.spans) {
				for (const value of span.attributes.values()) {
					expect(String(value)).not.toContain(id);
				}
			}

			const hash = loads[0]?.attributes.get(SpanAttributes.aggregateId);

			expect(typeof hash).toBe("string");

			for (const span of [...loads, ...appends]) {
				expect(span.attributes.get(SpanAttributes.aggregateId)).toBe(hash);
			}
		};

		it("hashes it on a store's spans when its layer is given with Layer.provide", async () => {
			const id = `ada-${crypto.randomUUID()}@example.org`;
			const telemetry = makeTelemetry();

			// The store's layer is not in what the program sees: its policy
			// still applies, because the repository took it when it was built.
			await pg.run(
				dispatchTwice(id).pipe(
					Effect.provide(
						app().pipe(Layer.provide(pg.store({ aggregateId: "hashed" }))),
					),
					Effect.provide(telemetry.layer),
				),
			);

			expectHashed(telemetry, id);
		});

		it("hashes it on a store's spans when its layer is given with Layer.provideMerge", async () => {
			const id = `ada-${crypto.randomUUID()}@example.org`;
			const telemetry = makeTelemetry();

			await pg.run(
				dispatchTwice(id).pipe(
					Effect.provide(
						app().pipe(Layer.provideMerge(pg.store({ aggregateId: "hashed" }))),
					),
					Effect.provide(telemetry.layer),
				),
			);

			expectHashed(telemetry, id);
		});

		it("omits it on a store's spans under omit", async () => {
			const id = `ada-${crypto.randomUUID()}@example.org`;
			const telemetry = makeTelemetry();

			await pg.run(
				dispatchTwice(id).pipe(
					Effect.provide(
						app().pipe(Layer.provide(pg.store({ aggregateId: "omit" }))),
					),
					Effect.provide(telemetry.layer),
				),
			);

			const spans = [
				...telemetry.named(Spans.load),
				...telemetry.named(Spans.append),
			];

			expect(spans.length).toBe(4);

			for (const span of spans) {
				expect(span.attributes.has(SpanAttributes.aggregateId)).toBe(false);
			}
		});

		it("applies each store's own policy when two stores share a runtime", async () => {
			const id = `ada-${crypto.randomUUID()}@example.org`;
			const telemetry = makeTelemetry();

			const HashedRepo =
				Context.Service<PgRepository<string, Counter, CounterEvent>>(
					"HashedRepo",
				);

			const OmittedRepo =
				Context.Service<PgRepository<string, Counter, CounterEvent>>(
					"OmittedRepo",
				);

			const HashedBus = PgCommandBus<CounterCommand>("HashedBus");
			const OmittedBus = PgCommandBus<CounterCommand>("OmittedBus");

			const stores = Layer.mergeAll(
				app("HashedBus", HashedRepo).pipe(
					Layer.provide(pg.store({ aggregateId: "hashed" })),
				),
				app("OmittedBus", OmittedRepo).pipe(
					Layer.provide(pg.store({ aggregateId: "omit" })),
				),
			);

			await pg.run(
				Effect.gen(function* () {
					const hashed = yield* Effect.service(HashedBus);
					const omitted = yield* Effect.service(OmittedBus);

					yield* hashed
						.dispatch({ _tag: "Increment", id, amount: 1n })
						.pipe(Effect.withSpan("hashed"));
					yield* omitted
						.dispatch({ _tag: "Increment", id, amount: 1n })
						.pipe(Effect.withSpan("omitted"));
					// The fixture's own client, which no policy was set for.
					yield* Effect.service(Bus).pipe(
						Effect.flatMap((bus) =>
							bus.dispatch({ _tag: "Increment", id, amount: 1n }),
						),
						Effect.withSpan("plain"),
						Effect.provide(
							app().pipe(
								Layer.provide(Layer.succeed(SqlClient, yield* SqlClient)),
							),
						),
					);
				}).pipe(Effect.provide(stores), Effect.provide(telemetry.layer)),
			);

			const under = (parent: string) => {
				const root = telemetry.named(parent)[0]!;

				return telemetry.spans.filter(
					(span) =>
						(span.name === Spans.load || span.name === Spans.append) &&
						telemetry.within(span, root),
				);
			};

			const hashed = under("hashed");
			const omitted = under("omitted");
			const plain = under("plain");

			for (const spans of [hashed, omitted, plain]) {
				expect(spans.length).toBe(2);
			}

			for (const span of hashed) {
				const value = span.attributes.get(SpanAttributes.aggregateId);

				expect(typeof value).toBe("string");
				expect(value).not.toBe(id);
			}

			for (const span of omitted) {
				expect(span.attributes.has(SpanAttributes.aggregateId)).toBe(false);
			}

			for (const span of plain) {
				expect(span.attributes.get(SpanAttributes.aggregateId)).toBe(id);
			}
		});
	});
});
