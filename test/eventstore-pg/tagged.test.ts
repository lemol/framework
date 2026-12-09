import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import {
	type AppendCondition,
	type EventQuery,
	type TaggedEvent,
	type TaggedEventStore,
	isAppendConditionFailed,
} from "@lemol/framework/core";
import {
	installPgEventStore,
	installSchema,
	makePgEventsTableSql,
	makePgEventStoreReader,
	makePgRepository,
	type QueryPosition,
	makePgTaggedEventStore,
} from "@lemol/framework/eventstore-pg";
import { Deferred, Effect, Fiber } from "effect";
import { SqlClient } from "effect/sql/SqlClient";
import {
	type Counter,
	type CounterEvent,
	counted,
	counterConfig,
	metadata,
} from "../support/counter";
import { type PgFixture, makePgFixture, pgAvailable } from "../support/pg";
import {
	type SpecEvent,
	SpecEventCodec,
	runTaggedStoreSuite,
} from "../support/tagged-store-suite";

describe.skipIf(!pgAvailable)("tagged events on Postgres", () => {
	let pg: PgFixture;
	let tables = 0;

	beforeAll(async () => {
		pg = await makePgFixture();
	});

	afterAll(() => pg.teardown());

	/** A store on an events table of its own, so a test reads only its events. */
	const isolated = async () => {
		tables += 1;

		const tableName = `events_${tables}`;

		await pg.run(
			installPgEventStore({ eventsTable: tableName, notify: false }),
		);

		const reader = await pg.run(makePgEventStoreReader(tableName));

		const store = await pg.run(
			makePgTaggedEventStore({
				tableName,
				aggregateType: "Spec",
				events: SpecEventCodec,
				schemaVersion: 1,
			}),
		);

		return { tableName, reader, store };
	};

	describe("the specification's scenarios", () => {
		runTaggedStoreSuite("Postgres", isolated);
	});

	const tagged = (
		n: number,
		...tags: ReadonlyArray<string>
	): TaggedEvent<SpecEvent> => ({ event: { _tag: "A", n }, tags });

	/** A's carrying the tag: a C carrying it creates its row and matches nothing. */
	const onTag = (tag: string): EventQuery => ({
		items: [{ types: ["A"], tags: [tag] }],
	});

	const condition = (
		tag: string,
		after?: QueryPosition,
	): AppendCondition<QueryPosition> => ({
		failIfEventsMatch: onTag(tag),
		after,
	});

	/** `committed`, or the tag of the failure. */
	const settled = <A, E>(effect: Effect.Effect<A, E>) =>
		effect.pipe(
			Effect.as("committed"),
			Effect.catch((error) =>
				Effect.succeed(
					isAppendConditionFailed(error)
						? "AppendConditionFailed"
						: String((error as { _tag?: string })._tag),
				),
			),
		);

	/**
	 * Runs `appendIf` in a transaction that stays open until `release`
	 * completes, and returns once the append has run in it.
	 */
	const holdOpen = (
		effect: Effect.Effect<unknown, unknown>,
		release: Deferred.Deferred<void>,
	) =>
		Effect.gen(function* () {
			const sql = yield* SqlClient;
			const appended = yield* Deferred.make<void>();

			const fiber = yield* Effect.forkChild(
				sql.withTransaction(
					Effect.gen(function* () {
						yield* effect;
						yield* Deferred.succeed(appended, undefined);
						yield* Deferred.await(release);
					}),
				),
			);

			yield* Deferred.await(appended);

			return fiber;
		});

	// A new tag's row is created by the first append, which every other waits
	// for; once it exists, only the locks taken on it serialize appends.
	for (const [tagRow, exists] of [
		["a new tag", false],
		["a tag whose row exists", true],
	] as const) {
		const prepare = (
			store: TaggedEventStore<SpecEvent, QueryPosition>,
			tag: string,
		) =>
			exists
				? pg.run(store.appendIf([{ event: { _tag: "C", n: 0 }, tags: [tag] }]))
				: Promise.resolve();

		it(`lets exactly one of several appends whose conditions overlap commit, on ${tagRow}`, async () => {
			const { store } = await isolated();

			await prepare(store, "username:ana");

			const outcomes = await pg.run(
				Effect.gen(function* () {
					// Every decision reads before any of them appends.
					const reads = yield* Effect.forEach([1, 2, 3, 4, 5], () =>
						store.query(onTag("username:ana")),
					);

					return yield* Effect.forEach(
						reads,
						({ events, position }, index) =>
							settled(
								events.length > 0
									? Effect.fail({ _tag: "Taken" })
									: store.appendIf(
											[tagged(index, "username:ana", `user:${index}`)],
											condition("username:ana", position),
										),
							),
						{ concurrency: "unbounded" },
					);
				}),
			);

			expect(outcomes.filter((each) => each === "committed")).toHaveLength(1);
			expect(
				outcomes.filter((each) => each === "AppendConditionFailed"),
			).toHaveLength(4);
		});

		it(`makes an append whose condition overlaps an open one wait for it, then fail, on ${tagRow}`, async () => {
			const { store } = await isolated();

			await prepare(store, "seat:1");

			const result = await pg.run(
				Effect.gen(function* () {
					const { position } = yield* store.query(onTag("seat:1"));
					const release = yield* Deferred.make<void>();

					const first = yield* holdOpen(
						store.appendIf(
							[tagged(1, "seat:1")],
							condition("seat:1", position),
						),
						release,
					);

					const second = yield* Effect.forkChild(
						settled(
							store.appendIf(
								[tagged(2, "seat:1")],
								condition("seat:1", position),
							),
						),
					);

					yield* Effect.sleep("300 millis");

					const waited = second.pollUnsafe() === undefined;

					yield* Deferred.succeed(release, undefined);
					yield* Fiber.join(first);

					return { waited, second: yield* Fiber.join(second) };
				}),
			);

			expect(result).toEqual({ waited: true, second: "AppendConditionFailed" });
		});
	}

	it("lets an append whose condition is disjoint commit while another is open", async () => {
		const { store } = await isolated();

		const second = await pg.run(
			Effect.gen(function* () {
				const release = yield* Deferred.make<void>();

				const first = yield* holdOpen(
					store.appendIf([tagged(1, "seat:1")], condition("seat:1")),
					release,
				);

				const outcome = yield* settled(
					store.appendIf([tagged(2, "seat:2")], condition("seat:2")),
				).pipe(Effect.timeout("5 seconds"));

				yield* Deferred.succeed(release, undefined);
				yield* Fiber.join(first);

				return outcome;
			}),
		);

		expect(second).toBe("committed");
	});

	it("lets appends with no condition write the same tag at once, once its row exists", async () => {
		const { store } = await isolated();

		const second = await pg.run(
			Effect.gen(function* () {
				// The first append of a tag value creates its row, and any other
				// append of that value waits for it to commit.
				yield* store.appendIf([tagged(0, "course:c1")]);

				const release = yield* Deferred.make<void>();

				const first = yield* holdOpen(
					store.appendIf([tagged(1, "course:c1")]),
					release,
				);

				const outcome = yield* settled(
					store.appendIf([tagged(2, "course:c1")]),
				).pipe(Effect.timeout("5 seconds"));

				yield* Deferred.succeed(release, undefined);
				yield* Fiber.join(first);

				return outcome;
			}),
		);

		expect(second).toBe("committed");
	});

	it("does not step over an event that a transaction older than the read appends later", async () => {
		const { store } = await isolated();

		const outcome = await pg.run(
			Effect.gen(function* () {
				const sql = yield* SqlClient;
				const started = yield* Deferred.make<void>();
				const release = yield* Deferred.make<void>();

				// An older transaction: it has its id before anything below commits,
				// and appends only after the decision has read.
				const older = yield* Effect.forkChild(
					sql.withTransaction(
						Effect.gen(function* () {
							yield* sql`SELECT pg_current_xact_id()::text AS xid`;
							yield* Deferred.succeed(started, undefined);
							yield* Deferred.await(release);
							yield* store.appendIf([tagged(1, "username:bo")]);
						}),
					),
				);

				yield* Deferred.await(started);

				// A newer transaction commits a matching event; the older one holds
				// it back from reads.
				yield* store.appendIf([tagged(2, "username:bo")]);

				const { position } = yield* store.query(onTag("username:bo"));

				yield* Deferred.succeed(release, undefined);
				yield* Fiber.join(older);

				return yield* settled(
					store.appendIf(
						[tagged(3, "username:bo")],
						condition("username:bo", position),
					),
				);
			}),
		);

		expect(outcome).toBe("AppendConditionFailed");
	});

	it("counts exactly what a read did not see, while an older transaction holds the horizon back", async () => {
		const { store } = await isolated();

		const result = await pg.run(
			Effect.gen(function* () {
				const sql = yield* SqlClient;
				const started = yield* Deferred.make<void>();
				const release = yield* Deferred.make<void>();

				const older = yield* Effect.forkChild(
					sql.withTransaction(
						Effect.gen(function* () {
							yield* sql`SELECT pg_current_xact_id()::text AS xid`;
							yield* Deferred.succeed(started, undefined);
							yield* Deferred.await(release);
						}),
					),
				);

				yield* Deferred.await(started);
				yield* store.appendIf([tagged(1, "course:c1")]);

				// Committed, though not final: the read sees it all the same.
				const first = yield* store.query(onTag("course:c1"));

				const again = yield* store.query(onTag("course:c1"), first.position);

				const outcome = yield* settled(
					store.appendIf(
						[tagged(2, "course:c1")],
						condition("course:c1", first.position),
					),
				);

				yield* Deferred.succeed(release, undefined);
				yield* Fiber.join(older);

				return {
					first: first.events.map(({ event }) => event.n),
					again: again.events.length,
					outcome,
				};
			}),
		);

		expect(result).toEqual({ first: [1], again: 0, outcome: "committed" });
	});

	it("rolls back with the transaction it is part of", async () => {
		const { store, reader } = await isolated();

		const events = await pg.run(
			Effect.gen(function* () {
				const sql = yield* SqlClient;

				yield* sql
					.withTransaction(
						Effect.andThen(
							store.appendIf([tagged(1, "x")], condition("x")),
							Effect.fail("abandoned"),
						),
					)
					.pipe(Effect.ignore);

				return (yield* reader.query({ items: [{ tags: ["x"] }] })).events;
			}),
		);

		expect(events).toEqual([]);
	});

	it("refuses to make a store on a log without the tags tables, naming their maker", async () => {
		tables += 1;

		const tableName = `events_${tables}`;

		await pg.run(installSchema(makePgEventsTableSql(tableName)));

		const message = await pg.run(
			makePgTaggedEventStore({
				tableName,
				aggregateType: "Spec",
				events: SpecEventCodec,
				schemaVersion: 1,
			}).pipe(
				Effect.as("made"),
				Effect.catch((error) => Effect.succeed(error.message)),
			),
		);

		expect(message).toContain(`${tableName}_tags`);
		expect(message).toContain("installPgEventStore");
		expect(message).toContain("makePgEventTagsTableSql");
	});

	it("returns the stored row with each appended tagged event", async () => {
		const { store, reader } = await isolated();
		const input = [tagged(3, "x"), tagged(1, "x"), tagged(2, "x")];
		const appended = await pg.run(store.appendIf(input, undefined, metadata));

		const rows = await pg.run(reader.query({ items: [{ tags: ["x"] }] }));

		const stored = rows.events.map(
			({
				tags: _tags,
				recordedAt: _recordedAt,
				transactionId: _transactionId,
				...row
			}) => row,
		);

		expect(appended.map((item) => item.event)).toEqual(
			input.map((item) => item.event),
		);
		expect(appended.map((item) => item.stored)).toEqual(stored);
	});

	it("files a tagged event as a stream of its own, and a repository's events with no tags", async () => {
		const { tableName, store, reader } = await isolated();

		const repository = await pg.run(
			makePgRepository<string, Counter, CounterEvent>({
				...counterConfig,
				tableName,
			}),
		);

		const events = await pg.run(
			Effect.gen(function* () {
				yield* repository.save("c1", 0, [counted("c1", 2n)], metadata);
				yield* store.appendIf([tagged(1, "x", "y")], undefined, metadata);

				return (yield* reader.query({
					items: [{ types: ["Counted"] }, { tags: ["x"] }],
				})).events;
			}),
		);

		expect(
			events.map((event) => ({
				aggregateType: event.aggregateType,
				stream: event.aggregateId === event.eventId ? "own" : event.aggregateId,
				version: event.version,
				eventType: event.eventType,
				tags: event.tags,
				metadata: event.metadata as unknown,
			})),
		).toEqual([
			{
				aggregateType: "Counter",
				stream: "c1",
				version: 1,
				eventType: "Counted",
				tags: [],
				metadata,
			},
			{
				aggregateType: "Spec",
				stream: "own",
				version: 1,
				eventType: "A",
				tags: ["x", "y"],
				metadata,
			},
		]);

		expect(
			await pg.run(repository.load("c1")).then(({ state }) => state.total),
		).toBe(2n);
	});
});
