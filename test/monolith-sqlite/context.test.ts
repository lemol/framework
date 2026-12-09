import { afterAll, describe, expect, it } from "bun:test";
import {
	type AggregateModel,
	type AnyRepository,
	CommandBus,
	type EventContext,
	type StoredEvent,
	eventMetadata,
} from "@lemol/framework/core";
import {
	AsyncSQLiteEventStoreReader,
	AsyncSQLiteRepository,
	SQLiteEventStoreReader,
	SQLiteRepository,
	SqliteDatabase,
	makeEventTagsTableSql,
	makeSqliteTaggedEventStore,
} from "@lemol/framework/eventstore-sqlite";
import {
	makeBatchCommandBusLayer,
	makeCommandBusLayer,
} from "@lemol/framework/monolith-sqlite";
import { makeSqliteEventStoreSchemaSql } from "@lemol/framework/utils-sqlite";
import { Context, Effect, Layer, Result, Schema } from "effect";
import {
	type ClaimError,
	type ClaimSeat,
	campusSource,
	claimSeatWorkflow,
} from "../support/campus";
import { asyncSqliteDrivers, closeD1, sqliteDrivers } from "../support/sqlite";

const Bumped = Schema.TaggedStruct("Bumped", { id: Schema.String });
type Bumped = Schema.Schema.Type<typeof Bumped>;

const Bump = Schema.TaggedStruct("Bump", { id: Schema.String });

/** Bumps one item and cascades into a bump of another. */
const Pair = Schema.TaggedStruct("Pair", {
	id: Schema.String,
	other: Schema.String,
});

const Command = Schema.Union([Bump, Pair]);
type Command = Schema.Schema.Type<typeof Command>;

const repositoryConfig = {
	tableName: "events",
	aggregateType: "Item",
	events: Schema.toCodecJson(Bumped),
	schemaVersion: 1,
	evolve: (state: number) => state + 1,
	initial: () => 0,
};

/** `onBump` runs as a `Bump` runs: between the writes of a cascade. */
const workflowsOn = <Repo extends AnyRepository<string, number, Bumped>>(
	service: Context.Key<any, Repo>,
	onBump: () => void = () => {},
) => {
	const model: AggregateModel<
		string,
		number,
		Bumped,
		never,
		Command,
		Repo,
		Schema.Json
	> = {
		commands: Command,
		events: Schema.toCodecJson(Bumped),
		evolve: (state) => state + 1,
		decide: () => Result.succeed([]),
		repositoryService: service as never,
	};

	return {
		Bump: {
			model: { ...model, commands: Bump },
			runner: (command: { readonly id: string }) =>
				Effect.sync(() => {
					onBump();

					return {
						aggregate: { id: command.id, version: 0, state: 0 },
						events: [{ _tag: "Bumped", id: command.id } as Bumped],
					};
				}),
		},
		Pair: {
			model: { ...model, commands: Pair },
			runner: (command: { readonly id: string; readonly other: string }) =>
				Effect.succeed({
					aggregate: { id: command.id, version: 0, state: 0 },
					events: [{ _tag: "Bumped", id: command.id } as Bumped],
					nextCommands: [{ _tag: "Bump", id: command.other } as const],
				}),
		},
	};
};

const context: EventContext = {
	purpose: "support-request",
	lawfulBasis: "contract",
	onBehalfOf: "cus-1",
	tenant: "acme",
};

const expected = {
	correlationId: "request-1",
	actor: "agent-7",
	context,
};

const options = {
	actor: "agent-7",
	correlationId: "request-1",
	context,
};

/** A 0.3.0 row: its metadata has the three fields and nothing else. */
const OLD_ROW_SQL = `INSERT INTO events
	(event_id, aggregate_type, aggregate_id, version, event_type, schema_version, payload, metadata, occurred_at)
	VALUES ('old-event', 'Item', 'old', 1, 'Bumped', 1, '{"_tag":"Bumped","id":"old"}',
		'{"correlationId":"old-1","causationId":"Bump","actor":"teller"}', '2026-01-01T00:00:00.000Z')`;

const oldMetadata = {
	correlationId: "old-1",
	causationId: "Bump",
	actor: "teller",
	context: {},
};

const metadataOf = (events: ReadonlyArray<StoredEvent>) =>
	events.map((stored) => [stored.aggregateId, eventMetadata(stored)] as const);

afterAll(() => closeD1());

describe.each(sqliteDrivers)(
	"a dispatch's context on SQLite through %s",
	(_name, open) => {
		it("stores it with every event, the cascaded ones included", async () => {
			const handle = open();

			try {
				for (const statement of makeSqliteEventStoreSchemaSql()) {
					handle.db.exec(statement);
				}

				const Repo =
					Context.Service<SQLiteRepository<string, number, Bumped>>("Repo");

				const bus = makeCommandBusLayer<
					Command,
					never,
					SQLiteRepository<string, number, Bumped>
				>({
					workflows: workflowsOn(Repo) as never,
				}).pipe(
					Layer.provide(
						Layer.succeed(
							Repo,
							new SQLiteRepository(handle.db, repositoryConfig),
						),
					),
				);

				await Effect.runPromise(
					Effect.flatMap(Effect.service(CommandBus<Command>()), (dispatcher) =>
						dispatcher.dispatch({ _tag: "Pair", id: "a", other: "b" }, options),
					).pipe(Effect.provide(bus)),
				);

				const events = Result.getOrThrow(
					new SQLiteEventStoreReader(handle.db).readAll(0),
				);

				expect(metadataOf(events)).toEqual([
					["a", { ...expected, causationId: "Pair" }],
					["b", { ...expected, causationId: "Bump" }],
				]);
				expect(events[0]?.metadata).toEqual({
					correlationId: "request-1",
					causationId: "Pair",
					actor: "agent-7",
					context,
				});
			} finally {
				handle.close();
			}
		});

		it("keeps the context it was dispatched with when the caller's object changes", async () => {
			const handle = open();

			try {
				for (const statement of makeSqliteEventStoreSchemaSql()) {
					handle.db.exec(statement);
				}

				const Repo =
					Context.Service<SQLiteRepository<string, number, Bumped>>("Repo");

				const held = { purpose: "support-request", tenant: "acme" };

				const bus = makeCommandBusLayer<
					Command,
					never,
					SQLiteRepository<string, number, Bumped>
				>({
					workflows: workflowsOn(Repo, () => {
						held.purpose = "changed-mid-cascade";
					}) as never,
				}).pipe(
					Layer.provide(
						Layer.succeed(
							Repo,
							new SQLiteRepository(handle.db, repositoryConfig),
						),
					),
				);

				await Effect.runPromise(
					Effect.flatMap(Effect.service(CommandBus<Command>()), (dispatcher) =>
						dispatcher.dispatch(
							{ _tag: "Pair", id: "a", other: "b" },
							{ context: held },
						),
					).pipe(Effect.provide(bus)),
				);

				const events = Result.getOrThrow(
					new SQLiteEventStoreReader(handle.db).readAll(0),
				);

				expect(events.map((stored) => eventMetadata(stored).context)).toEqual([
					{ purpose: "support-request", tenant: "acme" },
					{ purpose: "support-request", tenant: "acme" },
				]);
			} finally {
				handle.close();
			}
		});

		it("stores it with what a decision appends", async () => {
			const handle = open();

			try {
				for (const statement of makeSqliteEventStoreSchemaSql()) {
					handle.db.exec(statement);
				}

				handle.db.exec(makeEventTagsTableSql());

				const databaseLayer = Layer.succeed(SqliteDatabase, handle.db);

				const store = await Effect.runPromise(
					Effect.provide(
						makeSqliteTaggedEventStore({ ...campusSource }),
						databaseLayer,
					),
				);

				const Store = Context.Service<typeof store>("ContextCampusStore");

				const bus = makeCommandBusLayer<
					ClaimSeat,
					ClaimError,
					typeof store | SqliteDatabase
				>({
					workflows: { ClaimSeat: claimSeatWorkflow(Store) },
				}).pipe(
					Layer.provideMerge(Layer.succeed(Store, store)),
					Layer.provideMerge(databaseLayer),
				);

				await Effect.runPromise(
					store.appendIf([
						{
							event: { _tag: "CourseSeats", course: "c1", seats: 5 },
							tags: ["course:c1"],
						},
					]),
				);
				await Effect.runPromise(
					Effect.flatMap(
						Effect.service(CommandBus<ClaimSeat, ClaimError>()),
						(dispatcher) =>
							dispatcher.dispatch(
								{ _tag: "ClaimSeat", course: "c1", student: "s1" },
								{ actor: "registrar", context: { purpose: "enrolment" } },
							),
					).pipe(Effect.provide(bus)),
				);

				const claimed = Result.getOrThrow(
					new SQLiteEventStoreReader(handle.db).readAll(0),
				).filter((stored) => stored.eventType === "SeatClaimed");

				expect(claimed.map((stored) => eventMetadata(stored))).toEqual([
					{
						correlationId: expect.any(String),
						causationId: "ClaimSeat",
						actor: "registrar",
						context: { purpose: "enrolment" },
					},
				]);
			} finally {
				handle.close();
			}
		});
	},
);

describe.each(asyncSqliteDrivers)(
	"a dispatch's context on an asynchronous SQLite through %s",
	(_name, open) => {
		const install = async (
			db: Awaited<ReturnType<typeof open>>["db"],
		): Promise<void> => {
			await db.batch(makeSqliteEventStoreSchemaSql().map((sql) => ({ sql })));
		};

		it("stores it with every event of a batch, the cascaded ones included", async () => {
			const { db, close } = await open();

			try {
				await install(db);

				const Repo =
					Context.Service<AsyncSQLiteRepository<string, number, Bumped>>(
						"AsyncRepo",
					);

				const bus = makeBatchCommandBusLayer<
					Command,
					never,
					AsyncSQLiteRepository<string, number, Bumped>
				>({
					db,
					workflows: workflowsOn(Repo) as never,
				}).pipe(
					Layer.provide(
						Layer.succeed(
							Repo,
							new AsyncSQLiteRepository(db, repositoryConfig),
						),
					),
				);

				await Effect.runPromise(
					Effect.flatMap(Effect.service(CommandBus<Command>()), (dispatcher) =>
						dispatcher.dispatch({ _tag: "Pair", id: "a", other: "b" }, options),
					).pipe(Effect.provide(bus)),
				);

				const events = await Effect.runPromise(
					new AsyncSQLiteEventStoreReader(db).readAll(0),
				);

				expect(metadataOf(events)).toEqual([
					["a", { ...expected, causationId: "Pair" }],
					["b", { ...expected, causationId: "Bump" }],
				]);
			} finally {
				close();
			}
		});

		it("keeps the context it was dispatched with when the caller's object changes", async () => {
			const { db, close } = await open();

			try {
				await install(db);

				const Repo =
					Context.Service<AsyncSQLiteRepository<string, number, Bumped>>(
						"AsyncRepo",
					);

				const held = { purpose: "support-request", tenant: "acme" };

				const bus = makeBatchCommandBusLayer<
					Command,
					never,
					AsyncSQLiteRepository<string, number, Bumped>
				>({
					db,
					workflows: workflowsOn(Repo, () => {
						held.purpose = "changed-mid-cascade";
					}) as never,
				}).pipe(
					Layer.provide(
						Layer.succeed(
							Repo,
							new AsyncSQLiteRepository(db, repositoryConfig),
						),
					),
				);

				await Effect.runPromise(
					Effect.flatMap(Effect.service(CommandBus<Command>()), (dispatcher) =>
						dispatcher.dispatch(
							{ _tag: "Pair", id: "a", other: "b" },
							{ context: held },
						),
					).pipe(Effect.provide(bus)),
				);

				const events = await Effect.runPromise(
					new AsyncSQLiteEventStoreReader(db).readAll(0),
				);

				expect(events.map((stored) => eventMetadata(stored).context)).toEqual([
					{ purpose: "support-request", tenant: "acme" },
					{ purpose: "support-request", tenant: "acme" },
				]);
			} finally {
				close();
			}
		});

		it("reads an event stored before contexts with an empty one", async () => {
			const { db, close } = await open();

			try {
				await install(db);
				await db.batch([{ sql: OLD_ROW_SQL }]);

				const events = await Effect.runPromise(
					new AsyncSQLiteEventStoreReader(db).readAll(0),
				);

				expect(metadataOf(events)).toEqual([["old", oldMetadata]]);
			} finally {
				close();
			}
		});
	},
);
