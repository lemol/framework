import { Database } from "bun:sqlite";
import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import { statementEventHandler } from "@lemol/framework/core";
import {
	AsyncSQLiteRepository,
	makeCheckpointStatement,
	makeEventsTableSql,
	makeSqliteTombstonesTableSql,
	makeProjectionCheckpointsTableSql,
} from "@lemol/framework/eventstore-sqlite";
import { makeBunSqliteAsyncDatabase } from "@lemol/framework/eventstore-sqlite/bun-sqlite";
import { Context, Effect, Layer, Result, Schema } from "effect";
import {
	CommandBus,
	makeBatchCommandBusLayer,
} from "../../src/monolith-sqlite/bus";

const Bump = Schema.TaggedStruct("Bump", { id: Schema.String });
type Bump = Schema.Schema.Type<typeof Bump>;
const Bumped = Schema.TaggedStruct("Bumped", { id: Schema.String });
type Bumped = Schema.Schema.Type<typeof Bumped>;

describe("makeBatchCommandBusLayer", () => {
	let raw: Database;

	beforeEach(() => {
		raw = new Database(":memory:");
		raw.exec(makeEventsTableSql());
		raw.exec(makeSqliteTombstonesTableSql());
		raw.exec(makeProjectionCheckpointsTableSql());
		raw.exec(
			"CREATE TABLE counts (id TEXT PRIMARY KEY, count INTEGER NOT NULL);",
		);
	});

	afterEach(() => {
		raw.close();
	});

	it("runs read phase and commits events, projections and checkpoint in one batch", async () => {
		const db = makeBunSqliteAsyncDatabase(raw);
		const repo = new AsyncSQLiteRepository<string, number, Bumped>(db, {
			tableName: "events",
			aggregateType: "Item",
			events: Schema.toCodecJson(Bumped),
			schemaVersion: 1,
			evolve: (s) => s + 1,
			initial: () => 0,
		});

		const RepoTag =
			Context.Service<AsyncSQLiteRepository<string, number, Bumped>>("Repo");

		const recorded: Array<string> = [];

		const busLayer = makeBatchCommandBusLayer<
			Bump,
			never,
			AsyncSQLiteRepository<string, number, Bumped>
		>({
			db,
			workflows: {
				Bump: {
					model: {
						commands: Bump,
						events: Schema.toCodecJson(Bumped),
						evolve: (s) => s + 1,
						decide: () => Result.succeed([{ _tag: "Bumped", id: "item-1" }]),
						repositoryService: RepoTag,
					},
					runner: (cmd) =>
						Effect.succeed({
							aggregate: { id: cmd.id, version: 0, state: 0 },
							events: [{ _tag: "Bumped", id: cmd.id }],
							postCommitEffects: [
								Effect.sync(() => {
									recorded.push(`post:${cmd.id}`);
								}),
							],
						}),
				},
			},
			statementHandlers: [
				statementEventHandler(Bumped, "Bumped", (event) =>
					Effect.succeed([
						{
							sql: "INSERT INTO counts (id, count) VALUES (?, 1) ON CONFLICT (id) DO UPDATE SET count = count + 1",
							params: [event.id],
						},
					]),
				),
			],
			checkpointStatement: () => makeCheckpointStatement("item_projection"),
		}).pipe(Layer.provide(Layer.succeed(RepoTag, repo)));

		const bus = await Effect.runPromise(
			Effect.service(CommandBus<Bump>()).pipe(Effect.provide(busLayer)),
		);

		const resultId = await Effect.runPromise(
			bus.dispatch({ _tag: "Bump", id: "item-1" }),
		);

		expect(resultId).toBe("item-1");

		// Inspect DB: event, count row and checkpoint all committed!
		const events = raw.query("SELECT aggregate_id, version FROM events").all();

		expect(events).toEqual([{ aggregate_id: "item-1", version: 1 }]);

		const counts = raw.query("SELECT id, count FROM counts").all();

		expect(counts).toEqual([{ id: "item-1", count: 1 }]);

		const checkpoints = raw
			.query("SELECT name, global_seq FROM projection_checkpoints")
			.all();

		expect(checkpoints).toEqual([{ name: "item_projection", global_seq: 1 }]);

		expect(recorded).toEqual(["post:item-1"]);
	});
});
