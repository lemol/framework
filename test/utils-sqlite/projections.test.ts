import { Database } from "bun:sqlite";
import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import {
	type AggregateModel,
	CommandBus,
	type EventListener,
	type WorkflowRegistry,
	decideWorkflow,
	defineProjection,
	on,
} from "@lemol/framework/core";
import {
	SQLiteRepository,
	SqliteDatabase,
} from "@lemol/framework/eventstore-sqlite";
import { makeBunSqliteDatabase } from "@lemol/framework/eventstore-sqlite/bun-sqlite";
import { makeCommandBusLayer } from "@lemol/framework/monolith-sqlite";
import {
	execute,
	layerSqliteProjector,
	makeSqliteEventStoreSchemaSql,
	makeSqliteProjector,
	query,
} from "@lemol/framework/utils-sqlite";
import { Context, Effect, Layer, Result, Schedule, Schema } from "effect";
import {
	type Counter,
	type CounterEvent,
	CounterEventCodec,
	counted,
	counterConfig,
	metadata,
} from "../support/counter";

const counterSource = {
	aggregateType: "Counter",
	events: CounterEventCodec,
	schemaVersion: 1,
} as const;

let failOnReset = false;

const totals = defineProjection({
	name: "totals",
	on: [
		on(counterSource, {
			Counted: (event) =>
				execute(
					"INSERT INTO totals (id, total, events) VALUES (?, ?, 1) ON CONFLICT (id) DO UPDATE SET total = total + excluded.total, events = events + 1",
					event.id,
					Number(event.amount),
				),
			Reset: (event) =>
				failOnReset
					? Effect.fail({ _tag: "Refused" } as const)
					: execute("UPDATE totals SET total = 0 WHERE id = ?", event.id),
		}),
	],
	reset: execute("DELETE FROM totals"),
});

interface TotalRow {
	readonly id: string;
	readonly total: bigint;
	readonly events: bigint;
}

describe("makeSqliteProjector", () => {
	let raw: Database;
	let layer: Layer.Layer<SqliteDatabase>;
	let repository: SQLiteRepository<string, Counter, CounterEvent>;

	beforeEach(() => {
		failOnReset = false;
		raw = new Database(":memory:");

		for (const statement of makeSqliteEventStoreSchemaSql()) {
			raw.exec(statement);
		}

		raw.exec(
			"CREATE TABLE totals (id TEXT PRIMARY KEY, total INTEGER NOT NULL, events INTEGER NOT NULL);",
		);

		const db = makeBunSqliteDatabase(raw);

		layer = Layer.succeed(SqliteDatabase, db);
		repository = new SQLiteRepository(db, {
			...counterConfig,
			tableName: "events",
		});
	});

	afterEach(() => raw.close());

	const run = <A, E>(effect: Effect.Effect<A, E, SqliteDatabase>) =>
		Effect.runPromise(Effect.provide(effect, layer));

	const save = (id: string, version: number, ...events: CounterEvent[]) =>
		Result.getOrThrow(repository.save(id, version, events, metadata));

	const readTotals = query<TotalRow>(
		"SELECT id, total, events FROM totals ORDER BY id",
	);

	it("fails with a data error for an invalid projection version", async () => {
		const error = await run(
			Effect.flip(makeSqliteProjector({ ...totals, version: 0 })),
		);

		expect(error._tag).toBe("StorageError");
		expect(error.message).toBe("Invalid version 0 for projection totals");
	});

	it("steps one batch at a time, of the size the step asks for", async () => {
		save("a", 0, counted("a", 1n), counted("a", 2n), counted("a", 3n));

		const result = await run(
			Effect.gen(function* () {
				const projector = yield* makeSqliteProjector(totals, { batchSize: 2 });
				const one = yield* projector.step(1);
				const afterOne = yield* readTotals;
				const batch = yield* projector.step();
				const none = yield* projector.step(1);
				const refused = yield* Effect.flip(projector.step(0));

				return {
					one,
					afterOne,
					batch,
					none,
					refused: refused._tag,
					position: yield* projector.position,
					rows: yield* readTotals,
				};
			}),
		);

		expect(result.one).toBe(1);
		expect(result.afterOne).toEqual([{ id: "a", total: 1n, events: 1n }]);
		expect(result.batch).toBe(2);
		expect(result.none).toBe(0);
		expect(result.refused).toBe("StorageError");
		expect(result.position).toBe(3);
		expect(result.rows).toEqual([{ id: "a", total: 6n, events: 3n }]);
	});

	it("applies each event once, a batch per transaction", async () => {
		save("a", 0, counted("a", 1n), counted("a", 2n), counted("a", 3n));
		save("b", 0, counted("b", 10n), counted("b", 20n));

		const result = await run(
			Effect.gen(function* () {
				const projector = yield* makeSqliteProjector(totals, { batchSize: 2 });
				const first = yield* projector.catchUp;
				const again = yield* projector.catchUp;

				save("a", 3, counted("a", 4n));

				const more = yield* projector.catchUp;

				return {
					first,
					again,
					more,
					position: yield* projector.position,
					rows: yield* readTotals,
				};
			}),
		);

		expect(result.first).toBe(5);
		expect(result.again).toBe(0);
		expect(result.more).toBe(1);
		expect(result.position).toBe(6);
		expect(result.rows).toEqual([
			{ id: "a", total: 10n, events: 4n },
			{ id: "b", total: 30n, events: 2n },
		]);
	});

	it("skips events it has no handler for without decoding them", async () => {
		raw.exec(
			`INSERT INTO events (event_id, aggregate_type, aggregate_id, version, event_type, schema_version, payload, metadata, occurred_at)
			 VALUES ('e-other', 'Other', 'o', 1, 'Counted', 9, '{"unexpected":true}', '{}', '2024-01-01T00:00:00.000Z')`,
		);
		raw.exec(
			`INSERT INTO events (event_id, aggregate_type, aggregate_id, version, event_type, schema_version, payload, metadata, occurred_at)
			 VALUES ('e-unknown', 'Counter', 'a', 1, 'Renamed', 1, '{"_tag":"Renamed"}', '{}', '2024-01-01T00:00:00.000Z')`,
		);
		save("a", 1, counted("a", 5n));

		const result = await run(
			Effect.gen(function* () {
				const projector = yield* makeSqliteProjector(totals);

				return {
					stepped: yield* projector.catchUp,
					rows: yield* readTotals,
				};
			}),
		);

		expect(result.stepped).toBe(3);
		expect(result.rows).toEqual([{ id: "a", total: 5n, events: 1n }]);
	});

	it("rolls a failed batch back with its checkpoint and resumes from there", async () => {
		save("a", 0, counted("a", 1n), counted("a", 2n), {
			_tag: "Reset",
			id: "a",
		});
		failOnReset = true;

		const result = await run(
			Effect.gen(function* () {
				const projector = yield* makeSqliteProjector(totals);
				const failed = yield* Effect.result(projector.catchUp);
				const during = yield* readTotals;
				const position = yield* projector.position;

				failOnReset = false;

				return {
					failed,
					during,
					position,
					resumed: yield* projector.catchUp,
					rows: yield* readTotals,
				};
			}),
		);

		expect(result.failed._tag).toBe("Failure");

		if (result.failed._tag === "Failure") {
			expect(result.failed.failure).toEqual({ _tag: "Refused" });
		}

		expect(result.during).toEqual([]);
		expect(result.position).toBe(0);
		expect(result.resumed).toBe(3);
		expect(result.rows).toEqual([{ id: "a", total: 0n, events: 2n }]);
	});

	it("rebuilds a damaged read model from the log", async () => {
		save("a", 0, counted("a", 1n), counted("a", 2n));

		const result = await run(
			Effect.gen(function* () {
				const projector = yield* makeSqliteProjector(totals);

				yield* projector.catchUp;
				yield* execute("UPDATE totals SET total = 999");
				yield* execute("INSERT INTO totals VALUES ('ghost', 1, 1)");

				return {
					replayed: yield* projector.rebuild,
					rows: yield* readTotals,
				};
			}),
		);

		expect(result.replayed).toBe(2);
		expect(result.rows).toEqual([{ id: "a", total: 3n, events: 2n }]);
	});

	it("catch-up and rebuild skip an archived aggregate while load still returns it", async () => {
		save("a", 0, counted("a", 1n), counted("a", 2n));
		save("b", 0, counted("b", 10n));

		Result.getOrThrow(repository.archive("a"));

		const result = await run(
			Effect.gen(function* () {
				const projector = yield* makeSqliteProjector(totals);

				const caughtUp = yield* projector.catchUp;
				const rows = yield* readTotals;
				const rebuilt = yield* projector.rebuild;
				const afterRebuild = yield* readTotals;

				return { caughtUp, rows, rebuilt, afterRebuild };
			}),
		);

		expect(result.caughtUp).toBe(1);
		expect(result.rows).toEqual([{ id: "b", total: 10n, events: 1n }]);
		expect(result.rebuilt).toBe(1);
		expect(result.afterRebuild).toEqual(result.rows);

		const loaded = Result.getOrThrow(repository.load("a"));

		expect(loaded.version).toBe(2);
		expect(loaded.state.total).toBe(3n);
	});

	it("replays archived events when asked", async () => {
		save("a", 0, counted("a", 4n));

		Result.getOrThrow(repository.archive("a"));

		const rows = await run(
			Effect.gen(function* () {
				const projector = yield* makeSqliteProjector(totals, {
					includeArchived: true,
				});

				yield* projector.catchUp;

				return yield* readTotals;
			}),
		);

		expect(rows).toEqual([{ id: "a", total: 4n, events: 1n }]);
	});

	it("reports a handler that suspends instead of hanging or corrupting", async () => {
		save("a", 0, counted("a", 1n));

		const lazy = defineProjection({
			name: "lazy",
			on: [
				on(counterSource, {
					Counted: (event) =>
						Effect.andThen(
							Effect.sleep("1 millis"),
							execute("INSERT INTO totals VALUES (?, 1, 1)", event.id),
						),
				}),
			],
		});

		const outcome = await run(
			Effect.gen(function* () {
				const projector = yield* makeSqliteProjector(lazy);
				const result = yield* Effect.result(projector.catchUp);

				// Long enough for the handler to finish, had it been left running.
				yield* Effect.sleep("30 millis");

				return {
					result,
					position: yield* projector.position,
					rows: yield* readTotals,
				};
			}),
		);

		expect(outcome.position).toBe(0);
		expect(outcome.rows).toEqual([]);
		expect(outcome.result._tag).toBe("Failure");

		if (outcome.result._tag === "Failure") {
			expect(outcome.result.failure).toMatchObject({ _tag: "StorageError" });
			expect(outcome.result.failure.message).toContain("synchronously");
		}
	});

	it("polling subscriptions skip archived events", async () => {
		save("a", 0, counted("a", 1n));
		Result.getOrThrow(repository.archive("a"));

		const rows = await run(
			Effect.gen(function* () {
				save("b", 0, counted("b", 7n));

				return yield* readTotals.pipe(
					Effect.flatMap((rows) =>
						rows.length > 0 ? Effect.succeed(rows) : Effect.fail("not yet"),
					),
					Effect.retry(Schedule.spaced("5 millis")),
					Effect.timeout("3 seconds"),
				);
			}).pipe(
				Effect.provide(
					layerSqliteProjector(totals, { pollInterval: "10 millis" }),
				),
			),
		);

		expect(rows).toEqual([{ id: "b", total: 7n, events: 1n }]);
	});

	it("follows the log at its polling interval", async () => {
		const rows = await run(
			Effect.gen(function* () {
				yield* Effect.sleep("30 millis");
				save("a", 0, counted("a", 7n));

				return yield* readTotals.pipe(
					Effect.flatMap((rows) =>
						rows.length === 1 ? Effect.succeed(rows) : Effect.fail("not yet"),
					),
					Effect.retry(Schedule.spaced("5 millis")),
					Effect.timeout("3 seconds"),
				);
			}).pipe(
				Effect.provide(
					layerSqliteProjector(totals, { pollInterval: "10 millis" }),
				),
			),
		);

		expect(rows).toEqual([{ id: "a", total: 7n, events: 1n }]);
	});

	describe("inline, in a command's transaction", () => {
		const Add = Schema.TaggedStruct("Add", {
			id: Schema.String,
			amount: Schema.BigInt,
		});

		type Add = Schema.Schema.Type<typeof Add>;

		type Refused = { readonly _tag: "TooMuch" };

		type Repo = SQLiteRepository<string, Counter, CounterEvent>;

		const Repo = Context.Service<Repo>("CounterRepository");

		const model: AggregateModel<
			string,
			Counter,
			CounterEvent,
			Refused,
			Add,
			Repo
		> = {
			commands: Add,
			events: CounterEventCodec,
			evolve: counterConfig.evolve,
			decide: (state, command) =>
				state.total + command.amount > 100n
					? Result.fail({ _tag: "TooMuch" })
					: Result.succeed([counted(command.id, command.amount)]),
			repositoryService: Repo,
		};

		const workflows: WorkflowRegistry<Add, Refused, Repo> = {
			Add: decideWorkflow(model, Add, (command) => command.id),
		};

		const bus = (failInTransaction = false) =>
			Layer.unwrap(
				Effect.gen(function* () {
					const projector = yield* makeSqliteProjector(totals);

					return makeCommandBusLayer<Add, Refused, Repo | SqliteDatabase>({
						workflows,
						transactionalListeners: [
							// The bus only promises a `DataError`; this projection can also
							// refuse, which the test below relies on.
							projector.inline as EventListener<unknown, SqliteDatabase>,
							...(failInTransaction
								? [
										() =>
											Effect.fail({
												_tag: "StorageError",
												message: "a later listener refuses",
												cause: undefined,
											} as const),
									]
								: []),
						],
					});
				}),
			).pipe(
				Layer.provideMerge(Layer.succeed(Repo, repository)),
				Layer.provideMerge(layer),
			);

		const dispatch = (command: Add) =>
			Effect.flatMap(Effect.service(CommandBus<Add, Refused>()), (commands) =>
				commands.dispatch(command),
			);

		it("commits the read model with the events it reflects", async () => {
			const rows = await Effect.runPromise(
				Effect.gen(function* () {
					yield* dispatch({ _tag: "Add", id: "a", amount: 40n });
					yield* dispatch({ _tag: "Add", id: "a", amount: 50n });

					const refused = yield* Effect.result(
						dispatch({ _tag: "Add", id: "a", amount: 20n }),
					);

					expect(refused._tag).toBe("Failure");

					return yield* readTotals;
				}).pipe(Effect.provide(bus())),
			);

			expect(rows).toEqual([{ id: "a", total: 90n, events: 2n }]);
		});

		it("rolls the read model back when the transaction fails after it", async () => {
			const result = await Effect.runPromise(
				Effect.gen(function* () {
					const outcome = yield* Effect.result(
						dispatch({ _tag: "Add", id: "a", amount: 40n }),
					);

					return {
						outcome,
						rows: yield* readTotals,
						events: yield* query("SELECT * FROM events"),
						checkpoints: yield* query("SELECT * FROM projection_checkpoints"),
					};
				}).pipe(Effect.provide(bus(true))),
			);

			expect(result.outcome._tag).toBe("Failure");
			expect(result.rows).toEqual([]);
			expect(result.events).toEqual([]);
			expect(result.checkpoints).toEqual([{ name: "totals", global_seq: 0n }]);
		});
	});
});
