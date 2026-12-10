import {
	type AggregateModel,
	CommandBus,
	type WorkflowRegistry,
	decideWorkflow,
	defineProjection,
	on,
} from "@lemol/framework/core";
import {
	type DurableObjectStorageLike,
	installDurableObjectEventStore,
	layerDurableObject,
	makeDurableObjectAsyncDatabase,
	makeDurableObjectDatabase,
} from "@lemol/framework/eventstore-do";
import {
	SQLiteEventStoreReader,
	SQLiteRepository,
	SqliteAsyncDatabase,
	SqliteDatabase,
	makeEventsTableSql,
	makeSqliteTombstonesTableSql,
	makeSQLiteRepository,
	makeSqliteTaggedEventStore,
	runSqliteImmediateTransaction,
	runSqliteTransaction,
	sqliteUniqueViolation,
	uniqueConstraintOf,
} from "@lemol/framework/eventstore-sqlite";
import { makeCommandBusLayer } from "@lemol/framework/monolith-sqlite";
import {
	execute,
	makeSqliteProjector,
	query,
} from "@lemol/framework/utils-sqlite";
import { DurableObject } from "cloudflare:workers";
import { Context, Effect, Layer, Result, Schema } from "effect";

const Counted = Schema.TaggedStruct("Counted", {
	id: Schema.String,
	amount: Schema.BigInt,
});

type Counted = Schema.Schema.Type<typeof Counted>;
const CountedCodec = Schema.toCodecJson(Counted);

const Add = Schema.TaggedStruct("Add", {
	id: Schema.String,
	amount: Schema.BigInt,
});

type Add = Schema.Schema.Type<typeof Add>;

interface Counter {
	readonly id: string;
	readonly total: bigint;
}

interface Refused {
	readonly _tag: "Refused";
}

const counterSource = {
	aggregateType: "Counter",
	events: CountedCodec,
	schemaVersion: 1,
};

const counterConfig = {
	aggregateType: "Counter",
	events: CountedCodec,
	schemaVersion: 1,
	evolve: (state: Counter, event: Counted): Counter => ({
		...state,
		total: state.total + event.amount,
	}),
	initial: (id: string): Counter => ({ id, total: 0n }),
};

const metadata = {
	correlationId: "c1",
	causationId: "Inc",
	actor: "tester",
};

const errorResponse = (error: unknown) => {
	const err = error as {
		readonly name?: string;
		readonly message?: string;
		readonly code?: string;
	};

	return Response.json(
		{
			error: {
				name: err?.name ?? "Error",
				message: err?.message ?? String(error),
				...(err?.code === undefined ? {} : { code: err.code }),
			},
		},
		{ status: 400 },
	);
};

const caught = (run: () => unknown): unknown => {
	try {
		run();
	} catch (error) {
		return error;
	}

	return undefined;
};

interface RpcBody {
	readonly sql?: string;
	readonly params?: ReadonlyArray<unknown>;
	readonly statements?: ReadonlyArray<{
		readonly sql: string;
		readonly params?: ReadonlyArray<unknown>;
	}>;
}

export class TestSqlDO extends DurableObject {
	private get storage(): DurableObjectStorageLike {
		return this.ctx.storage;
	}

	async fetch(request: Request): Promise<Response> {
		const { pathname } = new URL(request.url);

		try {
			// Read the body before routing, whatever the path: workerd closes a
			// keep-alive connection whose request body was never read, and the
			// harness's next call on it fails with ECONNRESET (framework:49).
			const text = await request.text();
			const body = (text === "" ? {} : JSON.parse(text)) as RpcBody;
			const db = makeDurableObjectDatabase(this.storage);
			const asyncDb = makeDurableObjectAsyncDatabase(this.storage);

			if (pathname === "/all") {
				return Response.json({
					result: await asyncDb.all(body.sql ?? "", ...(body.params ?? [])),
				});
			}

			if (pathname === "/get") {
				const row = await asyncDb.get(body.sql ?? "", ...(body.params ?? []));

				return Response.json({ found: row !== undefined, result: row ?? null });
			}

			if (pathname === "/exec") {
				await asyncDb.exec(body.sql ?? "");

				return Response.json({ ok: true });
			}

			if (pathname === "/batch") {
				return Response.json({
					result: await asyncDb.batch(body.statements ?? []),
				});
			}

			if (pathname === "/check/integers") {
				db.exec(
					"CREATE TABLE things (id INTEGER PRIMARY KEY, name TEXT UNIQUE, n INTEGER, flag INTEGER, ratio REAL)",
				);
				db.run(
					"INSERT INTO things (id, name, n, flag, ratio) VALUES (?, ?, ?, ?, ?)",
					1n,
					"fits",
					BigInt(Number.MAX_SAFE_INTEGER),
					true,
					1.5,
				);
				db.run(
					"INSERT INTO things (id, name, n, flag, ratio) VALUES (?, ?, ?, ?, ?)",
					2,
					"min",
					Number.MIN_SAFE_INTEGER,
					false,
					-0.25,
				);

				const refusedHighBigInt = caught(() =>
					db.all("SELECT ? AS n", 9007199254740993n),
				);

				const refusedLowBigInt = caught(() =>
					db.all("SELECT ? AS n", -9007199254740993n),
				);

				const refusedHighNumber = caught(() =>
					db.all("SELECT ? AS n", 2 ** 53),
				);

				const refusedLowNumber = caught(() =>
					db.all("SELECT ? AS n", -(2 ** 53)),
				);

				const refusedReadPosSyncGet = caught(() =>
					db.get("SELECT 9007199254740993 AS n"),
				);

				const refusedReadNegSyncAll = caught(() =>
					db.all("SELECT -9007199254740993 AS n"),
				);

				const refusedReadPosAsyncGet = await asyncDb
					.get("SELECT 9007199254740993 AS n")
					.catch((error: unknown) => error);

				const refusedReadNegAsyncAll = await asyncDb
					.all("SELECT -9007199254740993 AS n")
					.catch((error: unknown) => error);

				const errName = (error: unknown) =>
					error instanceof RangeError ? "RangeError" : String(error);

				return Response.json({
					row: db.get(
						"SELECT id, name, n, flag, ratio FROM things WHERE id = ?",
						1,
					),
					minRow: db.get(
						"SELECT id, name, n, flag, ratio FROM things WHERE id = ?",
						2,
					),
					all: db.all("SELECT n FROM things ORDER BY id"),
					missing: db.get("SELECT * FROM things WHERE id = 3") ?? null,
					refusedHighName: errName(refusedHighBigInt),
					refusedLowName: errName(refusedLowBigInt),
					refusedHighNumberName: errName(refusedHighNumber),
					refusedLowNumberName: errName(refusedLowNumber),
					refusedReadPosSyncGet: errName(refusedReadPosSyncGet),
					refusedReadNegSyncAll: errName(refusedReadNegSyncAll),
					refusedReadPosAsyncGet: errName(refusedReadPosAsyncGet),
					refusedReadNegAsyncAll: errName(refusedReadNegAsyncAll),
					exactText: db.get(
						"SELECT CAST(9007199254740993 AS TEXT) AS pos, CAST(-9007199254740993 AS TEXT) AS neg",
					),
					exactTextAsync: await asyncDb.get(
						"SELECT CAST(9007199254740993 AS TEXT) AS pos, CAST(-9007199254740993 AS TEXT) AS neg",
					),
				});
			}

			if (pathname === "/check/constraints") {
				db.exec(
					"CREATE TABLE things (id INTEGER PRIMARY KEY, name TEXT UNIQUE)",
				);
				db.exec(
					'CREATE TABLE edge (id INTEGER PRIMARY KEY, "SQLITE_CONSTRAINT_PRIMARYKEY" TEXT UNIQUE)',
				);
				db.exec(
					"CREATE TABLE pair (id INTEGER PRIMARY KEY, a TEXT, b TEXT, UNIQUE(a, b))",
				);
				db.run("INSERT INTO things (id, name) VALUES (1, 'one')");
				db.run(
					"INSERT INTO edge (id, \"SQLITE_CONSTRAINT_PRIMARYKEY\") VALUES (1, 'dup')",
				);
				db.run("INSERT INTO pair (id, a, b) VALUES (1, 'x', 'y')");

				const unique = caught(() =>
					db.run("INSERT INTO things (id, name) VALUES (2, 'one')"),
				);

				const primaryKey = caught(() =>
					db.run("INSERT INTO things (id, name) VALUES (1, 'other')"),
				);

				const syntax = caught(() => db.all("SELEKT 1"));

				const missingUniqueNamedTable = caught(() =>
					db.all('SELECT * FROM "UNIQUE constraint failed: unrelated"'),
				);

				const trickyColumnUnique = caught(() =>
					db.run(
						"INSERT INTO edge (id, \"SQLITE_CONSTRAINT_PRIMARYKEY\") VALUES (2, 'dup')",
					),
				);

				const compoundUnique = caught(() =>
					db.run("INSERT INTO pair (id, a, b) VALUES (2, 'x', 'y')"),
				);

				return Response.json({
					uniqueConstraint: uniqueConstraintOf(unique) ?? null,
					primaryKeyIsError: primaryKey instanceof Error,
					primaryKeyConstraint: uniqueConstraintOf(primaryKey) ?? null,
					syntaxIsError: syntax instanceof Error,
					syntaxConstraint: uniqueConstraintOf(syntax) ?? null,
					missingTableIsError: missingUniqueNamedTable instanceof Error,
					missingTableConstraint:
						uniqueConstraintOf(missingUniqueNamedTable) ?? null,
					trickyColumnConstraint:
						uniqueConstraintOf(trickyColumnUnique) ?? null,
					compoundConstraint: uniqueConstraintOf(compoundUnique) ?? null,
					helperConstraint:
						uniqueConstraintOf(sqliteUniqueViolation("t.a, t.b", null)) ?? null,
				});
			}

			if (pathname === "/check/get-cursor") {
				const recursiveSql =
					"WITH RECURSIVE t(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM t WHERE x < 10000) SELECT x FROM t";

				const overflowLaterSql =
					"WITH rows(n, v) AS (VALUES (1, 1), (2, 2), (3, -9223372036854775808)) SELECT n, abs(v) AS a FROM rows";

				const overflowFirstSql = "SELECT abs(-9223372036854775808) AS a";

				const syncOverflowFirst = caught(() => db.get(overflowFirstSql));

				const asyncOverflowFirst = await asyncDb
					.get(overflowFirstSql)
					.catch((error: unknown) => error);

				return Response.json({
					syncRecursive: db.get(recursiveSql),
					asyncRecursive: await asyncDb.get(recursiveSql),
					syncOverflowLater: db.get(overflowLaterSql),
					asyncOverflowLater: await asyncDb.get(overflowLaterSql),
					syncOverflowFirstIsError: syncOverflowFirst instanceof Error,
					asyncOverflowFirstIsError: asyncOverflowFirst instanceof Error,
				});
			}

			if (pathname === "/check/batch-counts") {
				await asyncDb.exec(
					"CREATE TABLE indexed_items (id INTEGER PRIMARY KEY, a TEXT UNIQUE, b TEXT UNIQUE)",
				);

				const results = await asyncDb.batch([
					{
						sql: "INSERT INTO indexed_items (id, a, b) VALUES (?, ?, ?)",
						params: [1, "a1", "b1"],
					},
					{ sql: "SELECT * FROM indexed_items" },
					{
						sql: "CREATE TABLE IF NOT EXISTS extra_batch_table (id INTEGER PRIMARY KEY)",
					},
					{
						sql: "UPDATE indexed_items SET a = ? WHERE id = ?",
						params: ["none", 999],
					},
					{
						sql: "UPDATE indexed_items SET a = ? WHERE id = ?",
						params: ["a1-updated", 1],
					},
					{ sql: "DELETE FROM indexed_items WHERE id = ?", params: [1] },
				]);

				return Response.json({
					counts: results.map((result) => result.affectedRows),
				});
			}

			if (pathname === "/check/returning-cursor") {
				db.exec(
					"CREATE TABLE items (id INTEGER PRIMARY KEY, label TEXT NOT NULL)",
				);
				db.exec(
					"CREATE TABLE log (id INTEGER PRIMARY KEY AUTOINCREMENT, step TEXT NOT NULL)",
				);
				db.exec("CREATE TABLE scratch (id INTEGER PRIMARY KEY)");
				db.run("INSERT INTO items (id, label) VALUES (1, 'a')");
				db.run("INSERT INTO items (id, label) VALUES (2, 'b')");
				db.run("INSERT INTO items (id, label) VALUES (3, 'c')");
				db.run("INSERT INTO scratch (id) VALUES (1), (2), (3)");

				const syncGetRow = db.get(
					"UPDATE items SET label = label || '-sg' RETURNING id, label",
				);

				db.transaction(() => {
					db.run("INSERT INTO log (step) VALUES ('tx-after-sync-get')");
				})();

				const batchAfterSyncGet = await asyncDb.batch([
					{ sql: "INSERT INTO log (step) VALUES ('batch-after-sync-get')" },
				]);

				const afterSyncGet = db.all("SELECT id, label FROM items ORDER BY id");

				const asyncGetRow = await asyncDb.get(
					"UPDATE items SET label = label || '-ag' RETURNING id, label",
				);

				db.transaction(() => {
					db.run("INSERT INTO log (step) VALUES ('tx-after-async-get')");
				})();

				const batchAfterAsyncGet = await asyncDb.batch([
					{ sql: "INSERT INTO log (step) VALUES ('batch-after-async-get')" },
				]);

				const afterAsyncGet = db.all("SELECT id, label FROM items ORDER BY id");

				db.run("UPDATE items SET label = label || '-run' RETURNING id, label");

				db.transaction(() => {
					db.run("INSERT INTO log (step) VALUES ('tx-after-run')");
				})();

				const batchAfterRun = await asyncDb.batch([
					{ sql: "INSERT INTO log (step) VALUES ('batch-after-run')" },
				]);

				const afterRun = db.all("SELECT id, label FROM items ORDER BY id");

				const batchReturning = await asyncDb.batch([
					{
						sql: "UPDATE items SET label = label || '-batch' RETURNING id, label",
					},
					{ sql: "INSERT INTO log (step) VALUES ('in-batch')" },
				]);

				db.transaction(() => {
					db.run("INSERT INTO log (step) VALUES ('tx-after-batch')");
				})();

				const batchAfterBatch = await asyncDb.batch([
					{ sql: "INSERT INTO log (step) VALUES ('batch-after-batch')" },
				]);

				const afterBatch = db.all("SELECT id, label FROM items ORDER BY id");

				const deleteGetRow = db.get("DELETE FROM scratch RETURNING id");

				db.transaction(() => {
					db.run("INSERT INTO log (step) VALUES ('tx-after-delete-get')");
				})();

				const remainingScratch = db.all("SELECT id FROM scratch ORDER BY id");

				return Response.json({
					syncGetRow,
					afterSyncGet,
					asyncGetRow,
					afterAsyncGet,
					afterRun,
					batchReturningCounts: batchReturning.map((r) => r.affectedRows),
					afterBatch,
					followUpCounts: [
						...batchAfterSyncGet,
						...batchAfterAsyncGet,
						...batchAfterRun,
						...batchAfterBatch,
					].map((r) => r.affectedRows),
					deleteGetRow,
					remainingScratch,
					logSteps: (
						db.all("SELECT step FROM log ORDER BY id") as ReadonlyArray<{
							readonly step: string;
						}>
					).map((row) => row.step),
				});
			}

			if (pathname === "/check/transactions") {
				db.exec(
					"CREATE TABLE things (id INTEGER PRIMARY KEY, name TEXT UNIQUE)",
				);

				const outcome = runSqliteTransaction(db, () => {
					db.run("INSERT INTO things (id, name) VALUES (1, 'kept')");

					const inner = runSqliteTransaction(db, () => {
						db.run("INSERT INTO things (id, name) VALUES (2, 'inner')");

						return Result.fail("undo the savepoint" as const);
					});

					return Result.isFailure(inner)
						? Result.succeed("done" as const)
						: Result.fail("inner did not fail" as const);
				});

				const lost = runSqliteTransaction(db, () => {
					db.run("INSERT INTO things (id, name) VALUES (3, 'lost')");

					return Result.fail("undo it all" as const);
				});

				const thrown = runSqliteTransaction(db, () => {
					db.run("INSERT INTO things (id, name) VALUES (4, 'four')");
					db.run("INSERT INTO things (id, name) VALUES (5, 'four')");

					return Result.succeed("unreachable" as const);
				});

				return Response.json({
					outcomeOk: Result.isSuccess(outcome),
					lostFailed: Result.isFailure(lost),
					thrownTag: Result.isFailure(thrown) ? thrown.failure._tag : null,
					rows: db.all("SELECT name FROM things ORDER BY id"),
				});
			}

			if (pathname === "/check/immediate-transaction") {
				const otherDb = makeDurableObjectDatabase(this.storage);

				db.exec(
					"CREATE TABLE things (id INTEGER PRIMARY KEY, name TEXT UNIQUE)",
				);

				const outsideFlags = [
					db.isTransaction?.() ?? false,
					otherDb.isTransaction?.() ?? false,
				];

				const committed = runSqliteImmediateTransaction(db, () => {
					db.run("INSERT INTO things (id, name) VALUES (1, 'imm')");

					return Result.succeed("ok" as const);
				});

				const rolledBack = runSqliteImmediateTransaction(db, () => {
					db.run("INSERT INTO things (id, name) VALUES (2, 'undone')");

					return Result.fail("nope" as const);
				});

				let nestedMessage = "";
				let crossWrapperMessage = "";
				let crossWrapperRan = false;
				let insideFlags: ReadonlyArray<boolean> = [];
				let nestedImmediateMessage = "";

				const outer = runSqliteTransaction(db, () => {
					insideFlags = [
						db.isTransaction?.() ?? false,
						otherDb.isTransaction?.() ?? false,
					];

					const nested = runSqliteImmediateTransaction(db, () =>
						Result.succeed("never" as const),
					);

					if (Result.isFailure(nested)) {
						nestedMessage = nested.failure.message;
					}

					const crossNested = runSqliteImmediateTransaction(otherDb, () => {
						crossWrapperRan = true;

						return Result.succeed("never" as const);
					});

					if (Result.isFailure(crossNested)) {
						crossWrapperMessage = crossNested.failure.message;
					}

					const savepoint = runSqliteTransaction(otherDb, () => {
						otherDb.run("INSERT INTO things (id, name) VALUES (3, 'sp')");

						return Result.fail("undo" as const);
					});

					return Result.isFailure(savepoint)
						? Result.succeed("outer-ok" as const)
						: Result.fail("savepoint-did-not-fail" as const);
				});

				runSqliteImmediateTransaction(db, () => {
					const innerImmediate = runSqliteImmediateTransaction(otherDb, () =>
						Result.succeed("never" as const),
					);

					if (Result.isFailure(innerImmediate)) {
						nestedImmediateMessage = innerImmediate.failure.message;
					}

					return Result.succeed("ok" as const);
				});

				const afterFlags = [
					db.isTransaction?.() ?? false,
					otherDb.isTransaction?.() ?? false,
				];

				return Response.json({
					outsideFlags,
					insideFlags,
					afterFlags,
					committedOk: Result.isSuccess(committed),
					rolledBackFailed: Result.isFailure(rolledBack),
					outerOk: Result.isSuccess(outer),
					nestedMessage,
					crossWrapperMessage,
					crossWrapperRan,
					nestedImmediateMessage,
					rows: db.all("SELECT name FROM things ORDER BY id"),
				});
			}

			if (pathname === "/check/repository") {
				db.exec(makeEventsTableSql());
				db.exec(makeSqliteTombstonesTableSql());

				const repository = new SQLiteRepository<string, Counter, Counted>(db, {
					...counterConfig,
					tableName: "events",
				});

				const saved = repository.save(
					"c1",
					0,
					[
						{ _tag: "Counted", id: "c1", amount: 2n },
						{ _tag: "Counted", id: "c1", amount: 2n ** 60n },
					],
					metadata,
				);

				const stale = repository.save(
					"c1",
					0,
					[{ _tag: "Counted", id: "c1", amount: 1n }],
					metadata,
				);

				const loaded = Result.getOrThrow(repository.load("c1"));
				const seqs = Result.getOrThrow(
					new SQLiteEventStoreReader(db).readAll(0),
				).map((event) => event.globalSeq);

				return Response.json({
					savedOk: Result.isSuccess(saved),
					staleTag: Result.isFailure(stale) ? stale.failure._tag : null,
					total: loaded.state.total.toString(),
					version: loaded.version,
					seqs,
				});
			}

			if (pathname === "/check/layer") {
				const seen = await Effect.runPromise(
					Effect.gen(function* () {
						yield* installDurableObjectEventStore({
							statements: ["CREATE TABLE IF NOT EXISTS notes (body TEXT)"],
						});

						const syncDb = yield* SqliteDatabase;
						const asyncDbService = yield* SqliteAsyncDatabase;

						syncDb.run(
							"INSERT INTO notes (body) VALUES (?)",
							"written synchronously",
						);

						// Installing twice is harmless.
						yield* installDurableObjectEventStore();

						return yield* Effect.promise(() =>
							asyncDbService.all("SELECT body FROM notes"),
						);
					}).pipe(Effect.provide(layerDurableObject(this.storage))),
				);

				return Response.json({ seen });
			}

			if (pathname === "/check/bus-and-projector") {
				type Repo = SQLiteRepository<string, Counter, Counted>;
				const Repo = Context.Service<Repo>("test/do/CounterRepository");

				const model: AggregateModel<
					string,
					Counter,
					Counted,
					Refused,
					Add,
					Repo
				> = {
					commands: Add,
					events: CountedCodec,
					evolve: counterConfig.evolve,
					decide: (state, command) =>
						state.total + command.amount > 100n
							? Result.fail({ _tag: "Refused" })
							: Result.succeed([
									{ _tag: "Counted", id: command.id, amount: command.amount },
								]),
					repositoryService: Repo,
				};

				const workflows: WorkflowRegistry<Add, Refused, Repo> = {
					Add: decideWorkflow(model, Add, (command) => command.id),
				};

				// A projection handler that READS before it WRITES — what D1 cannot do.
				const summary = defineProjection({
					name: "counter_summary",
					on: [
						on(counterSource, {
							Counted: (event) =>
								Effect.gen(function* () {
									const existing = yield* query<{
										readonly total: number;
										readonly peak: number;
									}>(
										"SELECT total, peak FROM counter_summary WHERE id = ?",
										event.id,
									);

									const current = existing[0];
									const nextTotal =
										(current?.total ?? 0) + Number(event.amount);

									const nextPeak = Math.max(
										current?.peak ?? 0,
										Number(event.amount),
									);

									yield* execute(
										"INSERT INTO counter_summary (id, total, peak) VALUES (?, ?, ?) ON CONFLICT (id) DO UPDATE SET total = excluded.total, peak = excluded.peak",
										event.id,
										nextTotal,
										nextPeak,
									);
								}),
						}),
					],
					reset: execute("DELETE FROM counter_summary"),
				});

				const Bus = CommandBus<Add, Refused>();

				const app = Layer.unwrap(
					Effect.gen(function* () {
						const projector = yield* makeSqliteProjector(summary);

						return makeCommandBusLayer<Add, Refused, Repo | SqliteDatabase>({
							workflows,
							transactionalListeners: [projector.inline],
						});
					}),
				).pipe(
					Layer.provideMerge(
						Layer.effect(
							Repo,
							makeSQLiteRepository({ ...counterConfig, tableName: "events" }),
						),
					),
					Layer.provideMerge(
						Layer.effectDiscard(
							installDurableObjectEventStore({
								statements: [
									"CREATE TABLE IF NOT EXISTS counter_summary (id TEXT PRIMARY KEY, total INTEGER NOT NULL, peak INTEGER NOT NULL)",
								],
							}),
						),
					),
					Layer.provideMerge(layerDurableObject(this.storage)),
				);

				const outcome = await Effect.runPromise(
					Effect.gen(function* () {
						const bus = yield* Effect.service(Bus);
						const syncDb = yield* Effect.service(SqliteDatabase);

						yield* bus.dispatch({ _tag: "Add", id: "c1", amount: 40n });
						yield* bus.dispatch({ _tag: "Add", id: "c1", amount: 50n });
						yield* bus.dispatch({ _tag: "Add", id: "c2", amount: 7n });

						const refused = yield* Effect.flip(
							bus.dispatch({ _tag: "Add", id: "c1", amount: 11n }),
						);

						const tagged = yield* makeSqliteTaggedEventStore(counterSource);

						const first = yield* tagged.appendIf(
							[
								{
									event: { _tag: "Counted", id: "t1", amount: 5n },
									tags: ["tag:one"],
								},
							],
							{
								failIfEventsMatch: { items: [{ tags: ["tag:one"] }] },
								after: 0,
							},
							metadata,
						);

						const second = yield* Effect.flip(
							tagged.appendIf(
								[
									{
										event: { _tag: "Counted", id: "t2", amount: 5n },
										tags: ["tag:one"],
									},
								],
								{
									failIfEventsMatch: { items: [{ tags: ["tag:one"] }] },
									after: 0,
								},
								metadata,
							),
						);

						return {
							refused: refused._tag,
							summary: syncDb.all(
								"SELECT id, total, peak FROM counter_summary ORDER BY id",
							),
							taggedFirstLen: first.length,
							taggedConflict: second._tag,
						};
					}).pipe(Effect.provide(app)),
				);

				return Response.json(outcome);
			}

			return Response.json({ error: "NotFound" }, { status: 404 });
		} catch (error) {
			return errorResponse(error);
		}
	}
}

interface DurableObjectStubLike {
	readonly fetch: (request: Request) => Promise<Response>;
}

interface DurableObjectNamespaceLike {
	readonly idFromName: (name: string) => unknown;
	readonly get: (id: unknown) => DurableObjectStubLike;
}

interface Env {
	readonly TEST_DO: DurableObjectNamespaceLike;
}

export default {
	fetch(request: Request, env: Env): Promise<Response> {
		const url = new URL(request.url);
		const name = url.searchParams.get("do") ?? "default";
		const stub = env.TEST_DO.get(env.TEST_DO.idFromName(name));

		return stub.fetch(request);
	},
};
