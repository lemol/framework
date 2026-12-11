import {
	afterAll,
	afterEach,
	beforeEach,
	describe,
	expect,
	it,
} from "bun:test";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import {
	CommandBus,
	eventHandler,
	storageError,
	type EventListener,
	isSubscriptionRemoved,
} from "@lemol/framework/core";
import {
	type AsyncSQLiteRepository,
	AsyncSQLiteProjectionCheckpoints,
	SQLiteProjectionCheckpoints,
	SQLiteProjectionVersions,
	SQLiteRepository,
	SqliteAsyncDatabase,
	SqliteDatabase,
	makeAsyncSQLiteRepository,
} from "@lemol/framework/eventstore-sqlite";
import { makeCommandBusLayer } from "@lemol/framework/monolith-sqlite";
import {
	makeSqliteBatchProjector,
	makeSqliteEventStoreSchemaSql,
	makeSqliteProjector,
} from "@lemol/framework/utils-sqlite";
import { Context, Effect, Fiber, Layer, ManagedRuntime, Result } from "effect";
import {
	Counted,
	type Counter,
	type CounterCommand,
	type CounterEvent,
	counted,
	counterConfig,
	counterWorkflows,
	metadata,
} from "../support/counter";
import { eventually } from "../support/eventually";
import {
	asyncSqliteDrivers,
	closeD1,
	memoryOnly,
	sqliteDrivers,
} from "../support/sqlite";
import { makeTelemetry } from "../support/telemetry";
import {
	LIVE,
	NEXT,
	THIRD,
	type TotalRow,
	live,
	next,
	third,
	toTotalRow as toRow,
	totalsTablesSql as tablesSql,
} from "../support/totals";

const sum = (rows: ReadonlyArray<TotalRow>) =>
	rows.reduce((all, row) => all + row.total, 0);

const ACCOUNTS = 4;

/** Writes to a SQLite file from a process of its own. */
const WRITER = join(import.meta.dir, "../support/totals-writer.ts");

afterAll(() => closeD1());

describe.each(sqliteDrivers)(
	"a projection's versions on %s",
	(name, open, layer) => {
		type Repo = SQLiteRepository<string, Counter, CounterEvent>;

		const Repo = Context.Service<Repo>("test/versions/CounterRepository");

		const Bus = CommandBus<CounterCommand, never>();

		let db: SqliteDatabase;
		let close: () => void;
		let database: Layer.Layer<SqliteDatabase>;

		beforeEach(() => {
			({ db, close } = open());

			for (const statement of [
				...makeSqliteEventStoreSchemaSql(),
				...tablesSql,
			]) {
				db.exec(statement);
			}

			database = Layer.succeed(SqliteDatabase, db);
		});

		afterEach(() => close());

		/** A process: a bus that keeps the given versions inline, and its own projectors. */
		const node = (projections: ReadonlyArray<typeof live>) =>
			ManagedRuntime.make(
				Layer.unwrap(
					Effect.gen(function* () {
						const inline = yield* Effect.forEach(projections, (projection) =>
							makeSqliteProjector(projection),
						);

						return makeCommandBusLayer<
							CounterCommand,
							never,
							Repo | SqliteDatabase
						>({
							workflows: counterWorkflows(Repo),
							transactionalListeners: inline.map(
								(projector) =>
									projector.inline as EventListener<unknown, SqliteDatabase>,
							),
						});
					}),
				).pipe(
					Layer.provideMerge(
						Layer.succeed(
							Repo,
							new SQLiteRepository(db, {
								...counterConfig,
								tableName: "events",
							}),
						),
					),
					Layer.provideMerge(database),
				),
			);

		const add = (id: string, amount: bigint) =>
			Effect.flatMap(Effect.service(Bus), (bus) =>
				bus.dispatch({ _tag: "Increment", id, amount }),
			);

		const opening = Effect.forEach(
			Array.from({ length: ACCOUNTS }, (_, a) => a),
			(a) => add(`acc-${a}`, 10n),
			{ discard: true },
		);

		/** One at a time, each a dispatch of its own, giving way between them. */
		const deposits = (count: number, offset = 0) =>
			Effect.forEach(
				Array.from({ length: count }, (_, n) => n),
				(n) =>
					Effect.andThen(
						add(`acc-${(n + offset) % ACCOUNTS}`, 1n),
						Effect.yieldNow,
					),
				{ discard: true },
			);

		const readTotals = (table: string) =>
			Effect.sync(() =>
				(
					db.all(
						`SELECT id, total, events FROM ${table} ORDER BY id`,
					) as ReadonlyArray<{
						readonly id: string;
						readonly total: unknown;
						readonly events: unknown;
					}>
				).map(toRow),
			);

		const tip = Effect.sync(() =>
			Number(
				(
					db.get("SELECT max(global_seq) AS tip FROM events") as {
						tip: unknown;
					}
				).tip,
			),
		);

		const names = (query: string) =>
			Effect.sync(() =>
				(db.all(query) as ReadonlyArray<{ readonly name: string }>).map(
					(row) => row.name,
				),
			);

		it("builds and rebuilds a new version beside the live one, which answers every read meanwhile", async () => {
			const first = node([live]);

			const result = await first.runPromise(
				Effect.gen(function* () {
					yield* opening;

					const projector = yield* makeSqliteProjector(next, { batchSize: 2 });
					let reads = 0;
					let short = 0;
					let shrank = 0;
					let total = 0;

					// Reads the live version for as long as the new one is built and
					// rebuilt. Only deposits arrive, so its total never goes down.
					const reader = yield* Effect.forkChild(
						Effect.forever(
							Effect.andThen(
								Effect.map(readTotals(LIVE), (rows) => {
									const now = sum(rows);

									reads += 1;

									if (rows.length < ACCOUNTS) short += 1;

									if (now < total) shrank += 1;

									total = now;
								}),
								Effect.yieldNow,
							),
						),
					);

					const writer = yield* Effect.forkChild(deposits(40));
					const handled = yield* projector.catchUp;
					// Empties the new version, and only that, and replays it.
					const rebuilt = yield* projector.rebuild;

					yield* Fiber.join(writer);
					yield* projector.catchUp;
					yield* Fiber.interrupt(reader);

					return {
						name: projector.name,
						version: projector.version,
						handled,
						rebuilt,
						reads,
						short,
						shrank,
						position: yield* projector.position,
						live: yield* readTotals(LIVE),
						built: yield* readTotals(NEXT),
					};
				}),
			);

			await first.dispose();

			expect(result.name).toBe("totals@2");
			expect(result.version).toBe(2);
			expect(result.handled).toBeGreaterThanOrEqual(ACCOUNTS);
			expect(result.rebuilt).toBeGreaterThanOrEqual(ACCOUNTS);
			expect(result.reads).toBeGreaterThan(0);
			expect(result.short).toBe(0);
			expect(result.shrank).toBe(0);
			expect(result.position).toBe(ACCOUNTS + 40);
			expect(sum(result.live)).toBe(80);
			expect(result.built).toEqual(result.live);
		});

		it("hands an inline version to the bus with nothing missed and nothing applied twice", async () => {
			const first = node([live, next]);
			const second = node([live, next]);

			await first.runPromise(opening);

			// Listed, but still building: the bus leaves it to its projector.
			const skipped = await first.runPromise(readTotals(NEXT));

			const [handled] = await Promise.all([
				first.runPromise(
					Effect.flatMap(
						makeSqliteProjector(next, { batchSize: 2 }),
						(projector) => projector.goLive,
					),
				),
				first.runPromise(deposits(30)),
				second.runPromise(deposits(30, 1)),
			]);

			// Live: each bus applies it in the dispatch, as it does the first version.
			await second.runPromise(deposits(4));
			await first.runPromise(deposits(4, 2));

			const result = await first.runPromise(
				Effect.gen(function* () {
					const projector = yield* makeSqliteProjector(next);

					return {
						inline: Effect.runSync(
							Effect.fromResult(
								new SQLiteProjectionVersions(db).isInline("totals@2"),
							),
						),
						after: yield* projector.catchUp,
						live: yield* readTotals(LIVE),
						built: yield* readTotals(NEXT),
					};
				}),
			);

			await first.dispose();
			await second.dispose();

			expect(skipped).toEqual([]);
			expect(handled).toBeGreaterThanOrEqual(ACCOUNTS);
			expect(result.inline).toBe(true);
			// The bus feeds the version now: there is nothing left for the projector.
			expect(result.after).toBe(0);
			expect(sum(result.live)).toBe(40 + 68);
			expect(result.live.reduce((all, row) => all + row.events, 0)).toBe(
				ACCOUNTS + 68,
			);
			expect(result.built).toEqual(result.live);
		});

		it("goes live from a projector whose checkpoint has a name of its own", async () => {
			const named = node([]);

			const result = await named.runPromise(
				Effect.gen(function* () {
					yield* opening;

					const projector = yield* makeSqliteProjector(next, {
						name: "custom",
					});

					const handled = yield* projector.goLive;

					return {
						name: projector.name,
						handled,
						inline: Effect.runSync(
							Effect.fromResult(
								new SQLiteProjectionVersions(db).isInline("custom@2"),
							),
						),
						checkpoints: yield* names(
							"SELECT name FROM projection_checkpoints ORDER BY name",
						),
					};
				}),
			);

			await named.dispose();

			expect(result.name).toBe("custom@2");
			expect(result.handled).toBe(ACCOUNTS);
			expect(result.inline).toBe(true);
			expect(result.checkpoints).toEqual(["custom@2"]);
		});

		it("refuses to rebuild a version that has gone live, or to hand over the first", async () => {
			const both = node([live, next]);

			const result = await both.runPromise(
				Effect.gen(function* () {
					yield* opening;

					const projector = yield* makeSqliteProjector(next);
					const before = yield* projector.rebuild;
					const goneLive = yield* projector.goLive;
					const again = yield* projector.goLive;
					const rebuild = yield* Effect.flip(projector.rebuild);

					// Read from the database, by a projector that never saw it go live.
					const fresh = yield* Effect.flip(
						Effect.flatMap(makeSqliteProjector(next), (each) => each.rebuild),
					);

					const first = yield* Effect.flip(
						Effect.flatMap(makeSqliteProjector(live), (each) => each.goLive),
					);

					yield* deposits(3);

					return {
						before,
						goneLive,
						again,
						rebuild,
						fresh,
						first,
						live: yield* readTotals(LIVE),
						built: yield* readTotals(NEXT),
					};
				}),
			);

			await both.dispose();

			expect(result.before).toBe(ACCOUNTS);
			expect(result.goneLive).toBe(0);
			expect(result.again).toBe(0);
			expect(result.rebuild.message).toContain("cannot be rebuilt");
			expect(result.fresh.message).toContain("cannot be rebuilt");
			expect(result.first.message).toContain("only a later version goes live");
			expect(result.built).toEqual(result.live);
		});

		it("catches up, in the handover, what was written after its own catch-up", async () => {
			const plain = node([]);

			await plain.runPromise(opening);

			const repository = new SQLiteRepository(db, {
				...counterConfig,
				tableName: "events",
			});

			let late = 0;
			let begins = 0;

			// Another writer gets in before each transaction `goLive` begins: a
			// dispatch that skipped the version, just before it is handed over.
			const writeLate = () => {
				late += 1;

				Result.getOrThrow(
					repository.save(
						`late-${late}`,
						0,
						[counted(`late-${late}`, 1n)],
						metadata,
					),
				);
			};

			const watched: SqliteDatabase = {
				...db,
				transaction: (fn, mode) => () => {
					if (mode === "immediate") writeLate();

					return db.transaction(fn, mode)();
				},
				exec: (sql) => {
					if (sql === "BEGIN IMMEDIATE" && ++begins > 1) writeLate();

					db.exec(sql);
				},
			};

			const result = await Effect.runPromise(
				Effect.gen(function* () {
					const projector = yield* makeSqliteProjector(next);
					const handled = yield* projector.goLive;

					return {
						handled,
						position: yield* projector.position,
						tip: yield* tip,
						built: yield* readTotals(NEXT),
					};
				}).pipe(Effect.provideService(SqliteDatabase, watched)),
			);

			await plain.dispose();

			// One before its catch-up, one before its handover.
			expect(late).toBe(2);
			expect(result.handled).toBe(ACCOUNTS + 2);
			expect(result.position).toBe(result.tip);
			expect(sum(result.built)).toBe(40 + 2);
		});

		it("goes live only in a transaction of its own", async () => {
			const plain = node([]);

			const result = await plain.runPromise(
				Effect.gen(function* () {
					yield* opening;

					const projector = yield* makeSqliteProjector(next);

					yield* Effect.sync(() => db.exec("BEGIN"));

					const refused = yield* Effect.flip(projector.goLive);

					yield* Effect.sync(() => db.exec("COMMIT"));

					const position = yield* projector.position;
					const inline = Effect.runSync(
						Effect.fromResult(
							new SQLiteProjectionVersions(db).isInline("totals@2"),
						),
					);

					return {
						refused,
						inline,
						position,
						handled: yield* projector.goLive,
					};
				}),
			);

			await plain.dispose();

			expect(result.refused.message).toContain("inside another");
			expect(result.inline).toBe(false);
			expect(result.position).toBe(0);
			expect(result.handled).toBe(ACCOUNTS);
		});

		it("is refused where it is made, not in every dispatch, without the versions table", async () => {
			db.exec("DROP TABLE projection_versions");

			const plain = node([]);

			const result = await plain.runPromise(
				Effect.gen(function* () {
					return {
						first: (yield* makeSqliteProjector(live)).name,
						missing: yield* Effect.flip(makeSqliteProjector(next)),
					};
				}),
			);

			await plain.dispose();

			// A bus that lists the version is refused as it is built.
			const both = node([live, next]);

			await expect(both.runPromise(opening)).rejects.toThrow(
				"makeSqliteEventStoreSchemaSql",
			);

			await both.dispose();

			expect(result.first).toBe("totals");
			expect(result.missing.message).toContain("projection_versions");
		});

		it("does not open a transaction for an empty save", () => {
			const locked = {
				...db,
				transaction: () => {
					throw new Error("locked");
				},
			};

			const repo = new SQLiteRepository(locked, {
				...counterConfig,
				tableName: "events",
			});

			expect(Result.isSuccess(repo.save("empty", 0, [], metadata))).toBe(true);
		});

		it("nests a dispatch in a repository transaction and rolls it back with its parent", async () => {
			const runtime = node([live]);
			const repo = new SQLiteRepository(db, {
				...counterConfig,
				tableName: "events",
			});

			try {
				const bus = await runtime.runPromise(Effect.service(Bus));

				const dispatch = (id: string) =>
					Effect.runSync(
						Effect.result(bus.dispatch({ _tag: "Increment", id, amount: 1n })),
					);

				const committed = repo.transaction(() => dispatch("kept"));
				const rolledBack = repo.transaction(() => {
					const result = dispatch("lost");

					expect(Result.isSuccess(result)).toBe(true);

					return Result.fail("rollback");
				});

				expect(Result.isSuccess(committed)).toBe(true);
				expect(Result.isFailure(rolledBack)).toBe(true);
				expect(Result.getOrThrow(repo.load("kept")).version).toBe(1);
				expect(Result.getOrThrow(repo.load("lost")).version).toBe(0);
			} finally {
				await runtime.dispose();
			}
		});

		it("commits and rolls back a handler's nested dispatch with its parent", async () => {
			let dispatchChild: (id: string) => Effect.Effect<void> = () =>
				Effect.void;
			const runtime = ManagedRuntime.make(
				Layer.unwrap(
					Effect.gen(function* () {
						const projector = yield* makeSqliteProjector(live);

						return makeCommandBusLayer<
							CounterCommand,
							never,
							Repo | SqliteDatabase
						>({
							workflows: counterWorkflows(Repo),
							transactionalListeners: [
								projector.inline as EventListener<unknown, SqliteDatabase>,
							],
							eventHandlers: [
								eventHandler(Counted, "Counted", (event) =>
									event.id.startsWith("parent-")
										? Effect.andThen(
												dispatchChild(event.id.replace("parent-", "child-")),
												event.id === "parent-fail"
													? Effect.fail(
															storageError("parent failed", undefined),
														)
													: Effect.void,
											)
										: Effect.void,
								),
							],
						});
					}),
				).pipe(
					Layer.provideMerge(
						Layer.succeed(
							Repo,
							new SQLiteRepository(db, {
								...counterConfig,
								tableName: "events",
							}),
						),
					),
					Layer.provideMerge(database),
				),
			);

			try {
				const bus = await runtime.runPromise(Effect.service(Bus));

				dispatchChild = (id) =>
					bus
						.dispatch({ _tag: "Increment", id, amount: 1n })
						.pipe(Effect.orDie, Effect.asVoid);
				await runtime.runPromise(
					bus.dispatch({ _tag: "Increment", id: "parent-ok", amount: 1n }),
				);
				const failed = await runtime.runPromise(
					Effect.result(
						bus.dispatch({ _tag: "Increment", id: "parent-fail", amount: 1n }),
					),
				);

				const rows = await runtime.runPromise(readTotals(LIVE));

				expect(Result.isFailure(failed)).toBe(true);
				expect(rows.map((row) => row.id)).toEqual(["child-ok", "parent-ok"]);
				expect(
					Number(
						(db.get("SELECT COUNT(*) AS n FROM events") as { n: bigint }).n,
					),
				).toBe(2);
			} finally {
				await runtime.dispose();
			}
		});

		// A database in one process's memory has no other process to write to it.
		it.skipIf(memoryOnly(name))(
			"goes live while other processes write to the same file",
			async () => {
				const dir = mkdtempSync(join(tmpdir(), "framework-versions-"));
				const file = join(dir, "versions.db");
				const WRITES = 60;

				const connection = ManagedRuntime.make(
					layer({
						dbPath: file,
						schemaStatements: [
							...makeSqliteEventStoreSchemaSql(),
							...tablesSql,
						],
					}),
				);

				const read = (sql: string) =>
					Effect.map(Effect.service(SqliteDatabase), (each) => each.all(sql));

				const logged = Effect.map(
					read("SELECT count(*) AS n FROM events"),
					(rows) => Number((rows[0] as { readonly n: unknown }).n),
				);

				try {
					// The schema, before any writer opens the file.
					await connection.runPromise(logged);

					const writers = [0, 1].map((offset) =>
						Bun.spawn(
							[
								process.execPath,
								WRITER,
								name,
								file,
								String(offset),
								String(WRITES),
							],
							{ stdout: "pipe", stderr: "pipe" },
						),
					);

					// Under way before it goes live.
					await connection.runPromise(
						Effect.gen(function* () {
							while ((yield* logged) < 10) yield* Effect.sleep("5 millis");
						}).pipe(Effect.timeout("20 seconds")),
					);

					await connection.runPromise(
						Effect.gen(function* () {
							const projector = yield* makeSqliteProjector(next, {
								batchSize: 2,
							});

							yield* projector.catchUp;
						}),
					);

					await connection.runPromise(
						Effect.gen(function* () {
							const projector = yield* makeSqliteProjector(next, {
								batchSize: 2,
							});

							return {
								handled: yield* projector.goLive,
								logged: yield* logged,
							};
						}),
					);

					for (const writer of writers) {
						const code = await writer.exited;

						if (code !== 0) {
							throw new Error(await new Response(writer.stderr).text());
						}
					}

					const result = await connection.runPromise(
						Effect.gen(function* () {
							const projector = yield* makeSqliteProjector(next);

							const rows = (table: string) =>
								Effect.map(
									read(`SELECT id, total, events FROM ${table} ORDER BY id`),
									(all) => all.map((row) => toRow(row as TotalRow)),
								);

							return {
								after: yield* projector.catchUp,
								logged: yield* logged,
								live: yield* rows(LIVE),
								built: yield* rows(NEXT),
							};
						}),
					);

					expect(result.logged).toBe(2 * WRITES);
					expect(result.after).toBe(0);
					expect(sum(result.live)).toBe(2 * WRITES);
					expect(result.built).toEqual(result.live);
				} finally {
					await connection.dispose();
					rmSync(dir, { recursive: true, force: true });
				}
			},
			60_000,
		);

		it("retires an old version with nothing of it left behind", async () => {
			const plain = node([]);

			const result = await plain.runPromise(
				Effect.gen(function* () {
					yield* opening;

					const old = yield* makeSqliteProjector(live);
					const built = yield* makeSqliteProjector(next);

					yield* old.catchUp;
					yield* built.goLive;

					const before = yield* names(
						"SELECT name FROM projection_checkpoints ORDER BY name",
					);

					const newer = yield* Effect.flip(built.retire(3));
					const invalid = yield* Effect.flip(built.retire(0));

					yield* built.retire(1);

					const own = yield* Effect.flip(built.retire(2));

					const afterFirst = yield* names(
						"SELECT name FROM projection_checkpoints ORDER BY name",
					);

					// A third version retires the second the same way, state and all.
					const next3 = yield* makeSqliteProjector(third);

					yield* next3.catchUp;
					yield* next3.retire(2);

					return {
						before,
						own,
						newer,
						invalid,
						afterFirst,
						checkpoints: yield* names(
							"SELECT name FROM projection_checkpoints ORDER BY name",
						),
						versions: yield* names(
							"SELECT name FROM projection_versions ORDER BY name",
						),
					};
				}),
			);

			await plain.dispose();

			expect(result.before).toEqual(["totals", "totals@2"]);
			expect(result.afterFirst).toEqual(["totals@2"]);
			expect(result.checkpoints).toEqual(["totals@3"]);
			expect(result.versions).toEqual([]);
			expect(result.own.message).toContain("cannot retire its own version");
			expect(result.newer.message).toContain("which is newer");
			expect(result.invalid.message).toContain("positive integer");
		});

		it("refuses catchUp, rebuild, position and goLive once retired, leaving its checkpoint gone and its tables untouched", async () => {
			const plain = node([]);
			const telemetry = makeTelemetry();

			const result = await plain.runPromise(
				Effect.gen(function* () {
					yield* opening;

					const old = yield* makeSqliteProjector(live);
					const built = yield* makeSqliteProjector(next);

					yield* old.catchUp;
					yield* built.catchUp;

					const next3 = yield* makeSqliteProjector(third);

					yield* next3.catchUp;

					yield* built.retire(1);
					yield* next3.retire(2);

					// More events arrive after retirement.
					yield* add("acc-0", 5n);

					const v1Before = yield* readTotals(LIVE);
					const v2Before = yield* readTotals(NEXT);

					const caughtUp = yield* Effect.flip(old.catchUp);
					const rebuilt = yield* Effect.flip(old.rebuild);
					const pos = yield* Effect.flip(old.position);
					const goneLive = yield* Effect.flip(built.goLive);

					return {
						caughtUp,
						rebuilt,
						pos,
						goneLive,
						v1Before,
						v1After: yield* readTotals(LIVE),
						v2Before,
						v2After: yield* readTotals(NEXT),
						checkpoints: yield* names(
							"SELECT name FROM projection_checkpoints ORDER BY name",
						),
						versions: yield* names(
							"SELECT name FROM projection_versions ORDER BY name",
						),
					};
				}).pipe(Effect.provide(telemetry.layer)),
			);

			await plain.dispose();

			expect(isSubscriptionRemoved(result.caughtUp)).toBe(true);
			expect(result.caughtUp).toMatchObject({ subscription: "totals" });
			expect(isSubscriptionRemoved(result.rebuilt)).toBe(true);
			expect(result.rebuilt).toMatchObject({ subscription: "totals" });
			expect(isSubscriptionRemoved(result.pos)).toBe(true);
			expect(result.pos).toMatchObject({ subscription: "totals" });
			expect(isSubscriptionRemoved(result.goneLive)).toBe(true);
			expect(result.goneLive).toMatchObject({ subscription: "totals@2" });
			expect(result.v1After).toEqual(result.v1Before);
			expect(result.v2After).toEqual(result.v2Before);
			expect(result.checkpoints).toEqual(["totals@3"]);
			expect(result.versions).toEqual([]);
			expect(
				telemetry.value("framework_subscription_batches_failed", {
					subscription: "totals",
				}),
			).toBe(0);
			expect(
				telemetry.value("framework_subscription_batches_failed", {
					subscription: "totals@2",
				}),
			).toBe(0);
		});

		it("makes a running retired projector wait, saying so once, without writing a checkpoint", async () => {
			const plain = node([]);
			const telemetry = makeTelemetry();

			const result = await plain.runPromise(
				Effect.gen(function* () {
					const old = yield* makeSqliteProjector(live);
					const built = yield* makeSqliteProjector(next);

					const running = yield* Effect.forkChild(
						old.run({ pollInterval: "10 millis" }),
					);

					yield* opening;
					yield* eventually(
						readTotals(LIVE),
						(rows) => rows.length === ACCOUNTS,
					);

					const position = yield* old.position;

					yield* built.retire(1);
					yield* add("acc-0", 7n);
					yield* Effect.sleep("80 millis");

					const whileGone = {
						checkpoints: yield* names(
							"SELECT name FROM projection_checkpoints ORDER BY name",
						),
						rows: yield* readTotals(LIVE),
					};

					// Put back where it was: it notices and goes on from there.
					yield* Effect.fromResult(
						new SQLiteProjectionCheckpoints(db).write("totals", position),
					);
					yield* eventually(readTotals(LIVE), (rows) => sum(rows) === 47);
					yield* Fiber.interrupt(running);

					return whileGone;
				}).pipe(Effect.provide(telemetry.layer)),
			);

			await plain.dispose();

			expect(result.checkpoints).toEqual(["totals@2"]);
			expect(sum(result.rows)).toBe(40);
			expect(
				telemetry.logs.filter((log) => log.message.includes("no checkpoint")),
			).toHaveLength(1);
			expect(
				telemetry.logs.filter((log) =>
					log.message.includes("has its checkpoint again"),
				),
			).toHaveLength(1);
		});
	},
);

describe.each(asyncSqliteDrivers)(
	"a projection's versions, by batch, on %s",
	(_name, open) => {
		let db: SqliteAsyncDatabase;
		let close: () => void;
		let repository: AsyncSQLiteRepository<string, Counter, CounterEvent>;

		beforeEach(async () => {
			({ db, close } = await open());

			for (const statement of [
				...makeSqliteEventStoreSchemaSql(),
				...tablesSql,
			]) {
				await db.exec(statement);
			}

			repository = await Effect.runPromise(
				makeAsyncSQLiteRepository<string, Counter, CounterEvent>({
					...counterConfig,
					tableName: "events",
				}).pipe(Effect.provideService(SqliteAsyncDatabase, db)),
			);
		});

		afterEach(() => close());

		const run = <A, E>(effect: Effect.Effect<A, E, SqliteAsyncDatabase>) =>
			Effect.runPromise(Effect.provideService(effect, SqliteAsyncDatabase, db));

		/** Appends to a counter, wherever its stream has got to. */
		const add = (id: string, amount: bigint) =>
			Effect.flatMap(repository.load(id), (aggregate) =>
				repository.save(id, aggregate.version, [counted(id, amount)], metadata),
			);

		const opening = Effect.forEach(
			Array.from({ length: ACCOUNTS }, (_, a) => a),
			(a) => add(`acc-${a}`, 10n),
			{ discard: true },
		);

		const readTotals = (table: string) =>
			Effect.map(
				Effect.promise(() =>
					db.all<{
						readonly id: string;
						readonly total: unknown;
						readonly events: unknown;
					}>(`SELECT id, total, events FROM ${table} ORDER BY id`),
				),
				(rows) => rows.map(toRow),
			);

		const names = (query: string) =>
			Effect.map(
				Effect.promise(() => db.all<{ readonly name: string }>(query)),
				(rows) => rows.map((row) => row.name),
			);

		it("builds and rebuilds a new version beside the live one, which answers every read meanwhile", async () => {
			const result = await run(
				Effect.gen(function* () {
					const current = yield* makeSqliteBatchProjector(live);
					const projector = yield* makeSqliteBatchProjector(next, {
						batchSize: 2,
					});

					yield* opening;
					yield* current.catchUp;

					let reads = 0;
					let short = 0;
					let shrank = 0;
					let total = 0;

					const reader = yield* Effect.forkChild(
						Effect.forever(
							Effect.map(readTotals(LIVE), (rows) => {
								const now = sum(rows);

								reads += 1;

								if (rows.length < ACCOUNTS) short += 1;

								if (now < total) shrank += 1;

								total = now;
							}),
						),
					);

					// The live version follows the writes, as a request that reads
					// it would keep it.
					const writer = yield* Effect.forkChild(
						Effect.forEach(
							Array.from({ length: 20 }, (_, n) => n),
							(n) =>
								Effect.andThen(add(`acc-${n % ACCOUNTS}`, 1n), current.catchUp),
							{ discard: true },
						),
					);

					const handled = yield* projector.catchUp;
					const rebuilt = yield* projector.rebuild;

					yield* Fiber.join(writer);
					yield* projector.catchUp;
					yield* Fiber.interrupt(reader);

					return {
						name: projector.name,
						version: projector.version,
						handled,
						rebuilt,
						reads,
						short,
						shrank,
						position: yield* projector.position,
						live: yield* readTotals(LIVE),
						built: yield* readTotals(NEXT),
						checkpoints: yield* names(
							"SELECT name FROM projection_checkpoints ORDER BY name",
						),
					};
				}),
			);

			expect(result.name).toBe("totals@2");
			expect(result.version).toBe(2);
			expect(result.handled).toBeGreaterThanOrEqual(ACCOUNTS);
			expect(result.rebuilt).toBeGreaterThanOrEqual(ACCOUNTS);
			expect(result.reads).toBeGreaterThan(0);
			expect(result.short).toBe(0);
			expect(result.shrank).toBe(0);
			expect(result.position).toBe(ACCOUNTS + 20);
			expect(sum(result.live)).toBe(60);
			expect(result.built).toEqual(result.live);
			expect(result.checkpoints).toEqual(["totals", "totals@2"]);
		});

		it("retires an old version with nothing of it left behind", async () => {
			const result = await run(
				Effect.gen(function* () {
					yield* opening;

					const old = yield* makeSqliteBatchProjector(live);
					const built = yield* makeSqliteBatchProjector(next);

					yield* old.catchUp;
					yield* built.catchUp;

					const before = yield* names(
						"SELECT name FROM projection_checkpoints ORDER BY name",
					);

					const newer = yield* Effect.flip(built.retire(3));
					const invalid = yield* Effect.flip(built.retire(0));

					yield* built.retire(1);

					const own = yield* Effect.flip(built.retire(2));

					const afterFirst = yield* names(
						"SELECT name FROM projection_checkpoints ORDER BY name",
					);

					const next3 = yield* makeSqliteBatchProjector(third);

					yield* next3.catchUp;
					yield* next3.retire(2);

					return {
						before,
						own,
						newer,
						invalid,
						afterFirst,
						checkpoints: yield* names(
							"SELECT name FROM projection_checkpoints ORDER BY name",
						),
						built: yield* readTotals(THIRD),
					};
				}),
			);

			expect(result.before).toEqual(["totals", "totals@2"]);
			expect(result.afterFirst).toEqual(["totals@2"]);
			expect(result.checkpoints).toEqual(["totals@3"]);
			expect(sum(result.built)).toBe(40);
			expect(result.own.message).toContain("cannot retire its own version");
			expect(result.newer.message).toContain("which is newer");
			expect(result.invalid.message).toContain("positive integer");
		});

		it("refuses catchUp, rebuild and position once retired, leaving its checkpoint gone and its tables untouched", async () => {
			const telemetry = makeTelemetry();

			const result = await run(
				Effect.gen(function* () {
					yield* opening;

					const old = yield* makeSqliteBatchProjector(live);
					const built = yield* makeSqliteBatchProjector(next);

					yield* old.catchUp;
					yield* built.catchUp;
					yield* built.retire(1);

					yield* add("acc-0", 5n);

					const before = yield* readTotals(LIVE);
					const caughtUp = yield* Effect.flip(old.catchUp);
					const rebuilt = yield* Effect.flip(old.rebuild);
					const pos = yield* Effect.flip(old.position);

					return {
						caughtUp,
						rebuilt,
						pos,
						before,
						after: yield* readTotals(LIVE),
						checkpoints: yield* names(
							"SELECT name FROM projection_checkpoints ORDER BY name",
						),
					};
				}).pipe(Effect.provide(telemetry.layer)),
			);

			expect(isSubscriptionRemoved(result.caughtUp)).toBe(true);
			expect(result.caughtUp).toMatchObject({ subscription: "totals" });
			expect(isSubscriptionRemoved(result.rebuilt)).toBe(true);
			expect(result.rebuilt).toMatchObject({ subscription: "totals" });
			expect(isSubscriptionRemoved(result.pos)).toBe(true);
			expect(result.pos).toMatchObject({ subscription: "totals" });
			expect(result.after).toEqual(result.before);
			expect(result.checkpoints).toEqual(["totals@2"]);
			expect(
				telemetry.value("framework_subscription_batches_failed", {
					subscription: "totals",
				}),
			).toBe(0);
		});

		it("makes a running retired batch projector wait, saying so once, without writing a checkpoint", async () => {
			const telemetry = makeTelemetry();

			const result = await run(
				Effect.gen(function* () {
					const old = yield* makeSqliteBatchProjector(live);
					const built = yield* makeSqliteBatchProjector(next);

					const running = yield* Effect.forkChild(
						old.run({ pollInterval: "10 millis" }),
					);

					yield* opening;
					yield* eventually(
						readTotals(LIVE),
						(rows) => rows.length === ACCOUNTS,
					);

					const position = yield* old.position;

					yield* built.retire(1);
					yield* add("acc-0", 7n);
					yield* Effect.sleep("80 millis");

					const whileGone = {
						checkpoints: yield* names(
							"SELECT name FROM projection_checkpoints ORDER BY name",
						),
						rows: yield* readTotals(LIVE),
					};

					// Put back where it was: it notices and goes on from there.
					const checkpoints = new AsyncSQLiteProjectionCheckpoints(db);

					yield* Effect.promise(() =>
						db.batch([checkpoints.writeStatement("totals", position)]),
					);
					yield* eventually(readTotals(LIVE), (rows) => sum(rows) === 47);
					yield* Fiber.interrupt(running);

					return whileGone;
				}).pipe(Effect.provide(telemetry.layer)),
			);

			expect(result.checkpoints).toEqual(["totals@2"]);
			expect(sum(result.rows)).toBe(40);
			expect(
				telemetry.logs.filter((log) => log.message.includes("no checkpoint")),
			).toHaveLength(1);
			expect(
				telemetry.logs.filter((log) =>
					log.message.includes("has its checkpoint again"),
				),
			).toHaveLength(1);
		});
	},
);
