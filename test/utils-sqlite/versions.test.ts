import {
	afterAll,
	afterEach,
	beforeEach,
	describe,
	expect,
	it,
} from "bun:test";
import {
	CommandBus,
	type EventListener,
	defineProjection,
	on,
} from "@lemol/framework/core";
import {
	type AsyncSQLiteRepository,
	SQLiteProjectionVersions,
	SQLiteRepository,
	SqliteAsyncDatabase,
	SqliteDatabase,
	makeAsyncSQLiteRepository,
} from "@lemol/framework/eventstore-sqlite";
import { makeCommandBusLayer } from "@lemol/framework/monolith-sqlite";
import {
	execute,
	makeSqliteBatchProjector,
	makeSqliteEventStoreSchemaSql,
	makeSqliteProjector,
} from "@lemol/framework/utils-sqlite";
import { Context, Effect, Fiber, Layer, ManagedRuntime } from "effect";
import {
	type Counter,
	type CounterCommand,
	type CounterEvent,
	CounterEventCodec,
	counted,
	counterConfig,
	counterWorkflows,
	metadata,
} from "../support/counter";
import { asyncSqliteDrivers, closeD1, sqliteDrivers } from "../support/sqlite";

const counterSource = {
	aggregateType: "Counter",
	events: CounterEventCodec,
	schemaVersion: 1,
} as const;

/** Version 1, live and read, and later versions, the same shape in tables of their own. */
const LIVE = "totals";
const NEXT = "totals_v2";
const THIRD = "totals_v3";

/** A version of the totals model that writes to `table`. */
const totalsOf = (table: string, version?: number) =>
	defineProjection({
		name: "totals",
		version,
		on: [
			on(counterSource, {
				Counted: (event) =>
					execute(
						`INSERT INTO ${table} (id, total, events) VALUES (?, ?, 1) ON CONFLICT (id) DO UPDATE SET total = total + excluded.total, events = events + 1`,
						event.id,
						Number(event.amount),
					),
			}),
		],
		reset: execute(`DELETE FROM ${table}`),
	});

const live = totalsOf(LIVE);
const next = totalsOf(NEXT, 2);
const third = totalsOf(THIRD, 3);

const tablesSql = [LIVE, NEXT, THIRD].map(
	(table) =>
		`CREATE TABLE ${table} (id TEXT PRIMARY KEY, total INTEGER NOT NULL, events INTEGER NOT NULL)`,
);

interface TotalRow {
	readonly id: string;
	readonly total: number;
	readonly events: number;
}

const toRow = (row: {
	readonly id: string;
	readonly total: unknown;
	readonly events: unknown;
}): TotalRow => ({
	id: row.id,
	total: Number(row.total),
	events: Number(row.events),
});

const sum = (rows: ReadonlyArray<TotalRow>) =>
	rows.reduce((all, row) => all + row.total, 0);

const ACCOUNTS = 4;

afterAll(() => closeD1());

describe.each(sqliteDrivers)("a projection's versions on %s", (_name, open) => {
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
						new SQLiteRepository(db, { ...counterConfig, tableName: "events" }),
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

				const projector = yield* makeSqliteProjector(next, { name: "custom" });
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

				const first = yield* Effect.flip(
					Effect.flatMap(makeSqliteProjector(live), (each) => each.goLive),
				);

				yield* deposits(3);

				return {
					before,
					goneLive,
					again,
					rebuild,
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
		expect(result.first.message).toContain("only a later version goes live");
		expect(result.built).toEqual(result.live);
	});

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
});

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
	},
);
