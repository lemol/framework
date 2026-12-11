import {
	afterAll,
	afterEach,
	beforeEach,
	describe,
	expect,
	it,
	setDefaultTimeout,
} from "bun:test";
import {
	type BatchStatement,
	type DataError,
	type PayloadEntry,
	defineProjection,
	emptyMetadata,
	forgotten,
	on,
	storageError,
} from "@lemol/framework/core";
import { makeD1TaggedEventStore } from "@lemol/framework/eventstore-d1";
import {
	AsyncSQLiteRepository,
	type SqliteAsyncDatabase,
	type SqliteBatchPayloadTransform,
	SqliteAsyncDatabase as SqliteAsyncDatabaseService,
	makeSqliteAsyncTaggedEventStore,
} from "@lemol/framework/eventstore-sqlite";
import {
	CommandBus,
	makeBatchCommandBusLayer,
} from "@lemol/framework/monolith-sqlite";
import {
	execute,
	makeSqliteBatchProjector,
	makeSqliteEventStoreSchemaSql,
} from "@lemol/framework/utils-sqlite";
import { Context, Effect, Layer, Result, Schema } from "effect";
import { SLOW } from "../support/slow";
import { asyncSqliteDrivers, closeD1 } from "../support/sqlite";

// Past five seconds on a slower machine than the one these were written on.
setDefaultTimeout(SLOW);

afterAll(() => closeD1());

const Added = Schema.TaggedStruct("Added", {
	id: Schema.String,
	value: Schema.Number,
});

type Added = Schema.Schema.Type<typeof Added>;

const events = Schema.toCodecJson(Added);
const source = {
	aggregateType: "Counter",
	events,
	schemaVersion: 1,
} as const;

const added = (id: string, value: number): Added => ({
	_tag: "Added",
	id,
	value,
});

const attempt = <A>(run: () => Promise<A>): Effect.Effect<A, DataError> =>
	Effect.tryPromise({
		try: run,
		catch: (error) => storageError("key lookup failed", error),
	});

interface Sealed {
	readonly sealedFor: string;
	readonly body: Schema.Json;
}

/**
 * Seals a payload under its aggregate's row in `keys`: the row gone, the
 * subject is forgotten. Each event's encode also files a row in `side`, in
 * the append's own batch.
 */
const keyed = (
	db: SqliteAsyncDatabase,
	calls: {
		readonly many: Array<number>;
		readonly single: Array<string>;
	} = { many: [], single: [] },
): SqliteBatchPayloadTransform => {
	const hasKey = (id: string) =>
		attempt(async () => {
			const row = await db.get("SELECT id FROM keys WHERE id = ?", id);

			return row != null;
		});

	return {
		encode: (payload, context) =>
			Effect.map(hasKey(context.aggregateId), (present) =>
				present
					? {
							payload: { sealedFor: context.aggregateId, body: payload },
							statements:
								context.kind === "event"
									? [
											{
												sql: "INSERT INTO side (event_id, aggregate_id) VALUES (?, ?)",
												params: [context.eventId, context.aggregateId],
											},
										]
									: [],
						}
					: forgotten,
			),
		decode: (payload, context) => {
			calls.single.push(context.aggregateId);

			return Effect.map(hasKey(context.aggregateId), (present) =>
				present ? (payload as unknown as Sealed).body : forgotten,
			);
		},
		decodeMany: (entries: ReadonlyArray<PayloadEntry>) => {
			calls.many.push(entries.length);

			return Effect.map(
				attempt(() => db.all<{ id: string }>("SELECT id FROM keys")),
				(rows) => {
					const present = new Set(rows.map((row) => row.id));

					return entries.map(({ payload, context }) =>
						present.has(context.aggregateId)
							? (payload as unknown as Sealed).body
							: forgotten,
					);
				},
			);
		},
	};
};

/** `base`, with the statements of each encode replaced by `statements`. */
const restated = (
	base: SqliteBatchPayloadTransform,
	statements: (
		context: Parameters<SqliteBatchPayloadTransform["encode"]>[1],
	) => ReadonlyArray<BatchStatement>,
): SqliteBatchPayloadTransform => ({
	...base,
	encode: (payload, context) =>
		Effect.map(base.encode(payload, context), (encoded) =>
			typeof encoded === "symbol"
				? encoded
				: { ...encoded, statements: statements(context) },
		),
});

describe.each(asyncSqliteDrivers)("payload transforms on %s", (name, open) => {
	let db: SqliteAsyncDatabase;
	let close: () => void;

	beforeEach(async () => {
		({ db, close } = await open());

		for (const statement of makeSqliteEventStoreSchemaSql({
			snapshotTables: ["counter_snapshots"],
		})) {
			await db.exec(statement);
		}

		await db.exec("CREATE TABLE keys (id TEXT PRIMARY KEY)");
		await db.exec(
			"CREATE TABLE side (event_id TEXT PRIMARY KEY, aggregate_id TEXT NOT NULL)",
		);
		await db.exec("CREATE TABLE totals (id TEXT PRIMARY KEY)");
		await db.exec("INSERT INTO keys (id) VALUES ('a'), ('b')");
	});

	afterEach(() => close());

	const run = <A, E>(effect: Effect.Effect<A, E>) => Effect.runPromise(effect);

	const failure = async <A, E>(effect: Effect.Effect<A, E>) => {
		const result = await Effect.runPromise(Effect.result(effect));

		if (Result.isSuccess(result)) throw new Error("expected a failure");

		return result.failure;
	};

	const count = async (sql: string) =>
		Number(
			(await db.get<{ count: number | bigint }>(
				`SELECT COUNT(*) AS count FROM ${sql}`,
			))!.count,
		);

	const repository = (payload: SqliteBatchPayloadTransform, snapshots = true) =>
		new AsyncSQLiteRepository<string, number, Added>(db, {
			...source,
			tableName: "events",
			evolve: (state, event) => state + event.value,
			initial: () => 0,
			payload,
			...(snapshots
				? {
						snapshots: {
							tableName: "counter_snapshots",
							codec: Schema.toCodecJson(Schema.Number),
							schemaVersion: 1,
							every: 1,
						},
					}
				: {}),
		});

	it("forgets a subject's events and snapshot when its key is deleted, and no other", async () => {
		const repo = repository(keyed(db));

		await run(repo.save("a", 0, [added("a", 2)], emptyMetadata));
		await run(repo.save("b", 0, [added("b", 3)], emptyMetadata));
		expect((await run(repo.load("a"))).state).toBe(2);
		expect((await run(repo.load("b"))).state).toBe(3);

		// Both the event and the snapshot are stored sealed.
		const stored = await db.all<{ payload: string }>(
			"SELECT payload FROM events UNION ALL SELECT payload FROM counter_snapshots",
		);

		expect(stored).toHaveLength(4);

		for (const row of stored) {
			expect(JSON.parse(row.payload)).toHaveProperty("sealedFor");
		}

		const before = await db.all("SELECT * FROM events ORDER BY global_seq");

		await db.exec("DELETE FROM keys WHERE id = 'a'");

		const fromSnapshot = await failure(repo.load("a"));

		expect(fromSnapshot._tag).toBe("SubjectForgotten");
		expect(
			fromSnapshot._tag === "SubjectForgotten" && fromSnapshot.eventId,
		).toBeUndefined();
		expect((await run(repo.load("b"))).state).toBe(3);

		await db.exec("DELETE FROM counter_snapshots WHERE aggregate_id = 'a'");

		const fromEvents = await failure(repo.load("a"));

		expect(fromEvents._tag).toBe("SubjectForgotten");
		expect(
			fromEvents._tag === "SubjectForgotten" && fromEvents.eventId,
		).toBeString();
		// Forgetting rewrote no event.
		expect(await db.all("SELECT * FROM events ORDER BY global_seq")).toEqual(
			before,
		);
	});

	it("upcasts the decoded payload and decodes a load of five hundred events at once", async () => {
		const calls = { many: [] as Array<number>, single: [] as Array<string> };
		const seen: Array<Schema.Json> = [];
		const repo = new AsyncSQLiteRepository<string, number, Added>(db, {
			...source,
			schemaVersion: 2,
			upcasters: {
				Added: {
					1: (payload) => {
						seen.push(payload);

						return { ...(payload as object), value: 1 };
					},
				},
			},
			tableName: "events",
			evolve: (state, event) => state + event.value,
			initial: () => 0,
			payload: keyed(db, calls),
		});

		for (let batch = 0; batch < 5; batch += 1) {
			await run(
				repo.save(
					"a",
					batch * 100,
					Array.from({ length: 100 }, () => added("a", 0)),
					emptyMetadata,
				),
			);
		}

		await db.exec("UPDATE events SET schema_version = 1");

		const loaded = await run(repo.load("a"));

		expect(loaded).toMatchObject({ version: 500, state: 500 });
		expect(calls.many).toEqual([500]);
		expect(calls.single).toEqual([]);
		expect(seen).toHaveLength(500);
		expect(seen[0]).toEqual({ _tag: "Added", id: "a", value: 0 });
	});

	it("commits a transform's statements in the append's batch, and none of a failed one", async () => {
		const repo = repository(keyed(db), false);

		await run(repo.save("a", 0, [added("a", 1)], emptyMetadata));
		expect(await db.all("SELECT event_id, aggregate_id FROM side")).toEqual(
			await db.all("SELECT event_id, aggregate_id FROM events"),
		);

		const stale = await failure(
			repo.save("a", 0, [added("a", 1)], emptyMetadata),
		);

		expect(stale._tag).toBe("ConcurrencyConflict");
		expect(await count("side")).toBe(1);

		// A statement of the transform's that fails takes the event with it.
		const refusing = keyed(db);
		const refused = repository(
			{
				...refusing,
				encode: (payload, context) =>
					Effect.map(refusing.encode(payload, context), (encoded) =>
						typeof encoded === "symbol"
							? encoded
							: {
									...encoded,
									statements: [
										{
											sql: "INSERT INTO side (event_id, aggregate_id) VALUES (?, NULL)",
											params: ["broken"],
										},
									],
								},
					),
			},
			false,
		);

		expect(
			(await failure(refused.save("b", 0, [added("b", 1)], emptyMetadata)))
				._tag,
		).toBe("StorageError");
		expect(await count("events")).toBe(1);

		// An encode that answers `forgotten` refuses the append.
		await db.exec("DELETE FROM keys WHERE id = 'b'");
		expect(
			(await failure(repo.save("b", 0, [added("b", 1)], emptyMetadata)))._tag,
		).toBe("SubjectForgotten");
		expect(await count("events")).toBe(1);
		expect(await count("side")).toBe(1);
	});

	it("commits a snapshot's transform statements with it, and none of a failed one", async () => {
		const snapshotRow = (context: { readonly aggregateId: string }) => ({
			sql: "INSERT INTO side (event_id, aggregate_id) VALUES (?, ?)",
			params: [`snapshot:${context.aggregateId}`, context.aggregateId],
		});

		const repo = repository(
			restated(keyed(db), (context) =>
				context.kind === "snapshot" ? [snapshotRow(context)] : [],
			),
		);

		await run(repo.save("a", 0, [added("a", 2)], emptyMetadata));
		await run(repo.load("a"));
		expect(await db.all("SELECT event_id, aggregate_id FROM side")).toEqual([
			{ event_id: "snapshot:a", aggregate_id: "a" },
		]);
		expect(await count("counter_snapshots")).toBe(1);

		// The same row again breaks the snapshot's batch: no snapshot of b.
		const clashing = repository(
			restated(keyed(db), (context) =>
				context.kind === "snapshot" ? [snapshotRow({ aggregateId: "a" })] : [],
			),
		);

		await run(clashing.save("b", 0, [added("b", 3)], emptyMetadata));
		expect((await failure(clashing.load("b")))._tag).toBe("StorageError");
		expect(await count("side")).toBe(1);
		expect(await db.all("SELECT aggregate_id FROM counter_snapshots")).toEqual([
			{ aggregate_id: "a" },
		]);
	});

	it("accepts a transform's statements that change no row", async () => {
		// Each a no-op: the key is there, and no total is named so.
		const quiet = restated(keyed(db), (context) => [
			{
				sql: "INSERT OR IGNORE INTO keys (id) VALUES (?)",
				params: [context.aggregateId],
			},
			{ sql: "DELETE FROM totals WHERE id = ?", params: ["none"] },
		]);

		const repo = repository(quiet, false);

		await run(repo.save("a", 0, [added("a", 1), added("a", 2)], emptyMetadata));
		expect((await run(repo.load("a"))).state).toBe(3);

		const stale = await failure(
			repo.save("a", 1, [added("a", 1)], emptyMetadata),
		);

		expect(stale._tag).toBe("ConcurrencyConflict");
		expect(await count("events")).toBe(2);

		// Through the bus: two events, the no-ops between their inserts.
		const bus = await busOver(
			repository(quiet, false),
			"INSERT OR REPLACE INTO totals (id) VALUES ('checkpoint')",
			2,
		);

		await Effect.runPromise(bus.dispatch({ _tag: "Add", id: "b" }));
		expect(await count("events WHERE aggregate_id = 'b'")).toBe(2);

		const conflict = await Effect.runPromise(
			Effect.result(bus.dispatch({ _tag: "Add", id: "b" })),
		);

		expect(Result.isFailure(conflict)).toBe(true);
		expect(await count("events")).toBe(4);
	});

	it("refuses saveStatements when the transform has to run", async () => {
		const repo = repository(keyed(db), false);

		expect(
			Result.isFailure(
				repo.saveStatements("a", 0, [added("a", 1)], emptyMetadata),
			),
		).toBe(true);

		const prepared = await run(
			repo.appendStatements(
				"a",
				0,
				[added("a", 1), added("a", 2)],
				emptyMetadata,
			),
		);

		expect(prepared.statements).toHaveLength(4);
		expect(prepared.inserts).toEqual([0, 2]);
	});

	it("rebuilds a batch projection without the forgotten subject, decoding each page at once", async () => {
		const calls = { many: [] as Array<number>, single: [] as Array<string> };
		const payload = keyed(db, calls);
		const repo = repository(payload, false);

		await run(repo.save("a", 0, [added("a", 1)], emptyMetadata));
		await run(repo.save("b", 0, [added("b", 1)], emptyMetadata));

		const projection = defineProjection({
			name: "totals",
			on: [
				on(
					{ ...source, payload },
					{
						Added: (event) =>
							execute("INSERT INTO totals (id) VALUES (?)", event.id),
					},
				),
			],
			reset: execute("DELETE FROM totals"),
		});

		const projector = await run(
			Effect.provideService(
				makeSqliteBatchProjector(projection),
				SqliteAsyncDatabaseService,
				db,
			),
		);

		await run(projector.catchUp);
		expect(await db.all("SELECT id FROM totals ORDER BY id")).toEqual([
			{ id: "a" },
			{ id: "b" },
		]);

		await db.exec("DELETE FROM keys WHERE id = 'a'");
		calls.many.length = 0;
		await run(projector.rebuild);
		expect(await db.all("SELECT id FROM totals")).toEqual([{ id: "b" }]);
		expect(calls.many).toEqual([2]);
		expect(calls.single).toEqual([]);
	});

	it("transforms tagged events, with their statements in the append's batch", async () => {
		const tagged = (payload: SqliteBatchPayloadTransform) =>
			run(
				Effect.provideService(
					name === "Cloudflare D1"
						? makeD1TaggedEventStore({
								aggregateType: "Tagged",
								events,
								schemaVersion: 1,
								payload,
							})
						: makeSqliteAsyncTaggedEventStore({
								aggregateType: "Tagged",
								events,
								schemaVersion: 1,
								payload,
							}),
					SqliteAsyncDatabaseService,
					db,
				),
			);

		// A tagged event's aggregate id is its own id: key it by event.
		const calls = { many: [] as Array<number>, single: [] as Array<string> };
		const base = keyed(db, calls);
		const store = await tagged({
			...base,
			encode: (payload, context) =>
				Effect.flatMap(
					attempt(() =>
						db.exec(`INSERT INTO keys (id) VALUES ('${context.aggregateId}')`),
					),
					() => base.encode(payload, context),
				),
		});

		const appended = await run(
			store.appendIf([
				{ event: added("x", 1), tags: ["t"] },
				{ event: added("y", 2), tags: ["t"] },
			]),
		);

		expect(appended[0]?.stored.payload).toHaveProperty("sealedFor");
		expect(await count("side")).toBe(2);

		const read = await run(store.query({ items: [{ tags: ["t"] }] }));

		expect(read.events.map(({ event }) => event.value)).toEqual([1, 2]);
		expect(calls.many).toEqual([2]);

		await db.exec(
			`DELETE FROM keys WHERE id = '${appended[0]!.stored.eventId}'`,
		);

		const after = await run(store.query({ items: [{ tags: ["t"] }] }));

		expect(after.events.map(({ event }) => event.value)).toEqual([2]);

		const refused = await failure(
			store.appendIf([{ event: added("z", 3), tags: ["t"] }], {
				failIfEventsMatch: { items: [{ tags: ["t"] }] },
				after: 0,
			}),
		);

		expect(refused._tag).toBe("AppendConditionFailed");
		expect(await count("side")).toBe(2);
		expect(await count("events")).toBe(2);
	});

	const Add = Schema.TaggedStruct("Add", { id: Schema.String });

	/** A batch bus whose `Add` appends `length` events to its id. */
	const busOver = (
		repo: AsyncSQLiteRepository<string, number, Added>,
		checkpoint: string,
		length = 1,
	) => {
		const Repo =
			Context.Service<AsyncSQLiteRepository<string, number, Added>>("Repo");

		const adds = (id: string) => Array.from({ length }, () => added(id, 1));

		return Effect.runPromise(
			Effect.service(CommandBus<Schema.Schema.Type<typeof Add>>()).pipe(
				Effect.provide(
					makeBatchCommandBusLayer<
						Schema.Schema.Type<typeof Add>,
						never,
						AsyncSQLiteRepository<string, number, Added>
					>({
						db,
						workflows: {
							Add: {
								model: {
									commands: Add,
									events,
									evolve: (state, event) => state + event.value,
									decide: (command) => Result.succeed(adds(command.id)),
									repositoryService: Repo,
								},
								runner: (command) =>
									Effect.succeed({
										aggregate: { id: command.id, version: 0, state: 0 },
										events: adds(command.id),
									}),
							},
						},
						checkpointStatement: () => ({ sql: checkpoint }),
					}).pipe(Layer.provide(Layer.succeed(Repo, repo))),
				),
			),
		);
	};

	it("commits a dispatch's transform statements in the bus's one batch", async () => {
		const bus = await busOver(
			repository(keyed(db), false),
			"INSERT INTO totals (id) VALUES ('checkpoint')",
		);

		await Effect.runPromise(bus.dispatch({ _tag: "Add", id: "a" }));
		expect(await db.all("SELECT event_id, aggregate_id FROM side")).toEqual(
			await db.all("SELECT event_id, aggregate_id FROM events"),
		);

		// The checkpoint's row is taken, so the batch fails: and with it the
		// transform's row.
		expect(
			Result.isFailure(
				await Effect.runPromise(
					Effect.result(bus.dispatch({ _tag: "Add", id: "b" })),
				),
			),
		).toBe(true);
		expect(await count("side")).toBe(1);
		expect(await count("events")).toBe(1);
	});
});

// On an asynchronous SQLite, encode answers what to add to the batch.
const typeCheck = () => {
	const bare: SqliteBatchPayloadTransform = {
		// @ts-expect-error encode answers the payload and its statements
		encode: (payload) => Effect.succeed(payload),
		decode: (payload) => Effect.succeed(payload),
	};

	const promised: SqliteBatchPayloadTransform = {
		// @ts-expect-error encode is an Effect
		encode: async (payload) => ({ payload }),
		decode: (payload) => Effect.succeed(payload),
	};

	// The repository's config reads as the projection's source.
	const payload: SqliteBatchPayloadTransform = {
		encode: (value) => Effect.succeed({ payload: value }),
		decode: (value) => Effect.succeed(value),
	};

	defineProjection({
		name: "typed",
		on: [on({ ...source, payload }, { Added: () => Effect.void })],
	});

	void bare;
	void promised;
};

void typeCheck;
