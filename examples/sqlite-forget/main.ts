/** Declared customer fields encrypted in SQLite, and erased by destroying one key. */
import { randomBytes } from "node:crypto";
import {
	defineProjection,
	emptyMetadata,
	onSync,
	personal,
} from "@lemol/framework/core";
import {
	SqliteDatabase,
	makeSQLiteRepository,
} from "@lemol/framework/eventstore-sqlite";
import { layerSqlite as bunSqlite } from "@lemol/framework/eventstore-sqlite/bun-sqlite";
import { layerSqlite as nodeSqlite } from "@lemol/framework/eventstore-sqlite/node-sqlite";
import {
	SubjectKeys,
	encrypted,
	layerLocalKeyWrap,
} from "@lemol/framework/privacy";
import {
	installSqliteSubjectKeys,
	layerSqliteSubjectKeys,
} from "@lemol/framework/privacy-sqlite";
import {
	execute,
	makeSqliteEventStoreSchemaSql,
	makeSqliteProjector,
	query,
} from "@lemol/framework/utils-sqlite";
import { Config, Effect, Layer, Redacted, Result, Schema } from "effect";

const name = personal(Schema.String, { category: "name", erased: "" });
const Registered = Schema.TaggedStruct("Registered", {
	id: Schema.String,
	name,
});

type Event = Schema.Schema.Type<typeof Registered>;
const State = Schema.toCodecJson(Schema.Struct({ id: Schema.String, name }));
const source = {
	aggregateType: "Customer",
	events: Schema.toCodecJson(Registered),
	schemaVersion: 1,
	subject: "id",
	protect: encrypted(),
} as const;

const directory = defineProjection({
	name: "directory",
	on: [
		onSync(
			source,
			{
				Registered: (event) =>
					execute(
						"INSERT INTO directory (id, name) VALUES (?, ?)",
						event.id,
						event.name,
					),
			},
			{ erased: "skip" },
		),
	],
	reset: execute("DELETE FROM directory"),
});

const db = (process.env.SQLITE_DRIVER === "node" ? nodeSqlite : bunSqlite)({
	dbPath: ":memory:",
	schemaStatements: [
		...makeSqliteEventStoreSchemaSql({ snapshotTables: ["snapshots"] }),
		"CREATE TABLE directory (id TEXT PRIMARY KEY, name TEXT NOT NULL)",
	],
});

const wrap = layerLocalKeyWrap(
	Config.succeed(Redacted.make(randomBytes(32).toString("base64"))),
	"master",
).pipe(Layer.orDie);

const program = Effect.gen(function* () {
	yield* installSqliteSubjectKeys();
	const keysLayer = layerSqliteSubjectKeys().pipe(Layer.provide(wrap));

	return yield* Effect.gen(function* () {
		const database = yield* SqliteDatabase;
		const keys = yield* SubjectKeys;
		const repository = yield* makeSQLiteRepository({
			...source,
			tableName: "events",
			initial: (id: string) => ({ id, name: "" }),
			evolve: (_state, event: Event) => ({ id: event.id, name: event.name }),
			snapshots: {
				tableName: "snapshots",
				codec: State,
				schemaVersion: 1,
				every: 1,
			},
		});

		const projector = yield* makeSqliteProjector(directory);

		Result.getOrThrow(
			repository.save(
				"a",
				0,
				[{ _tag: "Registered", id: "a", name: "Alice" }],
				emptyMetadata,
			),
		);
		Result.getOrThrow(
			repository.save(
				"b",
				0,
				[{ _tag: "Registered", id: "b", name: "Bob" }],
				emptyMetadata,
			),
		);
		Result.getOrThrow(repository.load("a"));
		Result.getOrThrow(repository.load("b"));
		yield* projector.catchUp;
		const before = yield* query<{ id: string; name: string }>(
			"SELECT id, name FROM directory ORDER BY id",
		);

		if (
			before.length !== 2 ||
			before[0]?.name !== "Alice" ||
			before[1]?.name !== "Bob"
		) {
			throw new Error("Expected both customers in directory before destroy");
		}

		const raw = JSON.stringify(
			database.all(
				"SELECT payload FROM events UNION ALL SELECT payload FROM snapshots",
			),
		);

		if (raw.includes("Alice") || raw.includes("Bob")) {
			throw new Error("Plaintext in store");
		}

		yield* keys.destroy("a");
		const alice = Result.getOrThrow(repository.load("a"));
		const bob = Result.getOrThrow(repository.load("b"));

		yield* projector.rebuild;
		const rows = yield* query<{ id: string; name: string }>(
			"SELECT id, name FROM directory ORDER BY id",
		);

		if (
			alice.state.name !== "" ||
			bob.state.name !== "Bob" ||
			rows.length !== 1 ||
			rows[0]?.name !== "Bob"
		) {
			throw new Error("Unexpected erasure or directory");
		}

		console.log("forgotten customer erased; other customer intact");
	}).pipe(Effect.provide(keysLayer));
});

await Effect.runPromise(Effect.scoped(program).pipe(Effect.provide(db)));
