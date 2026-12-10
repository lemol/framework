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
	makeEventSubjectsTableSql,
	makeSQLiteRepository,
	makeSqliteTaggedEventStore,
} from "@lemol/framework/eventstore-sqlite";
import { layerSqlite as bunSqlite } from "@lemol/framework/eventstore-sqlite/bun-sqlite";
import { layerSqlite as nodeSqlite } from "@lemol/framework/eventstore-sqlite/node-sqlite";
import {
	SubjectKeys,
	SyncSubjectKeys,
	associatedDataOf,
	bytesJson,
	defaultFieldCipher,
	encrypted,
	isSyncFieldCipher,
	layerLocalKeyWrap,
	parseProtectedValue,
} from "@lemol/framework/privacy";
import {
	installSqliteSubjectKeys,
	layerSqliteSubjectKeys,
	makeSqliteSubjectIndex,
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
	export: (subject: string) =>
		query<{ readonly id: string; readonly name: string }>(
			"SELECT id, name FROM directory WHERE id = ?",
			subject,
		),
});

const db = (process.env.SQLITE_DRIVER === "node" ? nodeSqlite : bunSqlite)({
	dbPath: ":memory:",
	schemaStatements: [
		...makeSqliteEventStoreSchemaSql({ snapshotTables: ["snapshots"] }),
		"CREATE TABLE directory (id TEXT PRIMARY KEY, name TEXT NOT NULL)",
		makeEventSubjectsTableSql(),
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

		// The table never holds a name. Each row parses as JSON, the
		// name holds a well-formed protected string that opens to its
		// expected cleartext, and every other string is allowlisted. No
		// substring search: base64url ciphertext can spell a name by chance.
		const cipher = defaultFieldCipher();

		if (!isSyncFieldCipher(cipher)) {
			throw new Error("expected a synchronous cipher");
		}

		const syncKeys = yield* SyncSubjectKeys;
		const expected = new Map([
			["a", "Alice"],
			["b", "Bob"],
		]);

		const eventRows = database.all(
			"SELECT aggregate_id, event_id, payload FROM events",
		) as Array<{ aggregate_id: string; event_id: string; payload: string }>;

		const snapshotRows = database.all(
			"SELECT aggregate_id, payload FROM snapshots",
		) as Array<{ aggregate_id: string; payload: string }>;

		if (
			snapshotRows.length !== 2 ||
			!snapshotRows.every((row) => expected.has(row.aggregate_id))
		) {
			throw new Error("Expected one snapshot per customer");
		}

		const checkName = (
			name: unknown,
			aggregateId: string,
			context:
				| {
						readonly kind: "event";
						readonly aggregateType: string;
						readonly aggregateId: string;
						readonly eventType: string;
						readonly schemaVersion: number;
						readonly eventId: string;
				  }
				| {
						readonly kind: "snapshot";
						readonly aggregateType: string;
						readonly aggregateId: string;
						readonly schemaVersion: number;
						readonly version: number;
				  },
		): void => {
			if (typeof name !== "string") {
				throw new Error("Expected the name at rest to be a string");
			}

			const parsed = parseProtectedValue(name);

			if (typeof parsed === "string") {
				throw new Error(`malformed protected value: ${parsed}`);
			}

			const cleartext = bytesJson(
				cipher.openSync(
					syncKeys.open(parsed.keyId, parsed.version),
					{ nonce: parsed.nonce, ciphertext: parsed.ciphertext },
					associatedDataOf(parsed, ["name"], context),
				),
			);

			if (cleartext !== expected.get(aggregateId)) {
				throw new Error("Protected value does not round-trip");
			}
		};

		const checkRow = (
			payload: Record<string, unknown>,
			aggregateId: string,
			name: unknown,
			context: Parameters<typeof checkName>[2],
		): void => {
			checkName(name, aggregateId, context);

			for (const value of Object.values(payload)) {
				if (typeof value !== "string" || value === name) continue;

				if (value !== "Registered" && value !== aggregateId) {
					throw new Error(`Unexpected cleartext: ${value}`);
				}
			}
		};

		for (const row of eventRows) {
			const payload = JSON.parse(row.payload) as Record<string, unknown>;

			checkRow(payload, row.aggregate_id, payload["name"], {
				kind: "event",
				aggregateType: "Customer",
				aggregateId: row.aggregate_id,
				eventType: "Registered",
				schemaVersion: 1,
				eventId: row.event_id,
			});
		}

		for (const row of snapshotRows) {
			const payload = JSON.parse(row.payload) as Record<string, unknown>;

			checkRow(payload, row.aggregate_id, payload["name"], {
				kind: "snapshot",
				aggregateType: "Customer",
				aggregateId: row.aggregate_id,
				schemaVersion: 1,
				version: 1,
			});
		}

		const tagged = yield* makeSqliteTaggedEventStore({
			...source,
			aggregateType: "TaggedCustomer",
		});

		yield* tagged.appendIf([
			{
				event: { _tag: "Registered", id: "a", name: "Alice" },
				tags: ["customer"],
			},
		]);

		const index = yield* makeSqliteSubjectIndex({
			sources: [source, { ...source, aggregateType: "TaggedCustomer" }],
			projections: [directory],
		});

		const exported = yield* index.exportSubject("a");
		const names = exported.events.map(
			(event) => (event.data as { readonly name?: unknown }).name,
		);

		if (
			exported.events.length !== 2 ||
			!exported.events.every((event) => event.type === "Registered") ||
			!names.every((name) => name === "Alice") ||
			Object.keys(exported.events[0]?.data ?? {}).join() !== "name" ||
			exported.readModels.directory === undefined ||
			exported.notCovered.length !== 0
		) {
			throw new Error(
				`Unexpected export before the forget: ${JSON.stringify(exported)}`,
			);
		}

		const aggregates = yield* index.aggregatesOf("a");
		const subjects = yield* index.subjectsIn({ from: 1, to: 1_000_000 });

		if (
			aggregates.length !== 2 ||
			!subjects.includes("a") ||
			!subjects.includes("b")
		) {
			throw new Error(
				`Unexpected subject index: ${JSON.stringify({ aggregates, subjects })}`,
			);
		}

		yield* keys.destroy("a");
		const taggedRead = yield* tagged.query({ items: [{ tags: ["customer"] }] });

		if (
			taggedRead.events[0]?.event.name !== "" ||
			!taggedRead.events[0]?.stored?.erased?.includes("name")
		) {
			throw new Error("Expected the tagged customer to be erased");
		}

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

		const after = yield* index.exportSubject("a");
		const erased = after.events.map(
			(event) => (event.data as { readonly name?: unknown }).name,
		);

		if (
			after.events.length !== 2 ||
			!erased.every((name) => name === "") ||
			JSON.stringify(after).includes("Alice")
		) {
			throw new Error(
				`Unexpected export after the forget: ${JSON.stringify(after)}`,
			);
		}

		console.log("forgotten customer erased; other customer intact");
	}).pipe(Effect.provide(keysLayer));
});

await Effect.runPromise(Effect.scoped(program).pipe(Effect.provide(db)));
