import { randomBytes } from "node:crypto";
/** Declared customer fields encrypted in SQLite, and erased by destroying one key. */
import { checkPolicy, definePolicy } from "@lemol/framework/core";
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
import { describeSystem, recordedEvents } from "@lemol/framework/inspect";
import { exportRecording } from "@lemol/framework/inspect-sqlite";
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
	findSqliteValues,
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
import { expectMasked, publishBundle } from "../inspect";

const name = personal(Schema.String, { category: "name", erased: "" });
const Registered = Schema.TaggedStruct("Registered", {
	id: Schema.String,
	name,
});

// An event of one customer's aggregate that names another: `friendName`
// is the friend's, `note` the aggregate owner's.
const Referral = Schema.TaggedStruct("Referral", {
	id: Schema.String,
	friendId: Schema.String,
	friendName: personal(Schema.String, {
		category: "name",
		erased: "",
		subject: "friendId",
	}),
	note: personal(Schema.String, { category: "free-text", erased: "" }),
});

const CustomerEvent = Schema.Union([Registered, Referral]);

type Event = Schema.Schema.Type<typeof CustomerEvent>;
const State = Schema.toCodecJson(Schema.Struct({ id: Schema.String, name }));
const source = {
	aggregateType: "Customer",
	events: Schema.toCodecJson(CustomerEvent),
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
	// Reached at a subject's `SubjectForgotten` marker, in log order.
	forget: (subject) => execute("DELETE FROM directory WHERE id = ?", subject),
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
	const policy = definePolicy({
		categories: {
			name: { protection: "encrypted" },
			"free-text": { protection: "encrypted" },
		},
	});

	yield* checkPolicy(policy, { sources: [source] });

	yield* installSqliteSubjectKeys();
	const keysLayer = layerSqliteSubjectKeys().pipe(Layer.provide(wrap));

	return yield* Effect.gen(function* () {
		const database = yield* SqliteDatabase;
		const keys = yield* SubjectKeys;
		const repository = yield* makeSQLiteRepository({
			...source,
			tableName: "events",
			initial: (id: string) => ({ id, name: "" }),
			evolve: (state, event: Event) =>
				event._tag === "Registered"
					? { id: event.id, name: event.name }
					: state,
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
				[{ _tag: "Registered", id: "a", name: "Alice Liddell" }],
				emptyMetadata,
			),
		);
		Result.getOrThrow(
			repository.save(
				"b",
				0,
				[{ _tag: "Registered", id: "b", name: "Bob Marley" }],
				emptyMetadata,
			),
		);
		// An event of b's aggregate that names a, carrying each one's own
		// field: the export hands a only the friend's.
		Result.getOrThrow(
			repository.save(
				"b",
				1,
				[
					{
						_tag: "Referral",
						id: "b",
						friendId: "a",
						friendName: "Alice Liddell",
						note: "met at the conference",
					},
				],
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
			before[0]?.name !== "Alice Liddell" ||
			before[1]?.name !== "Bob Marley"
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
			["a", "Alice Liddell"],
			["b", "Bob Marley"],
		]);

		const eventRows = database.all(
			"SELECT aggregate_id, event_id, payload FROM events",
		) as Array<{ aggregate_id: string; event_id: string; payload: string }>;

		const snapshotRows = database.all(
			"SELECT aggregate_id, version, payload FROM snapshots",
		) as Array<{
			aggregate_id: string;
			version: number | bigint;
			payload: string;
		}>;

		if (
			snapshotRows.length !== 2 ||
			!snapshotRows.every((row) => expected.has(row.aggregate_id))
		) {
			throw new Error("Expected one snapshot per customer");
		}

		const checkName = (
			name: unknown,
			field: string,
			cleartext: string,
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

			const opened = bytesJson(
				cipher.openSync(
					syncKeys.open(parsed.keyId, parsed.version),
					{ nonce: parsed.nonce, ciphertext: parsed.ciphertext },
					associatedDataOf(parsed, [field], context),
				),
			);

			if (opened !== cleartext) {
				throw new Error("Protected value does not round-trip");
			}
		};

		const checkRow = (
			payload: Record<string, unknown>,
			aggregateId: string,
			sealed: ReadonlyArray<{
				readonly field: string;
				readonly value: unknown;
				readonly cleartext: string;
			}>,
			context: Parameters<typeof checkName>[3],
		): void => {
			const sealedValues = new Set<unknown>();

			for (const { field, value, cleartext } of sealed) {
				checkName(value, field, cleartext, context);
				sealedValues.add(value);
			}

			// The row's own tag, the aggregate it belongs to, and an id it
			// names are in the clear; every other string is allowlisted.
			const allowed = new Set([
				payload["_tag"],
				aggregateId,
				...(typeof payload["friendId"] === "string"
					? [payload["friendId"]]
					: []),
			]);

			for (const value of Object.values(payload)) {
				if (typeof value !== "string" || sealedValues.has(value)) continue;

				if (!allowed.has(value)) {
					throw new Error(`Unexpected cleartext: ${value}`);
				}
			}
		};

		for (const row of eventRows) {
			const payload = JSON.parse(row.payload) as Record<string, unknown>;
			const tag = payload["_tag"];

			if (tag !== "Registered" && tag !== "Referral") {
				throw new Error(`Unexpected event: ${String(tag)}`);
			}

			checkRow(
				payload,
				row.aggregate_id,
				tag === "Referral"
					? [
							{
								field: "friendName",
								value: payload["friendName"],
								cleartext: "Alice Liddell",
							},
							{
								field: "note",
								value: payload["note"],
								cleartext: "met at the conference",
							},
						]
					: [
							{
								field: "name",
								value: payload["name"],
								cleartext: expected.get(row.aggregate_id) ?? "",
							},
						],
				{
					kind: "event",
					aggregateType: "Customer",
					aggregateId: row.aggregate_id,
					eventType: tag,
					schemaVersion: 1,
					eventId: row.event_id,
				},
			);
		}

		for (const row of snapshotRows) {
			const payload = JSON.parse(row.payload) as Record<string, unknown>;

			checkRow(
				payload,
				row.aggregate_id,
				[
					{
						field: "name",
						value: payload["name"],
						cleartext: expected.get(row.aggregate_id) ?? "",
					},
				],
				{
					kind: "snapshot",
					aggregateType: "Customer",
					aggregateId: row.aggregate_id,
					schemaVersion: 1,
					version: Number(row.version),
				},
			);
		}

		const tagged = yield* makeSqliteTaggedEventStore({
			...source,
			aggregateType: "TaggedCustomer",
		});

		yield* tagged.appendIf([
			{
				event: { _tag: "Registered", id: "a", name: "Alice Liddell" },
				tags: ["customer"],
			},
		]);

		const index = yield* makeSqliteSubjectIndex({
			sources: [source, { ...source, aggregateType: "TaggedCustomer" }],
			projections: [directory],
		});

		const exported = yield* index.exportSubject("a");
		const [registeredA, referral, registeredTagged] = exported.events;

		if (
			exported.events.length !== 3 ||
			registeredA === undefined ||
			referral === undefined ||
			registeredTagged === undefined ||
			registeredA.type !== "Registered" ||
			registeredA.aggregate[1] !== "a" ||
			(registeredA.data as { readonly name?: unknown }).name !==
				"Alice Liddell" ||
			Object.keys(registeredA.data ?? {}).join() !== "name" ||
			referral.type !== "Referral" ||
			referral.aggregate[1] !== "b" ||
			JSON.stringify(referral.data) !==
				JSON.stringify({ friendName: "Alice Liddell" }) ||
			registeredTagged.type !== "Registered" ||
			registeredTagged.aggregate[0] !== "TaggedCustomer" ||
			(registeredTagged.data as { readonly name?: unknown }).name !==
				"Alice Liddell" ||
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
			aggregates.length !== 3 ||
			!aggregates.some(([type, id]) => type === "Customer" && id === "b") ||
			!subjects.includes("a") ||
			!subjects.includes("b")
		) {
			throw new Error(
				`Unexpected subject index: ${JSON.stringify({ aggregates, subjects })}`,
			);
		}

		yield* keys.destroy("a");
		const taggedRead = yield* tagged.query({ items: [{ tags: ["customer"] }] });
		const taggedEvent = taggedRead.events[0]?.event;

		if (
			taggedEvent?._tag !== "Registered" ||
			taggedEvent.name !== "" ||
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
			bob.state.name !== "Bob Marley" ||
			rows.length !== 1 ||
			rows[0]?.name !== "Bob Marley"
		) {
			throw new Error("Unexpected erasure or directory");
		}

		// No table holds a's name any more, the rebuilt read model among
		// them, and b's note, sealed, was never in one in the clear.
		const aliceFound = yield* findSqliteValues(["Alice Liddell"]);
		const noteFound = yield* findSqliteValues(["met at the conference"]);
		// b is not forgotten: the directory still holds his name, so the scan
		// reads where a name would be.
		const bobFound = yield* findSqliteValues(["Bob Marley"]);

		if (
			aliceFound.length > 0 ||
			noteFound.length > 0 ||
			bobFound.length === 0
		) {
			throw new Error(
				`Expected nothing in the clear: ${JSON.stringify([...aliceFound, ...noteFound])}`,
			);
		}

		const after = yield* index.exportSubject("a");
		const names = after.events.map((event) =>
			event.type === "Referral"
				? (event.data as { readonly friendName?: unknown }).friendName
				: (event.data as { readonly name?: unknown }).name,
		);

		// b's own field survives a's forget: erasure is per subject.
		const bobExport = yield* index.exportSubject("b");
		const bobReferral = bobExport.events.find(
			(event) => event.type === "Referral",
		);

		if (
			after.events.length !== 3 ||
			!names.every((name) => name === "") ||
			JSON.stringify(bobReferral?.data) !==
				JSON.stringify({ note: "met at the conference" }) ||
			JSON.stringify(after).includes("Alice Liddell")
		) {
			throw new Error(
				`Unexpected export after the forget: ${JSON.stringify(after)}`,
			);
		}

		// The run as the inspector shows it. Every declared value is masked
		// by its category; a's read as erased, since her key is destroyed,
		// and b's as sealed.
		const recording = yield* exportRecording({
			system: "customers",
			title: "Erased by destroying one key",
			sources: [source, { ...source, aggregateType: "TaggedCustomer" }],
			consumers: { directory: "projection" },
		});

		const description = describeSystem({
			name: "customers",
			sources: [{ ...source, snapshots: { codec: State } }],
			projections: [{ projection: directory, runs: "checkpoint" }],
			policy,
		});

		const standing = recordedEvents(recording).map((event) =>
			JSON.stringify(event.payload).includes('"state":"erased"')
				? `${event.type}:${event.erased?.join("+") ?? ""}`
				: event.type,
		);

		if (
			standing.join() !==
				"Registered:name,Registered,Referral:friendName,Registered:name" ||
			!recording.entries.some(
				(entry) => entry.kind === "privacy" && entry.op === "key-destroyed",
			) ||
			description.personalData.length !== 4
		) {
			throw new Error(`Unexpected recording: ${standing.join()}`);
		}

		expectMasked(recording, ["Alice Liddell", "Bob Marley", "conference"]);
		publishBundle("customers", description, [recording]);

		console.log("forgotten customer erased; other customer intact");
	}).pipe(Effect.provide(keysLayer));
});

await Effect.runPromise(Effect.scoped(program).pipe(Effect.provide(db)));
