import { afterAll, expect, it } from "bun:test";
import {
	CommandBus,
	type BatchProtection,
	type PayloadContext,
	type Protection,
	decideWorkflow,
	defineProjection,
	on,
	statementEventHandler,
} from "@lemol/framework/core";
import {
	AsyncSQLiteRepository,
	SqliteAsyncDatabase,
	makeEventsTableSql,
	makeProjectionCheckpointsTableSql,
	makeSnapshotsTableSql,
	makeSqliteTombstonesTableSql,
	makeAsyncSQLiteRepository,
} from "@lemol/framework/eventstore-sqlite";
import { makeBatchCommandBusLayer } from "@lemol/framework/monolith-sqlite";
import {
	SubjectKeys,
	associatedDataOf,
	bytesJson,
	defaultFieldCipher,
	encrypted,
	parseProtectedValue,
	protectedValuePrefix,
	webCryptoFieldCipher,
} from "@lemol/framework/privacy";
import {
	installSqliteAsyncSubjectKeys,
	layerSqliteAsyncSubjectKeys,
} from "@lemol/framework/privacy-sqlite";
import {
	execute,
	makeSqliteBatchProjector,
} from "@lemol/framework/utils-sqlite";
import { Context, Effect, Layer, Result, Schema } from "effect";
import {
	CustomerEventV2Codec,
	CustomerState,
	type Customer,
	type CustomerEvent,
	type CustomerEventV2,
	customerSource,
	customerUpcastersV2,
	evolveCustomer,
	initialCustomer,
	metadata,
	registered,
} from "../support/customer";
import { asyncSqliteDrivers, closeD1 } from "../support/sqlite";
import { wrapLayer } from "../support/subject-keys-suite";

afterAll(closeD1);

const Register = Schema.TaggedStruct("Register", { id: Schema.String });
type Register = Schema.Schema.Type<typeof Register>;

const Repo = Context.Service<
	AsyncSQLiteRepository<string, Customer, CustomerEvent>
>("encrypted-async-test-repo");

const Bus = CommandBus<Register, never>();

const model = {
	commands: Register,
	events: customerSource.events,
	evolve: evolveCustomer,
	decide: (_state: Customer, command: Register) =>
		Result.succeed([
			registered(command.id, "Rollback", "rollback@example.com"),
		]),
	repositoryService: Repo,
};

for (const [name, open] of asyncSqliteDrivers) {
	it(`protects events, snapshots, dispatches and batch projections on ${name}`, async () => {
		const handle = await open();
		let batchCalls = 0;

		const countingDb: SqliteAsyncDatabase = {
			...handle.db,
			batch: (statements) => {
				batchCalls++;

				return handle.db.batch(statements);
			},
		};

		const db = Layer.succeed(SqliteAsyncDatabase, countingDb);

		await handle.db.exec(makeEventsTableSql());
		await handle.db.exec(makeSnapshotsTableSql("snapshots"));
		await handle.db.exec(makeSqliteTombstonesTableSql());
		await handle.db.exec(makeProjectionCheckpointsTableSql());
		await handle.db.exec(
			"CREATE TABLE directory (id TEXT PRIMARY KEY, name TEXT NOT NULL)",
		);
		await Effect.runPromise(
			installSqliteAsyncSubjectKeys().pipe(Effect.provide(db)),
		);

		const layer = layerSqliteAsyncSubjectKeys().pipe(
			Layer.provideMerge(Layer.merge(db, wrapLayer)),
		);

		try {
			await Effect.runPromise(
				Effect.gen(function* () {
					const repo = yield* makeAsyncSQLiteRepository({
						...customerSource,
						tableName: "events",
						protect: encrypted(),
						evolve: evolveCustomer,
						initial: initialCustomer,
						snapshots: {
							tableName: "snapshots",
							codec: CustomerState,
							schemaVersion: 1,
							every: 1,
						},
					});

					// Config validation: protect cannot sit beside payload, raw
					// constructor refuses unbound protect, and a protection
					// without a batch face is refused.
					expect(() =>
						makeAsyncSQLiteRepository({
							...customerSource,
							tableName: "events",
							protect: encrypted(),
							payload: {
								encode: (value) => Effect.succeed({ payload: value }),
								decode: (value) => Effect.succeed(value),
							},
							evolve: evolveCustomer,
							initial: initialCustomer,
						}),
					).toThrow("states both protect and payload");

					expect(
						() =>
							new AsyncSQLiteRepository<string, Customer, CustomerEvent>(
								handle.db,
								{
									...customerSource,
									tableName: "events",
									protect: encrypted() as unknown as BatchProtection<
										never,
										never
									>,
									evolve: evolveCustomer,
									initial: initialCustomer,
								},
							),
					).toThrow("bind it with makeAsyncSQLiteRepository");

					const withoutBatch: Protection<never> = {
						_tag: "Protection",
						bind: () => ({
							transform: Effect.succeed({
								encode: (payload) => Effect.succeed(payload),
								decode: (payload) => Effect.succeed(payload),
							}),
						}),
					};

					expect(() =>
						makeAsyncSQLiteRepository({
							...customerSource,
							tableName: "events",
							protect: withoutBatch as unknown as BatchProtection<never, never>,
							evolve: evolveCustomer,
							initial: initialCustomer,
						}),
					).toThrow("without a batch face");

					// WebCrypto-only cipher still backs the async batch face.
					const webCryptoRepo = yield* makeAsyncSQLiteRepository({
						...customerSource,
						tableName: "events",
						protect: encrypted({ cipher: webCryptoFieldCipher() }),
						evolve: evolveCustomer,
						initial: initialCustomer,
					});

					yield* webCryptoRepo.save(
						"wc",
						0,
						[registered("wc", "WebCrypto", "wc@example.com")],
						metadata,
					);

					const wcLoaded = yield* webCryptoRepo.load("wc");

					expect(wcLoaded.state.name).toBe("WebCrypto");
					expect(wcLoaded.state.email).toBe("wc@example.com");

					// A dispatch on async SQLite / D1 stays one batch: a refused
					// batch leaves no key and no event behind.
					const failingBusLayer = makeBatchCommandBusLayer<
						Register,
						never,
						typeof Repo.Service | SqliteAsyncDatabase
					>({
						workflows: {
							Register: decideWorkflow(
								model,
								Register,
								(command) => command.id,
							),
						},
						statementHandlers: [
							statementEventHandler(
								Schema.TaggedStruct("CustomerRegistered", {
									id: Schema.String,
								}),
								"CustomerRegistered",
								() =>
									Effect.succeed([
										{ sql: "INSERT INTO missing_table_for_refusal VALUES (1)" },
									]),
							),
						],
					}).pipe(Layer.provide(Layer.succeed(Repo, repo)));

					batchCalls = 0;

					const failedDispatch = yield* Effect.result(
						Effect.flatMap(Bus, (bus) =>
							bus.dispatch({ _tag: "Register", id: "dispatch-fail" }),
						).pipe(Effect.provide(failingBusLayer)),
					);

					expect(Result.isFailure(failedDispatch)).toBe(true);
					expect(batchCalls).toBe(1);
					expect(
						yield* Effect.promise(() =>
							handle.db.get(
								"SELECT * FROM subject_keys WHERE subject = ?",
								"dispatch-fail",
							),
						),
					).toBeUndefined();
					expect(
						yield* Effect.promise(() =>
							handle.db.get(
								"SELECT * FROM events WHERE aggregate_id = ?",
								"dispatch-fail",
							),
						),
					).toBeUndefined();

					// A succeeding dispatch also runs in one batch.
					const okBusLayer = makeBatchCommandBusLayer<
						Register,
						never,
						typeof Repo.Service | SqliteAsyncDatabase
					>({
						workflows: {
							Register: decideWorkflow(
								model,
								Register,
								(command) => command.id,
							),
						},
					}).pipe(Layer.provide(Layer.succeed(Repo, repo)));

					batchCalls = 0;

					yield* Effect.flatMap(Bus, (bus) =>
						bus.dispatch({ _tag: "Register", id: "dispatch-ok" }),
					).pipe(Effect.provide(okBusLayer));

					expect(batchCalls).toBe(1);
					expect((yield* repo.load("dispatch-ok")).state.name).toBe("Rollback");

					// Refused save leaves no key behind.
					const refusedSave = yield* Effect.result(
						repo.save(
							"rollback",
							0,
							[
								registered("rollback", "Will", "will@example.com"),
								{
									_tag: "CustomerReferred",
									id: "rollback",
									referrerId: "",
									note: "note",
									referrerName: "X",
									comment: "",
								},
							],
							metadata,
						),
					);

					expect(Result.isFailure(refusedSave)).toBe(true);
					expect(
						yield* Effect.promise(() =>
							handle.db.get(
								"SELECT * FROM subject_keys WHERE subject = ?",
								"rollback",
							),
						),
					).toBeUndefined();

					// Two events of a new subject in one append share one prepared key.
					yield* repo.save(
						"multi",
						0,
						[
							registered("multi", "Mina", "mina@example.com"),
							{
								_tag: "EmailChanged",
								id: "multi",
								email: "mina+2@example.com",
							},
						],
						metadata,
					);

					const multiRows = yield* Effect.promise(() =>
						handle.db.all<{ payload: string }>(
							"SELECT payload FROM events WHERE aggregate_id = ? ORDER BY version",
							"multi",
						),
					);

					expect(multiRows.length).toBe(2);

					const firstParsed = parseProtectedValue(
						(JSON.parse(multiRows[0]!.payload) as { email: string }).email,
					);

					const secondParsed = parseProtectedValue(
						(JSON.parse(multiRows[1]!.payload) as { email: string }).email,
					);

					expect(typeof firstParsed).toBe("object");
					expect(typeof secondParsed).toBe("object");

					if (
						typeof firstParsed === "object" &&
						typeof secondParsed === "object"
					) {
						expect(secondParsed.keyId).toBe(firstParsed.keyId);
						expect(secondParsed.version).toBe(firstParsed.version);
					}

					const multiLoaded = yield* repo.load("multi");

					expect(multiLoaded.state.name).toBe("Mina");
					expect(multiLoaded.state.email).toBe("mina+2@example.com");

					// Save two customers, one referring the other, and trigger snapshots.
					yield* repo.save(
						"a",
						0,
						[registered("a", "Alice", "alice@example.com")],
						metadata,
					);
					yield* repo.save(
						"b",
						0,
						[
							registered("b", "Bob", "bob@example.com"),
							{
								_tag: "CustomerReferred",
								id: "b",
								referrerId: "a",
								note: "meeting",
								referrerName: "Alice",
								comment: "",
							},
						],
						metadata,
					);
					yield* repo.load("a");
					yield* repo.load("b");

					// Neither events nor snapshots hold declared values in the clear.
					const cipher = defaultFieldCipher();
					const keys = yield* SubjectKeys;

					const storedStrings = (value: unknown): Array<string> => {
						if (typeof value === "string") return [value];

						if (Array.isArray(value)) return value.flatMap(storedStrings);

						if (typeof value === "object" && value !== null) {
							return Object.values(value).flatMap(storedStrings);
						}

						return [];
					};

					const cleartext = new Set([
						"CustomerRegistered",
						"EmailChanged",
						"CustomerReferred",
						"CustomerDeactivated",
						"a",
						"b",
						"",
					]);

					const eventRows = yield* Effect.promise(() =>
						handle.db.all<{
							aggregate_id: string;
							version: string;
							event_id: string;
							event_type: string;
							schema_version: string;
							payload: string;
						}>(
							"SELECT aggregate_id, CAST(version AS TEXT) AS version, event_id, event_type, CAST(schema_version AS TEXT) AS schema_version, payload FROM events WHERE aggregate_id IN ('a', 'b') ORDER BY aggregate_id, version",
						),
					);

					expect(
						eventRows.map((row) => `${row.aggregate_id}:${row.version}`),
					).toEqual(["a:1", "b:1", "b:2"]);

					const expectedEvents: Record<string, Record<string, Schema.Json>> = {
						"a:1": {
							name: "Alice",
							email: "alice@example.com",
							since: "2026-01-02T03:04:05.000Z",
						},
						"b:1": {
							name: "Bob",
							email: "bob@example.com",
							since: "2026-01-02T03:04:05.000Z",
						},
						"b:2": { note: "meeting", referrerName: "Alice" },
					};

					for (const row of eventRows) {
						const payload = JSON.parse(row.payload) as Record<
							string,
							Schema.Json
						>;

						const context: PayloadContext = {
							kind: "event",
							aggregateType: "Customer",
							aggregateId: row.aggregate_id,
							eventType: row.event_type,
							schemaVersion: Number(row.schema_version),
							eventId: row.event_id,
						};

						const sealed = new Set<string>();

						for (const [path, want] of Object.entries(
							expectedEvents[`${row.aggregate_id}:${row.version}`]!,
						)) {
							const text = payload[path];

							expect(typeof text).toBe("string");

							const parsed = parseProtectedValue(text as string);

							if (typeof parsed === "string") {
								throw new Error(`malformed protected value: ${parsed}`);
							}

							const rawKey = yield* keys.open(parsed.keyId, parsed.version);
							const opened = yield* cipher.open(
								rawKey,
								{ nonce: parsed.nonce, ciphertext: parsed.ciphertext },
								associatedDataOf(parsed, [path], context),
							);

							expect(bytesJson(opened)).toEqual(want);
							sealed.add(text as string);
						}

						for (const value of storedStrings(payload)) {
							if (sealed.has(value)) {
								expect(value.startsWith(protectedValuePrefix)).toBe(true);

								continue;
							}

							expect(cleartext.has(value)).toBe(true);
						}
					}

					const snapshotRows = yield* Effect.promise(() =>
						handle.db.all<{
							aggregate_id: string;
							version: string;
							schema_version: string;
							payload: string;
						}>(
							"SELECT aggregate_id, CAST(version AS TEXT) AS version, CAST(schema_version AS TEXT) AS schema_version, payload FROM snapshots WHERE aggregate_id IN ('a', 'b') ORDER BY aggregate_id",
						),
					);

					expect(snapshotRows.map((row) => row.aggregate_id)).toEqual([
						"a",
						"b",
					]);

					const expectedSnapshots: Record<
						string,
						Record<string, Schema.Json>
					> = {
						a: { name: "Alice", email: "alice@example.com" },
						b: { name: "Bob", email: "bob@example.com", referrerName: "Alice" },
					};

					for (const row of snapshotRows) {
						const payload = JSON.parse(row.payload) as Record<
							string,
							Schema.Json
						>;

						const context: PayloadContext = {
							kind: "snapshot",
							aggregateType: "Customer",
							aggregateId: row.aggregate_id,
							schemaVersion: Number(row.schema_version),
							version: Number(row.version),
						};

						const sealed = new Set<string>();

						for (const [path, want] of Object.entries(
							expectedSnapshots[row.aggregate_id]!,
						)) {
							const text = payload[path];

							expect(typeof text).toBe("string");

							const parsed = parseProtectedValue(text as string);

							if (typeof parsed === "string") {
								throw new Error(`malformed protected value: ${parsed}`);
							}

							const rawKey = yield* keys.open(parsed.keyId, parsed.version);
							const opened = yield* cipher.open(
								rawKey,
								{ nonce: parsed.nonce, ciphertext: parsed.ciphertext },
								associatedDataOf(parsed, [path], context),
							);

							expect(bytesJson(opened)).toEqual(want);
							sealed.add(text as string);
						}

						for (const value of storedStrings(payload)) {
							if (sealed.has(value)) {
								expect(value.startsWith(protectedValuePrefix)).toBe(true);

								continue;
							}

							expect(cleartext.has(value)).toBe(true);
						}
					}

					// Upcaster renaming a declared field still reads events written before it.
					yield* repo.save(
						"a",
						1,
						[{ _tag: "EmailChanged", id: "a", email: "new@example.com" }],
						metadata,
					);

					const upgraded = yield* makeAsyncSQLiteRepository({
						...customerSource,
						tableName: "events",
						protect: encrypted(),
						events: CustomerEventV2Codec,
						schemaVersion: 2,
						upcasters: customerUpcastersV2,
						initial: initialCustomer,
						evolve: (state: Customer, event: CustomerEventV2) =>
							event._tag === "EmailChanged"
								? { ...state, email: event.contactEmail }
								: evolveCustomer(state, event as CustomerEvent),
					});

					expect((yield* upgraded.load("a")).state.email).toBe(
						"new@example.com",
					);

					// Destroy subject "a" and check erasure across load, snapshot, save, and batch projections.
					yield* keys.destroy("a");

					expect((yield* upgraded.load("a")).state.email).toBe(
						"erased@invalid.example",
					);

					const erasedA = yield* repo.load("a");

					expect(erasedA.state.name).toBe("");
					expect(erasedA.state.email).toBe("erased@invalid.example");

					// Snapshot written after destroy holds erased values in the clear.
					const replacement = yield* Effect.promise(() =>
						handle.db.get<{ version: string; payload: string }>(
							"SELECT CAST(version AS TEXT) AS version, payload FROM snapshots WHERE aggregate_id = ? ORDER BY version DESC LIMIT 1",
							"a",
						),
					);

					expect(replacement?.version).toBe("2");

					const replaced = JSON.parse(replacement!.payload) as {
						name: string;
						email: string;
					};

					expect(replaced.name).toBe("");
					expect(replaced.email).toBe("erased@invalid.example");

					// Batch projections read through protect, report erased labels, and honor { erased: "skip" }.
					const seenNames: Array<{
						id: string;
						name: string;
						erased: ReadonlyArray<string>;
					}> = [];

					const seenReferrals: Array<{
						note: string;
						referrerName: string;
						erased: ReadonlyArray<string>;
					}> = [];

					const protectedSource = {
						...customerSource,
						protect: encrypted(),
					} as const;

					const audit = defineProjection({
						name: "audit",
						forget: "nothing to do",
						on: [
							on(protectedSource, {
								CustomerRegistered: (event, stored) =>
									Effect.sync(() => {
										if (event.id === "a" || event.id === "b") {
											seenNames.push({
												id: event.id,
												name: event.name,
												erased: [...(stored.erased ?? [])],
											});
										}
									}),
								CustomerReferred: (event, stored) =>
									Effect.sync(() => {
										seenReferrals.push({
											note: event.note,
											referrerName: event.referrerName,
											erased: [...(stored.erased ?? [])],
										});
									}),
							}),
						],
						reset: Effect.sync(() => {
							seenNames.length = 0;
							seenReferrals.length = 0;
						}),
					});

					const auditProjector = yield* makeSqliteBatchProjector(audit);

					yield* auditProjector.rebuild;
					expect(seenNames).toEqual([
						{ id: "a", name: "", erased: ["name", "email", "registeredAt"] },
						{ id: "b", name: "Bob", erased: [] },
					]);
					expect(seenReferrals).toEqual([
						{ note: "meeting", referrerName: "", erased: ["referrerName"] },
					]);

					const directory = defineProjection({
						name: "directory",
						forget: "nothing to do",
						on: [
							on(
								protectedSource,
								{
									CustomerRegistered: (event) =>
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

					const directoryProjector = yield* makeSqliteBatchProjector(directory);

					yield* directoryProjector.rebuild;

					const dirRows = yield* Effect.promise(() =>
						handle.db.all<{ id: string; name: string }>(
							"SELECT id, name FROM directory WHERE id IN ('a', 'b') ORDER BY id",
						),
					);

					expect(dirRows).toEqual([{ id: "b", name: "Bob" }]);

					// Writing for a destroyed subject is refused with SubjectForgotten.
					const refusal = yield* Effect.result(
						repo.save(
							"a",
							2,
							[{ _tag: "EmailChanged", id: "a", email: "no@example.com" }],
							metadata,
						),
					);

					expect(Result.isFailure(refusal) && refusal.failure._tag).toBe(
						"SubjectForgotten",
					);

					// Two subjects in one event: b's fields still read, a's field erased.
					const other = yield* repo.load("b");

					expect(other.state.name).toBe("Bob");
					expect(other.state.referrerName).toBe("");

					// Tampering: moved to another field, another event, or another aggregate fails to authenticate.
					yield* Effect.promise(() =>
						handle.db.batch([
							{
								sql: "DELETE FROM snapshots WHERE aggregate_id = ?",
								params: ["b"],
							},
						]),
					);

					const rawB = yield* Effect.promise(() =>
						handle.db.get<{ payload: string }>(
							"SELECT payload FROM events WHERE aggregate_id = ? AND version = 1",
							"b",
						),
					);

					const tamperedB = JSON.parse(rawB!.payload);

					tamperedB.email = tamperedB.name;

					yield* Effect.promise(() =>
						handle.db.batch([
							{
								sql: "UPDATE events SET payload = ? WHERE aggregate_id = ? AND version = 1",
								params: [JSON.stringify(tamperedB), "b"],
							},
						]),
					);

					const failedField = yield* Effect.result(repo.load("b"));

					expect(
						Result.isFailure(failedField) && failedField.failure._tag,
					).toBe("SerializationError");

					yield* repo.save(
						"c",
						0,
						[
							registered("c", "Carol", "carol@example.com"),
							{ _tag: "EmailChanged", id: "c", email: "other@example.com" },
						],
						metadata,
					);
					yield* repo.save(
						"d",
						0,
						[registered("d", "Dave", "dave@example.com")],
						metadata,
					);

					const firstC = JSON.parse(
						(yield* Effect.promise(() =>
							handle.db.get<{ payload: string }>(
								"SELECT payload FROM events WHERE aggregate_id = ? AND version = 1",
								"c",
							),
						))!.payload,
					);

					const secondC = JSON.parse(
						(yield* Effect.promise(() =>
							handle.db.get<{ payload: string }>(
								"SELECT payload FROM events WHERE aggregate_id = ? AND version = 2",
								"c",
							),
						))!.payload,
					);

					const firstD = JSON.parse(
						(yield* Effect.promise(() =>
							handle.db.get<{ payload: string }>(
								"SELECT payload FROM events WHERE aggregate_id = ?",
								"d",
							),
						))!.payload,
					);

					secondC.email = firstC.email;
					firstD.name = firstC.name;

					yield* Effect.promise(() =>
						handle.db.batch([
							{
								sql: "UPDATE events SET payload = ? WHERE aggregate_id = ? AND version = 2",
								params: [JSON.stringify(secondC), "c"],
							},
							{
								sql: "UPDATE events SET payload = ? WHERE aggregate_id = ?",
								params: [JSON.stringify(firstD), "d"],
							},
						]),
					);

					for (const id of ["c", "d"]) {
						const failed = yield* Effect.result(repo.load(id));

						expect(Result.isFailure(failed) && failed.failure._tag).toBe(
							"SerializationError",
						);
					}

					// Each key is opened once per load (snapshot + tail together).
					let opens = 0;

					const countingKeysLayer = Layer.provideMerge(
						Layer.effect(
							SubjectKeys,
							Effect.map(Effect.service(SubjectKeys), (inner) => ({
								...inner,
								open: (keyId: string, version: number) => {
									opens++;

									return inner.open(keyId, version);
								},
							})),
						),
						layer,
					);

					const counted = yield* makeAsyncSQLiteRepository({
						...customerSource,
						tableName: "events",
						protect: encrypted(),
						evolve: evolveCustomer,
						initial: initialCustomer,
						snapshots: {
							tableName: "snapshots",
							codec: CustomerState,
							schemaVersion: 1,
							every: 1,
						},
					}).pipe(Effect.provide(countingKeysLayer));

					yield* counted.save(
						"e",
						0,
						[registered("e", "Erin", "erin@example.com")],
						metadata,
					);
					yield* counted.load("e");
					yield* counted.save(
						"e",
						1,
						[{ _tag: "EmailChanged", id: "e", email: "erin+2@example.com" }],
						metadata,
					);

					opens = 0;

					const reread = yield* counted.load("e");

					expect(opens).toBe(1);
					expect(reread.version).toBe(2);
					expect(reread.state.name).toBe("Erin");
					expect(reread.state.email).toBe("erin+2@example.com");

					// If a key is destroyed between prepare and batch, the guard
					// refuses the batch and writes no event.
					const staged = yield* repo.appendStatements(
						"raced",
						0,
						[registered("raced", "Raced", "raced@example.com")],
						metadata,
					);

					yield* keys.destroy("raced");

					const racedResult = yield* Effect.result(
						Effect.tryPromise({
							try: () => handle.db.batch(staged.statements),
							catch: (error) => error,
						}),
					);

					expect(Result.isFailure(racedResult)).toBe(true);
					expect(
						yield* Effect.promise(() =>
							handle.db.get(
								"SELECT * FROM events WHERE aggregate_id = ?",
								"raced",
							),
						),
					).toBeUndefined();

					// Typecheck pin: a protected async repository requires SubjectKeys
					// and BatchSubjectKeys, so providing only SqliteAsyncDatabase fails.
					const checkMissingKeys = () => {
						const built = makeAsyncSQLiteRepository({
							...customerSource,
							tableName: "events",
							protect: encrypted(),
							evolve: evolveCustomer,
							initial: initialCustomer,
						});

						// @ts-expect-error SubjectKeys and BatchSubjectKeys are required
						Effect.runPromise(Effect.provide(built, db));
					};

					void checkMissingKeys;
				}).pipe(Effect.provide(layer)),
			);
		} finally {
			handle.close();
		}
	}, 30_000);
}
