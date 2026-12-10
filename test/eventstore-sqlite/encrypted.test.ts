import { expect, it } from "bun:test";
import {
	CommandBus,
	type DataError,
	type EventSource,
	type PayloadContext,
	type Projection,
	type SyncProtection,
	decideWorkflow,
	defineProjection,
	on,
	onSync,
	projectionSource,
	projectionSourceSync,
} from "@lemol/framework/core";
import {
	SQLiteEventStoreReader,
	SQLiteRepository,
	SqliteDatabase,
	makeEventsTableSql,
	makeProjectionCheckpointsTableSql,
	makeSnapshotsTableSql,
	makeSqliteTombstonesTableSql,
	makeSQLiteRepository,
} from "@lemol/framework/eventstore-sqlite";
import { makeCommandBusLayer } from "@lemol/framework/monolith-sqlite";
import {
	SubjectKeys,
	SyncSubjectKeys,
	associatedDataOf,
	bytesJson,
	defaultFieldCipher,
	encrypted,
	isSyncFieldCipher,
	parseProtectedValue,
	protectedValuePrefix,
	webCryptoFieldCipher,
} from "@lemol/framework/privacy";
import {
	installSqliteSubjectKeys,
	layerSqliteSubjectKeys,
} from "@lemol/framework/privacy-sqlite";
import { makeSqliteProjector } from "@lemol/framework/utils-sqlite";
import { Context, Effect, Exit, Layer, Result, Schema } from "effect";
import {
	customerSource,
	CustomerState,
	CustomerEventV2Codec,
	customerUpcastersV2,
	type CustomerEventV2,
	evolveCustomer,
	initialCustomer,
	metadata,
	registered,
	type Customer,
	type CustomerEvent,
} from "../support/customer";
import { sqliteDrivers } from "../support/sqlite";
import { wrapLayer } from "../support/subject-keys-suite";

const Register = Schema.TaggedStruct("Register", { id: Schema.String });
type Register = Schema.Schema.Type<typeof Register>;
const Repo = Context.Service<
	import("@lemol/framework/eventstore-sqlite").SQLiteRepository<
		string,
		Customer,
		CustomerEvent
	>
>("encrypted-test-repo");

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

for (const [name, open] of sqliteDrivers) {
	it(`protects events and snapshots on ${name}`, async () => {
		const handle = open();
		const db = Layer.succeed(SqliteDatabase, handle.db);

		handle.db.exec(makeEventsTableSql());
		handle.db.exec(makeSnapshotsTableSql("snapshots"));
		handle.db.exec(makeSqliteTombstonesTableSql());
		await Effect.runPromise(
			installSqliteSubjectKeys().pipe(Effect.provide(db)),
		);
		const layer = layerSqliteSubjectKeys().pipe(
			Layer.provideMerge(Layer.merge(db, wrapLayer)),
		);

		await Effect.runPromise(
			Effect.gen(function* () {
				const repo = yield* makeSQLiteRepository({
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

				expect(() =>
					makeSQLiteRepository({
						...customerSource,
						tableName: "events",
						protect: encrypted(),
						payload: { encode: (value) => value, decode: (value) => value },
						evolve: evolveCustomer,
						initial: initialCustomer,
					}),
				).toThrow("states both protect and payload");

				expect(
					() =>
						new SQLiteRepository<string, Customer, CustomerEvent>(handle.db, {
							...customerSource,
							tableName: "events",
							protect: encrypted() as unknown as SyncProtection<never, never>,
							evolve: evolveCustomer,
							initial: initialCustomer,
						}),
				).toThrow("bind it with makeSQLiteRepository");

				expect(() =>
					makeSQLiteRepository({
						...customerSource,
						tableName: "events",
						protect: encrypted({
							cipher: webCryptoFieldCipher(),
						}) as unknown as SyncProtection<SubjectKeys, SyncSubjectKeys>,
						evolve: evolveCustomer,
						initial: initialCustomer,
					}),
				).toThrow("without a synchronous face");

				const protectedSource = {
					...customerSource,
					protect: encrypted(),
				} as const;

				const viaOn = defineProjection({
					name: "via-on",
					forget: "nothing to do",
					on: [on(protectedSource, { CustomerRegistered: () => Effect.void })],
				});

				const viaProjectionSource = defineProjection({
					name: "via-projection-source",
					forget: "nothing to do",
					on: [
						projectionSource(protectedSource, {
							CustomerRegistered: () => Effect.void,
						}),
					],
				});

				// Typecheck pins: `on` and `projectionSource` always use the effectful
				// face for a protected source, so `makeSqliteProjector` refuses them.
				const checkRefused = () => {
					// @ts-expect-error `on` over a protected source is effectful
					makeSqliteProjector(viaOn);
					// @ts-expect-error `projectionSource` over a protected source is effectful
					makeSqliteProjector(viaProjectionSource);
				};

				void checkRefused;

				// An annotation cannot smuggle a protected source into a
				// synchronous projector: the widened source still reads
				// through the effectful face, and the sync face still needs
				// its keys.
				const typed: EventSource<CustomerEvent, "sync"> = {
					...customerSource,
					protect: encrypted(),
				};

				const viaTypedOn = defineProjection({
					name: "via-typed-on",
					forget: "nothing to do",
					on: [on(typed, { CustomerRegistered: () => Effect.void })],
				});

				const viaTypedSource = defineProjection({
					name: "via-typed-source",
					forget: "nothing to do",
					on: [
						projectionSource(typed, {
							CustomerRegistered: () => Effect.void,
						}),
					],
				});

				const checkTypedRefused = () => {
					// @ts-expect-error an annotated protected source is still effectful
					makeSqliteProjector(viaTypedOn);
					// @ts-expect-error an annotated protected source is still effectful
					makeSqliteProjector(viaTypedSource);
					const typedApplying = onSync(typed, {
						CustomerRegistered: () => Effect.void,
					}).apply(stored[0]!);

					// @ts-expect-error the sync face needs its keys in scope
					Effect.runSync(typedApplying);
				};

				void checkTypedRefused;

				// A plain synchronous handwritten payload builds on the sync
				// builders; a suspending one belongs on `on`.
				const syncDecoded = {
					...customerSource,
					payload: {
						encode: (payload: Schema.Json) => payload,
						decode: (payload: Schema.Json) => payload,
					},
				};

				const suspendingDecoded = {
					...customerSource,
					payload: {
						encode: (payload: Schema.Json) => Effect.succeed(payload),
						decode: (_payload: Schema.Json) =>
							Effect.succeed(_payload as Schema.Json),
					},
				};

				const checkDecoders = () => {
					onSync(syncDecoded, {
						CustomerRegistered: () => Effect.void,
					});
					projectionSourceSync(syncDecoded, {
						CustomerRegistered: () => Effect.void,
					});
					on(suspendingDecoded, {
						CustomerRegistered: () => Effect.void,
					});
					// @ts-expect-error a suspending decoder cannot run synchronously
					onSync(suspendingDecoded, {
						CustomerRegistered: () => Effect.void,
					});
					// @ts-expect-error a suspending decoder cannot run synchronously
					projectionSourceSync(suspendingDecoded, {
						CustomerRegistered: () => Effect.void,
					});
				};

				void checkDecoders;

				const onFailure = yield* Effect.flip(
					makeSqliteProjector(
						viaOn as unknown as Projection<never, never, "sync">,
					),
				);

				expect(onFailure._tag).toBe("StorageError");
				expect(onFailure.message).toContain("effectful source");

				const sourceFailure = yield* Effect.flip(
					makeSqliteProjector(
						viaProjectionSource as unknown as Projection<never, never, "sync">,
					),
				);

				expect(sourceFailure._tag).toBe("StorageError");
				expect(sourceFailure.message).toContain("effectful source");

				const keys = yield* SubjectKeys;
				const busLayer = makeCommandBusLayer<
					Register,
					never,
					typeof Repo.Service | SqliteDatabase
				>({
					workflows: {
						Register: decideWorkflow(model, Register, (command) => command.id),
					},
					transactionalListeners: [
						() =>
							Effect.flatMap(
								Effect.sync(() => ({
									key: handle.db.get(
										"SELECT * FROM subject_keys WHERE subject = ?",
										"dispatch",
									),
									event: handle.db.get(
										"SELECT * FROM events WHERE aggregate_id = ?",
										"dispatch",
									),
								})),
								({ key, event }) => {
									expect(key).toBeTruthy();
									expect(event).toBeTruthy();

									return Effect.fail({
										_tag: "StorageError" as const,
										message: "refuse",
										cause: undefined,
									});
								},
							),
					],
				}).pipe(Layer.provide(Layer.succeed(Repo, repo)));

				const dispatch = yield* Effect.result(
					Effect.flatMap(Bus, (bus) =>
						bus.dispatch({ _tag: "Register", id: "dispatch" }),
					).pipe(Effect.provide(busLayer)),
				);

				expect(Result.isFailure(dispatch)).toBe(true);

				if (Result.isFailure(dispatch)) {
					expect(dispatch.failure._tag).toBe("StorageError");
					expect(dispatch.failure.message).toContain("refuse");
				}

				expect(
					handle.db.get(
						"SELECT * FROM subject_keys WHERE subject = ?",
						"dispatch",
					),
				).toBeFalsy();
				expect(
					handle.db.get(
						"SELECT * FROM events WHERE aggregate_id = ?",
						"dispatch",
					),
				).toBeFalsy();
				const refused = repo.save(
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
				);

				expect(Result.isFailure(refused)).toBe(true);
				expect(
					handle.db.get(
						"SELECT * FROM subject_keys WHERE subject = ?",
						"rollback",
					),
				).toBeFalsy();
				Result.getOrThrow(
					repo.save(
						"a",
						0,
						[registered("a", "Alice", "alice@example.com")],
						metadata,
					),
				);
				Result.getOrThrow(
					repo.save(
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
					),
				);
				Result.getOrThrow(repo.load("a"));
				Result.getOrThrow(repo.load("b"));

				// The table never holds a declared value. Each row parses as
				// JSON, each declared path holds a well-formed protected
				// string that opens to its expected cleartext, and every
				// other string is allowlisted. No substring search: base64url
				// ciphertext can spell a name by chance.
				const cipher = defaultFieldCipher();

				if (!isSyncFieldCipher(cipher)) {
					throw new Error("expected a synchronous cipher");
				}

				const syncKeys = yield* SyncSubjectKeys;

				const storedStrings = (value: unknown): Array<string> => {
					if (typeof value === "string") return [value];

					if (Array.isArray(value)) return value.flatMap(storedStrings);

					if (typeof value === "object" && value !== null) {
						return Object.values(value).flatMap(storedStrings);
					}

					return [];
				};

				const openProtected = (
					text: unknown,
					at: ReadonlyArray<string>,
					context: PayloadContext,
					expected: Schema.Json,
				): string => {
					expect(typeof text).toBe("string");

					const parsed = parseProtectedValue(text as string);

					expect(typeof parsed).toBe("object");

					if (typeof parsed === "string") {
						throw new Error(`malformed protected value: ${parsed}`);
					}

					const cleartext = bytesJson(
						cipher.openSync(
							syncKeys.open(parsed.keyId, parsed.version),
							{ nonce: parsed.nonce, ciphertext: parsed.ciphertext },
							associatedDataOf(parsed, at, context),
						),
					);

					expect(cleartext).toEqual(expected);

					return text as string;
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

				const checkRow = (
					payload: Record<string, Schema.Json>,
					at: (path: string) => ReadonlyArray<string>,
					context: PayloadContext,
					expected: Record<string, Schema.Json>,
				): void => {
					const sealed = new Set<string>();

					for (const [path, want] of Object.entries(expected)) {
						sealed.add(openProtected(payload[path], at(path), context, want));
					}

					for (const value of storedStrings(payload)) {
						if (sealed.has(value)) {
							expect(value.startsWith(protectedValuePrefix)).toBe(true);

							continue;
						}

						expect(cleartext.has(value)).toBe(true);
					}
				};

				const eventRows = handle.db.all(
					"SELECT aggregate_id, CAST(version AS TEXT) AS version, event_id, event_type, CAST(schema_version AS TEXT) AS schema_version, payload FROM events ORDER BY aggregate_id, version",
				) as Array<{
					aggregate_id: string;
					version: string;
					event_id: string;
					event_type: string;
					schema_version: string;
					payload: string;
				}>;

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
					checkRow(
						JSON.parse(row.payload) as Record<string, Schema.Json>,
						(path) => [path],
						{
							kind: "event",
							aggregateType: "Customer",
							aggregateId: row.aggregate_id,
							eventType: row.event_type,
							schemaVersion: Number(row.schema_version),
							eventId: row.event_id,
						},
						expectedEvents[`${row.aggregate_id}:${row.version}`]!,
					);
				}

				const snapshotRows = handle.db.all(
					"SELECT aggregate_id, CAST(version AS TEXT) AS version, CAST(schema_version AS TEXT) AS schema_version, payload FROM snapshots ORDER BY aggregate_id",
				) as Array<{
					aggregate_id: string;
					version: string;
					schema_version: string;
					payload: string;
				}>;

				expect(snapshotRows.map((row) => row.aggregate_id)).toEqual(["a", "b"]);

				const expectedSnapshots: Record<string, Record<string, Schema.Json>> = {
					a: { name: "Alice", email: "alice@example.com" },
					b: { name: "Bob", email: "bob@example.com", referrerName: "Alice" },
				};

				for (const row of snapshotRows) {
					checkRow(
						JSON.parse(row.payload) as Record<string, Schema.Json>,
						(path) => [path],
						{
							kind: "snapshot",
							aggregateType: "Customer",
							aggregateId: row.aggregate_id,
							schemaVersion: Number(row.schema_version),
							version: Number(row.version),
						},
						expectedSnapshots[row.aggregate_id]!,
					);
				}

				const seen: string[] = [];
				const projection = onSync(
					{ ...customerSource, protect: encrypted() },
					{
						CustomerRegistered: (event) =>
							Effect.sync(() => {
								seen.push(event.name);
							}),
					},
				);

				const stored = Result.getOrThrow(
					new SQLiteEventStoreReader(handle.db).readAll(0),
				);

				const context = yield* Effect.context<SyncSubjectKeys>();

				Effect.runSync(Effect.provide(projection.apply(stored[0]!), context));
				expect(seen).toEqual(["Alice"]);

				// The type already refuses this wiring: the context below is
				// cast so the failure is observed at runtime instead, where a
				// missing synchronous service fails the run rather than
				// reading through the wrong face.
				const withoutSyncKeys = Effect.runSyncExit(
					Effect.provide(
						projection.apply(stored[0]!) as unknown as Effect.Effect<
							boolean,
							DataError,
							SubjectKeys
						>,
						Context.make(SubjectKeys, yield* SubjectKeys),
					),
				);

				expect(Exit.isFailure(withoutSyncKeys)).toBe(true);

				expect(() =>
					projectionSourceSync(
						{
							...customerSource,
							protect: encrypted({ cipher: webCryptoFieldCipher() }),
						},
						{
							CustomerRegistered: () => Effect.void,
						},
					),
				).toThrow("without a synchronous face");
				Result.getOrThrow(
					repo.save(
						"a",
						1,
						[{ _tag: "EmailChanged", id: "a", email: "new@example.com" }],
						metadata,
					),
				);
				const upgraded = yield* makeSQLiteRepository({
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

				expect(Result.getOrThrow(upgraded.load("a")).state.email).toBe(
					"new@example.com",
				);
				yield* keys.destroy("a");
				expect(Result.getOrThrow(upgraded.load("a")).state.email).toBe(
					"erased@invalid.example",
				);
				const erased: string[][] = [];
				const referrals = onSync(
					{ ...customerSource, protect: encrypted() },
					{
						CustomerReferred: (event, stored) =>
							Effect.sync(() => {
								expect(event.referrerName).toBe("");
								expect(event.note).toBe("meeting");
								erased.push([...(stored.erased ?? [])]);
							}),
					},
				);

				Effect.runSync(
					Effect.provide(
						referrals.apply(
							stored.find((event) => event.eventType === "CustomerReferred")!,
						),
						context,
					),
				);
				expect(erased).toEqual([["referrerName"]]);
				expect(Result.getOrThrow(repo.load("a")).state.name).toBe("");

				const replacement = handle.db.get(
					"SELECT CAST(version AS TEXT) AS version, payload FROM snapshots WHERE aggregate_id = ? ORDER BY version DESC LIMIT 1",
					"a",
				) as { version: string; payload: string };

				expect(replacement.version).toBe("2");

				const replaced = JSON.parse(replacement.payload) as {
					name: string;
					email: string;
				};

				expect(replaced.name).toBe("");
				expect(replaced.email).toBe("erased@invalid.example");

				handle.db.exec(makeProjectionCheckpointsTableSql());

				const rebuiltNames: Array<{
					name: string;
					erased: ReadonlyArray<string>;
				}> = [];

				const rebuiltReferrals: Array<{
					note: string;
					referrerName: string;
					erased: ReadonlyArray<string>;
				}> = [];

				const directory = defineProjection({
					name: "directory",
					forget: "nothing to do",
					on: [
						onSync(
							{ ...customerSource, protect: encrypted() },
							{
								CustomerRegistered: (event, stored) =>
									Effect.sync(() => {
										rebuiltNames.push({
											name: event.name,
											erased: [...(stored.erased ?? [])],
										});
									}),
								CustomerReferred: (event, stored) =>
									Effect.sync(() => {
										rebuiltReferrals.push({
											note: event.note,
											referrerName: event.referrerName,
											erased: [...(stored.erased ?? [])],
										});
									}),
							},
						),
					],
					reset: Effect.sync(() => {
						rebuiltNames.length = 0;
						rebuiltReferrals.length = 0;
					}),
				});

				const directoryProjector = yield* makeSqliteProjector(directory);
				const stepped = yield* directoryProjector.rebuild;

				expect(stepped).toBe(4);
				expect(rebuiltNames).toEqual([
					{ name: "", erased: ["name", "email", "registeredAt"] },
					{ name: "Bob", erased: [] },
				]);
				expect(rebuiltReferrals).toEqual([
					{
						note: "meeting",
						referrerName: "",
						erased: ["referrerName"],
					},
				]);

				handle.db.run("DELETE FROM events WHERE aggregate_id = ?", "a");
				const fromSnapshot = Result.getOrThrow(repo.load("a"));

				expect(fromSnapshot.version).toBe(2);
				expect(fromSnapshot.state.name).toBe("");
				expect(fromSnapshot.state.email).toBe("erased@invalid.example");
				const refusal = repo.save(
					"a",
					2,
					[{ _tag: "EmailChanged", id: "a", email: "no@example.com" }],
					metadata,
				);

				expect(Result.isFailure(refusal) && refusal.failure._tag).toBe(
					"SubjectForgotten",
				);
				const other = Result.getOrThrow(repo.load("b"));

				expect(other.state.name).toBe("Bob");
				expect(other.state.referrerName).toBe("");
				handle.db.run("DELETE FROM snapshots WHERE aggregate_id = ?", "a");
				expect(Result.getOrThrow(repo.load("a")).state.name).toBe("");
				expect(
					handle.db.get(
						"SELECT payload FROM snapshots WHERE aggregate_id = ?",
						"a",
					),
				).toBeFalsy();
				handle.db.run("DELETE FROM snapshots WHERE aggregate_id = ?", "b");
				const raw = handle.db.get(
					"SELECT payload FROM events WHERE aggregate_id = ?",
					"b",
				) as { payload: string };

				const tampered = JSON.parse(raw.payload);

				tampered.email = tampered.name;
				handle.db.run(
					"UPDATE events SET payload = ? WHERE aggregate_id = ?",
					JSON.stringify(tampered),
					"b",
				);
				const failed = repo.load("b");

				expect(Result.isFailure(failed) && failed.failure._tag).toBe(
					"SerializationError",
				);
				Result.getOrThrow(
					repo.save(
						"c",
						0,
						[
							registered("c", "Carol", "carol@example.com"),
							{ _tag: "EmailChanged", id: "c", email: "other@example.com" },
						],
						metadata,
					),
				);
				Result.getOrThrow(
					repo.save(
						"d",
						0,
						[registered("d", "Dave", "dave@example.com")],
						metadata,
					),
				);
				const first = JSON.parse(
					(
						handle.db.get(
							"SELECT payload FROM events WHERE aggregate_id = ? AND version = 1",
							"c",
						) as { payload: string }
					).payload,
				);

				const second = JSON.parse(
					(
						handle.db.get(
							"SELECT payload FROM events WHERE aggregate_id = ? AND version = 2",
							"c",
						) as { payload: string }
					).payload,
				);

				const fourth = JSON.parse(
					(
						handle.db.get(
							"SELECT payload FROM events WHERE aggregate_id = ?",
							"d",
						) as { payload: string }
					).payload,
				);

				second.email = first.email;
				fourth.name = first.name;
				handle.db.run(
					"UPDATE events SET payload = ? WHERE aggregate_id = ? AND version = 2",
					JSON.stringify(second),
					"c",
				);
				handle.db.run(
					"UPDATE events SET payload = ? WHERE aggregate_id = ?",
					JSON.stringify(fourth),
					"d",
				);

				for (const id of ["c", "d"]) {
					const result = repo.load(id);

					expect(Result.isFailure(result) && result.failure._tag).toBe(
						"SerializationError",
					);
				}

				let opens = 0;
				const countingLayer = Layer.provideMerge(
					Layer.effect(
						SyncSubjectKeys,
						Effect.map(Effect.service(SyncSubjectKeys), (inner) => ({
							keyFor: inner.keyFor,
							open: (keyId: string, version: number) => {
								opens++;

								return inner.open(keyId, version);
							},
						})),
					),
					layer,
				);

				const counted = yield* makeSQLiteRepository({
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
				}).pipe(Effect.provide(countingLayer));

				Result.getOrThrow(
					counted.save(
						"e",
						0,
						[registered("e", "Erin", "erin@example.com")],
						metadata,
					),
				);
				Result.getOrThrow(counted.load("e"));
				Result.getOrThrow(
					counted.save(
						"e",
						1,
						[{ _tag: "EmailChanged", id: "e", email: "erin+2@example.com" }],
						metadata,
					),
				);
				opens = 0;

				const reread = Result.getOrThrow(counted.load("e"));

				expect(opens).toBe(1);
				expect(reread.version).toBe(2);
				expect(reread.state.name).toBe("Erin");
				expect(reread.state.email).toBe("erin+2@example.com");
			}).pipe(Effect.provide(layer)),
		);
		handle.close();
	});
}
