import { expect, it } from "bun:test";
import { CommandBus, decideWorkflow, on } from "@lemol/framework/core";
import {
	SQLiteEventStoreReader,
	SqliteDatabase,
	makeEventsTableSql,
	makeSnapshotsTableSql,
	makeSqliteTombstonesTableSql,
	makeSQLiteRepository,
} from "@lemol/framework/eventstore-sqlite";
import { makeCommandBusLayer } from "@lemol/framework/monolith-sqlite";
import { SubjectKeys, encrypted } from "@lemol/framework/privacy";
import {
	installSqliteSubjectKeys,
	layerSqliteSubjectKeys,
} from "@lemol/framework/privacy-sqlite";
import { Context, Effect, Layer, Result, Schema } from "effect";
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
							Effect.fail({
								_tag: "StorageError" as const,
								message: "refuse",
								cause: undefined,
							}),
					],
				}).pipe(Layer.provide(Layer.succeed(Repo, repo)));

				const dispatch = yield* Effect.result(
					Effect.flatMap(Bus, (bus) =>
						bus.dispatch({ _tag: "Register", id: "dispatch" }),
					).pipe(Effect.provide(busLayer)),
				);

				expect(Result.isFailure(dispatch)).toBe(true);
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
				expect(
					JSON.stringify(
						handle.db.all(
							"SELECT payload FROM events UNION ALL SELECT payload FROM snapshots",
						),
					),
				).not.toContain("Alice");
				const seen: string[] = [];
				const projection = on(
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

				const context = yield* Effect.context<SubjectKeys>();

				Effect.runSync(Effect.provide(projection.apply(stored[0]!), context));
				expect(seen).toEqual(["Alice"]);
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
				const referrals = on(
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
					JSON.stringify(
						handle.db.get(
							"SELECT payload FROM snapshots WHERE aggregate_id = ?",
							"a",
						),
					),
				).not.toContain("Alice");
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
			}).pipe(Effect.provide(layer)),
		);
		handle.close();
	});
}
