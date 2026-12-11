import { afterAll, describe, expect, it } from "bun:test";
import {
	type AggregateModel,
	type AnyRepository,
	CommandBus,
	decideWorkflow,
	defineProjection,
	on,
	onSync,
	personal,
	PolicyViolation,
	PrivacySettings,
	type Projection,
	SpanAttributes,
	Spans,
} from "@lemol/framework/core";
import {
	type AsyncSQLiteRepository,
	type SQLiteRepository,
	SqliteAsyncDatabase,
	SqliteDatabase,
	makeAsyncSQLiteRepository,
	makeEventsTableSql,
	makeProjectionCheckpointsTableSql,
	makeProjectionVersionsTableSql,
	makeSqliteTombstonesTableSql,
	makeSQLiteRepository,
} from "@lemol/framework/eventstore-sqlite";
import {
	makeBatchCommandBusLayer,
	makeCommandBusLayer,
} from "@lemol/framework/monolith-sqlite";
import {
	BatchSubjectKeys,
	SubjectKeys,
	SyncKeptValues,
	SyncSubjectKeys,
	gdpr,
	keptApart,
	layerPrivacy,
} from "@lemol/framework/privacy";
import {
	installSqliteAsyncKeptValues,
	installSqliteAsyncSubjectKeys,
	installSqliteKeptValues,
	installSqliteSubjectKeys,
	layerSqliteAsyncKeptValues,
	layerSqliteAsyncSubjectKeys,
	layerSqliteKeptValues,
	layerSqliteSubjectKeys,
} from "@lemol/framework/privacy-sqlite";
import {
	layerSqliteProjector,
	makeSqliteBatchProjector,
	makeSqliteProjector,
} from "@lemol/framework/utils-sqlite";
import {
	Cause,
	Context,
	Effect,
	Exit,
	Layer,
	Option,
	Result,
	Schema,
} from "effect";
import { metadata } from "../support/customer";
import { eventually } from "../support/eventually";
import { asyncSqliteDrivers, closeD1, sqliteDrivers } from "../support/sqlite";
import { wrapLayer } from "../support/subject-keys-suite";
import { makeTelemetry } from "../support/telemetry";

afterAll(closeD1);

const MemberJoined = Schema.TaggedStruct("MemberJoined", {
	id: Schema.String,
	email: personal(Schema.String, { category: "contact", erased: "" }),
});

/** A source whose one declared field reads as text sealed or not. */
const memberSource = {
	aggregateType: "Member",
	events: Schema.toCodecJson(MemberJoined),
	schemaVersion: 1,
	subject: "id",
} as const;

const members = {
	...memberSource,
	evolve: (count: number) => count + 1,
	initial: () => 0,
	tableName: "events",
};

const schema = [
	makeEventsTableSql(),
	makeSqliteTombstonesTableSql(),
	makeProjectionCheckpointsTableSql(),
	makeProjectionVersionsTableSql(),
];

const id = "mem-1";
const email = "ada@example.org";

const JoinMember = Schema.TaggedStruct("JoinMember", {
	id: Schema.String,
	email: Schema.String,
});

type Member = typeof MemberJoined.Type;

const memberModel = <Repo extends AnyRepository<string, number, Member>>(
	repositoryService: Context.Service<Repo, Repo>,
): AggregateModel<
	string,
	number,
	Member,
	never,
	typeof JoinMember.Type,
	Repo
> => ({
	commands: JoinMember,
	events: memberSource.events,
	evolve: (count) => count + 1,
	decide: (_state, command) =>
		Result.succeed([
			{ _tag: "MemberJoined", id: command.id, email: command.email },
		]),
	repositoryService,
});

const SyncMembers = Context.Service<SQLiteRepository<string, number, Member>>(
	"test/privacy-sqlite/consumers/SyncMembers",
);

const AsyncMembers = Context.Service<
	AsyncSQLiteRepository<string, number, Member>
>("test/privacy-sqlite/consumers/AsyncMembers");

const Bus = CommandBus<typeof JoinMember.Type>();

/** A projection that keeps the emails it is given, as it is given them. */
const recording = (read: typeof on | typeof onSync) => {
	const seen: Array<string> = [];

	return {
		seen,
		projection: defineProjection({
			name: "seen_members",
			on: [
				read(memberSource, {
					MemberJoined: (event) =>
						Effect.sync(() => {
							seen.push(event.email);
						}),
				}),
			],
			forget: "nothing to do",
		}),
	};
};

/** The `aggregate.id` of every load and append span. */
const repositoryIds = (telemetry: ReturnType<typeof makeTelemetry>) => [
	...telemetry
		.named(Spans.load)
		.map((span) => span.attributes.get(SpanAttributes.aggregateId)),
	...telemetry
		.named(Spans.append)
		.map((span) => span.attributes.get(SpanAttributes.aggregateId)),
];

/** Fails on every member, with the member's id and email in its message. */
const failing = defineProjection({
	name: "failing_members",
	on: [
		on(memberSource, {
			MemberJoined: (event) =>
				Effect.sync(() => {
					throw new Error(`cannot project ${event.id} ${event.email}`);
				}),
		}),
	],
	forget: "nothing to do",
});

const bare = {
	...failing,
	name: "no_forget",
	forget: undefined,
} as unknown as Projection<never, never, "sync">;

/** The settings in force now, under a preset; none without one. */
const inForce = Effect.map(Effect.serviceOption(PrivacySettings), (settings) =>
	Option.isSome(settings) ? settings.value.describe() : [],
);

const defectOf = (exit: Exit.Exit<unknown, unknown>): unknown =>
	Exit.isFailure(exit) ? Cause.squash(exit.cause) : undefined;

const failureLines = (telemetry: ReturnType<typeof makeTelemetry>) =>
	telemetry.logs.filter((log) =>
		log.message.includes("Projection failing_members failed"),
	);

describe.each([...sqliteDrivers])(
	"consumers under layerPrivacy on synchronous SQLite through %s",
	(_name, open) => {
		const setup = async () => {
			const handle = open();
			const db = Layer.succeed(SqliteDatabase, handle.db);

			for (const statement of schema) {
				handle.db.exec(statement);
			}

			await Effect.runPromise(
				installSqliteSubjectKeys().pipe(Effect.provide(db)),
			);

			const keys = layerSqliteSubjectKeys().pipe(
				Layer.provideMerge(Layer.merge(db, wrapLayer)),
			);

			const under = layerPrivacy(gdpr()).pipe(Layer.provideMerge(keys));

			const save = Effect.flatMap(makeSQLiteRepository(members), (repository) =>
				Effect.sync(() =>
					Result.getOrThrow(
						repository.save(
							id,
							0,
							[{ _tag: "MemberJoined", id, email }],
							metadata,
						),
					),
				),
			);

			/** Runs the failing projector until it has logged a failure. */
			const fail = (options: {
				readonly failureText?: "full" | "safe" | undefined;
				readonly failureTextReason?: string | undefined;
			}) => {
				const telemetry = makeTelemetry();

				return {
					telemetry,
					program: Effect.scoped(
						Effect.gen(function* () {
							const projector = yield* makeSqliteProjector(failing);

							yield* Effect.forkScoped(
								projector.run({ pollInterval: "5 millis", ...options }),
							);

							yield* eventually(
								Effect.sync(() => failureLines(telemetry)),
								(lines) => lines.length > 0,
							);

							return {
								lines: failureLines(telemetry),
								described: yield* inForce,
							};
						}),
					).pipe(Effect.provide(telemetry.layer)),
				};
			};

			return { handle, keys, under, save, fail };
		};

		it("under gdpr(), a projector reads a declared value as written, through the preset's synchronous face, and the events table holds none of it", async () => {
			const { handle, under, save } = await setup();

			try {
				const { seen, projection } = recording(onSync);

				await Effect.runPromise(
					Effect.andThen(
						save,
						Effect.scoped(
							Effect.flatMap(
								makeSqliteProjector(projection),
								(projector) => projector.catchUp,
							),
						),
					).pipe(Effect.provide(under)),
				);

				expect(seen).toEqual([email]);

				const payloads = (
					handle.db.all(
						"SELECT payload FROM events WHERE aggregate_type = 'Member'",
					) as ReadonlyArray<{ readonly payload: string }>
				).map((row) => row.payload);

				expect(payloads.length).toBe(1);
				expect(payloads[0]).not.toContain(email);
			} finally {
				handle.close();
			}
		});

		it("under gdpr(), a projector built before a repository that keeps its values apart reads the value as written, through the synchronous face", async () => {
			const { handle, keys } = await setup();
			const db = Layer.succeed(SqliteDatabase, handle.db);

			try {
				await Effect.runPromise(
					installSqliteKeptValues().pipe(Effect.provide(db)),
				);

				const under = Layer.merge(
					layerPrivacy(gdpr()).pipe(Layer.provideMerge(keys)),
					layerSqliteKeptValues().pipe(Layer.provide(db)),
				);

				const { seen, projection } = recording(onSync);

				await Effect.runPromise(
					Effect.scoped(
						Effect.gen(function* () {
							// Built first: no repository has told the preset its form.
							const projector = yield* makeSqliteProjector(projection);
							const repository = yield* makeSQLiteRepository({
								...members,
								protect: keptApart(),
							});

							Result.getOrThrow(
								repository.save(
									id,
									0,
									[{ _tag: "MemberJoined", id, email }],
									metadata,
								),
							);

							yield* projector.catchUp;
						}),
					).pipe(Effect.provide(under)),
				);

				const payloads = (
					handle.db.all(
						"SELECT payload FROM events WHERE aggregate_type = 'Member'",
					) as ReadonlyArray<{ readonly payload: string }>
				).map((row) => row.payload);

				expect(payloads[0]).toContain("pv1.KEPT.");
				expect(seen).toEqual([email]);
			} finally {
				handle.close();
			}
		});

		/** Saves one member per id through a repository that keeps its values apart. */
		const saveKeptApart = (ids: ReadonlyArray<string>) =>
			Effect.flatMap(
				makeSQLiteRepository({ ...members, protect: keptApart() }),
				(repository) =>
					Effect.forEach(ids, (each) =>
						Effect.sync(() =>
							Result.getOrThrow(
								repository.save(
									each,
									0,
									[{ _tag: "MemberJoined", id: each, email }],
									metadata,
								),
							),
						),
					),
			);

		it("under gdpr(), a projector reads a page of values kept apart with one lookup of the values table", async () => {
			const { handle, keys } = await setup();
			const db = Layer.succeed(SqliteDatabase, handle.db);
			const lookups: Array<number> = [];

			try {
				await Effect.runPromise(
					installSqliteKeptValues().pipe(Effect.provide(db)),
				);

				// The values table, counting each lookup and how many it asks for.
				const counted = Layer.effect(
					SyncKeptValues,
					Effect.map(Effect.service(SyncKeptValues), (values) => ({
						...values,
						read: (owners: ReadonlyArray<string>) => {
							lookups.push(owners.length);

							return values.read(owners);
						},
					})),
				).pipe(Layer.provide(layerSqliteKeptValues().pipe(Layer.provide(db))));

				const under = Layer.merge(
					layerPrivacy(gdpr()).pipe(Layer.provideMerge(keys)),
					counted,
				);

				const { seen, projection } = recording(onSync);
				const ids = Array.from({ length: 40 }, (_, index) => `mem-${index}`);

				await Effect.runPromise(
					Effect.scoped(
						Effect.gen(function* () {
							const projector = yield* makeSqliteProjector(projection);

							yield* saveKeptApart(ids);
							lookups.length = 0;
							yield* projector.catchUp;
						}),
					).pipe(Effect.provide(under)),
				);

				expect(seen).toEqual(ids.map(() => email));
				expect(lookups).toEqual([ids.length]);
			} finally {
				handle.close();
			}
		});

		it("under gdpr() given no SyncSubjectKeys, a projector is built, and reads a repository that keeps its values apart", async () => {
			const { handle, keys } = await setup();
			const db = Layer.succeed(SqliteDatabase, handle.db);

			try {
				await Effect.runPromise(
					installSqliteKeptValues().pipe(Effect.provide(db)),
				);

				// SubjectKeys alone: the synchronous face cannot open encrypted.
				const subjectKeysOnly = Layer.effectContext(
					Effect.map(
						Effect.context<SubjectKeys | SyncSubjectKeys | BatchSubjectKeys>(),
						Context.omit(SyncSubjectKeys, BatchSubjectKeys),
					),
				).pipe(Layer.provide(keys));

				const under = Layer.mergeAll(
					layerPrivacy(gdpr()).pipe(Layer.provide(subjectKeysOnly)),
					layerSqliteKeptValues().pipe(Layer.provide(db)),
					db,
				);

				const { seen, projection } = recording(onSync);

				await Effect.runPromise(
					Effect.scoped(
						Effect.gen(function* () {
							// Built first: what the repository writes is not known yet.
							const projector = yield* makeSqliteProjector(projection);

							yield* saveKeptApart([id]);
							yield* projector.catchUp;
						}),
						// The types ask for every key service a store might read;
						// the layer under test is given SubjectKeys alone.
					).pipe(Effect.provide(under)) as Effect.Effect<void, unknown>,
				);

				expect(seen).toEqual([email]);
			} finally {
				handle.close();
			}
		});

		it("under gdpr(), a command bus's dispatch spans carry no raw id", async () => {
			const { handle, under } = await setup();
			const telemetry = makeTelemetry();

			try {
				const app = makeCommandBusLayer<
					typeof JoinMember.Type,
					never,
					SQLiteRepository<string, number, Member>
				>({
					workflows: {
						JoinMember: decideWorkflow(
							memberModel(SyncMembers),
							JoinMember,
							(command) => command.id,
						),
					},
				}).pipe(
					Layer.provideMerge(
						Layer.effect(SyncMembers, makeSQLiteRepository(members)),
					),
				);

				await Effect.runPromise(
					Effect.flatMap(Effect.service(Bus), (bus) =>
						bus.dispatch({ _tag: "JoinMember", id, email }),
					).pipe(
						Effect.provide(app),
						Effect.provide(under),
						Effect.provide(telemetry.layer),
					),
				);

				const ids = repositoryIds(telemetry);

				expect(ids.length).toBeGreaterThan(0);

				for (const each of ids) {
					expect(typeof each).toBe("string");
					expect(each).not.toBe(id);
				}
			} finally {
				handle.close();
			}
		});

		it("under gdpr() and nothing else, a failed projection's error holds no value", async () => {
			const { handle, under, save, fail } = await setup();

			try {
				const { program, telemetry } = fail({});
				const { lines } = await Effect.runPromise(
					Effect.andThen(save, program).pipe(Effect.provide(under)),
				);

				expect(lines[0]?.message).toBe(
					"Projection failing_members failed: StorageError: Error",
				);

				for (const log of telemetry.logs) {
					expect(log.message).not.toContain(email);
					expect(log.cause).not.toContain(email);
					expect(log.message).not.toContain(id);
				}
			} finally {
				handle.close();
			}
		});

		it("with no layerPrivacy, the error is the full text, as before", async () => {
			const { handle, keys, save, fail } = await setup();

			try {
				const { program, telemetry } = fail({});

				await Effect.runPromise(
					Effect.andThen(save, program).pipe(Effect.provide(keys)),
				);

				expect(
					telemetry.logs.some((log) =>
						log.cause.includes(`cannot project ${id}`),
					),
				).toBe(true);
			} finally {
				handle.close();
			}
		});

		it("under gdpr(), a projector of a projection with no forget hook over a declared source is refused when it is built", async () => {
			const { handle, under, keys } = await setup();

			try {
				const refused = await Effect.runPromise(
					makeSqliteProjector(bare).pipe(Effect.exit, Effect.provide(under)),
				);

				expect(defectOf(refused)).toBeInstanceOf(PolicyViolation);
				expect((defectOf(refused) as PolicyViolation).findings).toMatchObject([
					{
						rule: "forget.hook",
						source: "Member",
						schema: "projection",
						path: "no_forget",
						clause: "GDPR Art. 17(1)",
					},
				]);

				const built = await Effect.runPromise(
					makeSqliteProjector(bare).pipe(Effect.exit, Effect.provide(keys)),
				);

				expect(Exit.isSuccess(built)).toBe(true);
			} finally {
				handle.close();
			}
		});

		it("under gdpr(), full failure text without a reason fails the projector's layer at start; with one it is kept and listed as an override", async () => {
			const { handle, under, save, fail } = await setup();

			try {
				const refused = await Effect.runPromise(
					Effect.scoped(
						Layer.build(
							layerSqliteProjector(failing, {
								failureText: "full",
								pollInterval: "5 millis",
							}),
						),
					).pipe(Effect.exit, Effect.provide(under)),
				);

				expect(defectOf(refused)).toBeInstanceOf(PolicyViolation);
				expect((defectOf(refused) as PolicyViolation).findings).toMatchObject([
					{
						rule: "failure-text",
						source: "failing_members",
						path: "failureText",
						clause: "GDPR Art. 5(1)(f)",
					},
				]);

				const reason = "the error tracker is inside the processing agreement";
				const { program, telemetry } = fail({
					failureText: "full",
					failureTextReason: reason,
				});

				const { described } = await Effect.runPromise(
					Effect.andThen(save, program).pipe(Effect.provide(under)),
				);

				expect(
					telemetry.logs.some((log) =>
						log.cause.includes(`cannot project ${id}`),
					),
				).toBe(true);
				expect(
					described.filter((entry) => entry.from === "override"),
				).toMatchObject([
					{
						setting: "failure-text",
						value: "full",
						place: "failing_members",
						reason,
					},
				]);
			} finally {
				handle.close();
			}
		});
	},
);

describe.each([...asyncSqliteDrivers])(
	"batch projectors under layerPrivacy on asynchronous SQLite through %s",
	(_name, open) => {
		it("under gdpr(), a batch projector reads a declared value as written; one with no forget hook is refused when it is built; the batch bus spans no raw id", async () => {
			const handle = await open();
			const db = Layer.succeed(SqliteAsyncDatabase, handle.db);

			for (const statement of schema) {
				await handle.db.exec(statement);
			}

			await Effect.runPromise(
				installSqliteAsyncSubjectKeys().pipe(Effect.provide(db)),
			);

			const under = layerPrivacy(gdpr()).pipe(
				Layer.provideMerge(
					layerSqliteAsyncSubjectKeys().pipe(
						Layer.provideMerge(Layer.merge(db, wrapLayer)),
					),
				),
			);

			const { seen, projection } = recording(on);
			const telemetry = makeTelemetry();

			const app = makeBatchCommandBusLayer<
				typeof JoinMember.Type,
				never,
				AsyncSQLiteRepository<string, number, Member>
			>({
				workflows: {
					JoinMember: decideWorkflow(
						memberModel(AsyncMembers),
						JoinMember,
						(command) => command.id,
					),
				},
			}).pipe(
				Layer.provideMerge(
					Layer.effect(AsyncMembers, makeAsyncSQLiteRepository(members)),
				),
			);

			const out = await Effect.runPromise(
				Effect.gen(function* () {
					yield* Effect.flatMap(Effect.service(Bus), (bus) =>
						bus.dispatch({ _tag: "JoinMember", id, email }),
					).pipe(Effect.provide(app), Effect.provide(telemetry.layer));

					yield* Effect.scoped(
						Effect.flatMap(
							makeSqliteBatchProjector(projection),
							(projector) => projector.catchUp,
						),
					);

					return yield* Effect.scoped(makeSqliteBatchProjector(bare)).pipe(
						Effect.exit,
					);
				}).pipe(Effect.provide(under)),
			);

			expect(seen).toEqual([email]);

			const ids = repositoryIds(telemetry);

			expect(ids.length).toBeGreaterThan(0);

			for (const each of ids) {
				expect(typeof each).toBe("string");
				expect(each).not.toBe(id);
			}

			expect(defectOf(out)).toBeInstanceOf(PolicyViolation);
			expect((defectOf(out) as PolicyViolation).findings).toMatchObject([
				{
					rule: "forget.hook",
					source: "Member",
					schema: "projection",
					path: "no_forget",
				},
			]);

			await handle.close();
		});

		it("under gdpr(), a batch projector built before a repository that keeps its values apart reads the value as written", async () => {
			const handle = await open();
			const db = Layer.succeed(SqliteAsyncDatabase, handle.db);

			for (const statement of schema) {
				await handle.db.exec(statement);
			}

			await Effect.runPromise(
				Effect.andThen(
					installSqliteAsyncSubjectKeys(),
					installSqliteAsyncKeptValues(),
				).pipe(Effect.provide(db)),
			);

			const under = Layer.merge(
				layerPrivacy(gdpr()).pipe(
					Layer.provideMerge(
						layerSqliteAsyncSubjectKeys().pipe(
							Layer.provideMerge(Layer.merge(db, wrapLayer)),
						),
					),
				),
				layerSqliteAsyncKeptValues().pipe(Layer.provide(db)),
			);

			const { seen, projection } = recording(on);

			await Effect.runPromise(
				Effect.scoped(
					Effect.gen(function* () {
						const projector = yield* makeSqliteBatchProjector(projection);
						const repository = yield* makeAsyncSQLiteRepository({
							...members,
							protect: keptApart(),
						});

						yield* repository.save(
							id,
							0,
							[{ _tag: "MemberJoined", id, email }],
							metadata,
						);

						yield* projector.catchUp;
					}),
				).pipe(Effect.provide(under)),
			);

			const rows = (await handle.db.all(
				"SELECT payload FROM events WHERE aggregate_type = 'Member'",
			)) as ReadonlyArray<{ readonly payload: string }>;

			expect(rows[0]!.payload).toContain("pv1.KEPT.");
			expect(seen).toEqual([email]);

			await handle.close();
		});

		it("under gdpr() and nothing else, a failed projection's error holds no value; full text without a reason fails when it starts", async () => {
			const handle = await open();
			const db = Layer.succeed(SqliteAsyncDatabase, handle.db);

			for (const statement of schema) {
				await handle.db.exec(statement);
			}

			await Effect.runPromise(
				installSqliteAsyncSubjectKeys().pipe(Effect.provide(db)),
			);

			const under = layerPrivacy(gdpr()).pipe(
				Layer.provideMerge(
					layerSqliteAsyncSubjectKeys().pipe(
						Layer.provideMerge(Layer.merge(db, wrapLayer)),
					),
				),
			);

			const telemetry = makeTelemetry();

			const out = await Effect.runPromise(
				Effect.gen(function* () {
					const repository = yield* makeAsyncSQLiteRepository(members);

					yield* repository.save(
						id,
						0,
						[{ _tag: "MemberJoined", id, email }],
						metadata,
					);

					const lines = yield* Effect.scoped(
						Effect.gen(function* () {
							const projector = yield* makeSqliteBatchProjector(failing);

							yield* Effect.forkScoped(
								projector.run({ pollInterval: "5 millis" }),
							);

							return yield* eventually(
								Effect.sync(() => failureLines(telemetry)),
								(found) => found.length > 0,
							);
						}),
					).pipe(Effect.provide(telemetry.layer));

					const refused = yield* Effect.scoped(
						Effect.flatMap(
							makeSqliteBatchProjector(failing, { name: "loud" }),
							(projector) =>
								projector.run({
									pollInterval: "5 millis",
									failureText: "full",
								}),
						),
					).pipe(Effect.exit);

					return { lines, refused };
				}).pipe(Effect.provide(under)),
			);

			expect(out.lines[0]?.message).toBe(
				"Projection failing_members failed: Error",
			);

			for (const log of telemetry.logs) {
				expect(log.message).not.toContain(email);
				expect(log.cause).not.toContain(email);
			}

			expect(defectOf(out.refused)).toBeInstanceOf(PolicyViolation);
			expect((defectOf(out.refused) as PolicyViolation).findings).toMatchObject(
				[{ rule: "failure-text", source: "loud" }],
			);

			await handle.close();
		});
	},
);
