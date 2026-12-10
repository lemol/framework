import { afterAll, describe, expect, it } from "bun:test";
import {
	defineProjection,
	on,
	personal,
	PolicyViolation,
	type Projection,
} from "@lemol/framework/core";
import {
	SqliteAsyncDatabase,
	SqliteDatabase,
	makeAsyncSQLiteRepository,
	makeEventsTableSql,
	makeProjectionCheckpointsTableSql,
	makeProjectionVersionsTableSql,
	makeSqliteTombstonesTableSql,
	makeSQLiteRepository,
} from "@lemol/framework/eventstore-sqlite";
import { describePrivacy, gdpr, layerPrivacy } from "@lemol/framework/privacy";
import {
	installSqliteAsyncSubjectKeys,
	installSqliteSubjectKeys,
	layerSqliteAsyncSubjectKeys,
	layerSqliteSubjectKeys,
} from "@lemol/framework/privacy-sqlite";
import {
	layerSqliteProjector,
	makeSqliteBatchProjector,
	makeSqliteProjector,
} from "@lemol/framework/utils-sqlite";
import { Cause, Effect, Exit, Layer, Result, Schema } from "effect";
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

							return failureLines(telemetry);
						}),
					).pipe(Effect.provide(telemetry.layer)),
				};
			};

			return { handle, keys, under, save, fail };
		};

		it("under gdpr() and nothing else, a failed projection's error holds no value", async () => {
			const { handle, under, save, fail } = await setup();

			try {
				const { program, telemetry } = fail({});
				const lines = await Effect.runPromise(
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

				const described = await Effect.runPromise(
					Effect.andThen(Effect.andThen(save, program), describePrivacy()).pipe(
						Effect.provide(under),
					),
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
