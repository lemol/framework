import { afterAll, describe, expect, it } from "bun:test";
import {
	type AggregateModel,
	decideWorkflow,
	defineProjection,
	isProcessingRestricted,
	isSubjectForgotten,
	on,
	onSync,
} from "@lemol/framework/core";
import {
	type AsyncSQLiteRepository,
	type SQLiteRepository,
	SqliteAsyncDatabase,
	SqliteDatabase,
	makeAsyncSQLiteRepository,
	makeEventSubjectsTableSql,
	makeEventTagsTableSql,
	makeEventsTableSql,
	makeProjectionCheckpointsTableSql,
	makeProjectionVersionsTableSql,
	makeSQLiteRepository,
	makeSnapshotsTableSql,
	makeSqliteTombstonesTableSql,
} from "@lemol/framework/eventstore-sqlite";
import {
	CommandBus,
	makeBatchCommandBusLayer,
	makeCommandBusLayer,
} from "@lemol/framework/monolith-sqlite";
import {
	type BatchSubjectKeys,
	type SubjectKeys,
	type SyncSubjectKeys,
	encrypted,
} from "@lemol/framework/privacy";
import {
	installSqliteAsyncErasure,
	installSqliteAsyncSubjectKeys,
	installSqliteErasure,
	installSqliteSubjectKeys,
	layerSqliteAsyncSubjectKeys,
	layerSqliteSubjectKeys,
	makeSqliteAsyncErasure,
	makeSqliteAsyncSubjectIndex,
	makeSqliteErasure,
	makeSqliteSubjectIndex,
} from "@lemol/framework/privacy-sqlite";
import {
	execute,
	makeSqliteBatchProjector,
	makeSqliteProjector,
	query,
} from "@lemol/framework/utils-sqlite";
import { Context, Effect, Layer, Result, Schema } from "effect";
import {
	type Customer,
	type CustomerEvent,
	CustomerState,
	customerSource,
	evolveCustomer,
	initialCustomer,
	registered,
} from "../support/customer";
import { asyncSqliteDrivers, closeD1, sqliteDrivers } from "../support/sqlite";
import { wrapLayer } from "../support/subject-keys-suite";

afterAll(closeD1);

const RegisterCustomer = Schema.TaggedStruct("RegisterCustomer", {
	id: Schema.String,
	name: Schema.String,
	email: Schema.String,
});

const SendOffer = Schema.TaggedStruct("SendOffer", {
	id: Schema.String,
	email: Schema.String,
});

const CorrectEmail = Schema.TaggedStruct("CorrectEmail", {
	id: Schema.String,
	email: Schema.String,
});

const CustomerCommand = Schema.Union([
	RegisterCustomer,
	SendOffer,
	CorrectEmail,
]);

type CustomerCommand = Schema.Schema.Type<typeof CustomerCommand>;

type CustomerError =
	| { readonly _tag: "AlreadyRegistered"; readonly id: string }
	| { readonly _tag: "NotFound"; readonly id: string };

const decideCustomer = (
	state: Customer,
	command: CustomerCommand,
): Result.Result<ReadonlyArray<CustomerEvent>, CustomerError> => {
	if (command._tag === "RegisterCustomer") {
		return state.active
			? Result.fail({ _tag: "AlreadyRegistered", id: state.id })
			: Result.succeed([registered(command.id, command.name, command.email)]);
	}

	return state.active
		? Result.succeed([
				{ _tag: "EmailChanged", id: command.id, email: command.email },
			])
		: Result.fail({ _tag: "NotFound", id: state.id });
};

const protectedCustomer = { ...customerSource, protect: encrypted() } as const;

const customerConfig = {
	...protectedCustomer,
	tableName: "events",
	evolve: evolveCustomer,
	initial: initialCustomer,
	snapshots: {
		tableName: "snapshots",
		codec: CustomerState,
		schemaVersion: 1,
		every: 2,
	},
} as const;

const snapshots = [{ aggregateType: "Customer", table: "snapshots" }] as const;

const schema = [
	makeEventsTableSql("events"),
	makeEventTagsTableSql("events"),
	makeEventSubjectsTableSql("events"),
	makeSnapshotsTableSql("snapshots"),
	makeSqliteTombstonesTableSql("events"),
	makeProjectionCheckpointsTableSql(),
	makeProjectionVersionsTableSql(),
	"CREATE TABLE directory (id TEXT PRIMARY KEY, email TEXT NOT NULL, restricted INTEGER NOT NULL DEFAULT 0)",
];

const SyncRepo = Context.Service<
	SQLiteRepository<string, Customer, CustomerEvent>
>("test/restriction/SyncRepo");

const AsyncRepo = Context.Service<
	AsyncSQLiteRepository<string, Customer, CustomerEvent>
>("test/restriction/AsyncRepo");

const Bus = CommandBus<CustomerCommand, CustomerError>();

const syncModel: AggregateModel<
	string,
	Customer,
	CustomerEvent,
	CustomerError,
	CustomerCommand,
	SQLiteRepository<string, Customer, CustomerEvent>
> = {
	commands: CustomerCommand,
	events: protectedCustomer.events,
	evolve: evolveCustomer,
	decide: decideCustomer,
	repositoryService: SyncRepo,
};

const asyncModel: AggregateModel<
	string,
	Customer,
	CustomerEvent,
	CustomerError,
	CustomerCommand,
	AsyncSQLiteRepository<string, Customer, CustomerEvent>
> = {
	commands: CustomerCommand,
	events: protectedCustomer.events,
	evolve: evolveCustomer,
	decide: decideCustomer,
	repositoryService: AsyncRepo,
};

const syncDirectory = defineProjection({
	name: "directory",
	on: [
		onSync(protectedCustomer, {
			CustomerRegistered: (event) =>
				execute(
					"INSERT INTO directory (id, email, restricted) VALUES (?, ?, 0)",
					event.id,
					event.email,
				),
			EmailChanged: (event) =>
				execute(
					"UPDATE directory SET email = ? WHERE id = ?",
					event.email,
					event.id,
				),
		}),
	],
	forget: (subject) => execute("DELETE FROM directory WHERE id = ?", subject),
	restrict: (subject) =>
		execute("UPDATE directory SET restricted = 1 WHERE id = ?", subject),
	liftRestriction: (subject) =>
		execute("UPDATE directory SET restricted = 0 WHERE id = ?", subject),
	reset: execute("DELETE FROM directory"),
	export: (subject) =>
		query<{
			readonly id: string;
			readonly email: string;
			readonly restricted: number;
		}>("SELECT id, email, restricted FROM directory WHERE id = ?", subject),
});

const asyncDirectory = defineProjection({
	name: "directory",
	on: [
		on(protectedCustomer, {
			CustomerRegistered: (event) =>
				execute(
					"INSERT INTO directory (id, email, restricted) VALUES (?, ?, 0)",
					event.id,
					event.email,
				),
			EmailChanged: (event) =>
				execute(
					"UPDATE directory SET email = ? WHERE id = ?",
					event.email,
					event.id,
				),
		}),
	],
	forget: (subject) => execute("DELETE FROM directory WHERE id = ?", subject),
	restrict: (subject) =>
		execute("UPDATE directory SET restricted = 1 WHERE id = ?", subject),
	liftRestriction: (subject) =>
		execute("UPDATE directory SET restricted = 0 WHERE id = ?", subject),
	reset: execute("DELETE FROM directory"),
});

describe("subject restriction on synchronous SQLite", () => {
	for (const [name, open] of sqliteDrivers) {
		describe(`driver: ${name}`, () => {
			it("refuses restricted writes, allows configured commands, flags read models, rebuilds, exports and forgets", async () => {
				const handle = open();

				for (const statement of schema) handle.db.exec(statement);

				const dbLayer = Layer.succeed(SqliteDatabase, handle.db);

				const appLayer = makeCommandBusLayer<
					CustomerCommand,
					CustomerError,
					| SQLiteRepository<string, Customer, CustomerEvent>
					| SqliteDatabase
					| SubjectKeys
					| SyncSubjectKeys
				>({
					workflows: {
						RegisterCustomer: decideWorkflow(
							syncModel,
							RegisterCustomer,
							(c) => c.id,
						),
						SendOffer: decideWorkflow(syncModel, SendOffer, (c) => c.id),
						CorrectEmail: decideWorkflow(syncModel, CorrectEmail, (c) => c.id),
					},
					allowWhenRestricted: ["CorrectEmail"],
				}).pipe(
					Layer.provideMerge(
						Layer.effect(SyncRepo, makeSQLiteRepository(customerConfig)),
					),
					Layer.provideMerge(
						layerSqliteSubjectKeys().pipe(Layer.provideMerge(wrapLayer)),
					),
				);

				await Effect.runPromise(
					Effect.scoped(
						Effect.gen(function* () {
							yield* installSqliteSubjectKeys();
							yield* installSqliteErasure({ sources: [customerConfig] });

							yield* Effect.gen(function* () {
								const bus = yield* Effect.service(Bus);
								const db = yield* SqliteDatabase;
								const projector = yield* makeSqliteProjector(syncDirectory);

								const erasure = yield* makeSqliteErasure({
									sources: [customerConfig],
									snapshots,
								});

								const index = yield* makeSqliteSubjectIndex({
									sources: [customerConfig],
									projections: [syncDirectory],
								});

								yield* bus.dispatch({
									_tag: "RegisterCustomer",
									id: "cus-1",
									name: "Alice",
									email: "alice@example.com",
								});
								yield* bus.dispatch({
									_tag: "RegisterCustomer",
									id: "cus-2",
									name: "Bob",
									email: "bob@example.com",
								});

								yield* projector.catchUp;

								expect(yield* erasure.subjectStatus("cus-1")).toBe("active");

								const r1 = yield* erasure.restrict("cus-1", {
									reason: "accuracy contested",
									actor: "dpo-2",
								});

								const r2 = yield* erasure.restrict("cus-1", {
									reason: "duplicate",
									actor: "dpo-2",
								});

								expect(r1.appended).toBe(true);
								expect(r2.appended).toBe(false);
								expect(yield* erasure.subjectStatus("cus-1")).toBe(
									"restricted",
								);

								// Disallowed command fails with ProcessingRestricted.
								const refused = yield* Effect.result(
									bus.dispatch({
										_tag: "SendOffer",
										id: "cus-1",
										email: "alice+offer@example.com",
									}),
								);

								expect(Result.isFailure(refused)).toBe(true);

								if (Result.isFailure(refused)) {
									expect(isProcessingRestricted(refused.failure)).toBe(true);
								}

								// Allowed command runs; another subject's runs.
								yield* bus.dispatch({
									_tag: "CorrectEmail",
									id: "cus-1",
									email: "alice+fixed@example.com",
								});
								yield* bus.dispatch({
									_tag: "SendOffer",
									id: "cus-2",
									email: "bob+offer@example.com",
								});

								// Projector flags restricted, rebuild gives the same.
								yield* projector.catchUp;

								const readRow = () =>
									db.get(
										"SELECT id, email, restricted FROM directory WHERE id = ?",
										"cus-1",
									) as {
										readonly id: string;
										readonly email: string;
										readonly restricted: number;
									};

								expect(Number(readRow().restricted)).toBe(1);
								yield* projector.rebuild;
								expect(Number(readRow().restricted)).toBe(1);

								// exportSubject works on a restricted subject.
								const exported = yield* index.exportSubject("cus-1");

								expect(exported.events.length).toBe(2);

								// Lift restores dispatch and clears flag.
								const lifted = yield* erasure.liftRestriction("cus-1", {
									reason: "corrected",
									actor: "dpo-2",
								});

								expect(lifted.appended).toBe(true);
								expect(yield* erasure.subjectStatus("cus-1")).toBe("active");

								yield* projector.catchUp;
								expect(Number(readRow().restricted)).toBe(0);
								yield* projector.rebuild;
								expect(Number(readRow().restricted)).toBe(0);

								yield* bus.dispatch({
									_tag: "SendOffer",
									id: "cus-1",
									email: "alice+restored@example.com",
								});

								// Forget works on a restricted subject.
								yield* erasure.restrict("cus-1", {
									reason: "again",
									actor: "dpo-2",
								});

								const forgotten = yield* erasure.forget("cus-1", {
									reason: "erasure request",
									actor: "dpo-2",
								});

								expect(forgotten.appended).toBe(true);
								expect(yield* erasure.subjectStatus("cus-1")).toBe("forgotten");

								const restrictForgotten = yield* Effect.result(
									erasure.restrict("cus-1", { reason: "late", actor: "dpo" }),
								);

								expect(Result.isFailure(restrictForgotten)).toBe(true);

								if (Result.isFailure(restrictForgotten)) {
									expect(isSubjectForgotten(restrictForgotten.failure)).toBe(
										true,
									);
								}
							}).pipe(Effect.provide(appLayer));
						}).pipe(Effect.provide(dbLayer)),
					),
				);

				handle.close();
			});
		});
	}
});

describe("subject restriction on asynchronous SQLite and D1", () => {
	for (const [name, open] of asyncSqliteDrivers) {
		describe(`driver: ${name}`, () => {
			it("refuses restricted writes on three nodes, allows configured commands, flags read models, rebuilds, exports and forgets", async () => {
				const handle = await open();

				await handle.db.batch(schema.map((sql) => ({ sql })));

				const dbLayer = Layer.succeed(SqliteAsyncDatabase, handle.db);

				const makeNodeLayer = () =>
					makeBatchCommandBusLayer<
						CustomerCommand,
						CustomerError,
						| AsyncSQLiteRepository<string, Customer, CustomerEvent>
						| SqliteAsyncDatabase
						| SubjectKeys
						| BatchSubjectKeys
					>({
						workflows: {
							RegisterCustomer: decideWorkflow(
								asyncModel,
								RegisterCustomer,
								(c) => c.id,
							),
							SendOffer: decideWorkflow(asyncModel, SendOffer, (c) => c.id),
							CorrectEmail: decideWorkflow(
								asyncModel,
								CorrectEmail,
								(c) => c.id,
							),
						},
						allowWhenRestricted: ["CorrectEmail"],
					}).pipe(
						Layer.provideMerge(
							Layer.effect(
								AsyncRepo,
								makeAsyncSQLiteRepository(customerConfig),
							),
						),
						Layer.provideMerge(
							layerSqliteAsyncSubjectKeys().pipe(Layer.provideMerge(wrapLayer)),
						),
					);

				await Effect.runPromise(
					Effect.scoped(
						Effect.gen(function* () {
							yield* installSqliteAsyncSubjectKeys();
							yield* installSqliteAsyncErasure({ sources: [customerConfig] });

							const node1 = yield* Layer.build(makeNodeLayer());
							const node2 = yield* Layer.build(makeNodeLayer());
							const node3 = yield* Layer.build(makeNodeLayer());

							const bus1 = Context.get(node1, Bus);
							const bus2 = Context.get(node2, Bus);
							const bus3 = Context.get(node3, Bus);
							const db = yield* SqliteAsyncDatabase;

							yield* bus1.dispatch({
								_tag: "RegisterCustomer",
								id: "cus-1",
								name: "Alice",
								email: "alice@example.com",
							});
							yield* bus2.dispatch({
								_tag: "RegisterCustomer",
								id: "cus-2",
								name: "Bob",
								email: "bob@example.com",
							});

							const erasure = yield* makeSqliteAsyncErasure({
								sources: [customerConfig],
								snapshots,
							}).pipe(Effect.provide(node1));

							const index = yield* makeSqliteAsyncSubjectIndex({
								sources: [customerConfig],
							}).pipe(Effect.provide(node1));

							const projector = yield* makeSqliteBatchProjector(
								asyncDirectory,
							).pipe(Effect.provide(node1));

							yield* projector.catchUp.pipe(Effect.provide(node1));

							expect(yield* erasure.subjectStatus("cus-1")).toBe("active");

							const r1 = yield* erasure.restrict("cus-1", {
								reason: "accuracy contested",
								actor: "dpo-2",
							});

							const r2 = yield* erasure.restrict("cus-1", {
								reason: "duplicate",
								actor: "dpo-2",
							});

							expect(r1.appended).toBe(true);
							expect(r2.appended).toBe(false);
							expect(yield* erasure.subjectStatus("cus-1")).toBe("restricted");

							for (const bus of [bus1, bus2, bus3]) {
								const refused = yield* Effect.result(
									bus.dispatch({
										_tag: "SendOffer",
										id: "cus-1",
										email: "alice+offer@example.com",
									}),
								);

								expect(Result.isFailure(refused)).toBe(true);

								if (Result.isFailure(refused)) {
									expect(isProcessingRestricted(refused.failure)).toBe(true);

									if (isProcessingRestricted(refused.failure)) {
										expect(refused.failure.subject).toBe("cus-1");
									}
								}
							}

							yield* bus2.dispatch({
								_tag: "CorrectEmail",
								id: "cus-1",
								email: "alice+fixed@example.com",
							});
							yield* bus3.dispatch({
								_tag: "SendOffer",
								id: "cus-2",
								email: "bob+offer@example.com",
							});

							yield* projector.catchUp.pipe(Effect.provide(node1));

							const readRow = () =>
								Effect.promise(() =>
									db.get<{
										readonly id: string;
										readonly email: string;
										readonly restricted: number;
									}>(
										"SELECT id, email, restricted FROM directory WHERE id = ?",
										"cus-1",
									),
								);

							expect(Number((yield* readRow())?.restricted)).toBe(1);
							yield* projector.rebuild.pipe(Effect.provide(node1));
							expect(Number((yield* readRow())?.restricted)).toBe(1);

							const exported = yield* index.exportSubject("cus-1");

							expect(exported.events.length).toBe(2);

							const lifted = yield* erasure.liftRestriction("cus-1", {
								reason: "corrected",
								actor: "dpo-2",
							});

							expect(lifted.appended).toBe(true);
							expect(yield* erasure.subjectStatus("cus-1")).toBe("active");

							yield* projector.catchUp.pipe(Effect.provide(node1));
							expect(Number((yield* readRow())?.restricted)).toBe(0);
							yield* projector.rebuild.pipe(Effect.provide(node1));
							expect(Number((yield* readRow())?.restricted)).toBe(0);

							yield* bus3.dispatch({
								_tag: "SendOffer",
								id: "cus-1",
								email: "alice+restored@example.com",
							});

							yield* erasure.restrict("cus-1", {
								reason: "again",
								actor: "dpo-2",
							});

							const forgotten = yield* erasure.forget("cus-1", {
								reason: "erasure request",
								actor: "dpo-2",
							});

							expect(forgotten.appended).toBe(true);
							expect(yield* erasure.subjectStatus("cus-1")).toBe("forgotten");
						}).pipe(Effect.provide(dbLayer)),
					),
				);

				await handle.close();
			});
		});
	}
});
