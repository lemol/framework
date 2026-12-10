import { afterAll, describe, expect, test } from "bun:test";
import {
	type Projection,
	defineProjection,
	emptyMetadata,
	on,
} from "@lemol/framework/core";
import {
	SqliteAsyncDatabase,
	SqliteDatabase,
	makeAsyncSQLiteRepository,
} from "@lemol/framework/eventstore-sqlite";
import {
	type ForgetReport,
	type ForgetScenario,
	SubjectNotForgotten,
	assertForgotten,
	encrypted,
} from "@lemol/framework/privacy";
import {
	installSqliteAsyncErasure,
	installSqliteAsyncSubjectKeys,
	layerSqliteAsyncSubjectKeys,
	makeSqliteAsyncErasure,
} from "@lemol/framework/privacy-sqlite";
import {
	checkSqliteAsyncForgotten,
	runSqliteAsyncForgetSuite,
	runSqliteForgetSuite,
} from "@lemol/framework/privacy-sqlite/forget-suite";
import {
	makeSqliteBatchProjector,
	makeSqliteEventStoreSchemaSql,
} from "@lemol/framework/utils-sqlite";
import { Effect, Layer } from "effect";
import {
	BALANCES_TABLE_SQL,
	balancesOver,
} from "../../examples/bank/balances-sqlite";
import {
	AccountSnapshot,
	accountRepositoryConfig,
	accountSource,
} from "../../examples/bank/domain";
import {
	CustomerState,
	customerSource,
	evolveCustomer,
	initialCustomer,
	metadata,
	registered,
} from "../support/customer";
import { asyncSqliteDrivers, closeD1, sqliteDrivers } from "../support/sqlite";
import { wrapLayer } from "../support/subject-keys-suite";

afterAll(closeD1);

const HOLDER = "Ada Lovelace of Marylebone";

// The bank's account, its holder's name sealed under her key.
const protectedAccount = {
	...accountRepositoryConfig,
	protect: encrypted(),
	tableName: "events",
	snapshots: {
		tableName: "snapshots",
		codec: AccountSnapshot,
		schemaVersion: 1,
		every: 2,
	},
} as const;

// The bank's read model, reading the holder's name opened.
const balances = balancesOver({ ...accountSource, protect: encrypted() });

/** A projection whose handler fails on the holder's opening. */
const statements = defineProjection({
	name: "statements",
	on: [
		on(
			{ ...accountSource, protect: encrypted() },
			{
				AccountOpened: (event) =>
					Effect.fail(new Error(`no address on file for ${event.owner}`)),
			},
		),
	],
	forget: "nothing to do",
});

const schema = [
	...makeSqliteEventStoreSchemaSql({ snapshotTables: ["snapshots"] }),
	BALANCES_TABLE_SQL,
];

// A customer whose name and email are declared, sealed in the log and in a
// snapshot of her state that holds both: what the bank's snapshot lacks.
const NAME = "Grace Hopper of Arlington";
const EMAIL = "grace.hopper@example.org";

const protectedCustomer = {
	...customerSource,
	protect: encrypted(),
	tableName: "events",
	evolve: evolveCustomer,
	initial: initialCustomer,
	snapshots: {
		tableName: "snapshots",
		codec: CustomerState,
		schemaVersion: 1,
		every: 1,
	},
} as const;

/** The wiring of one database: its schema, then the keys over it. */
const wiring = (db: SqliteAsyncDatabase) => {
	const installed = Layer.effectDiscard(
		Effect.gen(function* () {
			yield* Effect.promise(() => db.batch(schema.map((sql) => ({ sql }))));
			yield* installSqliteAsyncSubjectKeys();
			yield* installSqliteAsyncErasure({
				sources: [protectedAccount, protectedCustomer],
			});
		}),
	);

	return layerSqliteAsyncSubjectKeys({ cacheFor: "1 hour" }).pipe(
		Layer.provideMerge(installed),
		Layer.provideMerge(
			Layer.merge(Layer.succeed(SqliteAsyncDatabase, db), wrapLayer),
		),
	);
};

type Services = Layer.Success<ReturnType<typeof wiring>>;

/** Fails unless `query` counts at least one row: the step did its part. */
const evidence = (what: string, query: string) =>
	Effect.flatMap(Effect.service(SqliteAsyncDatabase), (db) =>
		Effect.flatMap(
			Effect.promise(() => db.all<{ readonly n: number }>(query)),
			(rows) =>
				Number(rows[0]?.n ?? 0) > 0
					? Effect.void
					: Effect.fail(new Error(`no ${what} was written`)),
		),
	);

const scenario = (
	projection: Projection<any, any, any>,
): ForgetScenario<any> => {
	const catchUp = Effect.flatMap(
		makeSqliteBatchProjector(projection),
		(projector) => projector.catchUp,
	);

	return {
		values: [HOLDER],
		// The balances read the holder opened: before the forget, they hold her.
		heldIn: [{ table: "account_balances", column: "owner" }],
		steps: [
			{
				name: "append",
				run: Effect.flatMap(
					makeAsyncSQLiteRepository(protectedAccount),
					(accounts) =>
						accounts.save(
							"acc-1",
							0,
							[
								{ _tag: "AccountOpened", id: "acc-1", owner: HOLDER },
								{ _tag: "Deposited", id: "acc-1", amount: 10n },
							],
							emptyMetadata,
						),
				),
			},
			{
				name: "snapshot",
				run: Effect.flatMap(
					makeAsyncSQLiteRepository(protectedAccount),
					(accounts) =>
						Effect.andThen(
							accounts.load("acc-1"),
							evidence(
								"snapshot",
								"SELECT count(*) AS n FROM snapshots WHERE aggregate_id = 'acc-1'",
							),
						),
				),
			},
			{ name: "project", run: catchUp },
			{
				name: "fail a handler",
				run: Effect.flatMap(makeSqliteBatchProjector(statements), (projector) =>
					Effect.flip(projector.catchUp).pipe(
						// The handler's own failure, not one of storage or setup.
						Effect.flatMap((failure) =>
							JSON.stringify(failure).includes("no address on file") ||
							String(failure).includes("no address on file")
								? Effect.void
								: Effect.fail(
										new Error(
											`the handler failed some other way: ${String(failure)}`,
										),
									),
						),
					),
				),
			},
		],
		forget: Effect.gen(function* () {
			const erasure = yield* makeSqliteAsyncErasure({
				sources: [protectedAccount],
				snapshots: [{ aggregateType: "Account", table: "snapshots" }],
			});

			yield* erasure.forget("acc-1", { reason: "test", actor: "dpo" });
		}),
		// The balances are behind a checkpoint: they forget at the marker.
		settle: catchUp,
	};
};

const customerScenario: ForgetScenario<any> = {
	values: [NAME, EMAIL],
	steps: [
		{
			name: "append",
			run: Effect.flatMap(
				makeAsyncSQLiteRepository(protectedCustomer),
				(customers) =>
					Effect.andThen(
						customers.save(
							"cus-1",
							0,
							[registered("cus-1", NAME, EMAIL)],
							metadata,
						),
						evidence(
							"event",
							"SELECT count(*) AS n FROM events WHERE aggregate_id = 'cus-1'",
						),
					),
			),
		},
		{
			name: "snapshot",
			run: Effect.gen(function* () {
				const customers = yield* makeAsyncSQLiteRepository(protectedCustomer);
				const loaded = yield* customers.load("cus-1");

				// The state the snapshot holds has both values in it.
				if (loaded.state.name !== NAME || loaded.state.email !== EMAIL) {
					return yield* Effect.fail(new Error("the state lost a value"));
				}

				yield* evidence(
					"snapshot",
					"SELECT count(*) AS n FROM snapshots WHERE aggregate_id = 'cus-1'",
				);
			}),
		},
	],
	forget: Effect.gen(function* () {
		const erasure = yield* makeSqliteAsyncErasure({
			sources: [protectedCustomer],
			snapshots: [{ aggregateType: "Customer", table: "snapshots" }],
		});

		yield* erasure.forget("cus-1", { reason: "test", actor: "dpo" });
	}),
};

const handles: Array<{ readonly close: () => void }> = [];

afterAll(() => {
	for (const handle of handles) handle.close();
});

for (const [name, open] of asyncSqliteDrivers) {
	describe(`the bank's forget [${name}]`, () => {
		runSqliteAsyncForgetSuite(`bank on ${name}`, {
			...scenario(balances),
			layer: () =>
				Layer.unwrap(
					Effect.promise(async () => {
						const handle = await open();

						handles.push(handle);

						return wiring(handle.db);
					}),
				),
		});

		runSqliteAsyncForgetSuite(`a customer, snapshotted, on ${name}`, {
			...customerScenario,
			layer: () =>
				Layer.unwrap(
					Effect.promise(async () => {
						const handle = await open();

						handles.push(handle);

						return wiring(handle.db);
					}),
				),
		});

		test("the suite fails, naming the table, when the projection's forget is removed", async () => {
			const handle = await open();

			handles.push(handle);

			// The bank's source alone: without the one `forget` adds, which
			// runs it at the subject's marker.
			const forgetful = {
				...balances,
				sources: balances.sources.slice(0, 1),
				forget: "nothing to do" as const,
			};

			const check: Effect.Effect<ForgetReport, unknown, Services> =
				checkSqliteAsyncForgotten(scenario(forgetful));

			const report = await Effect.runPromise(
				Effect.scoped(check).pipe(Effect.provide(wiring(handle.db))),
			);

			expect(report.inEvents).toEqual([]);
			expect(report.remaining).toEqual([
				{
					value: HOLDER,
					table: "account_balances",
					column: "owner",
					key: { id: "acc-1" },
				},
			]);
			expect(() => assertForgotten(report)).toThrow(SubjectNotForgotten);
			expect(() => assertForgotten(report)).toThrow(/account_balances\.owner/);
		});
	});
}

// The same model, scanned through the synchronous database.
for (const [name, open] of sqliteDrivers) {
	runSqliteForgetSuite(`bank on ${name}, synchronous scan`, {
		...scenario(balances),
		layer: () => {
			const handle = open();

			handles.push(handle);

			return Layer.merge(
				wiring(handle.asyncDb),
				Layer.succeed(SqliteDatabase, handle.db),
			);
		},
	});
}
