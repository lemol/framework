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

/** The wiring of one database: its schema, then the keys over it. */
const wiring = (db: SqliteAsyncDatabase) => {
	const installed = Layer.effectDiscard(
		Effect.gen(function* () {
			yield* Effect.promise(() => db.batch(schema.map((sql) => ({ sql }))));
			yield* installSqliteAsyncSubjectKeys();
			yield* installSqliteAsyncErasure({ sources: [protectedAccount] });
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

const scenario = (
	projection: Projection<any, any, any>,
): ForgetScenario<any> => {
	const catchUp = Effect.flatMap(
		makeSqliteBatchProjector(projection),
		(projector) => projector.catchUp,
	);

	return {
		values: [HOLDER],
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
					(accounts) => accounts.load("acc-1"),
				),
			},
			{ name: "project", run: catchUp },
			{
				name: "fail a handler",
				run: Effect.flatMap(makeSqliteBatchProjector(statements), (projector) =>
					Effect.flip(projector.catchUp),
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
