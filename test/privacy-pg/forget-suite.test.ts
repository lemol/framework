import { afterAll, beforeAll, describe, expect, test } from "bun:test";
import { randomBytes } from "node:crypto";
import {
	type FailureText,
	type Projection,
	defineProjection,
	on,
} from "@lemol/framework/core";
import {
	type PgRepository,
	installPgEventStore,
	installSchema,
	makePgRepository,
} from "@lemol/framework/eventstore-pg";
import {
	PgCommandBus,
	installPgCommandBus,
	makePgCommandBusLayer,
} from "@lemol/framework/monolith-pg";
import {
	type ForgetScenario,
	SubjectNotForgotten,
	assertForgotten,
	encrypted,
	layerLocalKeyWrap,
} from "@lemol/framework/privacy";
import {
	installPgErasure,
	installPgSubjectKeys,
	layerPgSubjectKeys,
	makePgErasure,
} from "@lemol/framework/privacy-pg";
import {
	checkPgForgotten,
	runPgForgetSuite,
} from "@lemol/framework/privacy-pg/forget-suite";
import {
	installPgSubscriptions,
	makePgProjector,
} from "@lemol/framework/utils-pg";
import { Config, Context, Effect, Layer, Redacted, Schedule } from "effect";
import {
	BALANCES_TABLE_SQL,
	balancesOver,
} from "../../examples/bank/balances-pg";
import {
	type Account,
	type AccountCommand,
	type AccountError,
	type AccountEvent,
	AccountSnapshot,
	accountRepositoryConfig,
	accountSource,
	accountWorkflows,
} from "../../examples/bank/domain";
import {
	type PgFixture,
	makePgFixture,
	pgAvailable,
	pgDrivers,
} from "../support/pg";

const HOLDER = "Ada Lovelace of Marylebone";

// The bank's account, its holder's name sealed under her key.
const protectedAccount = {
	...accountSource,
	protect: encrypted(),
	snapshots: { codec: AccountSnapshot, schemaVersion: 1, every: 2 },
} as const;

type AccountRepository = PgRepository<string, Account, AccountEvent>;

const AccountRepository = Context.Service<AccountRepository>(
	"test/forget-suite/AccountRepository",
);

// The bank's read model, reading the holder's name opened.
const balances = balancesOver(protectedAccount);

const Bus = PgCommandBus<AccountCommand, AccountError>();

const wrap = layerLocalKeyWrap(
	Config.succeed(Redacted.make(randomBytes(32).toString("base64"))),
	"master",
).pipe(Layer.orDie);

/** A checkpointed projection whose handler fails on the holder's opening. */
const statements = defineProjection({
	name: "statements",
	on: [
		on(protectedAccount, {
			AccountOpened: (event) =>
				Effect.fail(new Error(`no address on file for ${event.owner}`)),
		}),
	],
	forget: "nothing to do",
});

const wiring = (
	fixture: PgFixture,
	projection: Projection<any, any, any>,
): Layer.Layer<any, unknown> =>
	makePgCommandBusLayer<AccountCommand, AccountError, AccountRepository>({
		workflows: accountWorkflows(AccountRepository),
		projections: [projection],
	}).pipe(
		Layer.provideMerge(
			Layer.effect(
				AccountRepository,
				makePgRepository({ ...accountRepositoryConfig, ...protectedAccount }),
			),
		),
		Layer.provideMerge(
			layerPgSubjectKeys({ notifications: false }).pipe(
				Layer.provideMerge(wrap),
			),
		),
		Layer.provideMerge(
			Layer.effectDiscard(
				Effect.gen(function* () {
					yield* installPgEventStore();
					yield* installPgCommandBus();
					yield* installPgSubscriptions();
					yield* installPgSubjectKeys();
					yield* installPgErasure({ sources: [protectedAccount] });
					yield* installSchema([BALANCES_TABLE_SQL]);
				}),
			),
		),
		Layer.provideMerge(fixture.layer),
	);

const scenario = (
	projection: Projection<any, any, any>,
	failureText: FailureText = "safe",
): ForgetScenario<any> => ({
	values: [HOLDER],
	steps: [
		{
			name: "append",
			run: Effect.gen(function* () {
				const bus = yield* Effect.service(Bus);

				yield* bus.dispatch({
					_tag: "OpenAccount",
					id: "acc-1",
					owner: HOLDER,
				});
				yield* bus.dispatch({ _tag: "Deposit", id: "acc-1", amount: 10n });
			}),
		},
		{
			name: "snapshot",
			run: Effect.flatMap(Effect.service(AccountRepository), (repository) =>
				repository.load("acc-1"),
			),
		},
		{
			name: "fail a handler",
			run: Effect.gen(function* () {
				const projector = yield* makePgProjector(statements);

				yield* Effect.forkScoped(
					projector.run({
						deadLetterAfter: 1,
						park: "aggregate",
						failureText,
						pollInterval: "10 millis",
						retrySchedule: Schedule.spaced("5 millis"),
					}),
				);

				yield* projector.parked.pipe(
					Effect.flatMap((parked) =>
						parked.length > 0 ? Effect.void : Effect.fail("not yet"),
					),
					Effect.retry(Schedule.spaced("10 millis")),
					Effect.timeout("10 seconds"),
				);
			}),
		},
	],
	forget: Effect.gen(function* () {
		const erasure = yield* makePgErasure({
			sources: [protectedAccount],
			projections: [projection],
		});

		yield* erasure.forget("acc-1", { reason: "test", actor: "dpo" });
	}),
});

for (const driver of pgDrivers) {
	describe.skipIf(!pgAvailable)(`the bank's forget [${driver}]`, () => {
		const fixtures: Array<PgFixture> = [];

		const fresh = async () => {
			const fixture = await makePgFixture({ driver });

			fixtures.push(fixture);

			return fixture;
		};

		afterAll(() => Promise.all(fixtures.map((each) => each.teardown())));

		let passing: PgFixture;

		beforeAll(async () => {
			passing = await fresh();
		});

		runPgForgetSuite(`bank on ${driver}`, {
			...scenario(balances),
			layer: () => wiring(passing, balances),
		});

		test("the suite fails, naming the table, when the projection's forget is removed", async () => {
			const fixture = await fresh();
			// The bank's source alone: without the one `forget` adds, which
			// runs it at the subject's marker.
			const forgetful = {
				...balances,
				sources: balances.sources.slice(0, 1),
				forget: "nothing to do" as const,
			};

			const report = await Effect.runPromise(
				Effect.scoped(
					checkPgForgotten(scenario(forgetful)).pipe(
						Effect.provide(wiring(fixture, forgetful)),
					),
				),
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
			expect(() => assertForgotten(report)).toThrow(
				/"Ada Lovelace of Marylebone" in account_balances\.owner at \{"id":"acc-1"\}/,
			);
		});

		test("the suite finds a failure kept in full in the parked aggregate's error", async () => {
			const fixture = await fresh();

			const report = await Effect.runPromise(
				Effect.scoped(
					checkPgForgotten(scenario(balances, "full")).pipe(
						Effect.provide(wiring(fixture, balances)),
					),
				),
			);

			const tables = new Set(report.remaining.map((each) => each.table));

			expect(tables).toContain("subscription_parked_aggregates");
			expect(
				report.remaining.find(
					(each) => each.table === "subscription_parked_aggregates",
				),
			).toEqual({
				value: HOLDER,
				table: "subscription_parked_aggregates",
				column: "error",
				key: {
					subscription: "statements",
					aggregate_type: "Account",
					aggregate_id: "acc-1",
				},
			});
		});
	});
}
