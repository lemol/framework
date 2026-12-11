import {
	afterAll,
	beforeAll,
	describe,
	expect,
	setDefaultTimeout,
	test,
} from "bun:test";
import { randomBytes } from "node:crypto";
import {
	type FailureText,
	type Projection,
	defineProjection,
	on,
	personal,
} from "@lemol/framework/core";
import {
	layerPgQueues,
	makeCommandQueue,
} from "@lemol/framework/distributed-pg";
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
import {
	Config,
	Context,
	Effect,
	Layer,
	Redacted,
	Schedule,
	Schema,
} from "effect";
import { SqlClient } from "effect/sql/SqlClient";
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
	CustomerState,
	customerSource,
	evolveCustomer,
	initialCustomer,
	metadata,
	registered,
} from "../support/customer";
import {
	type PgFixture,
	makePgFixture,
	pgAvailable,
	pgDrivers,
} from "../support/pg";
import { SLOW } from "../support/slow";

// Past five seconds on a slower machine than the one these were written on.
setDefaultTimeout(SLOW);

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

const count = (query: string) =>
	Effect.flatMap(Effect.service(SqlClient), (sql) =>
		Effect.map(sql.unsafe<{ readonly n: string }>(query), (rows) =>
			Number(rows[0]?.n ?? 0),
		),
	);

/** Fails unless `query` counts at least one row: the step did its part. */
const evidence = (what: string, query: string) =>
	Effect.flatMap(count(query), (n) =>
		n > 0 ? Effect.void : Effect.fail(new Error(`no ${what} was written`)),
	);

const scenario = (
	projection: Projection<any, any, any>,
	failureText: FailureText = "safe",
): ForgetScenario<any> => ({
	values: [HOLDER],
	// The balances read the holder opened: before the forget, they hold her.
	heldIn: [{ table: "account_balances", column: "owner" }],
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
				Effect.andThen(
					repository.load("acc-1"),
					evidence(
						"snapshot",
						"SELECT count(*)::text AS n FROM snapshots WHERE aggregate_id = 'acc-1'",
					),
				),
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

// A customer whose name and email are declared, sealed in the log, in a
// snapshot of her state that holds both, and in a queued command whose
// worker fails: the steps the bank has no part for.
const NAME = "Grace Hopper of Arlington";
const EMAIL = "grace.hopper@example.org";

const protectedCustomer = { ...customerSource, protect: encrypted() } as const;

const customerRepository = makePgRepository({
	...protectedCustomer,
	evolve: evolveCustomer,
	initial: initialCustomer,
	snapshots: { codec: CustomerState, schemaVersion: 1, every: 1 },
});

const RegisterCustomer = Schema.TaggedStruct("RegisterCustomer", {
	id: Schema.String,
	name: personal(Schema.String, {
		category: "name",
		subject: "id",
		erased: "",
	}),
});

const signups = makeCommandQueue({
	name: "signups",
	commands: RegisterCustomer,
	protect: encrypted(),
	maxAttempts: 1,
	retrySchedule: Schedule.spaced("5 millis"),
});

/** A bus that refuses every signup, naming the customer. */
const refusing: PgCommandBus<typeof RegisterCustomer.Type, Error> = {
	dispatch: (command) => Effect.fail(new Error(`no room for ${command.name}`)),
};

const customerWiring = (fixture: PgFixture): Layer.Layer<any, unknown> =>
	Layer.orDie(layerPgQueues({ pollInterval: "10 millis" })).pipe(
		Layer.provideMerge(
			layerPgSubjectKeys({ notifications: false }).pipe(
				Layer.provideMerge(wrap),
			),
		),
		Layer.provideMerge(
			Layer.effectDiscard(
				Effect.gen(function* () {
					yield* installPgEventStore();
					yield* installPgSubjectKeys();
					yield* installPgErasure({ sources: [protectedCustomer] });
				}),
			),
		),
		Layer.provideMerge(fixture.layer),
	);

const customerScenario = (
	failureText: FailureText = "safe",
): ForgetScenario<any> => ({
	values: [NAME, EMAIL],
	steps: [
		{
			name: "append",
			run: Effect.gen(function* () {
				const customers = yield* customerRepository;

				yield* customers.save(
					"cus-1",
					0,
					[registered("cus-1", NAME, EMAIL)],
					metadata,
				);
				yield* evidence(
					"event",
					"SELECT count(*)::text AS n FROM events WHERE aggregate_id = 'cus-1'",
				);
			}),
		},
		{
			name: "snapshot",
			run: Effect.gen(function* () {
				const customers = yield* customerRepository;
				const loaded = yield* customers.load("cus-1");

				// The state the snapshot holds has both values in it.
				if (loaded.state.name !== NAME || loaded.state.email !== EMAIL) {
					return yield* Effect.fail(new Error("the state lost a value"));
				}

				yield* evidence(
					"snapshot",
					"SELECT count(*)::text AS n FROM snapshots WHERE aggregate_id = 'cus-1'",
				);
			}),
		},
		{
			name: "queue, and fail its worker",
			run: Effect.gen(function* () {
				const queue = yield* signups;

				yield* queue.enqueue(
					{ _tag: "RegisterCustomer", id: "cus-1", name: NAME },
					{ id: "signup:cus-1" },
				);
				yield* evidence(
					"queued signup",
					"SELECT count(*)::text AS n FROM effect_queue WHERE queue_name = 'signups'",
				);
				// Retried, so that out of attempts it is failed, not done.
				yield* Effect.forkScoped(
					queue.work(refusing, { failureText, retryWhen: () => true }),
				);

				// The worker took it, and failed it for the reason meant.
				yield* count(
					"SELECT count(*)::text AS n FROM effect_queue WHERE queue_name = 'signups' AND state = 'failed' AND last_failure IS NOT NULL",
				).pipe(
					Effect.flatMap((n) => (n > 0 ? Effect.void : Effect.fail("not yet"))),
					Effect.retry(Schedule.spaced("10 millis")),
					Effect.timeout("10 seconds"),
				);
			}),
		},
	],
	forget: Effect.gen(function* () {
		const erasure = yield* makePgErasure({
			sources: [protectedCustomer],
			queues: { encrypted: true },
		});

		yield* erasure.forget("cus-1", { reason: "test", actor: "dpo" });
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

		let customers: PgFixture;

		beforeAll(async () => {
			customers = await fresh();
		});

		runPgForgetSuite(`a customer, snapshotted and queued, on ${driver}`, {
			...customerScenario(),
			layer: () => customerWiring(customers),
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

		test("the suite sees a queue failure kept in full, until the forget", async () => {
			const fixture = await fresh();

			const report = await Effect.runPromise(
				Effect.scoped(
					checkPgForgotten(customerScenario("full")).pipe(
						Effect.provide(customerWiring(fixture)),
					),
				),
			);

			// Before the forget the failure held the name in the clear; the
			// forget removed the subject's message with it.
			expect(
				report.held.filter((each) => each.table === "effect_queue"),
			).toEqual([
				{
					value: NAME,
					table: "effect_queue",
					column: "last_failure",
					key: expect.any(Object),
				},
			]);
			expect(report.remaining).toEqual([]);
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
