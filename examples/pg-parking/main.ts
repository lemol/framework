/**
 * A read model that meets an event it cannot handle, on Postgres.
 *
 *   bun examples/pg-parking/main.ts
 *   PG_DRIVER=bun bun examples/pg-parking/main.ts
 *
 * Shows: a balances projector that gives up on one account, not on the whole
 * model. Its handler fails for that account's large deposit; after a few tries
 * the projector parks the account, and its later events wait, in order, while
 * every other account stays up to date. Once the handler is fixed,
 * `retryParked` applies what waited, in one transaction, and the account
 * follows the log again.
 */
import { defineProjection, on } from "@lemol/framework/core";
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
	installPgSubscriptions,
	makePgProjector,
} from "@lemol/framework/utils-pg";
import { Context, Effect, Layer, References, Schedule } from "effect";
import { SqlClient } from "effect/sql/SqlClient";
import {
	type Account,
	type AccountCommand,
	type AccountError,
	type AccountEvent,
	accountRepositoryConfig,
	accountSource,
	accountWorkflows,
	say,
} from "../bank/domain";
import { describeBank } from "../bank/inspect";
import { layerExampleDatabase } from "../bank/pg";
import { expectDescribed } from "../inspect";

type AccountRepository = PgRepository<string, Account, AccountEvent>;

const AccountRepository = Context.Service<AccountRepository>(
	"examples/AccountRepository",
);

// The bug: five digits are not enough for every balance. A deposit that goes
// past them fails with "numeric field overflow", however often it is tried.
const BALANCES_TABLE_SQL = `CREATE TABLE IF NOT EXISTS parked_balances (
  id TEXT PRIMARY KEY,
  owner TEXT NOT NULL,
  balance NUMERIC(5) NOT NULL,
  last_deposit BIGINT
)`;

const sqlClient = Effect.service(SqlClient);

const balances = defineProjection({
	name: "parked_balances",
	on: [
		on(accountSource, {
			AccountOpened: (event) =>
				Effect.flatMap(
					sqlClient,
					(sql) =>
						sql`INSERT INTO parked_balances (id, owner, balance) VALUES (${event.id}, ${event.owner}, 0)`,
				),
			// The last deposit shows that what waited is applied in order.
			Deposited: (event) =>
				Effect.flatMap(
					sqlClient,
					(sql) =>
						sql`UPDATE parked_balances SET balance = balance + ${event.amount}, last_deposit = ${event.amount} WHERE id = ${event.id}`,
				),
			Withdrawn: (event) =>
				Effect.flatMap(
					sqlClient,
					(sql) =>
						sql`UPDATE parked_balances SET balance = balance - ${event.amount} WHERE id = ${event.id}`,
				),
		}),
	],
	forget: (subject) =>
		Effect.flatMap(
			sqlClient,
			(sql) => sql`DELETE FROM parked_balances WHERE id = ${subject}`,
		),
});

const readBalances = Effect.flatMap(
	sqlClient,
	(sql) =>
		sql<{
			id: string;
			balance: string;
			last_deposit: string | null;
		}>`SELECT id, balance::text AS balance, last_deposit::text AS last_deposit FROM parked_balances ORDER BY id`,
);

const format = (rows: ReadonlyArray<{ id: string; balance: string }>) =>
	rows.map((row) => `${row.id} ${row.balance}`).join(", ");

const Bus = PgCommandBus<AccountCommand, AccountError>();

const App = makePgCommandBusLayer<
	AccountCommand,
	AccountError,
	AccountRepository
>({
	workflows: accountWorkflows(AccountRepository),
	projections: [],
}).pipe(
	Layer.provideMerge(
		Layer.effect(
			AccountRepository,
			makePgRepository<string, Account, AccountEvent>(accountRepositoryConfig),
		),
	),
	Layer.provideMerge(layerExampleDatabase("example_pg_parking")),
);

const program = Effect.gen(function* () {
	yield* installPgEventStore();
	yield* installPgCommandBus();
	yield* installPgSubscriptions();
	yield* installSchema([BALANCES_TABLE_SQL]);

	const bus = yield* Effect.service(Bus);
	const projector = yield* makePgProjector(balances);

	const deposit = (id: string, amount: bigint) =>
		bus.dispatch({ _tag: "Deposit", id, amount });

	yield* say("1. Three accounts, and a projector that parks an aggregate");

	for (const [id, owner] of [
		["alice", "Alice"],
		["bob", "Bob"],
		["carol", "Carol"],
	] as const) {
		yield* bus.dispatch({ _tag: "OpenAccount", id, owner });
	}

	yield* deposit("alice", 100n);
	yield* deposit("bob", 200n);
	yield* deposit("carol", 50n);

	// In a server, `layerPgProjector(balances, { deadLetterAfter, park })`.
	yield* Effect.forkScoped(
		projector.run({
			deadLetterAfter: 3,
			park: "aggregate",
			pollInterval: "50 millis",
			retrySchedule: Schedule.spaced("10 millis"),
		}),
	);
	yield* projector.catchUp;
	yield* say(`    ${format(yield* readBalances)}`);

	yield* say("2. A deposit the handler cannot take: carol is parked");
	yield* deposit("carol", 100_000n);

	const parked = yield* projector.parked.pipe(
		Effect.flatMap((list) =>
			list.length > 0 ? Effect.succeed(list) : Effect.fail("none yet"),
		),
		Effect.retry(Schedule.spaced("20 millis")),
		Effect.timeout("10 seconds"),
	);

	yield* say(
		`    parked ${parked.map((each) => `${each.aggregateType} ${each.aggregateId} at version ${each.version}`).join()}`,
	);

	yield* say("3. The others go on; carol's later events wait, in order");
	yield* deposit("alice", 10n);
	yield* deposit("bob", 20n);
	yield* deposit("carol", 25n);

	// Carol's events are stepped over, so the catch-up does not wait on them.
	yield* projector.catchUp;

	const waiting = yield* projector.parked;
	const meanwhile = yield* readBalances;

	yield* say(`    ${format(meanwhile)}`);
	// The error is the whole cause; the line that names what failed will do.
	const reason = waiting[0]?.error
		.split("\n")
		.find((line) => line.includes("overflow"))
		?.trim();

	yield* say(`    carol waits with ${waiting[0]?.waiting} events: ${reason}`);

	yield* say("4. The fix is deployed, and carol is retried");
	yield* Effect.flatMap(
		sqlClient,
		(sql) =>
			sql`ALTER TABLE parked_balances ALTER COLUMN balance TYPE NUMERIC(12)`,
	);

	const retried = yield* projector.retryParked("Account", "carol");
	const after = yield* readBalances;

	yield* say(`    retried ${retried}: ${format(after)}`);

	yield* say("5. Unparked, carol follows the log again");
	yield* deposit("carol", 5n);
	yield* projector.catchUp;

	const final = yield* readBalances;

	yield* say(`    ${format(final)}`);

	const balanceOf = (rows: typeof final, id: string) =>
		rows.find((row) => row.id === id);

	return {
		othersMeanwhile:
			balanceOf(meanwhile, "alice")?.balance === "110" &&
			balanceOf(meanwhile, "bob")?.balance === "220",
		carolMeanwhile: balanceOf(meanwhile, "carol")?.balance === "50",
		waiting: waiting[0]?.waiting === 2,
		overflow: waiting[0]?.error.includes("numeric field overflow") === true,
		retried,
		// 50 + 100000 + 25, the 25 applied last.
		carolRetried:
			balanceOf(after, "carol")?.balance === "100075" &&
			balanceOf(after, "carol")?.last_deposit === "25",
		parkedAfter: (yield* projector.parked).length,
		final: format(final),
	};
});

const result = await Effect.runPromise(
	Effect.scoped(program).pipe(
		Effect.provide(App),
		// The projector warns of every failed attempt; the parking is an error.
		Effect.provideService(References.MinimumLogLevel, "Error"),
	),
);

if (
	!result.othersMeanwhile ||
	!result.carolMeanwhile ||
	!result.waiting ||
	!result.overflow ||
	!result.retried ||
	!result.carolRetried ||
	result.parkedAfter !== 0 ||
	result.final !== "alice 110, bob 220, carol 100080"
) {
	throw new Error(`Unexpected outcome: ${JSON.stringify(result)}`);
}

// What it declares, described, and checked like the rest of its outcome.
expectDescribed(describeBank({ name: "bank-parking" }), {
	aggregates: ["Account"],
	personal: 1,
});
