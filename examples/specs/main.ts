/**
 * The bank's rules and its read model, tested with no event store at all.
 *
 *   bun examples/specs/main.ts
 *
 * Shows: given/when/then over `decide` and `evolve`, events and commands
 * built with their schema's `make`, a refusal stated as the outcome, the message a broken spec gives, and a projection fed the rows a
 * log would have handed it, into SQLite in memory.
 */
import { applyProjection, describePersonalData } from "@lemol/framework/core";
import { layerSqlite } from "@lemol/framework/eventstore-sqlite/bun-sqlite";
import {
	SpecificationError,
	specify,
	storedEvents,
} from "@lemol/framework/testing";
import { query } from "@lemol/framework/utils-sqlite";
import { Effect } from "effect";
import {
	BALANCES_TABLE_SQL,
	type BalanceRow,
	balances,
	formatBalances,
} from "../bank/balances-sqlite";
import {
	AccountClosed,
	AccountOpened,
	CloseAccount,
	Deposit,
	Deposited,
	OpenAccount,
	Withdraw,
	Withdrawn,
	accountRepositoryConfig,
	accountSource,
	decideAccount,
	say,
} from "../bank/domain";
import { describeBank } from "../bank/inspect";
import { expectDescribed } from "../inspect";

// The repository's config already says where an account starts and how it
// moves; the spec adds how it decides.
const alice = specify(
	{ ...accountRepositoryConfig, decide: decideAccount },
	"alice",
);

const opened = AccountOpened.make({ id: "alice", owner: "Alice" });

const program = Effect.gen(function* () {
	yield* say("1. The rules, given a history and a command");

	alice
		.given([])
		.when(OpenAccount.make({ id: "alice", owner: "Alice" }))
		.thenEmits([opened]);

	alice
		.given([opened, Deposited.make({ id: "alice", amount: 100n })])
		.when(Withdraw.make({ id: "alice", amount: 30n }))
		.thenEmits([Withdrawn.make({ id: "alice", amount: 30n })]);

	yield* say("    an open account takes deposits and withdrawals");

	alice
		.given([opened])
		.when(OpenAccount.make({ id: "alice", owner: "Alice" }))
		.thenFails({ _tag: "AccountAlreadyOpen" });

	alice
		.given([])
		.when(Deposit.make({ id: "alice", amount: 10n }))
		.thenFails({ _tag: "AccountNotOpen", id: "alice" });

	alice
		.given([opened, Deposited.make({ id: "alice", amount: 20n })])
		.when(Withdraw.make({ id: "alice", amount: 30n }))
		.thenFails({ _tag: "InsufficientFunds", balance: 20n });

	yield* say("    and refuses what the rules forbid");

	const closed = AccountClosed.make({ id: "alice" });

	alice
		.given([opened])
		.when(CloseAccount.make({ id: "alice" }))
		.thenEmits([closed]);

	alice
		.given([opened, Deposited.make({ id: "alice", amount: 5n })])
		.when(CloseAccount.make({ id: "alice" }))
		.thenFails({ _tag: "AccountNotEmpty", balance: 5n });

	alice
		.given([opened, closed])
		.when(OpenAccount.make({ id: "alice", owner: "Alice" }))
		.thenFails({ _tag: "AccountAlreadyClosed", id: "alice" });

	yield* say("    an empty account closes, and stays closed");

	yield* say("2. A spec that does not hold says what differs");

	const broken = yield* Effect.flip(
		Effect.try({
			try: () =>
				alice
					.given([opened])
					.when(Deposit.make({ id: "alice", amount: 10n }))
					.thenEmits([Deposited.make({ id: "alice", amount: 100n })]),
			catch: (error) => error,
		}),
	);

	if (!(broken instanceof SpecificationError)) {
		return yield* Effect.die(new Error("the broken spec passed"));
	}

	for (const line of broken.message.split("\n")) yield* say(`    ${line}`);

	yield* say("3. A read model, fed the rows a log would have handed it");

	const aliceLog = storedEvents(accountSource, "alice", [
		opened,
		Deposited.make({ id: "alice", amount: 100n }),
		Withdrawn.make({ id: "alice", amount: 30n }),
	]);

	// A second account, after the first in the same log.
	const bobLog = storedEvents(
		accountSource,
		"bob",
		[
			AccountOpened.make({ id: "bob", owner: "Bob" }),
			Deposited.make({ id: "bob", amount: 30n }),
		],
		{ after: aliceLog },
	);

	yield* Effect.forEach([...aliceLog, ...bobLog], (stored) =>
		applyProjection(balances, stored),
	);

	const rows = yield* query<BalanceRow>(
		"SELECT id, owner, balance, movements FROM account_balances ORDER BY id",
	);

	yield* say(`    ${formatBalances(rows)}`);

	yield* say("4. What the log holds, and whose it is");

	const personal = describePersonalData([accountSource]);

	for (const entry of personal) yield* say(`    ${JSON.stringify(entry)}`);

	const expected = [
		{
			source: "Account",
			event: "AccountOpened",
			path: "owner",
			category: "name",
			special: false,
			subject: "id",
		},
	];

	if (JSON.stringify(personal) !== JSON.stringify(expected)) {
		return yield* Effect.die(
			new Error(`Unexpected personal data map: ${JSON.stringify(personal)}`),
		);
	}

	return rows;
});

// The handlers write to SQLite; the database is the spec's to set up.
const Database = layerSqlite({
	dbPath: ":memory:",
	schemaStatements: [BALANCES_TABLE_SQL],
});

const rows = await Effect.runPromise(Effect.provide(program, Database));

const summary = rows
	.map((row) => `${row.id}=${row.balance}/${row.movements}`)
	.join();

if (summary !== "alice=70/2,bob=30/1") {
	throw new Error(`Unexpected balances: ${summary}`);
}

// What it declares, described, and checked like the rest of its outcome.
expectDescribed(describeBank({ name: "bank-specified" }), {
	aggregates: ["Account"],
	personal: 1,
});
