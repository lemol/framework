/**
 * The bank on a local libSQL file: the wiring the D1 worker uses, and
 * nothing else changed.
 *
 *   bun examples/libsql/main.ts
 *   LIBSQL_PATH=app.db bun examples/libsql/main.ts
 *
 * Shows: a dispatch as one batch of statements, a read model caught up
 * exactly once by concurrent callers, a refusal and a lost race, and a
 * rebuild. The domain is the same file the other examples use.
 */
import { existsSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { CommandBus, statementEventHandler } from "@lemol/framework/core";
import {
	installLibsqlEventStore,
	layerLibsql,
	makeLibsqlTaggedEventStore,
} from "@lemol/framework/eventstore-libsql";
import {
	type AsyncSQLiteRepository,
	SqliteAsyncDatabase,
	makeAsyncSQLiteRepository,
} from "@lemol/framework/eventstore-sqlite";
import { makeBatchCommandBusLayer } from "@lemol/framework/monolith-sqlite";
import { makeSqliteBatchProjector } from "@lemol/framework/utils-sqlite";
import { Context, Effect, Layer, Result } from "effect";
import {
	BALANCES_TABLE_SQL,
	type BalanceRow,
	balances,
} from "../bank/balances-sqlite";
import {
	type Account,
	type AccountCommand,
	type AccountError,
	type AccountEvent,
	AccountOpened,
	accountRepositoryConfig,
	accountWorkflows,
	say,
} from "../bank/domain";
import { campusSource, register } from "../campus/domain";
import { describeCampus } from "../campus/inspect";
import { expectDescribed } from "../inspect";

const dbPath =
	process.env.LIBSQL_PATH ?? join(tmpdir(), "framework-example-libsql.db");

if (existsSync(dbPath)) {
	rmSync(dbPath);
}

type AccountRepository = AsyncSQLiteRepository<string, Account, AccountEvent>;

const AccountRepository = Context.Service<AccountRepository>(
	"examples/AccountRepository",
);

const Bus = CommandBus<AccountCommand, AccountError>();

const BusLive = makeBatchCommandBusLayer<
	AccountCommand,
	AccountError,
	AccountRepository
>({
	workflows: accountWorkflows(AccountRepository),
	// In the batch with the events: a directory of owners that is never behind.
	statementHandlers: [
		statementEventHandler(AccountOpened, "AccountOpened", (event) =>
			Effect.succeed([
				{
					sql: "INSERT INTO account_owners (owner, id) VALUES (?, ?)",
					params: [event.owner, event.id],
				},
			]),
		),
	],
});

const Database = layerLibsql({ url: `file:${dbPath}` });

const app = BusLive.pipe(
	Layer.provideMerge(
		Layer.effect(
			AccountRepository,
			makeAsyncSQLiteRepository({
				...accountRepositoryConfig,
				tableName: "events",
			}),
		),
	),
	Layer.provideMerge(
		Layer.effectDiscard(
			installLibsqlEventStore({
				statements: [
					BALANCES_TABLE_SQL,
					"CREATE TABLE IF NOT EXISTS account_owners (owner TEXT PRIMARY KEY, id TEXT NOT NULL)",
				],
			}),
		),
	),
	Layer.provideMerge(Database),
);

/**
 * The balances follow the log behind a checkpoint. Any number of callers may
 * catch up at once: a batch built from a checkpoint that has since moved is
 * refused whole, so each event is applied exactly once.
 */
const catchUp = Effect.flatMap(
	makeSqliteBatchProjector(balances),
	(projector) => projector.catchUp,
);

const balancesOf = (rows: ReadonlyArray<BalanceRow>) =>
	rows.map((row) => `${row.owner}: ${row.balance}`).join(", ");

const main = Effect.gen(function* () {
	const bus = yield* Bus;
	const db = yield* SqliteAsyncDatabase;

	yield* say("1. Commands become events in one libSQL batch");

	yield* bus.dispatch({ _tag: "OpenAccount", id: "alice", owner: "Alice" });
	yield* bus.dispatch({ _tag: "OpenAccount", id: "bob", owner: "Bob" });
	yield* bus.dispatch({ _tag: "Deposit", id: "alice", amount: 100n });
	yield* bus.dispatch({
		_tag: "Transfer",
		from: "alice",
		to: "bob",
		amount: 30n,
	});

	const owners = yield* Effect.promise(() =>
		db.all<{ owner: string }>(
			"SELECT owner, id FROM account_owners ORDER BY owner",
		),
	);

	yield* say(
		`    owners, written in the batch with the events: ${owners.map((row) => row.owner).join(", ")}`,
	);

	yield* say("2. What the domain refuses is a value, and nothing is written");

	const refused = yield* Effect.flip(
		bus.dispatch({ _tag: "Withdraw", id: "bob", amount: 500n }),
	);

	const twice = yield* Effect.flip(
		bus.dispatch({ _tag: "OpenAccount", id: "alice", owner: "Alice" }),
	);

	yield* say(`    ${refused._tag}, ${twice._tag}`);

	yield* say("3. Writers of the same version cannot both win");

	const race = yield* Effect.all(
		Array.from({ length: 8 }, () =>
			Effect.result(bus.dispatch({ _tag: "Deposit", id: "bob", amount: 1n })),
		),
		{ concurrency: "unbounded" },
	);

	const won = race.filter(Result.isSuccess).length;
	const lost = race.filter(Result.isFailure).length;

	// How many lose depends on timing; that none is lost or doubled does not.
	yield* say(
		`    eight deposits at once: ${won} written, ${lost} told to retry`,
	);

	yield* say("4. The read model catches up exactly once, whoever asks");

	const reads = yield* Effect.all(
		Array.from({ length: 5 }, () => catchUp),
		{ concurrency: "unbounded" },
	);

	const current = yield* Effect.promise(() =>
		db.all<BalanceRow>(
			"SELECT id, owner, balance, movements FROM account_balances ORDER BY id",
		),
	);

	yield* say(`    five catch-ups at once: ${balancesOf(current)}`);

	yield* say("5. Two requests for one username: exactly one registers");

	const store = yield* makeLibsqlTaggedEventStore(campusSource);

	const ana = yield* Effect.all(
		[
			Effect.result(register(store, "u-1", "ana")),
			Effect.result(register(store, "u-2", "ana")),
		],
		{ concurrency: "unbounded" },
	);

	const anaOk = ana.filter(Result.isSuccess).length;
	const anaOther = ana.find(Result.isFailure);

	yield* say(
		`    two concurrent registrations: ${anaOk} registered, the other answered ${anaOther !== undefined && Result.isFailure(anaOther) ? anaOther.failure._tag : "?"}`,
	);

	const again = yield* Effect.result(register(store, "u-3", "ana"));

	yield* say(
		`    u-3 as ana: ${Result.isFailure(again) ? again.failure._tag : "registered"}`,
	);

	yield* say("6. A deposit lands, and the model rebuilds from the log");

	yield* bus.dispatch({ _tag: "Deposit", id: "alice", amount: 5n });

	const projector = yield* makeSqliteBatchProjector(balances);
	const replayed = yield* projector.rebuild;

	const final = yield* Effect.promise(() =>
		db.all<BalanceRow>(
			"SELECT id, owner, balance, movements FROM account_balances ORDER BY id",
		),
	);

	yield* say(`    rebuilt from ${replayed} events: ${balancesOf(final)}`);

	if (
		balancesOf(final) !== `Alice: 75, Bob: ${30 + won}` ||
		refused._tag !== "InsufficientFunds" ||
		twice._tag !== "AccountAlreadyOpen" ||
		won < 1 ||
		won + lost !== race.length ||
		reads.length !== 5 ||
		anaOk !== 1 ||
		!Result.isFailure(again) ||
		again.failure._tag !== "UsernameTaken"
	) {
		throw new Error(`Unexpected outcome: ${balancesOf(final)}`);
	}
});

await Effect.runPromise(main.pipe(Effect.provide(app)));

// What it declares, described, and checked like the rest of its outcome.
expectDescribed(describeCampus("campus-libsql"), {
	aggregates: ["Campus"],
	personal: 0,
});
