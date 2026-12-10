/**
 * One process, one SQLite file: the simplest complete setup.
 *
 *   bun examples/sqlite-monolith/main.ts
 *   SQLITE_DRIVER=node bun examples/sqlite-monolith/main.ts
 *
 * Shows: a command bus where a dispatch is one transaction, a read model that
 * commits with the events, a cascade over two aggregates, refusals that leave
 * nothing behind, optimistic concurrency, snapshots, reading the log,
 * rebuilding a read model from it, a read model that changes shape with
 * no window in which it is empty, and an aggregate's end of life: a closed
 * account archived out of the rebuild, and another tombstoned for good.
 */
import { CommandBus, defineProjection, on } from "@lemol/framework/core";
import {
	SQLiteEventStoreReader,
	type SQLiteRepository,
	SqliteDatabase,
	makeSQLiteRepository,
} from "@lemol/framework/eventstore-sqlite";
import { layerSqlite as layerBunSqlite } from "@lemol/framework/eventstore-sqlite/bun-sqlite";
import { layerSqlite as layerNodeSqlite } from "@lemol/framework/eventstore-sqlite/node-sqlite";
import {
	makeSpanRecorder,
	recordedEvents,
	recordingDecisions,
} from "@lemol/framework/inspect";
import { exportRecording } from "@lemol/framework/inspect-sqlite";
import { makeCommandBusLayer } from "@lemol/framework/monolith-sqlite";
import {
	execute,
	makeSqliteEventStoreSchemaSql,
	makeSqliteProjector,
	query,
} from "@lemol/framework/utils-sqlite";
import { Context, Effect, Fiber, Layer, Result } from "effect";
import {
	BALANCES_TABLE_SQL,
	type BalanceRow,
	balances,
	formatBalances,
} from "../bank/balances-sqlite";
import {
	type Account,
	type AccountCommand,
	type AccountError,
	type AccountEvent,
	AccountSnapshot,
	accountRepositoryConfig,
	accountSource,
	accountWorkflows,
	say,
} from "../bank/domain";
import { accountModel, describeBank } from "../bank/inspect";
import { expectMasked, publishBundle } from "../inspect";

// Changing drivers is changing which module `layerSqlite` comes from.
const layerSqlite =
	process.env.SQLITE_DRIVER === "node" ? layerNodeSqlite : layerBunSqlite;

/**
 * Version 2 of the balances model adds a column: each account's largest
 * deposit. It writes to a table of its own, built from the whole log while
 * version 1 goes on answering reads.
 */
const BALANCES_V2_TABLE_SQL = `CREATE TABLE IF NOT EXISTS account_balances_v2 (
  id TEXT PRIMARY KEY,
  owner TEXT NOT NULL,
  balance INTEGER NOT NULL,
  movements INTEGER NOT NULL DEFAULT 0,
  largest_deposit INTEGER NOT NULL DEFAULT 0
)`;

const balancesV2 = defineProjection({
	name: "account_balances",
	version: 2,
	on: [
		on(accountSource, {
			AccountOpened: (event) =>
				execute(
					"INSERT INTO account_balances_v2 (id, owner, balance) VALUES (?, ?, 0)",
					event.id,
					event.owner,
				),
			Deposited: (event) =>
				execute(
					"UPDATE account_balances_v2 SET balance = balance + ?, movements = movements + 1, largest_deposit = max(largest_deposit, ?) WHERE id = ?",
					event.amount,
					event.amount,
					event.id,
				),
			Withdrawn: (event) =>
				execute(
					"UPDATE account_balances_v2 SET balance = balance - ?, movements = movements + 1 WHERE id = ?",
					event.amount,
					event.id,
				),
		}),
	],
	forget: (subject) =>
		execute("DELETE FROM account_balances_v2 WHERE id = ?", subject),
	reset: execute("DELETE FROM account_balances_v2"),
});

const Database = layerSqlite({
	dbPath: process.env.SQLITE_PATH ?? ":memory:",
	schemaStatements: [
		// With `projection_versions`, where version 2 is marked live.
		...makeSqliteEventStoreSchemaSql({ snapshotTables: ["account_snapshots"] }),
		BALANCES_TABLE_SQL,
		BALANCES_V2_TABLE_SQL,
	],
});

type AccountRepository = SQLiteRepository<string, Account, AccountEvent>;

const AccountRepository = Context.Service<AccountRepository>(
	"examples/AccountRepository",
);

const Repository = Layer.effect(
	AccountRepository,
	makeSQLiteRepository({
		...accountRepositoryConfig,
		tableName: "events",
		// A long-lived aggregate loads from its last snapshot, not from event one.
		snapshots: {
			tableName: "account_snapshots",
			codec: AccountSnapshot,
			schemaVersion: 1,
			every: 3,
		},
	}),
);

const Bus = CommandBus<AccountCommand, AccountError>();

const BusLive = Layer.unwrap(
	Effect.gen(function* () {
		const projector = yield* makeSqliteProjector(balances);
		const projectorV2 = yield* makeSqliteProjector(balancesV2);

		return makeCommandBusLayer<
			AccountCommand,
			AccountError,
			AccountRepository | SqliteDatabase
		>({
			workflows: accountWorkflows(AccountRepository),
			// In the dispatch's transaction: the read model is never behind.
			// Version 2 is listed too, and does nothing until it has been built
			// and goes live.
			transactionalListeners: [projector.inline, projectorV2.inline],
			// After it: for what must not be undone with it, like sending mail.
			postCommitListeners: [
				(events) => say(`    committed ${events.length} event(s)`),
			],
		});
	}),
);

const App = BusLive.pipe(
	Layer.provideMerge(Repository),
	Layer.provideMerge(Database),
);

const readBalances = query<BalanceRow>(
	"SELECT id, owner, balance, movements FROM account_balances ORDER BY id",
);

const readBalancesV2 = query<BalanceRow & { largest_deposit: bigint }>(
	"SELECT id, owner, balance, movements, largest_deposit FROM account_balances_v2 ORDER BY id",
);

const program = Effect.gen(function* () {
	const bus = yield* Effect.service(Bus);
	const repository = yield* Effect.service(AccountRepository);
	const db = yield* Effect.service(SqliteDatabase);

	yield* say("1. Commands become events, and the read model follows at once");
	yield* bus.dispatch({ _tag: "OpenAccount", id: "alice", owner: "Alice" });
	yield* bus.dispatch({ _tag: "OpenAccount", id: "bob", owner: "Bob" });
	yield* bus.dispatch({ _tag: "Deposit", id: "alice", amount: 100n });
	yield* say(`    ${formatBalances(yield* readBalances)}`);

	yield* say("2. A transfer touches two aggregates in one transaction");
	yield* bus.dispatch({
		_tag: "Transfer",
		from: "alice",
		to: "bob",
		amount: 30n,
	});
	yield* say(`    ${formatBalances(yield* readBalances)}`);

	yield* say("3. What the domain refuses leaves nothing behind");

	const overdraft = yield* Effect.flip(
		bus.dispatch({ _tag: "Withdraw", id: "bob", amount: 500n }),
	);

	// The withdrawal would succeed; the deposit to a missing account does not,
	// and the withdrawal is undone with it.
	const nowhere = yield* Effect.flip(
		bus.dispatch({ _tag: "Transfer", from: "alice", to: "carol", amount: 10n }),
	);

	yield* say(`    refused: ${overdraft._tag}, then ${nowhere._tag}`);
	yield* say(`    ${formatBalances(yield* readBalances)}`);

	yield* say("4. A writer with a stale version is told so");

	const alice = yield* Effect.fromResult(repository.load("alice"));

	const stale = repository.save(
		"alice",
		alice.version - 1,
		[{ _tag: "Deposited", id: "alice", amount: 1n }],
		{ correlationId: "example", causationId: "manual", actor: null },
	);

	yield* say(
		`    alice is at version ${alice.version}; writing at ${alice.version - 1}: ${Result.isFailure(stale) ? stale.failure._tag : "accepted"}`,
	);

	yield* say("5. The log is the source of truth");

	const log = yield* Effect.fromResult(
		new SQLiteEventStoreReader(db).readAll(0),
	);

	for (const event of log) {
		yield* say(
			`    #${event.globalSeq} ${event.aggregateId} v${event.version} ${event.eventType}`,
		);
	}

	const snapshots = yield* query<{ aggregate_id: string; version: bigint }>(
		"SELECT aggregate_id, MAX(version) AS version FROM account_snapshots GROUP BY aggregate_id",
	);

	yield* say(
		`    snapshots: ${snapshots.map((row) => `${row.aggregate_id}@v${row.version}`).join(", ") || "none yet"}`,
	);

	yield* say("6. A read model can always be rebuilt from the log");
	yield* execute("UPDATE account_balances SET balance = -1");
	yield* say(`    damaged: ${formatBalances(yield* readBalances)}`);

	const projector = yield* makeSqliteProjector(balances);
	const replayed = yield* projector.rebuild;

	yield* say(
		`    rebuilt from ${replayed} events: ${formatBalances(yield* readBalances)}`,
	);

	const rebuilt = yield* readBalances;

	yield* say(
		"7. A read model changes shape beside the live one, never empty meanwhile",
	);

	// Small batches, so that commands land between them.
	const nextBalances = yield* makeSqliteProjector(balancesV2, {
		batchSize: 4,
	});

	let reads = 0;
	let empty = 0;

	// The application reads version 1 throughout…
	const reading = yield* Effect.forkChild(
		Effect.forever(
			Effect.andThen(
				Effect.map(readBalances, (rows) => {
					reads += 1;

					if (rows.length === 0) empty += 1;
				}),
				Effect.yieldNow,
			),
		),
	);

	let deposited = 0;

	// …while commands keep arriving, before, during and after the handover.
	const depositing = yield* Effect.forkChild(
		Effect.forEach(
			Array.from({ length: DEPOSITS }, (_, n) => n),
			(n) =>
				Effect.andThen(
					bus.dispatch({
						_tag: "Deposit",
						id: n % 2 === 0 ? "alice" : "bob",
						amount: BigInt(1 + (n % 7)),
					}),
					Effect.sync(() => {
						deposited += 1;
					}),
				).pipe(Effect.andThen(Effect.yieldNow)),
			{ discard: true },
		),
	);

	/** Gives way until that many deposits are in. */
	const until = (count: number) =>
		Effect.whileLoop({
			while: () => deposited < count,
			body: () => Effect.yieldNow,
			step: () => {},
		});

	// From the beginning of the log, behind a checkpoint of its own, while
	// the bus skips version 2.
	yield* until(DEPOSITS / 3);

	const built = yield* nextBalances.catchUp;

	// Then the rest and the mark in one transaction. SQLite lets one writer in
	// at a time, so every dispatch before it skipped version 2 and every one
	// after applies it.
	yield* until((2 * DEPOSITS) / 3);

	const handedOver = yield* nextBalances.goLive;
	const beforeHandover = deposited;

	yield* Fiber.join(depositing);
	yield* Fiber.interrupt(reading);

	const live = yield* readBalances;
	const switched = yield* readBalancesV2;

	yield* say(
		`    version 2 built from ${built} log entries, ${handedOver} more in the handover, while version 1 answered ${reads} reads, ${empty} of them empty`,
	);
	yield* say(
		`    ${beforeHandover} of ${DEPOSITS} deposits were in when it went live; the bus fed version 2 the rest`,
	);
	yield* say(
		`    ${switched.map((row) => `${row.id} ${row.balance}, largest deposit ${row.largest_deposit}`).join("; ")}`,
	);

	yield* say(
		"8. A closed account leaves the hot path; a deleted one cannot come back",
	);

	// Dave empties his account and closes it: the closing event is the
	// domain's goodbye, which every consumer reads before the account goes.
	yield* bus.dispatch({ _tag: "OpenAccount", id: "dave", owner: "Dave" });
	yield* bus.dispatch({ _tag: "Deposit", id: "dave", amount: 25n });
	yield* bus.dispatch({ _tag: "Withdraw", id: "dave", amount: 25n });
	yield* bus.dispatch({ _tag: "CloseAccount", id: "dave" });
	yield* bus.dispatch({ _tag: "OpenAccount", id: "erin", owner: "Erin" });
	yield* say(`    ${formatBalances(yield* readBalances)}`);

	// Archived: its events stay in the log, at their positions, but readers,
	// subscriptions and rebuilds skip them unless asked to include them.
	yield* Effect.fromResult(repository.archive("dave"));

	const withoutArchived = yield* projector.rebuild;
	const afterArchive = yield* readBalances;

	yield* say(
		`    rebuilt without the archived account: ${afterArchive.map((row) => row.id).join(", ")} (${withoutArchived} events)`,
	);

	const dave = yield* Effect.fromResult(repository.load("dave"));

	yield* say(
		`    dave still loads: ${dave.state.closed ? "closed" : "open"} at version ${dave.version}`,
	);

	// Erin's account says goodbye, and then it is gone, events, snapshot and
	// all, and the id with it: loading is refused, and so is writing.
	yield* bus.dispatch({ _tag: "CloseAccount", id: "erin" });
	yield* Effect.fromResult(repository.tombstone("erin"));

	const loadErin = repository.load("erin");

	const reopenErin = yield* Effect.flip(
		bus.dispatch({ _tag: "OpenAccount", id: "erin", owner: "Erin" }),
	);

	const loadRefused = Result.isFailure(loadErin)
		? loadErin.failure._tag
		: "loaded";

	yield* say(`    erin: load ${loadRefused}, write ${reopenErin._tag}`);

	// The read model is the application's: the tombstone erased nothing in it.
	const remembered = yield* readBalances;

	yield* say(`    the read model still holds ${formatBalances(remembered)}`);

	// The next deploy reads `account_balances_v2` and lists only version 2.
	// Then, and not before, what version 1 kept goes: a bus that still listed
	// it would fail its next dispatch with no checkpoint. Its table is the
	// application's to drop.
	yield* nextBalances.retire(1);

	// The run as the inspector shows it: the log with its archived events,
	// each dispatch and what it stored or why it was refused, and where every
	// read model stands. The holders' names are declared personal, so the
	// recording holds their category and not their value.
	const recording = yield* exportRecording({
		system: "bank",
		title: "One process, one SQLite file",
		sources: [accountSource],
		models: { Account: accountModel },
		dispatches: recorder.dispatches(),
		spans: recorder.spans(),
		consumers: { account_balances: "projection" },
	});

	const description = describeBank({
		name: "bank",
		projections: [
			{ projection: balances, runs: "inline" },
			{ projection: balancesV2, runs: "inline" },
		],
		decisions: recordingDecisions(recording),
	});

	expectMasked(recording, ['"Alice"', '"Dave"', '"Erin"']);
	publishBundle("bank", description, [recording]);

	return {
		inspected: {
			commands: description.commands.map((command) => command.type).join(),
			findings: description.findings.map((finding) => finding.rule).join(),
			refused: recording.entries
				.flatMap((entry) =>
					entry.kind === "dispatch" && entry.outcome.status === "refused"
						? [entry.outcome.error]
						: [],
				)
				.join(),
			archived: recordedEvents(recording).filter(
				(event) => event.archived === true,
			).length,
			tombstoned: recording.entries.some(
				(entry) => entry.kind === "lifecycle" && entry.op === "tombstone",
			),
		},
		rebuilt,
		live,
		switched,
		empty,
		lifecycle: {
			afterArchive: afterArchive.map((row) => row.id).join(),
			dave: `${dave.state.closed}@${dave.version}`,
			loadRefused,
			writeRefused: reopenErin._tag,
			remembered: remembered.some((row) => row.owner === "Erin"),
		},
	};
});

const DEPOSITS = 12;

/** Keeps the spans of the run, which is where a refusal is told. */
const recorder = makeSpanRecorder();

const result = await Effect.runPromise(
	program.pipe(Effect.provide(App), Effect.provide(recorder.layer)),
);

if (result.rebuilt.map((row) => Number(row.balance)).join() !== "70,30") {
	throw new Error(`Unexpected balances: ${formatBalances(result.rebuilt)}`);
}

// Every deposit is in both versions, once.
const deposits = Array.from({ length: DEPOSITS }, (_, n) => 1 + (n % 7)).reduce(
	(all, amount) => all + amount,
	0,
);

const total = (rows: ReadonlyArray<BalanceRow>) =>
	rows.reduce((all, row) => all + Number(row.balance), 0);

const same = (row: BalanceRow) =>
	`${row.id}:${Number(row.balance)}:${Number(row.movements)}`;

if (
	result.empty !== 0 ||
	total(result.live) !== 100 + deposits ||
	result.live.map(same).join() !== result.switched.map(same).join() ||
	result.switched.map((row) => Number(row.largest_deposit)).join() !== "100,30"
) {
	throw new Error(
		`Version 2 does not match version 1: ${formatBalances(result.live)} against ${formatBalances(result.switched)}`,
	);
}

// Archived: out of the rebuild, still loadable. Tombstoned: refused both ways,
// while the read model keeps what it was given.
if (
	result.lifecycle.afterArchive !== "alice,bob,erin" ||
	result.lifecycle.dave !== "true@4" ||
	result.lifecycle.loadRefused !== "StreamDeleted" ||
	result.lifecycle.writeRefused !== "StreamDeleted" ||
	!result.lifecycle.remembered
) {
	throw new Error(`Unexpected lifecycle: ${JSON.stringify(result.lifecycle)}`);
}

// The example describes itself, and its recording tells the same story the
// output did: what was refused, what was archived, what was deleted.
if (
	result.inspected.commands !==
		"OpenAccount,Deposit,Withdraw,CloseAccount,Transfer" ||
	result.inspected.refused !==
		"InsufficientFunds,AccountNotOpen,StreamDeleted" ||
	result.inspected.archived !== 4 ||
	!result.inspected.tombstoned
) {
	throw new Error(`Unexpected inspection: ${JSON.stringify(result.inspected)}`);
}
