/**
 * One process on Postgres: the same domain as the SQLite example, with what a
 * server database adds.
 *
 *   bun examples/pg-monolith/main.ts
 *   PG_DRIVER=bun bun examples/pg-monolith/main.ts
 *   DATABASE_URL=postgres://… bun examples/pg-monolith/main.ts
 *
 * Shows: a dispatch as one transaction with an inline read model, idempotent
 * dispatch, retries on concurrent writes, a second read model that follows the
 * log behind a checkpoint (woken by LISTEN/NOTIFY), read-your-writes, reading
 * the log, a rebuild, a read model that changes shape with no window in which
 * it is empty, what a transaction left open does to consumers — with the
 * metrics that show it — and an aggregate's end of life: a closed account
 * archived out of the rebuild, and another tombstoned for good.
 */
import { defineProjection, on } from "@lemol/framework/core";
import {
	type PgRepository,
	describeBlocker,
	installPgEventStore,
	installSchema,
	makePgEventStoreReader,
	makePgRepository,
	startPosition,
} from "@lemol/framework/eventstore-pg";
import { recordedEvents, recordingDecisions } from "@lemol/framework/inspect";
import { exportRecording } from "@lemol/framework/inspect-pg";
import {
	PgCommandBus,
	installPgCommandBus,
	makePgCommandBusLayer,
} from "@lemol/framework/monolith-pg";
import {
	installPgSubscriptions,
	makePgProjector,
} from "@lemol/framework/utils-pg";
import {
	Cause,
	Context,
	Deferred,
	Duration,
	Effect,
	Fiber,
	Layer,
	Metric,
	Schedule,
	Schema,
} from "effect";
import { SqlClient } from "effect/sql/SqlClient";
import {
	BALANCES_TABLE_SQL,
	balances,
	formatBalances,
	readBalances,
} from "../bank/balances-pg";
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
import { layerExampleDatabase } from "../bank/pg";
import { expectMasked, publishBundle } from "../inspect";

type AccountRepository = PgRepository<string, Account, AccountEvent>;

const AccountRepository = Context.Service<AccountRepository>(
	"examples/AccountRepository",
);

const Repository = Layer.effect(
	AccountRepository,
	makePgRepository<string, Account, AccountEvent>({
		...accountRepositoryConfig,
		snapshots: { codec: AccountSnapshot, schemaVersion: 1, every: 5 },
	}),
);

/**
 * A second read model, which may lag: how much each account has moved. It
 * follows the log behind a checkpoint instead of running in the dispatch.
 */
const movement = (id: string, amount: bigint) =>
	Effect.flatMap(
		Effect.service(SqlClient),
		(sql) =>
			sql`INSERT INTO account_turnover (id, moved, movements) VALUES (${id}, ${amount}, 1)
				ON CONFLICT (id) DO UPDATE SET moved = account_turnover.moved + excluded.moved, movements = account_turnover.movements + 1`,
	);

const turnover = defineProjection({
	name: "account_turnover",
	on: [
		on(accountSource, {
			Deposited: (event) => movement(event.id, event.amount),
			Withdrawn: (event) => movement(event.id, event.amount),
		}),
	],
	// Ids and amounts only: no declared field of the owner is kept here.
	forget: "nothing to do",
	reset: Effect.flatMap(
		Effect.service(SqlClient),
		(sql) => sql`TRUNCATE account_turnover`,
	),
});

const readTurnover = Effect.flatMap(
	Effect.service(SqlClient),
	(sql) =>
		sql<{
			id: string;
			moved: bigint;
			movements: number;
		}>`SELECT id, moved, movements FROM account_turnover ORDER BY id`,
);

/**
 * Version 2 of the balances model adds a column: each account's largest
 * deposit. It writes to tables of its own, built from the whole log while
 * version 1 goes on answering reads.
 */
const BALANCES_V2_TABLE_SQL = `CREATE TABLE IF NOT EXISTS account_balances_v2 (
  id TEXT PRIMARY KEY,
  owner TEXT NOT NULL,
  balance BIGINT NOT NULL,
  movements INTEGER NOT NULL DEFAULT 0,
  largest_deposit BIGINT NOT NULL DEFAULT 0
)`;

const balancesV2 = defineProjection({
	name: "account_balances",
	version: 2,
	on: [
		on(accountSource, {
			AccountOpened: (event) =>
				Effect.flatMap(
					Effect.service(SqlClient),
					(sql) =>
						sql`INSERT INTO account_balances_v2 (id, owner, balance) VALUES (${event.id}, ${event.owner}, 0)`,
				),
			Deposited: (event) =>
				Effect.flatMap(
					Effect.service(SqlClient),
					(sql) =>
						sql`UPDATE account_balances_v2 SET balance = balance + ${event.amount}, movements = movements + 1,
							largest_deposit = greatest(largest_deposit, ${event.amount}) WHERE id = ${event.id}`,
				),
			Withdrawn: (event) =>
				Effect.flatMap(
					Effect.service(SqlClient),
					(sql) =>
						sql`UPDATE account_balances_v2 SET balance = balance - ${event.amount}, movements = movements + 1 WHERE id = ${event.id}`,
				),
		}),
	],
	forget: (subject) =>
		Effect.flatMap(
			Effect.service(SqlClient),
			(sql) => sql`DELETE FROM account_balances_v2 WHERE id = ${subject}`,
		),
	reset: Effect.flatMap(
		Effect.service(SqlClient),
		(sql) => sql`TRUNCATE account_balances_v2`,
	),
});

const readBalancesV2 = Effect.flatMap(
	Effect.service(SqlClient),
	(sql) =>
		sql<{
			id: string;
			balance: bigint;
			largest_deposit: bigint;
		}>`SELECT id, balance, largest_deposit FROM account_balances_v2 ORDER BY id`,
);

class CustomerRegistered extends Schema.Class<CustomerRegistered>(
	"CustomerRegistered",
)({
	_tag: Schema.Literal("CustomerRegistered"),
	id: Schema.String,
	email: Schema.String,
}) {}

const CustomerEventCodec = Schema.Union([CustomerRegistered]);

const customerSource = {
	aggregateType: "Customer",
	events: CustomerEventCodec,
	schemaVersion: 1,
} as const;

const customerEmails = defineProjection({
	name: "customer_emails",
	on: [
		on(customerSource, {
			CustomerRegistered: (event) =>
				Effect.flatMap(
					Effect.service(SqlClient),
					(sql) =>
						sql`INSERT INTO customer_emails (id, email) VALUES (${event.id}, ${event.email})`,
				),
		}),
	],
});

const Bus = PgCommandBus<AccountCommand, AccountError>();

const App = makePgCommandBusLayer<
	AccountCommand,
	AccountError,
	AccountRepository
>({
	workflows: accountWorkflows(AccountRepository),
	// Inline: in the dispatch's transaction, never behind. Version 2 is
	// listed too, and skipped until it has been built and goes live.
	projections: [balances, balancesV2],
	// A stale write is decided again against the new state.
	conflictRetry: Schedule.spaced("5 millis"),
}).pipe(
	Layer.provideMerge(Repository),
	Layer.provideMerge(layerExampleDatabase("example_pg_monolith")),
);

const program = Effect.gen(function* () {
	// Idempotent, safe on every start and from every instance at once.
	yield* installPgEventStore();
	yield* installPgCommandBus();
	yield* installPgSubscriptions();
	yield* installSchema([
		BALANCES_TABLE_SQL,
		BALANCES_V2_TABLE_SQL,
		"CREATE TABLE IF NOT EXISTS maintenance_notes (note TEXT NOT NULL)",
		`CREATE TABLE IF NOT EXISTS account_turnover (
			id TEXT PRIMARY KEY,
			moved BIGINT NOT NULL,
			movements INTEGER NOT NULL
		)`,
		`CREATE TABLE IF NOT EXISTS customer_emails (
			id TEXT PRIMARY KEY,
			email TEXT NOT NULL CONSTRAINT customer_emails_email_key UNIQUE
		)`,
	]);

	const bus = yield* Effect.service(Bus);

	yield* say(
		"1. Commands become events; the inline read model commits with them",
	);
	yield* bus.dispatch({ _tag: "OpenAccount", id: "alice", owner: "Alice" });
	yield* bus.dispatch({ _tag: "OpenAccount", id: "bob", owner: "Bob" });
	yield* bus.dispatch({ _tag: "Deposit", id: "alice", amount: 100n });
	yield* bus.dispatch({
		_tag: "Transfer",
		from: "alice",
		to: "bob",
		amount: 30n,
	});
	yield* say(`    ${formatBalances(yield* readBalances)}`);

	yield* say("2. A dispatch with an idempotency key happens once");

	for (const attempt of [1, 2, 3]) {
		yield* bus.dispatch(
			{ _tag: "Deposit", id: "bob", amount: 5n },
			{ idempotencyKey: "request-42", actor: `retry ${attempt}` },
		);
	}

	yield* say(
		`    three deliveries, one deposit: ${formatBalances(yield* readBalances)}`,
	);

	yield* say("3. Concurrent writers to one aggregate are retried, not lost");
	yield* Effect.all(
		Array.from({ length: 10 }, () =>
			bus.dispatch({ _tag: "Deposit", id: "alice", amount: 1n }),
		),
		{ concurrency: "unbounded" },
	);
	yield* say(
		`    ten deposits at once: ${formatBalances(yield* readBalances)}`,
	);

	yield* say("4. What the domain refuses leaves nothing behind");

	const refused = yield* Effect.flip(
		bus.dispatch({ _tag: "Transfer", from: "bob", to: "alice", amount: 999n }),
	);

	yield* say(`    refused: ${refused._tag}`);

	yield* say("5. A read model behind a checkpoint follows the log");

	const projector = yield* makePgProjector(turnover);

	// In a server this runs for the life of the process (`layerPgProjector`),
	// on every instance: they compete for the checkpoint, and each event is
	// applied once, by whichever has it.
	yield* Effect.forkScoped(projector.run());
	yield* bus.dispatch({ _tag: "Withdraw", id: "bob", amount: 15n });
	// Read your writes: returns once everything committed so far is applied.
	yield* projector.catchUp;

	const moved = yield* readTurnover;

	yield* say(
		`    ${moved.map((row) => `${row.id} moved ${row.moved} in ${row.movements}`).join(", ")}`,
	);

	yield* say(
		"6. The log is the source of truth, and a read model can be rebuilt",
	);

	const reader = yield* makePgEventStoreReader();
	const batch = yield* reader.readAll(startPosition, { limit: 1000 });
	const replayed = yield* projector.rebuild;

	yield* say(
		`    ${batch.events.length} events in the log; turnover rebuilt from ${replayed}`,
	);

	yield* say(
		"7. A read model changes shape beside the live one, never empty meanwhile",
	);

	const nextBalances = yield* makePgProjector(balancesV2);
	let reads = 0;
	let empty = 0;

	// The application reads version 1 throughout…
	const reading = yield* Effect.forkChild(
		Effect.forever(
			Effect.map(readBalances, (rows) => {
				reads += 1;

				if (rows.length === 0) empty += 1;
			}),
		),
	);

	let deposited = 0;

	// …while commands keep arriving, before, during and after the handover.
	const depositing = yield* Effect.forkChild(
		Effect.forEach(
			Array.from({ length: 40 }, (_, n) => n),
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
				),
			{ concurrency: 2, discard: true },
		),
	);

	// From the beginning of the log, behind a checkpoint of its own.
	const built = yield* nextBalances.catchUp;
	// The bus applies version 2 in each dispatch from here on, as it does
	// version 1, and its projector stops. Dispatches that skipped it commit
	// first; the ones after apply it.
	const handedOver = yield* nextBalances.goLive;
	const beforeHandover = deposited;

	yield* Fiber.join(depositing);
	yield* Fiber.interrupt(reading);

	const switched = yield* readBalancesV2;

	yield* say(
		`    version 2 built from ${built + handedOver} events while version 1 answered ${reads} reads, ${empty} of them empty`,
	);
	yield* say(
		`    ${beforeHandover} of 40 deposits were in when it went live; the bus fed version 2 the rest`,
	);
	yield* say(
		`    ${switched.map((row) => `${row.id} ${row.balance}, largest deposit ${row.largest_deposit}`).join("; ")}`,
	);

	yield* say(
		"8. A transaction left open holds every consumer back, and says so",
	);

	// Catch turnover up on step 7's deposits first, so the deposit below is
	// what sits behind the open transaction.
	yield* projector.catchUp;

	const sql = yield* SqlClient;
	const opened = yield* Deferred.make<void>();
	const end = yield* Deferred.make<void>();

	// A forgotten BEGIN in a console: it wrote, and then nobody committed.
	const forgotten = yield* Effect.forkChild(
		sql.withTransaction(
			Effect.gen(function* () {
				yield* sql`SELECT set_config('application_name', 'forgotten-begin', true)`;
				yield* sql`INSERT INTO maintenance_notes (note) VALUES ('started a fix')`;
				yield* Deferred.succeed(opened, undefined);
				yield* Deferred.await(end);
			}),
		),
	);

	yield* Deferred.await(opened);
	yield* bus.dispatch({ _tag: "Deposit", id: "bob", amount: 5n });
	yield* Effect.sleep("300 millis");

	const waiting = yield* projector.lag;
	const blocker = yield* reader.horizonBlocker;

	yield* say(
		`    the deposit is committed, but turnover is ${Duration.format(waiting.behind)} behind (settled: ${waiting.settled})`,
	);
	yield* say(
		`    waiting for ${blocker === undefined ? "nothing" : describeBlocker(blocker)}`,
	);

	yield* Deferred.succeed(end, undefined);
	yield* Fiber.join(forgotten);
	yield* projector.catchUp;

	const after = yield* projector.lag;
	const cleared = yield* reader.horizonBlocker;

	yield* say(
		`    once it commits: ${Duration.format(after.behind)} behind, waiting for ${cleared === undefined ? "nothing" : describeBlocker(cleared)}`,
	);

	yield* say("    the metrics recorded along the way:");

	for (const metric of yield* Metric.snapshot) {
		if (!metric.id.startsWith("framework_")) continue;

		const state = metric.state as {
			readonly count?: unknown;
			readonly value?: unknown;
		};

		const split = Object.entries(metric.attributes ?? {}).map(
			([key, value]) => `${key}=${value}`,
		);

		yield* say(
			`      ${metric.id}{${split.join(",")}} ${state.count ?? state.value}`,
		);
	}

	const live = yield* readBalances;
	const next = yield* readBalancesV2;

	yield* say(
		"9. A closed account leaves the hot path; a deleted one cannot come back",
	);

	const repository = yield* Effect.service(AccountRepository);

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
	yield* repository.archive("dave");

	const balancesProjector = yield* makePgProjector(balances);
	const withoutArchived = yield* balancesProjector.rebuild;
	const afterArchive = yield* readBalances;

	yield* say(
		`    rebuilt without the archived account: ${afterArchive.map((row) => row.id).join(", ")} (${withoutArchived} events)`,
	);

	const dave = yield* repository.load("dave");

	yield* say(
		`    dave still loads: ${dave.state.closed ? "closed" : "open"} at version ${dave.version}`,
	);

	// Erin's account says goodbye, and then it is gone, events, snapshot and
	// all, and the id with it: loading is refused, and so is writing.
	yield* bus.dispatch({ _tag: "CloseAccount", id: "erin" });
	yield* repository.tombstone("erin");

	const loadErin = yield* Effect.flip(repository.load("erin"));

	const reopenErin = yield* Effect.flip(
		bus.dispatch({ _tag: "OpenAccount", id: "erin", owner: "Erin" }),
	);

	yield* say(`    erin: load ${loadErin._tag}, write ${reopenErin._tag}`);

	// The read model is the application's: the tombstone erased nothing in it.
	const remembered = yield* readBalances;

	yield* say(`    the read model still holds ${formatBalances(remembered)}`);

	// The next deploy reads `account_balances_v2` and lists only version 2;
	// then what version 1 kept goes, and its table is the application's to drop.
	yield* nextBalances.retire(1);

	yield* say(
		"10. A failing consumer under failureText: 'safe' names the constraint, not the value",
	);

	const customerRepo = yield* makePgRepository({
		aggregateType: "Customer",
		events: CustomerEventCodec,
		schemaVersion: 1,
		evolve: (
			state: { readonly email?: string },
			event: CustomerRegistered,
		) => ({
			email: event.email,
		}),
		initial: () => ({}),
	});

	const email = "ada@example.org";
	const emptyMeta = {
		correlationId: "example-10",
		causationId: null,
		actor: null,
	};

	yield* customerRepo.save(
		"cus-1",
		0,
		[
			new CustomerRegistered({
				_tag: "CustomerRegistered",
				id: "cus-1",
				email,
			}),
		],
		emptyMeta,
	);
	yield* customerRepo.save(
		"cus-2",
		0,
		[
			new CustomerRegistered({
				_tag: "CustomerRegistered",
				id: "cus-2",
				email,
			}),
		],
		emptyMeta,
	);

	const emailProjector = yield* makePgProjector(customerEmails);
	let reportedCause = "";

	yield* Effect.forkScoped(
		emailProjector.run({
			deadLetterAfter: 2,
			park: "aggregate",
			failureText: "safe",
			retrySchedule: Schedule.spaced("10 millis"),
			pollInterval: "10 millis",
			onFailure: (cause) =>
				Effect.sync(() => {
					reportedCause = Cause.pretty(cause);
				}),
		}),
	);

	let parkedEmails = yield* emailProjector.parked;

	while (parkedEmails.length === 0) {
		yield* Effect.sleep("10 millis");
		parkedEmails = yield* emailProjector.parked;
	}

	const parkedCustomer = parkedEmails[0]!;

	yield* say(
		`    parked ${parkedCustomer.aggregateId}: ${parkedCustomer.error}`,
	);

	// The run as a recording, read from the tables: the log with its archived
	// events, the tombstone, and each consumer's place — the one that parked a
	// customer among them. The customers' events are of a source this export
	// was not given, so it tells that they happened and nothing they hold.
	const recording = yield* exportRecording({
		system: "bank-pg",
		title: "One process on Postgres",
		sources: [accountSource],
		models: { Account: accountModel },
		consumers: {
			account_balances: "projection",
			account_turnover: "projection",
			customer_emails: "projection",
		},
	});

	const description = describeBank({
		name: "bank-pg",
		projections: [
			{ projection: balances, runs: "inline" },
			{ projection: balancesV2, runs: "inline" },
			{ projection: turnover, runs: "checkpoint" },
		],
		decisions: recordingDecisions(recording),
	});

	expectMasked(recording, ['"Alice"', '"Dave"', '"Erin"', email]);
	publishBundle("bank-pg", description, [recording]);

	const emailsConsumer = recording.entries.find(
		(entry) => entry.kind === "consumer" && entry.name === "customer_emails",
	);

	return {
		inspected: {
			parked:
				emailsConsumer?.kind === "consumer"
					? (emailsConsumer.parked ?? []).join()
					: "",
			tombstoned: recording.entries.some(
				(entry) => entry.kind === "lifecycle" && entry.op === "tombstone",
			),
			withheld: recordedEvents(recording).filter(
				(event) => event.aggregateType === "Customer",
			).length,
		},
		balances: live,
		events: batch.events.length,
		reads,
		empty,
		// Version 2 has the same balances, and the column version 1 lacks.
		same:
			next.map((row) => `${row.id}:${row.balance}`).join() ===
				live.map((row) => `${row.id}:${row.balance}`).join() &&
			next.every((row) => row.largest_deposit > 0n),
		blocked: blocker?.application === "forgotten-begin" && !waiting.settled,
		// Another session may be writing by now, the projector among them; the
		// forgotten transaction is what must be gone.
		cleared:
			cleared?.application !== "forgotten-begin" &&
			Duration.toMillis(after.behind) === 0,
		lifecycle: {
			afterArchive: afterArchive.map((row) => row.id).join(),
			dave: `${dave.state.closed}@${dave.version}`,
			loadRefused: loadErin._tag,
			writeRefused: reopenErin._tag,
			remembered: remembered.some((row) => row.owner === "Erin"),
		},
		safeFailure: {
			error: parkedCustomer.error,
			reported: reportedCause.length > 0,
			email,
		},
	};
});

const result = await Effect.runPromise(
	Effect.scoped(program).pipe(Effect.provide(App)),
);

if (
	result.balances.map((row) => row.balance).join() !== "158,102" ||
	result.events !== 17 ||
	result.reads === 0 ||
	result.empty !== 0 ||
	!result.same ||
	!result.blocked ||
	!result.cleared
) {
	throw new Error(
		`Unexpected outcome: ${formatBalances(result.balances)}, ${result.events} events, ${result.empty} of ${result.reads} reads empty, versions alike ${result.same}, blocked ${result.blocked}, cleared ${result.cleared}`,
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

if (
	result.inspected.parked !== "Customer/cus-2" ||
	!result.inspected.tombstoned ||
	result.inspected.withheld !== 2
) {
	throw new Error(`Unexpected recording: ${JSON.stringify(result.inspected)}`);
}

if (
	!result.safeFailure.error.includes("23505") ||
	!result.safeFailure.error.includes("customer_emails_email_key") ||
	result.safeFailure.error.includes(result.safeFailure.email) ||
	!result.safeFailure.reported
) {
	throw new Error(
		`Unexpected safe failure: ${JSON.stringify(result.safeFailure)}`,
	);
}
