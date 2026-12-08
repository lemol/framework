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
 * the log, a rebuild, and what a transaction left open does to consumers —
 * with the metrics that show it.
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
	Context,
	Deferred,
	Duration,
	Effect,
	Fiber,
	Layer,
	Metric,
	Schedule,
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
import { layerExampleDatabase } from "../bank/pg";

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

const Bus = PgCommandBus<AccountCommand, AccountError>();

const App = makePgCommandBusLayer<
	AccountCommand,
	AccountError,
	AccountRepository
>({
	workflows: accountWorkflows(AccountRepository),
	// Inline: in the dispatch's transaction, never behind.
	projections: [balances],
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
		"CREATE TABLE IF NOT EXISTS maintenance_notes (note TEXT NOT NULL)",
		`CREATE TABLE IF NOT EXISTS account_turnover (
			id TEXT PRIMARY KEY,
			moved BIGINT NOT NULL,
			movements INTEGER NOT NULL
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
		"7. A transaction left open holds every consumer back, and says so",
	);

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

	return {
		balances: yield* readBalances,
		events: batch.events.length,
		blocked: blocker?.application === "forgotten-begin" && !waiting.settled,
		// Another session may be writing by now, the projector among them; the
		// forgotten transaction is what must be gone.
		cleared:
			cleared?.application !== "forgotten-begin" &&
			Duration.toMillis(after.behind) === 0,
	};
});

const result = await Effect.runPromise(
	Effect.scoped(program).pipe(Effect.provide(App)),
);

if (
	result.balances.map((row) => row.balance).join() !== "80,25" ||
	result.events !== 17 ||
	!result.blocked ||
	!result.cleared
) {
	throw new Error(
		`Unexpected outcome: ${formatBalances(result.balances)}, ${result.events} events, blocked ${result.blocked}, cleared ${result.cleared}`,
	);
}
