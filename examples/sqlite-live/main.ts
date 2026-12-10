/**
 * A running system, read while it runs.
 *
 *   bun examples/sqlite-live/main.ts
 *   INSPECT_SERVE=4700 bun examples/sqlite-live/main.ts
 *
 * Shows: `inspectHandler` mounted in the process that owns the store, the
 * description and the recording answered over HTTP, a reader who holds the
 * log through a position asking only for the rest, a stream that says when
 * the recording has moved, a refusal told from the dispatch's span, and that
 * the endpoint only reads.
 *
 * With `INSPECT_SERVE` set to a port it stays up and goes on dispatching, for
 * a viewer to follow:
 *
 *   INSPECT_LIVE=http://localhost:4700/_inspect bun --cwd apps/inspector dev
 */
import { CommandBus } from "@lemol/framework/core";
import {
	type SQLiteRepository,
	type SqliteDatabase,
	makeSQLiteRepository,
} from "@lemol/framework/eventstore-sqlite";
import { layerSqlite as layerBunSqlite } from "@lemol/framework/eventstore-sqlite/bun-sqlite";
import { layerSqlite as layerNodeSqlite } from "@lemol/framework/eventstore-sqlite/node-sqlite";
import {
	type InspectRevision,
	type Recording,
	decodeBundle,
	inspectHandler,
	makeSpanRecorder,
	recordedEvents,
} from "@lemol/framework/inspect";
import { exportRecording } from "@lemol/framework/inspect-sqlite";
import { makeCommandBusLayer } from "@lemol/framework/monolith-sqlite";
import {
	makeSqliteEventStoreSchemaSql,
	makeSqliteProjector,
} from "@lemol/framework/utils-sqlite";
import { Context, Effect, Layer, ManagedRuntime } from "effect";
import { BALANCES_TABLE_SQL, balances } from "../bank/balances-sqlite";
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
import { accountModel, describeBank } from "../bank/inspect";

const layerSqlite =
	process.env.SQLITE_DRIVER === "node" ? layerNodeSqlite : layerBunSqlite;

const Database = layerSqlite({
	dbPath: ":memory:",
	schemaStatements: [...makeSqliteEventStoreSchemaSql(), BALANCES_TABLE_SQL],
});

type AccountRepository = SQLiteRepository<string, Account, AccountEvent>;

const AccountRepository = Context.Service<AccountRepository>(
	"examples/AccountRepository",
);

const Repository = Layer.effect(
	AccountRepository,
	makeSQLiteRepository({ ...accountRepositoryConfig, tableName: "events" }),
);

const Bus = CommandBus<AccountCommand, AccountError>();

const BusLive = Layer.unwrap(
	Effect.gen(function* () {
		const projector = yield* makeSqliteProjector(balances);

		return makeCommandBusLayer<
			AccountCommand,
			AccountError,
			AccountRepository | SqliteDatabase
		>({
			workflows: accountWorkflows(AccountRepository),
			transactionalListeners: [projector.inline],
		});
	}),
);

// A refusal stores nothing, so only the dispatch's span can tell it. The
// recorder keeps every span it is given: right for a run that ends, and
// something to bound in a process that does not.
const recorder = makeSpanRecorder();

const app = ManagedRuntime.make(
	BusLive.pipe(
		Layer.provideMerge(Repository),
		Layer.provideMerge(Database),
		Layer.provideMerge(recorder.layer),
	),
);

const dispatch = (command: AccountCommand) =>
	app.runPromise(
		Effect.gen(function* () {
			const bus = yield* Effect.service(Bus);

			return yield* bus.dispatch(command);
		}),
	);

// What the endpoint answers: the description, built once from the code, and
// a recording read from the store each time it is asked for. Masked, since
// this export names no reader.
const inspect = inspectHandler(
	{
		description: describeBank({
			name: "bank-live",
			projections: [{ projection: balances, runs: "inline" }],
		}),
		recording: Effect.suspend(() =>
			exportRecording({
				system: "bank-live",
				title: "The bank, running",
				sources: [accountSource],
				models: { Account: accountModel },
				// The dispatches and not every span: reading the store is a span
				// too, and a recording that held its own reads would never rest.
				dispatches: recorder.dispatches(),
			}),
		),
	},
	app,
	{ basePath: "/_inspect" },
);

const tell = (line: string) => Effect.runPromise(say(line));

const port = Number(process.env.INSPECT_SERVE) || 0;

// The handler is a `fetch` function: it mounts beside the application's own.
const server = Bun.serve({
	port,
	fetch: (request) =>
		new URL(request.url).pathname.startsWith("/_inspect/")
			? inspect(request)
			: new Response("the application's own routes", { status: 404 }),
});

const at = (path: string) => `http://localhost:${server.port}/_inspect${path}`;
const read = async <A>(path: string) =>
	(await (await fetch(at(path))).json()) as A;

await tell(`1. A system answers for itself at ${at("")}`);
await dispatch({ _tag: "OpenAccount", id: "alice", owner: "Alice" });
await dispatch({ _tag: "OpenAccount", id: "bob", owner: "Bob" });
await dispatch({ _tag: "Deposit", id: "alice", amount: 100n });

const bundle = decodeBundle(await read("/bundle"));
const first = bundle.recordings[0] as Recording;

await tell(
	`    ${bundle.description.commands.length} commands described, ${recordedEvents(first).length} events recorded, owner told as ${JSON.stringify(recordedEvents(first)[0]?.payload)}`,
);

await tell("2. The stream says when the recording moved");

const abort = new AbortController();
const stream = await fetch(at("/stream"), { signal: abort.signal });
const reader = (stream.body as ReadableStream<Uint8Array>).getReader();
const decoder = new TextDecoder();

const nextRevision = async (): Promise<InspectRevision> => {
	const chunk = await reader.read();
	const text = decoder.decode(chunk.value);

	return JSON.parse(text.slice(text.indexOf("data: ") + 6)) as InspectRevision;
};

const before = await nextRevision();

await dispatch({ _tag: "Transfer", from: "alice", to: "bob", amount: 30n });

const moved = await nextRevision();

abort.abort();
await tell(`    tip ${before.tip}, then tip ${moved.tip}`);

await tell("3. A reader who holds the log asks only for the rest");

const rest = await read<Recording>(`/recording?after=${before.tip}`);

await tell(
	`    after ${before.tip}: ${recordedEvents(rest)
		.map((event) => `#${event.position} ${event.type}`)
		.join(", ")}`,
);

await tell("4. What the rules refuse is told too, though it stored nothing");

await dispatch({ _tag: "Withdraw", id: "bob", amount: 500n }).catch(() => {
	// Refused: bob holds 30.
});

const told = await read<Recording>(`/recording?after=${moved.tip}`);

const refusals = told.entries.flatMap((entry) =>
	entry.kind === "dispatch" && entry.outcome.status === "refused"
		? [`${entry.command}: ${entry.outcome.error}`]
		: [],
);

await tell(`    ${refusals.join(", ")}`);

await tell("5. It only reads");

const refused = await fetch(at("/recording"), { method: "POST" });

await tell(`    POST /recording: ${refused.status}`);

const outcome = {
	commands: bundle.description.commands.length,
	events: recordedEvents(first).length,
	masked: !JSON.stringify(first).includes('"Alice"'),
	before: before.tip,
	moved: moved.tip,
	rest: recordedEvents(rest)
		.map((event) => event.type)
		.join(),
	refused: refused.status,
	refusals: refusals.join(),
};

if (
	outcome.commands !== 5 ||
	outcome.events !== 3 ||
	!outcome.masked ||
	outcome.before !== 3 ||
	outcome.moved !== 5 ||
	outcome.rest !== "Withdrawn,Deposited" ||
	outcome.refused !== 405 ||
	outcome.refusals !== "Withdraw: InsufficientFunds"
) {
	throw new Error(`Unexpected outcome: ${JSON.stringify(outcome)}`);
}

await tell("read while running; nothing written through the endpoint");

if (port === 0) {
	await server.stop(true);
	await app.dispose();
} else {
	// Kept up for a viewer: a deposit or a withdrawal every second or so, and
	// now and then one the rules refuse.
	await tell(`following: ${at("/bundle")} (Ctrl-C stops it)`);

	let turn = 0;

	const beat = setInterval(() => {
		turn += 1;

		// An in-memory store and a recorder that keeps every span: this is a
		// demonstration, and it rests after a quarter of an hour.
		if (turn > 600) {
			clearInterval(beat);

			return;
		}

		const id = turn % 2 === 0 ? "alice" : "bob";

		const command: AccountCommand =
			turn % 5 === 0
				? { _tag: "Withdraw", id, amount: 1_000_000n }
				: turn % 3 === 0
					? { _tag: "Withdraw", id, amount: 1n }
					: { _tag: "Deposit", id, amount: BigInt(turn) };

		dispatch(command).catch(() => {
			// Refused by the rules: nothing was stored.
		});
	}, 1500);
}
