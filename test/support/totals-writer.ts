/**
 * A process that writes to a SQLite file through a bus listing both versions
 * of the totals inline, for tests that need a second writer on another
 * connection. Run as `bun totals-writer.ts <driver> <file> <offset> <count>`;
 * prints how many dispatches it made and how many it ran again.
 */
import {
	CommandBus,
	isConcurrencyConflict,
	type DataError,
	type EventListener,
} from "@lemol/framework/core";
import {
	SQLiteRepository,
	SqliteDatabase,
} from "@lemol/framework/eventstore-sqlite";
import { layerSqlite as layerBunSqlite } from "@lemol/framework/eventstore-sqlite/bun-sqlite";
import { layerSqlite as layerNodeSqlite } from "@lemol/framework/eventstore-sqlite/node-sqlite";
import { makeCommandBusLayer } from "@lemol/framework/monolith-sqlite";
import { makeSqliteProjector } from "@lemol/framework/utils-sqlite";
import {
	Cause,
	Context,
	Effect,
	Exit,
	Layer,
	ManagedRuntime,
	Option,
} from "effect";
import {
	type Counter,
	type CounterCommand,
	type CounterEvent,
	counterConfig,
	counterWorkflows,
} from "./counter";
import { live, next } from "./totals";

const [driver, file, offset, count] = process.argv.slice(2);

type Repo = SQLiteRepository<string, Counter, CounterEvent>;

const Repo = Context.Service<Repo>("test/totals-writer/CounterRepository");

const Bus = CommandBus<CounterCommand, never>();

const connection = (
	driver === "node:sqlite" ? layerNodeSqlite : layerBunSqlite
)({ dbPath: file ?? ":memory:" });

const runtime = ManagedRuntime.make(
	Layer.unwrap(
		Effect.gen(function* () {
			const db = yield* Effect.service(SqliteDatabase);

			const inline = yield* Effect.forEach([live, next], (projection) =>
				makeSqliteProjector(projection),
			);

			return makeCommandBusLayer<CounterCommand, never, Repo | SqliteDatabase>({
				workflows: counterWorkflows(Repo),
				transactionalListeners: inline.map(
					(projector) =>
						projector.inline as EventListener<unknown, SqliteDatabase>,
				),
			}).pipe(
				Layer.provideMerge(
					Layer.succeed(
						Repo,
						new SQLiteRepository(db, { ...counterConfig, tableName: "events" }),
					),
				),
			);
		}),
	).pipe(Layer.provideMerge(connection)),
);

let made = 0;
let again = 0;

for (let n = 0; n < Number(count); n += 1) {
	// A conflicting aggregate version can be retried after the dispatch rolls back.
	while (true) {
		const exit = await runtime.runPromiseExit(
			Effect.flatMap(Effect.service(Bus), (bus) =>
				bus.dispatch({
					_tag: "Increment",
					id: `acc-${(n + Number(offset)) % 4}`,
					amount: 1n,
				}),
			),
		);

		if (Exit.isSuccess(exit)) break;

		const failure = `${Cause.pretty(exit.cause)} ${JSON.stringify(exit.cause)}`;

		if (
			!Option.exists(
				Cause.findErrorOption(exit.cause),
				(error) =>
					error._tag !== "WorkflowInternalError" &&
					isConcurrencyConflict(error as DataError),
			) ||
			again > 10_000
		) {
			console.error(failure);
			process.exit(1);
		}

		again += 1;
	}

	made += 1;
}

await runtime.dispose();

console.log(JSON.stringify({ made, again }));
