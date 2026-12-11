/**
 * A second playground: rules no aggregate owns, to act on from an inspector.
 *
 *   bun examples/sqlite-campus/main.ts
 *   INSPECT_SERVE=4702 bun examples/sqlite-campus/main.ts
 *
 * Shows: `inspectHandler` given actions over a tagged event store. The rules
 * are `campus/domain.ts` — a username unique across every user, a seat on a
 * course while there is one, a limit of courses per student — each one
 * decision over the events its query matches. `campus/playground.ts` offers
 * each rule as an action, so what an inspector is refused is what the
 * application would be: the refusal comes back by its tag, and nothing is
 * stored. This file opens the store, serves the handler and asks it.
 *
 * With `INSPECT_SERVE` set to a port it stays up, for a viewer to act on:
 *
 *   INSPECT_LIVE=http://localhost:4702/_inspect bun --cwd apps/inspector dev
 */
import { layerSqlite as layerBunSqlite } from "@lemol/framework/eventstore-sqlite/bun-sqlite";
import { layerSqlite as layerNodeSqlite } from "@lemol/framework/eventstore-sqlite/node-sqlite";
import {
	type ActionOutcome,
	type Recording,
	decodeActionOutcome,
	decodeActions,
	recordedEvents,
} from "@lemol/framework/inspect";
import { Effect } from "effect";
import { say } from "../bank/domain";
import {
	campusSchemaStatements,
	makeCampusPlayground,
} from "../campus/playground";

const layerSqlite =
	process.env.SQLITE_DRIVER === "node" ? layerNodeSqlite : layerBunSqlite;

const playground = await makeCampusPlayground(
	layerSqlite({
		dbPath: ":memory:",
		schemaStatements: campusSchemaStatements(),
	}),
);

const tell = (line: string) => Effect.runPromise(say(line));

const port = Number(process.env.INSPECT_SERVE) || 0;

const server = Bun.serve({
	port,
	// Whoever reaches this may ask for every action: it listens on this
	// machine only.
	hostname: "127.0.0.1",
	fetch: (request) =>
		new URL(request.url).pathname.startsWith("/_inspect/")
			? playground.inspect(request)
			: new Response("the application's own routes", { status: 404 }),
});

const at = (path: string) => `http://127.0.0.1:${server.port}/_inspect${path}`;

const ask = async (name: string, input: object): Promise<ActionOutcome> =>
	decodeActionOutcome(
		await (
			await fetch(at(`/actions/${name}`), {
				method: "POST",
				headers: { "content-type": "application/json" },
				body: JSON.stringify({ input }),
			})
		).json(),
	);

const told = (outcome: ActionOutcome) =>
	outcome.status === "refused" ? outcome.error : outcome.status;

const offered = decodeActions(await (await fetch(at("/actions"))).json());

await tell(
	`1. What may be done here: ${offered.actions.map((each) => each.name).join(", ")}`,
);

await tell("2. A username, held by one user only");

const ana = await ask("register", { id: "u-1", username: "ana" });
const other = await ask("register", { id: "u-2", username: "ana" });

await ask("register", { id: "u-2", username: "bea" });

await tell(`    u-1 as ana: ${told(ana)}; u-2 as ana: ${told(other)}`);

await tell("3. A course with one seat");

await ask("course", { id: "algebra", seats: 1 });

const first = await ask("join", { student: "u-1", course: "algebra" });
const second = await ask("join", { student: "u-2", course: "algebra" });
const nowhere = await ask("join", { student: "u-2", course: "alchemy" });

await tell(
	`    u-1: ${told(first)}; u-2: ${told(second)}; a course that is not there: ${told(nowhere)}`,
);

const recording = (await (await fetch(at("/recording"))).json()) as Recording;

const outcome = {
	offered: offered.actions.length,
	usernames: `${told(ana)},${told(other)}`,
	seats: `${told(first)},${told(second)},${told(nowhere)}`,
	stored: recordedEvents(recording)
		.map((event) => event.type)
		.join(),
};

if (
	outcome.offered !== 3 ||
	outcome.usernames !== "done,UsernameTaken" ||
	outcome.seats !== "done,CourseFull,NoSuchCourse" ||
	outcome.stored !==
		"UserRegistered,UserRegistered,CourseDefined,StudentJoinedCourse"
) {
	throw new Error(`Unexpected outcome: ${JSON.stringify(outcome)}`);
}

await tell("played with: every rule as the application decides it");

if (port === 0) {
	await server.stop(true);
	await playground.dispose();
} else {
	await tell(`acting on: ${at("/actions")} (Ctrl-C stops it)`);
}
