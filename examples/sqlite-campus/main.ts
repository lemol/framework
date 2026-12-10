/**
 * A second playground: rules no aggregate owns, to act on from an inspector.
 *
 *   bun examples/sqlite-campus/main.ts
 *   INSPECT_SERVE=4702 bun examples/sqlite-campus/main.ts
 *
 * Shows: `inspectHandler` given actions over a tagged event store. The rules
 * are `campus/domain.ts` — a username unique across every user, a seat on a
 * course while there is one, a limit of courses per student — each one
 * decision over the events its query matches. An action is the rule itself,
 * so what an inspector is refused is what the application would be: the
 * refusal comes back by its tag, and nothing is stored.
 *
 * With `INSPECT_SERVE` set to a port it stays up, for a viewer to act on:
 *
 *   INSPECT_LIVE=http://localhost:4702/_inspect bun --cwd apps/inspector dev
 */
import { makeSqliteTaggedEventStore } from "@lemol/framework/eventstore-sqlite";
import { layerSqlite as layerBunSqlite } from "@lemol/framework/eventstore-sqlite/bun-sqlite";
import { layerSqlite as layerNodeSqlite } from "@lemol/framework/eventstore-sqlite/node-sqlite";
import {
	type ActionOutcome,
	type Recording,
	decodeActionOutcome,
	decodeActions,
	defineAction,
	inspectHandler,
	recordedEvents,
} from "@lemol/framework/inspect";
import { exportRecording } from "@lemol/framework/inspect-sqlite";
import { makeSqliteEventStoreSchemaSql } from "@lemol/framework/utils-sqlite";
import { Effect, ManagedRuntime, Schema } from "effect";
import { say } from "../bank/domain";
import {
	COURSES_PER_STUDENT,
	campusSource,
	defineCourse,
	joinCourse,
	register,
} from "../campus/domain";
import { describeCampus } from "../campus/inspect";

const layerSqlite =
	process.env.SQLITE_DRIVER === "node" ? layerNodeSqlite : layerBunSqlite;

const app = ManagedRuntime.make(
	layerSqlite({
		dbPath: ":memory:",
		schemaStatements: makeSqliteEventStoreSchemaSql(),
	}),
);

// Built once, as an application would: the store its own rules decide over.
const store = await app.runPromise(makeSqliteTaggedEventStore(campusSource));

const actions = {
	register: defineAction({
		label: "Register a user",
		about: "Refused when another user already holds the username.",
		input: Schema.Struct({ id: Schema.String, username: Schema.String }),
		run: ({ id, username }) =>
			register(store, id, username).pipe(Effect.as({ registered: id })),
	}),
	course: defineAction({
		label: "Define a course",
		about: "With how many seats it has.",
		input: Schema.Struct({ id: Schema.String, seats: Schema.Number }),
		run: ({ id, seats }) =>
			defineCourse(store, id, seats).pipe(Effect.as({ defined: id })),
	}),
	join: defineAction({
		label: "Join a course",
		about: `Refused when the course is full, the student has joined it already, or takes ${COURSES_PER_STUDENT} courses as it is.`,
		input: Schema.Struct({ student: Schema.String, course: Schema.String }),
		run: ({ student, course }) =>
			joinCourse(store, student, course).pipe(
				Effect.as({ joined: course, student }),
			),
	}),
};

const inspect = inspectHandler(
	{
		description: describeCampus("campus"),
		recording: Effect.suspend(() =>
			exportRecording({
				system: "campus",
				title: "The campus, to play with",
				sources: [campusSource],
			}),
		),
	},
	app,
	{ basePath: "/_inspect", actions },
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
			? inspect(request)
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
	await app.dispose();
} else {
	await tell(`acting on: ${at("/actions")} (Ctrl-C stops it)`);
}
