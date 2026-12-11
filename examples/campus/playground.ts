/**
 * The campus as a playground: its rules as actions over one store, for an
 * inspector to act on. An action is the rule itself, so what an inspector is
 * refused is what the application would be: the refusal comes back by its
 * tag, and nothing is stored.
 *
 * Nothing here knows which driver opens the store, nor who asks: what comes
 * back is a handler, a function from a request to its answer. A server
 * mounts it (`sqlite-campus/main.ts`), and a page that holds the system
 * itself calls it.
 */
import {
	type SqliteDatabase,
	makeSqliteTaggedEventStore,
} from "@lemol/framework/eventstore-sqlite";
import { defineAction, inspectHandler } from "@lemol/framework/inspect";
import { exportRecording } from "@lemol/framework/inspect-sqlite";
import { makeSqliteEventStoreSchemaSql } from "@lemol/framework/utils-sqlite";
import { Effect, type Layer, ManagedRuntime, Schema } from "effect";
import {
	COURSES_PER_STUDENT,
	campusSource,
	defineCourse,
	joinCourse,
	register,
} from "./domain";
import { describeCampus } from "./inspect";

/**
 * Opens a store in memory with the tables it is given: the driver is whoever
 * serves the playground's to choose.
 */
export type OpenDatabase<E = never> = (
	schemaStatements: ReadonlyArray<string>,
) => Layer.Layer<SqliteDatabase, E>;

/** What a playground is to whoever serves it. */
export interface CampusPlayground {
	/** Answers under `/_inspect`, whatever the origin. */
	readonly inspect: (request: Request) => Promise<Response>;
	readonly dispose: () => Promise<void>;
}

/**
 * A campus of its own over the store the given driver opens: the rules as
 * actions, and the handler that reads the store and offers them.
 */
export const makeCampusPlayground = async <E>(
	open: OpenDatabase<E>,
	options: { readonly name?: string | undefined } = {},
): Promise<CampusPlayground> => {
	const name = options.name ?? "campus";
	const app = ManagedRuntime.make(open(makeSqliteEventStoreSchemaSql()));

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
			description: describeCampus(name),
			recording: Effect.suspend(() =>
				exportRecording({
					system: name,
					title: "The campus, to play with",
					sources: [campusSource],
				}),
			),
		},
		app,
		{ basePath: "/_inspect", actions },
	);

	return { inspect, dispose: () => app.dispose() };
};
