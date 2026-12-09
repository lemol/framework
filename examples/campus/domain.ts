/**
 * Rules no aggregate owns: a username unique across every user, and a seat
 * on a course that a student may take only while below a limit of their own.
 * Each is one decision over the events its query matches, and nothing here
 * knows which store keeps them.
 */
import {
	type Decision,
	type EventQuery,
	type TaggedEvent,
	type TaggedEventStore,
	decide,
} from "@lemol/framework/core";
import { Effect, Schema } from "effect";

export const UserRegistered = Schema.TaggedStruct("UserRegistered", {
	id: Schema.String,
	username: Schema.String,
});

export const CourseDefined = Schema.TaggedStruct("CourseDefined", {
	id: Schema.String,
	seats: Schema.Number,
});

export const StudentJoinedCourse = Schema.TaggedStruct("StudentJoinedCourse", {
	student: Schema.String,
	course: Schema.String,
});

export const CampusEvent = Schema.Union([
	UserRegistered,
	CourseDefined,
	StudentJoinedCourse,
]);
export type CampusEvent = Schema.Schema.Type<typeof CampusEvent>;

/** What a store needs to read the events back: the same shape as a repository's. */
export const campusSource = {
	aggregateType: "Campus",
	events: Schema.toCodecJson(CampusEvent) as Schema.Codec<
		CampusEvent,
		Schema.Json
	>,
	schemaVersion: 1,
};

/** How many courses one student may take. */
export const COURSES_PER_STUDENT = 2;

export type CampusError =
	| { readonly _tag: "UsernameTaken"; readonly username: string }
	| { readonly _tag: "NoSuchCourse"; readonly course: string }
	| { readonly _tag: "CourseFull"; readonly course: string }
	| { readonly _tag: "AlreadyJoined"; readonly course: string }
	| { readonly _tag: "StudentAtLimit"; readonly student: string };

// A USERNAME

/** Whoever registered the name. */
export const taken = (username: string): EventQuery => ({
	items: [{ types: ["UserRegistered"], tags: [`username:${username}`] }],
});

export const registration = (
	id: string,
	username: string,
): {
	readonly decision: Decision<boolean, CampusEvent>;
	readonly choose: (
		taken: boolean,
	) => Effect.Effect<ReadonlyArray<TaggedEvent<CampusEvent>>, CampusError>;
} => ({
	decision: { query: taken(username), initial: false, evolve: () => true },
	choose: (isTaken) =>
		isTaken
			? Effect.fail({ _tag: "UsernameTaken", username })
			: Effect.succeed([
					{
						event: { _tag: "UserRegistered", id, username },
						tags: [`user:${id}`, `username:${username}`],
					},
				]),
});

export const register = <Position>(
	store: TaggedEventStore<CampusEvent, Position>,
	id: string,
	username: string,
) => {
	const { decision, choose } = registration(id, username);

	return decide(store, decision, choose);
};

// A COURSE

export const defineCourse = <Position>(
	store: TaggedEventStore<CampusEvent, Position>,
	id: string,
	seats: number,
) =>
	store.appendIf([
		{ event: { _tag: "CourseDefined", id, seats }, tags: [`course:${id}`] },
	]);

interface Enrolment {
	readonly seats: number | undefined;
	readonly taken: number;
	readonly studentCourses: number;
	readonly joined: boolean;
}

/**
 * One decision over two tags: the course's seats and who took them, and the
 * courses the student took.
 */
export const enrolment = (
	student: string,
	course: string,
): Decision<Enrolment, CampusEvent> => ({
	query: {
		items: [
			{
				types: ["CourseDefined", "StudentJoinedCourse"],
				tags: [`course:${course}`],
			},
			{ types: ["StudentJoinedCourse"], tags: [`student:${student}`] },
		],
	},
	initial: { seats: undefined, taken: 0, studentCourses: 0, joined: false },
	evolve: (state, event) => {
		switch (event._tag) {
			case "CourseDefined":
				return { ...state, seats: event.seats };
			case "StudentJoinedCourse": {
				const here = event.course === course;
				const mine = event.student === student;

				return {
					...state,
					taken: state.taken + (here ? 1 : 0),
					studentCourses: state.studentCourses + (mine ? 1 : 0),
					joined: state.joined || (here && mine),
				};
			}
			default:
				return state;
		}
	},
});

export const joinCourse = <Position>(
	store: TaggedEventStore<CampusEvent, Position>,
	student: string,
	course: string,
) =>
	decide(
		store,
		enrolment(student, course),
		(
			state,
		): Effect.Effect<ReadonlyArray<TaggedEvent<CampusEvent>>, CampusError> => {
			if (state.seats === undefined) {
				return Effect.fail({ _tag: "NoSuchCourse", course });
			}

			if (state.joined) return Effect.fail({ _tag: "AlreadyJoined", course });

			if (state.taken >= state.seats) {
				return Effect.fail({ _tag: "CourseFull", course });
			}

			if (state.studentCourses >= COURSES_PER_STUDENT) {
				return Effect.fail({ _tag: "StudentAtLimit", student });
			}

			return Effect.succeed([
				{
					event: { _tag: "StudentJoinedCourse", student, course },
					tags: [`course:${course}`, `student:${student}`],
				},
			]);
		},
	);
