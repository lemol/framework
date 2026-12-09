import {
	type Decision,
	type TaggedEvent,
	type TaggedEventStore,
	decideTaggedWorkflow,
} from "@lemol/framework/core";
import { type Context, Effect, Schema } from "effect";

/** A seat on a course with a limit of its own: the decision-slice domain. */
export const CourseSeats = Schema.TaggedStruct("CourseSeats", {
	course: Schema.String,
	seats: Schema.Number,
});

export const SeatClaimed = Schema.TaggedStruct("SeatClaimed", {
	course: Schema.String,
	student: Schema.String,
});

export const CampusEvent = Schema.Union([CourseSeats, SeatClaimed]);

export type CampusEvent = Schema.Schema.Type<typeof CampusEvent>;

export const CampusEventCodec: Schema.Codec<CampusEvent, Schema.Json> =
	Schema.toCodecJson(CampusEvent);

export const campusSource = {
	aggregateType: "Campus",
	events: CampusEventCodec,
	schemaVersion: 1,
} as const;

export const ClaimSeat = Schema.TaggedStruct("ClaimSeat", {
	course: Schema.String,
	student: Schema.String,
});

export type ClaimSeat = Schema.Schema.Type<typeof ClaimSeat>;

export type ClaimError =
	| { readonly _tag: "CourseFull"; readonly course: string }
	| { readonly _tag: "NoSuchCourse"; readonly course: string };

export interface Seats {
	readonly seats: number | undefined;
	readonly taken: number;
}

export const seatsFor = (course: string) => ({
	items: [
		{
			types: ["CourseSeats", "SeatClaimed"],
			tags: [`course:${course}`],
		},
	],
});

export const seatsDecision = (
	course: string,
): Decision<Seats, CampusEvent> => ({
	query: seatsFor(course),
	initial: { seats: undefined, taken: 0 },
	evolve: (state, event) => {
		if (event._tag === "CourseSeats") return { ...state, seats: event.seats };

		return event.course === course
			? { ...state, taken: state.taken + 1 }
			: state;
	},
});

export const chooseSeat = (
	state: Seats,
	command: ClaimSeat,
): Effect.Effect<ReadonlyArray<TaggedEvent<CampusEvent>>, ClaimError> => {
	if (state.seats === undefined) {
		return Effect.fail({
			_tag: "NoSuchCourse",
			course: command.course,
		} as const);
	}

	if (state.taken >= state.seats) {
		return Effect.fail({ _tag: "CourseFull", course: command.course } as const);
	}

	return Effect.succeed([
		{
			event: {
				_tag: "SeatClaimed",
				course: command.course,
				student: command.student,
			} as const,
			tags: [`course:${command.course}`, `student:${command.student}`],
		},
	]);
};

/** The decision workflow every bus test dispatches through. */
export const claimSeatWorkflow = <Position>(
	store: Context.Service<
		TaggedEventStore<CampusEvent, Position>,
		TaggedEventStore<CampusEvent, Position>
	>,
	choose: (
		state: Seats,
		command: ClaimSeat,
	) => Effect.Effect<
		ReadonlyArray<TaggedEvent<CampusEvent>>,
		ClaimError
	> = chooseSeat,
) =>
	decideTaggedWorkflow(
		store,
		ClaimSeat,
		(command) => seatsDecision(command.course),
		choose,
	);
