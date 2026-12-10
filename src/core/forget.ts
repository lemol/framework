import { Schema } from "effect";

/**
 * Forgetting a subject is an event in the log: `SubjectForgotten`, the
 * first and only event of the subject's stream in the framework's own
 * aggregate type. Every consumer reaches it in log order, like any other
 * event — everything before it is handled before it, and everything read
 * after it decodes as erased.
 *
 * The stream's id is the subject's id, in the clear, for good: a subject's
 * id must be opaque — a generated id, never an email address or a name.
 *
 * @module core/forget
 */

/** The aggregate type of the framework's erasure streams, one per subject. */
export const forgottenStream = "$subject";

/**
 * The marker. It holds the subject's id, why it was forgotten and by whom,
 * and nothing else: a reason names the request, never the person.
 */
export const SubjectForgottenEvent = Schema.TaggedStruct("SubjectForgotten", {
	subject: Schema.String,
	reason: Schema.String,
	actor: Schema.String,
});

export type SubjectForgottenEvent = Schema.Schema.Type<
	typeof SubjectForgottenEvent
>;

/**
 * The marker's stream as a source, read like any other: a process manager
 * answers it with `react(forgottenSource, { SubjectForgotten: … })`, which
 * is how a system that was sent the subject's data is told (GDPR Art. 19).
 */
export const forgottenSource = {
	aggregateType: forgottenStream,
	events: Schema.toCodecJson(SubjectForgottenEvent),
	schemaVersion: 1,
} as const;

/**
 * Whether an aggregate type is one the framework keeps for itself: every
 * type that starts with `$`. No repository or tagged store writes one, so no
 * application event can stand in a marker's place.
 */
export const isReservedAggregateType = (aggregateType: string): boolean =>
	aggregateType.startsWith("$");

/** Throws for a writer of a reserved aggregate type: see `isReservedAggregateType`. */
export const refuseReservedAggregateType = (config: {
	readonly aggregateType: string;
}): void => {
	if (isReservedAggregateType(config.aggregateType)) {
		throw new Error(
			`${config.aggregateType} is an aggregate type the framework keeps for itself: an application's types do not start with $`,
		);
	}
};

const isMarkerPayload = Schema.is(SubjectForgottenEvent);

/**
 * Whether a stored event is the marker of `subject`: version 1 of the
 * subject's stream, a `SubjectForgotten` of schema version 1 whose payload
 * names the same subject. Nothing else proves an earlier `forget`.
 */
export const isForgottenMarker = (
	event: {
		readonly aggregateType: string;
		readonly aggregateId: string;
		readonly version: number;
		readonly eventType: string;
		readonly schemaVersion: number;
		readonly payload: unknown;
	},
	subject: string,
): boolean =>
	event.aggregateType === forgottenStream &&
	event.aggregateId === subject &&
	event.version === 1 &&
	event.eventType === "SubjectForgotten" &&
	event.schemaVersion === 1 &&
	isMarkerPayload(event.payload) &&
	event.payload.subject === subject;
