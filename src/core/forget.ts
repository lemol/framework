import { Context, Schema } from "effect";

/**
 * Subject lifecycle markers in the log: `SubjectForgotten`, `SubjectRestricted`
 * and `SubjectRestrictionLifted`, all on the subject's stream in the
 * framework's own aggregate type (`$subject`). Every consumer reaches them in
 * log order, like any other event.
 *
 * The stream's id is the subject's id, in the clear, for good: a subject's
 * id must be opaque — a generated id, never an email address or a name.
 *
 * @module core/forget
 */

/** The aggregate type of the framework's subject lifecycle streams, one per subject. */
export const forgottenStream = "$subject";

/** Alias for `forgottenStream`: holds erasure and restriction markers alike. */
export const subjectStream = forgottenStream;

/** The aggregate type of the framework's correction marker streams, one per subject. */
export const correctedStream = "$corrected";

/** A subject's lifecycle state as the framework tracks it. */
export type SubjectStatus = "active" | "restricted" | "forgotten";

/**
 * The erasure marker. It holds the subject's id, why it was forgotten and by
 * whom, and nothing else: a reason names the request, never the person.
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
 * The restriction marker (GDPR Art. 18): the subject's data stays, and writes
 * that would append events holding their declared data are refused until lifted.
 */
export const SubjectRestrictedEvent = Schema.TaggedStruct("SubjectRestricted", {
	subject: Schema.String,
	reason: Schema.String,
	actor: Schema.String,
});

export type SubjectRestrictedEvent = Schema.Schema.Type<
	typeof SubjectRestrictedEvent
>;

/** The marker appended when a subject's processing restriction is lifted. */
export const SubjectRestrictionLiftedEvent = Schema.TaggedStruct(
	"SubjectRestrictionLifted",
	{
		subject: Schema.String,
		reason: Schema.String,
		actor: Schema.String,
	},
);

export type SubjectRestrictionLiftedEvent = Schema.Schema.Type<
	typeof SubjectRestrictionLiftedEvent
>;

/** Every lifecycle marker the framework appends to a subject's `$subject` stream. */
export const SubjectEvent = Schema.Union([
	SubjectForgottenEvent,
	SubjectRestrictedEvent,
	SubjectRestrictionLiftedEvent,
]);

export type SubjectEvent = Schema.Schema.Type<typeof SubjectEvent>;

/**
 * What a `SubjectCorrected` marker addressed: a category across the subject's
 * kept-apart events, or one event and declared path. Never the value itself.
 */
export const CorrectionTarget = Schema.Union([
	Schema.Struct({ category: Schema.String }),
	Schema.Struct({ eventId: Schema.String, path: Schema.String }),
]);

export type CorrectionTarget = Schema.Schema.Type<typeof CorrectionTarget>;

/**
 * The correction marker (GDPR Art. 16). It names the subject, what was
 * addressed, why and by whom, and never the value: the log keeps no personal
 * data.
 */
export const SubjectCorrectedEvent = Schema.TaggedStruct("SubjectCorrected", {
	subject: Schema.String,
	target: CorrectionTarget,
	reason: Schema.String,
	actor: Schema.String,
});

export type SubjectCorrectedEvent = Schema.Schema.Type<
	typeof SubjectCorrectedEvent
>;

/**
 * The erasure marker's stream as a source, read like any other: a process
 * manager answers it with `react(forgottenSource, { SubjectForgotten: … })`,
 * which is how a system that was sent the subject's data is told (GDPR Art. 19).
 */
export const forgottenSource = {
	aggregateType: forgottenStream,
	events: Schema.toCodecJson(SubjectForgottenEvent),
	schemaVersion: 1,
} as const;

/**
 * The subject lifecycle stream as a source: carries `SubjectForgotten`,
 * `SubjectRestricted` and `SubjectRestrictionLifted` in log order.
 */
export const subjectSource = {
	aggregateType: forgottenStream,
	events: Schema.toCodecJson(SubjectEvent),
	schemaVersion: 1,
} as const;

/**
 * The correction marker's stream as a source, read like any other: a
 * projection's `correct` hook rides on it, and a process manager answers it
 * with `react(correctedSource, { SubjectCorrected: … })`.
 */
export const correctedSource = {
	aggregateType: correctedStream,
	events: Schema.toCodecJson(SubjectCorrectedEvent),
	schemaVersion: 1,
} as const;

/**
 * The subject's processing is restricted (GDPR Art. 18): their data stays,
 * and a dispatch that would append an event holding their declared data is
 * refused unless the command is marked allowed under restriction.
 */
export interface ProcessingRestricted {
	readonly _tag: "ProcessingRestricted";
	readonly subject: string;
	readonly message: string;
}

export const processingRestricted = (
	subject: string,
): ProcessingRestricted => ({
	_tag: "ProcessingRestricted",
	subject,
	message: `Processing of subject ${subject} is restricted`,
});

export const isProcessingRestricted = (
	error: unknown,
): error is ProcessingRestricted =>
	(error as { readonly _tag?: unknown } | null)?._tag ===
	"ProcessingRestricted";

/**
 * Whether the current dispatch is permitted to write events holding a
 * restricted subject's declared data (GDPR Art. 18(2)). Off by default; each
 * command bus sets it per command from `allowWhenRestricted`.
 */
export const AllowRestricted = Context.Reference<boolean>(
	"@lemol/framework/core/AllowRestricted",
	{ defaultValue: () => false },
);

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

interface MarkerCandidate {
	readonly aggregateType: string;
	readonly aggregateId: string;
	readonly version: number;
	readonly eventType: string;
	readonly schemaVersion: number;
	readonly payload: unknown;
}

const isForgottenPayload = Schema.is(SubjectForgottenEvent);
const isRestrictedPayload = Schema.is(SubjectRestrictedEvent);
const isRestrictionLiftedPayload = Schema.is(SubjectRestrictionLiftedEvent);
const isCorrectedPayload = Schema.is(SubjectCorrectedEvent);

const isSubjectStreamEvent = (
	event: MarkerCandidate,
	subject: string,
): boolean =>
	event.aggregateType === forgottenStream &&
	event.aggregateId === subject &&
	Number.isInteger(event.version) &&
	event.version >= 1 &&
	event.schemaVersion === 1;

/**
 * Whether a stored event is the erasure marker of `subject`: a
 * `SubjectForgotten` of schema version 1 on the subject's `$subject` stream
 * whose payload names the same subject.
 */
export const isForgottenMarker = (
	event: MarkerCandidate,
	subject: string,
): boolean =>
	isSubjectStreamEvent(event, subject) &&
	event.eventType === "SubjectForgotten" &&
	isForgottenPayload(event.payload) &&
	event.payload.subject === subject;

/** Whether a stored event is a `SubjectRestricted` marker of `subject`. */
export const isRestrictedMarker = (
	event: MarkerCandidate,
	subject: string,
): boolean =>
	isSubjectStreamEvent(event, subject) &&
	event.eventType === "SubjectRestricted" &&
	isRestrictedPayload(event.payload) &&
	event.payload.subject === subject;

/** Whether a stored event is a `SubjectRestrictionLifted` marker of `subject`. */
export const isRestrictionLiftedMarker = (
	event: MarkerCandidate,
	subject: string,
): boolean =>
	isSubjectStreamEvent(event, subject) &&
	event.eventType === "SubjectRestrictionLifted" &&
	isRestrictionLiftedPayload(event.payload) &&
	event.payload.subject === subject;

/** Whether a stored event is any framework lifecycle marker of `subject`. */
export const isSubjectMarker = (
	event: MarkerCandidate,
	subject: string,
): boolean =>
	isForgottenMarker(event, subject) ||
	isRestrictedMarker(event, subject) ||
	isRestrictionLiftedMarker(event, subject);

/** Whether a stored event is a `SubjectCorrected` marker of `subject`. */
export const isCorrectedMarker = (
	event: MarkerCandidate,
	subject: string,
): boolean =>
	event.aggregateType === correctedStream &&
	event.aggregateId === subject &&
	Number.isInteger(event.version) &&
	event.version >= 1 &&
	event.schemaVersion === 1 &&
	event.eventType === "SubjectCorrected" &&
	isCorrectedPayload(event.payload) &&
	event.payload.subject === subject;
