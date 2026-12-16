import {
	type StoredEvent,
	correctedStream,
	declaredPersonalFields,
	decodeStoredEvent,
	eventMetadata,
	subjectStream,
	subjectsOfEvent,
} from "@lemol/framework/core";
import { Predicate, Result, Schema } from "effect";
import {
	CONTRACT_VERSION,
	type Decision,
	type PrivacyOperation,
	type RecordedConsumer,
	type RecordedDispatch,
	type RecordedEvent,
	type RecordedIntegrity,
	type RecordedLifecycle,
	type RecordedMessage,
	type RecordedPrivacy,
	type RecordedScope,
	type RecordedSpan,
	type RecordedStream,
	type RecordedValues,
	type Recording,
	type RecordingEntry,
} from "./contract";
import { type InspectedModel, mergeDecisions } from "./decisions";
import type { DescribedSource } from "./describe";

/** How a declared value stands in the store, beside its category. */
export type MaskedState = "clear" | "sealed" | "kept-apart" | "erased";

/** A stored event with the flag a reader that includes archived rows adds. */
export type RecordableEvent = StoredEvent & {
	readonly archived?: boolean | undefined;
};

/** A model as a recording folds it: `state` encodes the state as JSON. */
export type RecordedModel = InspectedModel & {
	/** The state's codec, a snapshot's for instance; without it bigints become strings. */
	readonly state?: Schema.Top | undefined;
};

/**
 * A dispatch as its span tells it: an accepted one says how many events it
 * stored, cascades included, and the recording finds which.
 */
export type RecordableDispatch = RecordedDispatch & {
	readonly stored?: number | undefined;
};

/** One request of the erasure ledger, as a store lists it. */
export interface RecordableRequest {
	readonly subject: string;
	readonly requestedAt: string;
	readonly deferredUntil?: string | undefined;
	readonly forgottenAt?: string | undefined;
}

/** One row of the access log. */
export interface RecordableAccess {
	readonly subject: string;
	readonly at: string;
	readonly actor: string | null;
	readonly purpose: string | null;
	readonly what: string;
	readonly kind: string;
	readonly emergency?: boolean | undefined;
}

/**
 * The part of a log a recording is asked to hold: the streams named, the
 * latest events, or the latest events of the streams named. With neither it
 * is the whole log.
 */
export interface RecordingScope {
	/** Every stream of a type, or one of them by its id. */
	readonly streams?: ReadonlyArray<RecordedStream> | undefined;
	/** The most events to hold: the latest ones. */
	readonly last?: number | undefined;
}

/**
 * A scope as a store reads it: `undefined` when it narrows nothing.
 *
 * @throws RangeError when it names no stream, or `last` is not a count.
 */
export const checkedScope = (
	scope: RecordingScope | undefined,
): RecordingScope | undefined => {
	if (scope === undefined) return undefined;

	if (scope.streams !== undefined && scope.streams.length === 0) {
		throw new RangeError("A scope's streams name at least one");
	}

	if (
		scope.last !== undefined &&
		!(Number.isSafeInteger(scope.last) && scope.last > 0)
	) {
		throw new RangeError(
			"A scope's last is a count: a whole number, 1 or more",
		);
	}

	if (scope.streams === undefined && scope.last === undefined) return undefined;

	return {
		...(scope.streams !== undefined ? { streams: scope.streams } : {}),
		...(scope.last !== undefined ? { last: scope.last } : {}),
	};
};

/** A scope as a recording states it, beside where the whole log stood. */
export const recordedScope = (
	scope: RecordingScope,
	tip: number,
): RecordedScope => ({
	...(scope.streams !== undefined ? { streams: scope.streams } : {}),
	...(scope.last !== undefined ? { last: scope.last } : {}),
	tip,
});

/** Whether a scope's streams name this one; a scope that names none takes all. */
const names = (
	streams: ReadonlyArray<RecordedStream> | undefined,
	aggregateType: string,
	aggregateId: string,
): boolean =>
	streams === undefined ||
	streams.some(
		(each) =>
			each.aggregateType === aggregateType &&
			(each.aggregateId === undefined || each.aggregateId === aggregateId),
	);

/** Everything a recording is built from: the log, and what the tables add. */
export interface RecordingInput {
	readonly system: string;
	readonly title?: string | undefined;
	readonly recordedAt?: Date | undefined;
	/** `masked` unless stated: see `buildRecording`. */
	readonly values?: RecordedValues | undefined;
	readonly sources: ReadonlyArray<DescribedSource>;
	readonly models?: Readonly<Record<string, RecordedModel>> | undefined;
	readonly events: ReadonlyArray<RecordableEvent>;
	/**
	 * Events read to understand the others, and not told: what came earlier
	 * on a stream the recording joins midway, so its state folds from the
	 * start, and the markers that say whose values were erased.
	 */
	readonly before?: ReadonlyArray<RecordableEvent> | undefined;
	/** Says the recording is part of the log, and which: see `buildRecording`. */
	readonly scope?: RecordedScope | undefined;
	/**
	 * `false` folds each stream for its phase and tells no state. A state is
	 * told again with every event of its stream, so a recording of many
	 * events of large aggregates is mostly states.
	 */
	readonly states?: boolean | undefined;
	readonly dispatches?: ReadonlyArray<RecordableDispatch> | undefined;
	readonly consumers?:
		| ReadonlyArray<Omit<RecordedConsumer, "kind" | "at">>
		| undefined;
	readonly messages?: ReadonlyArray<RecordedMessage> | undefined;
	readonly requests?: ReadonlyArray<RecordableRequest> | undefined;
	readonly accesses?: ReadonlyArray<RecordableAccess> | undefined;
	/** What no marker tells: a key destroyed, a retention rule come due. */
	readonly privacy?: ReadonlyArray<RecordedPrivacy> | undefined;
	readonly lifecycle?: ReadonlyArray<RecordedLifecycle> | undefined;
	readonly integrity?: ReadonlyArray<RecordedIntegrity> | undefined;
	readonly spans?: ReadonlyArray<RecordedSpan> | undefined;
}

const segmentsOf = (path: string): ReadonlyArray<string> => {
	const segments: Array<string> = [];
	let current = "";

	for (let index = 0; index < path.length; index++) {
		const character = path[index]!;

		if (character === "\\" && index + 1 < path.length) {
			current += path[index + 1];
			index += 1;
		} else if (character === ".") {
			segments.push(current);
			current = "";
		} else {
			current += character;
		}
	}

	segments.push(current);

	return segments;
};

/** Replaces the value at `path`, through every element where a step ends in `[]`. */
const replaceAt = (
	value: unknown,
	segments: ReadonlyArray<string>,
	replacement: unknown,
): unknown => {
	const [head, ...rest] = segments;

	if (head === undefined) return replacement;

	const each = head.endsWith("[]");
	const key = each ? head.slice(0, -2) : head;

	if (!Predicate.isObject(value) || Array.isArray(value)) return value;

	if (!Object.hasOwn(value, key)) return value;

	const child = (value as Record<string, unknown>)[key];

	const next =
		each && Array.isArray(child)
			? child.map((element) => replaceAt(element, rest, replacement))
			: each
				? child
				: replaceAt(child, rest, replacement);

	return { ...value, [key]: next };
};

/**
 * A payload with every value at a declared personal path replaced by its
 * category and how it stands in the store. What is not declared is left as
 * it is: a declaration is what tells the framework a value is personal.
 */
export const maskPayload = (
	source: Pick<DescribedSource, "events" | "subject">,
	eventType: string,
	payload: Schema.Json,
	state: MaskedState | ((path: string) => MaskedState) = "clear",
): Schema.Json => {
	const fields = declaredPersonalFields(source.events, {
		subject: source.subject,
	}).filter((field) => field.event === eventType);

	return fields.reduce<unknown>((masked, field) => {
		// Where an encoding moves the field, the node that moves it is masked
		// whole: the path names its place in the decoded value only.
		const path = field.transformedAt ?? field.path;

		return replaceAt(masked, segmentsOf(path), {
			masked: field.category,
			state: typeof state === "function" ? state(field.path) : state,
		});
	}, payload) as Schema.Json;
};

/**
 * A folded state as a recording may hold it. With the state's codec, a
 * snapshot's for instance, it is encoded and masked by what that codec
 * declares. Without one it is kept only when nothing could be personal in it:
 * the recording is clear, or the source declares no personal field.
 */
const stateOf = (
	model: RecordedModel,
	source: DescribedSource,
	state: unknown,
	values: RecordedValues,
): Schema.Json | undefined => {
	if (model.state === undefined) {
		const declares =
			declaredPersonalFields(source.events, { subject: source.subject })
				.length > 0;

		return values === "clear" || !declares ? jsonSafe(state) : undefined;
	}

	const encoded = Schema.encodeUnknownResult(
		model.state as Schema.Codec<unknown, Schema.Json>,
	)(state);

	if (Result.isFailure(encoded)) return undefined;

	if (values === "clear") return encoded.success;

	return declaredPersonalFields(model.state, {
		subject: source.subject,
	}).reduce<unknown>(
		(masked, field) =>
			replaceAt(masked, segmentsOf(field.transformedAt ?? field.path), {
				masked: field.category,
				state: stateOfProtection(source),
			}),
		encoded.success,
	) as Schema.Json;
};

const stateOfProtection = (source: DescribedSource): MaskedState => {
	if (source.protect?.name === "kept-apart") return "kept-apart";

	return source.protect !== undefined || source.payload !== undefined
		? "sealed"
		: "clear";
};

const jsonSafe = (value: unknown): Schema.Json =>
	JSON.parse(
		JSON.stringify(value, (_key, each: unknown) =>
			typeof each === "bigint" ? `${each}n` : each,
		) ?? "null",
	) as Schema.Json;

const markerOperations: Readonly<Record<string, PrivacyOperation>> = {
	SubjectForgotten: "forget",
	SubjectRestricted: "restrict",
	SubjectRestrictionLifted: "lift-restriction",
	SubjectHoldPlaced: "place-hold",
	SubjectHoldReleased: "release-hold",
	SubjectCorrected: "correct",
};

const isMarkerStream = (aggregateType: string): boolean =>
	aggregateType === subjectStream || aggregateType === correctedStream;

const text = (value: unknown): string | undefined =>
	Predicate.isString(value) && value !== "" ? value : undefined;

const privacyOf = (stored: RecordableEvent): RecordedPrivacy | undefined => {
	const op = markerOperations[stored.eventType];

	if (op === undefined || !Predicate.isObject(stored.payload)) return undefined;

	const payload = stored.payload as Record<string, unknown>;
	const subject = text(payload.subject) ?? stored.aggregateId;
	const actor = text(payload.actor);
	const reason = text(payload.reason);
	const aggregateType = text(payload.aggregateType);
	const aggregateId = text(payload.aggregateId);

	return {
		kind: "privacy",
		at: stored.occurredAt.toISOString(),
		op,
		subject,
		position: stored.globalSeq,
		...(actor !== undefined ? { actor } : {}),
		...(reason !== undefined ? { reason } : {}),
		...(aggregateType !== undefined && aggregateId !== undefined
			? { aggregate: `${aggregateType}/${aggregateId}` }
			: {}),
	};
};

/**
 * A dispatch recorded from its span knows its correlation id and how many
 * events it stored, not which. Its events are the first that many of its
 * correlation's that no dispatch before it took: dispatches that share an id,
 * a chain or a repeat, each take their own, in the order they ran. Its time
 * is the tracer's, not the clock that stamped the events, so the two are
 * never compared.
 */
const linkDispatches = (
	dispatches: ReadonlyArray<RecordableDispatch>,
	events: ReadonlyArray<RecordedEvent>,
): ReadonlyArray<RecordedDispatch> => {
	const taken = new Set<number>();

	return dispatches.map(({ stored, ...dispatch }) => {
		if (dispatch.outcome.status !== "accepted") return dispatch;

		if (dispatch.outcome.events.length > 0) return dispatch;

		if (dispatch.correlationId === undefined || stored === undefined) {
			return dispatch;
		}

		const own = events
			.filter(
				(event) =>
					event.correlationId === dispatch.correlationId &&
					!taken.has(event.position),
			)
			.slice(0, stored)
			.map((event) => event.position);

		for (const position of own) taken.add(position);

		return { ...dispatch, outcome: { status: "accepted", events: own } };
	});
};

/** The order entries of one instant are told in: the log first. */
const kindOrder: Readonly<Record<RecordingEntry["kind"], number>> = {
	dispatch: 0,
	span: 1,
	event: 2,
	privacy: 3,
	lifecycle: 4,
	message: 5,
	consumer: 6,
	integrity: 7,
};

const positionOf = (entry: RecordingEntry): number =>
	entry.kind === "event"
		? entry.position
		: entry.kind === "privacy" || entry.kind === "lifecycle"
			? (entry.position ?? Number.MAX_SAFE_INTEGER)
			: Number.MAX_SAFE_INTEGER;

/**
 * Builds a recording from what a store holds: the log in order, with the
 * privacy markers read out of it, each aggregate's state folded where a
 * model is given, and whatever the tables add beside it.
 *
 * Values at declared personal paths are masked unless `values` is `clear`:
 * each is replaced by its category and by how it stands — in the clear,
 * sealed, kept apart, or erased once its subject is forgotten. A state is
 * folded only for a source whose payloads read without a key, and under
 * `masked` only when the source declares no personal field, so no value
 * leaves through a state that would not leave through its event.
 *
 * With a `scope` the events are part of the log, and what is told beside
 * them is what concerns them: a subject's requests, accesses and destroyed
 * key when a told event holds a value of theirs, a stream's tombstone or
 * rewrite when the scope's streams name it. Consumers, seals and messages
 * are the store's own and are told whole.
 */
export const buildRecording = (input: RecordingInput): Recording => {
	const values = input.values ?? "masked";
	const recordedAt = (input.recordedAt ?? new Date()).toISOString();

	const sources = new Map(
		input.sources.map((source) => [source.aggregateType, source]),
	);

	const forgottenAt = new Map<string, number>();

	for (const stored of [...(input.before ?? []), ...input.events]) {
		if (stored.eventType !== "SubjectForgotten") continue;

		const subject = privacyOf(stored)?.subject;

		if (subject !== undefined && !forgottenAt.has(subject)) {
			forgottenAt.set(subject, stored.globalSeq);
		}
	}

	// A destroyed key erases as a marker does: what it sealed cannot be read.
	for (const each of input.privacy ?? []) {
		if (each.op === "key-destroyed" && !forgottenAt.has(each.subject)) {
			forgottenAt.set(each.subject, each.position ?? 0);
		}
	}

	const states = new Map<string, unknown>();
	const entries: Array<RecordingEntry> = [];
	const told = new Set<string>();

	/** Folds one event into its aggregate's state, where a model may read it. */
	const advance = (
		stored: RecordableEvent,
	): { readonly after: unknown } | undefined => {
		const source = sources.get(stored.aggregateType);
		const model = input.models?.[stored.aggregateType];

		const readable =
			source !== undefined &&
			source.protect === undefined &&
			source.payload === undefined;

		if (model === undefined || source === undefined || !readable) {
			return undefined;
		}

		const decoded = decodeStoredEvent(
			source.events,
			source.schemaVersion,
			source.upcasters ?? {},
			stored,
		);

		if (Result.isFailure(decoded)) return undefined;

		const key = `${stored.aggregateType}\u0000${stored.aggregateId}`;

		const before = states.has(key)
			? states.get(key)
			: model.initial(stored.aggregateId);

		const after = model.evolve(before, decoded.success);

		states.set(key, after);

		return { after };
	};

	for (const stored of input.before ?? []) advance(stored);

	for (const stored of input.events) {
		const metadata = eventMetadata(stored);
		const source = sources.get(stored.aggregateType);
		const model = input.models?.[stored.aggregateType];

		const subjects =
			source === undefined
				? []
				: subjectsOfEvent({
						events: source.events,
						subject: source.subject,
						eventType: stored.eventType,
						payload: stored.payload,
						aggregateId: stored.aggregateId,
					});

		const subjectOfPath = new Map(
			subjects.flatMap((each) =>
				each.paths.map((path) => [path, each.subject] as const),
			),
		);

		const erased = [...subjectOfPath]
			.filter(([, subject]) => forgottenAt.has(subject))
			.map(([path]) => path);

		// An event of a source nobody described is of unknown content: nothing
		// says which of its fields are personal, so a masked recording tells
		// that it happened and withholds all of it. The framework's own markers
		// hold ids and reasons, and are told whole.
		const undescribed =
			source === undefined && !stored.aggregateType.startsWith("$");

		const payload: Schema.Json =
			values === "clear"
				? stored.payload
				: undescribed
					? { masked: "undescribed", state: "clear" }
					: source === undefined
						? stored.payload
						: maskPayload(source, stored.eventType, stored.payload, (path) =>
								forgottenAt.has(subjectOfPath.get(path) ?? "")
									? "erased"
									: stateOfProtection(source),
							);

		for (const each of subjects) told.add(each.subject);

		const advanced = advance(stored);
		let folded: { state?: Schema.Json; phase?: string } = {};

		if (advanced !== undefined && model !== undefined && source !== undefined) {
			const state =
				input.states === false
					? undefined
					: stateOf(model, source, advanced.after, values);

			folded = {
				...(state !== undefined ? { state } : {}),
				...(model.phase !== undefined
					? { phase: model.phase(advanced.after) }
					: {}),
			};
		}

		const event: RecordedEvent = {
			kind: "event",
			position: stored.globalSeq,
			id: stored.eventId,
			aggregateType: stored.aggregateType,
			aggregateId: stored.aggregateId,
			version: stored.version,
			type: stored.eventType,
			schemaVersion: stored.schemaVersion,
			at: stored.occurredAt.toISOString(),
			payload,
			correlationId: metadata.correlationId,
			causationId: metadata.causationId,
			actor: metadata.actor,
			context: metadata.context,
			...(erased.length > 0 ? { erased } : {}),
			...(stored.archived === true ? { archived: true } : {}),
			...(subjects.length > 0
				? { subjects: subjects.map((each) => each.subject) }
				: {}),
			...folded,
		};

		entries.push(event);

		if (isMarkerStream(stored.aggregateType)) {
			const privacy = privacyOf(stored);

			if (privacy !== undefined) entries.push(privacy);
		}
	}

	// Beside part of a log, a subject's own entries are told when a told
	// event holds a value of theirs, and a stream's when the scope names it.
	const concerns = (subject: string): boolean =>
		input.scope === undefined || told.has(subject);

	for (const request of input.requests ?? []) {
		if (!concerns(request.subject)) continue;

		entries.push({
			kind: "privacy",
			at: request.requestedAt,
			op: "erasure-requested",
			subject: request.subject,
		});

		if (request.deferredUntil !== undefined) {
			entries.push({
				kind: "privacy",
				at: request.requestedAt,
				op: "forget-deferred",
				subject: request.subject,
				until: request.deferredUntil,
			});
		}
	}

	for (const access of input.accesses ?? []) {
		if (!concerns(access.subject)) continue;

		entries.push({
			kind: "privacy",
			at: access.at,
			op: "access",
			subject: access.subject,
			...(access.actor !== null ? { actor: access.actor } : {}),
			...(access.purpose !== null ? { reason: access.purpose } : {}),
			detail: {
				what: access.what,
				kind: access.kind,
				...(access.emergency === true ? { emergency: true } : {}),
			},
		});
	}

	const stored = entries.filter(
		(entry): entry is RecordedEvent => entry.kind === "event",
	);

	entries.push(
		...linkDispatches(input.dispatches ?? [], stored),
		...(input.spans ?? []),
		...(input.privacy ?? []).filter((each) => concerns(each.subject)),
		...(input.messages ?? []),
		...(input.lifecycle ?? []).filter((each) =>
			names(input.scope?.streams, each.aggregateType, each.aggregateId),
		),
		...(input.integrity ?? []),
		...(input.consumers ?? []).map((consumer): RecordedConsumer => ({
			kind: "consumer",
			at: recordedAt,
			...consumer,
		})),
	);

	const ordered = entries
		.map((entry, index) => ({ entry, index }))
		.toSorted(
			(a, b) =>
				a.entry.at.localeCompare(b.entry.at) ||
				positionOf(a.entry) - positionOf(b.entry) ||
				kindOrder[a.entry.kind] - kindOrder[b.entry.kind] ||
				a.index - b.index,
		)
		.map(({ entry }) => entry);

	return {
		version: CONTRACT_VERSION,
		system: input.system,
		...(input.title !== undefined ? { title: input.title } : {}),
		recordedAt,
		values,
		...(input.scope !== undefined ? { scope: input.scope } : {}),
		entries: ordered,
	};
};

/** The events of a recording, in log order. */
export const recordedEvents = (
	recording: Recording,
): ReadonlyArray<RecordedEvent> =>
	recording.entries
		.filter((entry): entry is RecordedEvent => entry.kind === "event")
		.toSorted((a, b) => a.position - b.position);

/**
 * The decisions a recording holds: each run of events one command stored on
 * one aggregate, with the phase it met and the phase it left, where a model
 * folded them. A command a process manager issued is named by the event that
 * caused it, which is all the log keeps of it.
 */
export const recordingDecisions = (
	recording: Recording,
): ReadonlyArray<Decision> => {
	const events = recordedEvents(recording).filter(
		(event) => !isMarkerStream(event.aggregateType),
	);

	const byId = new Map(events.map((event) => [event.id, event]));
	const last = new Map<string, RecordedEvent>();
	const decisions: Array<Decision> = [];
	let open: { key: string; decision: Decision } | undefined;

	for (const event of events) {
		const stream = `${event.aggregateType}\u0000${event.aggregateId}`;
		const cause = event.causationId ?? "";
		const causedBy = byId.get(cause);

		const command =
			causedBy !== undefined ? `after ${causedBy.type}` : cause || "unknown";

		const key = `${stream}\u0000${event.correlationId}\u0000${cause}`;
		const before = last.get(stream);

		if (open !== undefined && open.key === key) {
			const outcome = open.decision.outcome;

			if (outcome.kind === "events") {
				open.decision = {
					...open.decision,
					outcome: {
						kind: "events",
						events: [...outcome.events, event.type],
						...(event.phase !== undefined ? { phase: event.phase } : {}),
					},
				};

				decisions[decisions.length - 1] = open.decision;
			}
		} else {
			const decision: Decision = {
				aggregate: event.aggregateType,
				command,
				...(before?.phase !== undefined ? { phase: before.phase } : {}),
				...(before !== undefined ? { after: before.type } : {}),
				outcome: {
					kind: "events",
					events: [event.type],
					...(event.phase !== undefined ? { phase: event.phase } : {}),
				},
				evidence: "recording",
				count: 1,
			};

			open = { key, decision };
			decisions.push(decision);
		}

		last.set(stream, event);
	}

	for (const entry of recording.entries) {
		if (entry.kind !== "dispatch" || entry.outcome.status !== "refused") {
			continue;
		}

		decisions.push({
			aggregate: "",
			command: entry.command,
			outcome: { kind: "refused", error: entry.outcome.error },
			evidence: "recording",
			count: 1,
		});
	}

	return mergeDecisions(decisions);
};

/** A verification report, as every store's verifier words it. */
export interface RecordableVerification {
	readonly status: "sound" | "broken";
	readonly sealedTo?: { readonly globalSeq: number } | undefined;
	readonly verifiedTo?: { readonly globalSeq: number } | undefined;
	readonly at?: { readonly globalSeq: number } | undefined;
	readonly kind?: string | undefined;
	readonly detail?: string | undefined;
}

/** A verifier's report as an entry: sound through a position, or what broke and where. */
export const recordVerification = (
	report: RecordableVerification,
	at: Date = new Date(),
): RecordedIntegrity =>
	report.status === "sound"
		? {
				kind: "integrity",
				at: at.toISOString(),
				op: "verify",
				through: report.sealedTo?.globalSeq ?? 0,
				result: "sound",
			}
		: {
				kind: "integrity",
				at: at.toISOString(),
				op: "verify",
				through: report.verifiedTo?.globalSeq ?? 0,
				result: report.kind ?? "broken",
				breaks: [
					{
						position: report.at?.globalSeq ?? 0,
						what: report.detail ?? report.kind ?? "broken",
					},
				],
			};
