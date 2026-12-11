import { Effect, Predicate, Result, type Schema } from "effect";
import { readingAs } from "./access";
import type { Tagged } from "./event";
import {
	type SubjectCorrectedEvent,
	type SubjectEvent,
	type SubjectForgottenEvent,
	type SubjectRestrictedEvent,
	type SubjectRestrictionLiftedEvent,
	correctedSource,
	subjectSource,
} from "./forget";
import {
	type PayloadContext,
	type PayloadDecoder,
	type PayloadEntry,
	type SyncPayloadDecoder,
	effectPayloadDecoder,
	decodePayloads,
	eventPayloadContext,
	readablePayload,
} from "./payload";
import { type PersonalSubject, personalFields } from "./personal";
import type {
	Protection,
	ProtectionServices,
	SyncProtectionServices,
} from "./protection";
import { refuseProtectWithPayload } from "./protection";
import type { SourceRetention } from "./retention";
import { type StoredEvent, decodeStoredEvent } from "./stored";
import { subjectsOfEvent } from "./subjects";
import type { DataError, UpcasterRegistry } from "./types";

/**
 * How to read one aggregate type's events back out of the log. A repository's
 * own config already has this shape, so the same object serves both.
 */
export type PayloadMode = "sync" | "effect";

export interface EventSource<
	Event extends Tagged,
	Mode extends PayloadMode = PayloadMode,
> {
	readonly aggregateType: string;
	readonly events: Schema.Codec<Event, Schema.Json>;
	readonly schemaVersion: number;
	readonly upcasters?: UpcasterRegistry | undefined;
	/**
	 * Rewrites each payload on its way in and out, before the upcasters: see
	 * `PayloadTransform`. A projection skips an event it answers is forgotten.
	 * Reading needs only its decoding half, so a repository's transform serves
	 * whatever its store's `encode` answers.
	 */
	readonly payload?:
		| ((Mode extends "sync" ? SyncPayloadDecoder : PayloadDecoder) &
				SourceEncode)
		| undefined;
	/**
	 * How the source's declared fields are protected: `encrypted()` in
	 * `privacy`. A projection reads through it, and needs what it needs. Not
	 * beside `payload`.
	 */
	readonly protect?: Protection<any> | undefined;
	/** The subject the source states once, as `personalFields` reads it. */
	readonly subject?: PersonalSubject | undefined;
	/** Retention rule(s) governing how long this source's data is kept and how it ends. */
	readonly retention?: SourceRetention | undefined;
}

/** How one projection source treats what it reads. */
export interface ProjectionSourceOptions {
	/**
	 * An event some of whose fields read as erased: `"apply"` (the default)
	 * hands it to its handler with the erased values in place and their labels
	 * in `stored.erased`; `"skip"` runs no handler for it.
	 */
	readonly erased?: "apply" | "skip" | undefined;
}

/**
 * Whatever the store's `encode` answers, a projection never calls it; it is
 * typed here only so an inline transform's parameters are.
 */
interface SourceEncode {
	readonly encode?:
		| ((payload: Schema.Json, context: PayloadContext) => unknown)
		| undefined;
}

/**
 * Keyed by event tag and partial on purpose: an event with no handler is
 * skipped before it is decoded, so a projection never fails on an event it
 * does not care about.
 */
export type ProjectionHandlers<Event extends Tagged, E, R> = {
	readonly [T in Event["_tag"]]?: (
		event: Extract<Event, { readonly _tag: T }>,
		stored: StoredEvent,
	) => Effect.Effect<unknown, E, R>;
};

/** Applies one stored event; resolves to whether a handler ran. */
export type ApplyStored<E = never, R = never> = (
	stored: StoredEvent,
) => Effect.Effect<boolean, E | DataError, R>;

/** One source with its handlers, with the event type erased. */
export const projectionSourceMode = Symbol("projectionSourceMode");

/**
 * What a source that states no protection and no payload of its own was
 * made from, so a consumer built under a preset can read it through the
 * protection the preset gives its repository. Internal: the consumers in
 * the framework read it, an application never needs to.
 */
export const projectionSourceDeclared = Symbol("projectionSourceDeclared");

/** How a consumer reads a source: through the effectful face or the synchronous one. */
export type ProjectionFace = "effect" | "sync";

export interface ProjectionSourceDeclared {
	readonly events: Schema.Top;
	readonly subject?: PersonalSubject | undefined;
	/** The same source and handlers, read through `protect`'s `face`. */
	readonly rebind: (
		protect: Protection<never>,
		face: ProjectionFace,
	) => ProjectionSource<any, any, any>;
}

export interface ProjectionSource<
	E = never,
	R = never,
	Mode extends PayloadMode = PayloadMode,
> {
	readonly [projectionSourceMode]?: Mode | undefined;
	readonly [projectionSourceDeclared]?: ProjectionSourceDeclared | undefined;
	readonly aggregateType: string;
	readonly eventTypes: ReadonlyArray<string>;
	/**
	 * Resolves to whether a handler ran. Through the source's payload
	 * transform first, when it has one: an event whose subject is forgotten
	 * runs no handler.
	 */
	readonly apply: ApplyStored<E, R>;
	/**
	 * Decodes the payloads of a page at once, with one `decodeMany`, and
	 * answers how to apply each event of it. Left out by a source with no
	 * payload transform, which has nothing to decode ahead.
	 */
	readonly prepare?:
		| ((
				page: ReadonlyArray<StoredEvent>,
		  ) => Effect.Effect<ApplyStored<E, R>, DataError, R>)
		| undefined;
	/**
	 * Whether the source declares personal fields: a projection over one
	 * states what forgetting a subject does to it.
	 */
	readonly personal?: boolean | undefined;
	/**
	 * The subjects whose declared data a stored event of this source holds,
	 * read off its stored payload: what a consumer that handles an event out
	 * of its place in the log asks of each, to forget them again.
	 */
	readonly subjectsOf?:
		| ((stored: StoredEvent) => ReadonlyArray<string>)
		| undefined;
}

type HandlerError<Handler> = Handler extends (
	...args: any
) => Effect.Effect<any, infer E, any>
	? E
	: never;

type HandlerServices<Handler> = Handler extends (
	...args: any
) => Effect.Effect<any, any, infer R>
	? R
	: never;

/**
 * Handlers for some of a source's events. What they can fail with and what
 * they need is read off the handlers themselves, so a projection knows its
 * requirements without anyone writing them down. A key that is no event of
 * the source is an error, which is what catches a misspelt tag.
 */
type PayloadSourceMode<S> = S extends { readonly payload: infer P }
	? P extends SyncPayloadDecoder | undefined
		? "sync"
		: "effect"
	: S extends { readonly payload?: infer P }
		? P extends SyncPayloadDecoder | undefined
			? "sync"
			: PayloadMode
		: "sync";

/**
 * A source that may state a protection reads through its effectful face,
 * even when annotated so the property looks optional: `on` and
 * `projectionSource` always run it. Only a source with no protection at
 * all reads synchronously.
 */
type SourceMode<S> = "protect" extends keyof S
	? S extends { readonly protect: Protection<any> }
		? "effect"
		: S extends { readonly protect?: infer P }
			? Exclude<P, undefined> extends never
				? PayloadSourceMode<S>
				: "effect"
			: PayloadSourceMode<S>
	: PayloadSourceMode<S>;

export function on<
	Event extends Tagged,
	const Source extends EventSource<Event>,
	Handlers extends ProjectionHandlers<Event, any, any>,
>(
	source: EventSource<Event> & Source,
	handlers: Handlers & Record<Exclude<keyof Handlers, Event["_tag"]>, never>,
	options?: ProjectionSourceOptions,
): ProjectionSource<
	HandlerError<Handlers[keyof Handlers]>,
	HandlerServices<Handlers[keyof Handlers]> | ProtectionServices<Source>,
	SourceMode<Source>
> {
	return projectionSource<
		Event,
		HandlerError<Handlers[keyof Handlers]>,
		HandlerServices<Handlers[keyof Handlers]>
	>(source, handlers, options) as ProjectionSource<
		HandlerError<Handlers[keyof Handlers]>,
		HandlerServices<Handlers[keyof Handlers]> | ProtectionServices<Source>,
		SourceMode<Source>
	>;
}

/** `on`, with the error and the services stated instead of inferred. */
export function projectionSource<
	Event extends Tagged,
	E = never,
	R = never,
	P = never,
>(
	source: EventSource<Event> & { readonly protect: Protection<P> },
	handlers: ProjectionHandlers<Event, E, R>,
	options?: ProjectionSourceOptions,
): ProjectionSource<E, R | P, "effect">;
export function projectionSource<Event extends Tagged, E = never, R = never>(
	source: EventSource<Event, "sync"> & { readonly protect?: undefined },
	handlers: ProjectionHandlers<Event, E, R>,
	options?: ProjectionSourceOptions,
): ProjectionSource<E, R, "sync">;
export function projectionSource<Event extends Tagged, E = never, R = never>(
	source: EventSource<Event, "effect"> & { readonly payload: PayloadDecoder },
	handlers: ProjectionHandlers<Event, E, R>,
	options?: ProjectionSourceOptions,
): ProjectionSource<E, R, "effect">;
export function projectionSource<Event extends Tagged, E = never, R = never>(
	source: EventSource<Event>,
	handlers: ProjectionHandlers<Event, E, R>,
	options?: ProjectionSourceOptions,
): ProjectionSource<E, R>;
export function projectionSource<
	Event extends Tagged,
	E = never,
	R = never,
	Mode extends PayloadMode = PayloadMode,
>(
	source: EventSource<Event, Mode>,
	handlers: ProjectionHandlers<Event, E, R>,
	options: ProjectionSourceOptions = {},
): ProjectionSource<E, R, Mode> {
	refuseProtectWithPayload(source);

	// Walked once, here: a declaration it cannot stand behind is refused when
	// the projection is made.
	const bound = source.protect?.bind({
		aggregateType: source.aggregateType,
		events: source.events,
		subject: source.subject,
		schemaVersion: source.schemaVersion,
		upcasters: source.upcasters,
	});

	const transform: Effect.Effect<PayloadDecoder | undefined, never, R> =
		bound !== undefined
			? ((bound.projectionTransform ?? bound.transform) as Effect.Effect<
					PayloadDecoder,
					never,
					R
				>)
			: Effect.succeed(
					source.payload === undefined
						? undefined
						: effectPayloadDecoder(source.payload),
				);

	const hasTransform = bound !== undefined || source.payload !== undefined;
	const mode =
		bound !== undefined
			? "effect"
			: source.payload === undefined
				? "sync"
				: undefined;

	return declared(
		source,
		handlers,
		options,
		projectionSourceFromTransform(
			source,
			handlers,
			options,
			transform,
			hasTransform,
			mode as Mode | undefined,
		),
	);
}

/**
 * `projectionSource` through a protection's synchronous face, for a store
 * that reads inside a synchronous transaction — SQLite — and cannot wait
 * for the effectful one. Without a protection it lifts the source's
 * payload, as `projectionSource` does. A protection whose cipher has no
 * synchronous face binds without one, and is refused here, when the
 * projection is made, instead of failing its first event: such a
 * projection belongs on a store that can wait for it, built with
 * `projectionSource`.
 */
export function projectionSourceSync<
	Event extends Tagged,
	const Source extends EventSource<Event>,
	E = never,
	R = never,
>(
	source: EventSource<Event> &
		Source & { readonly payload?: SyncPayloadDecoder | undefined },
	handlers: ProjectionHandlers<Event, E, R>,
	options: ProjectionSourceOptions = {},
): ProjectionSource<E, R | SyncProtectionServices<Source>, "sync"> {
	refuseProtectWithPayload(source);

	// Walked once, here: a declaration it cannot stand behind is refused when
	// the projection is made.
	const bound = source.protect?.bind({
		aggregateType: source.aggregateType,
		events: source.events,
		subject: source.subject,
		schemaVersion: source.schemaVersion,
		upcasters: source.upcasters,
	});

	type Services = R | SyncProtectionServices<Source>;

	const face =
		bound === undefined
			? undefined
			: (
					bound as {
						readonly syncTransform?:
							| Effect.Effect<SyncPayloadDecoder, never, Services>
							| undefined;
					}
				).syncTransform;

	if (bound !== undefined && face === undefined) {
		throw new Error(
			`${source.aggregateType} states a protection without a synchronous face: build this projection with projectionSource, for a store that can wait for its effectful one`,
		);
	}

	const transform: Effect.Effect<PayloadDecoder | undefined, never, Services> =
		face === undefined
			? Effect.succeed(
					source.payload === undefined
						? undefined
						: effectPayloadDecoder(source.payload),
				)
			: Effect.map(face, (sync) => effectPayloadDecoder(sync));

	const hasTransform = bound !== undefined || source.payload !== undefined;

	return declared(
		source,
		handlers,
		options,
		projectionSourceFromTransform<Event, E, Services, "sync">(
			source as EventSource<Event, "sync">,
			handlers,
			options,
			transform,
			hasTransform,
			"sync",
		),
	);
}

/**
 * Marks a source that states no protection and no payload with what it was
 * made from: under a preset that protects its repository, a consumer reads
 * it through the same protection (`projectionSourceDeclared`).
 */
const declared = <S extends ProjectionSource<any, any, any>>(
	source: EventSource<any, any>,
	handlers: ProjectionHandlers<any, any, any>,
	options: ProjectionSourceOptions,
	made: S,
): S => {
	if (source.protect !== undefined || source.payload !== undefined) {
		return made;
	}

	const rebind = (protect: Protection<never>, face: ProjectionFace) =>
		face === "sync"
			? projectionSourceSync(
					{ ...source, protect } as EventSource<any> & {
						readonly payload?: undefined;
					},
					handlers,
					options,
				)
			: projectionSource(
					{ ...source, protect } as EventSource<any> & {
						readonly protect: Protection<never>;
					},
					handlers,
					options,
				);

	return {
		...made,
		[projectionSourceDeclared]: {
			events: source.events,
			subject: source.subject,
			rebind,
		},
	};
};

/**
 * `on`, through a protection's synchronous face: see
 * `projectionSourceSync`.
 */
export function onSync<
	Event extends Tagged,
	const Source extends EventSource<Event>,
	Handlers extends ProjectionHandlers<Event, any, any>,
>(
	source: EventSource<Event> &
		Source & { readonly payload?: SyncPayloadDecoder | undefined },
	handlers: Handlers & Record<Exclude<keyof Handlers, Event["_tag"]>, never>,
	options?: ProjectionSourceOptions,
): ProjectionSource<
	HandlerError<Handlers[keyof Handlers]>,
	HandlerServices<Handlers[keyof Handlers]> | SyncProtectionServices<Source>,
	"sync"
> {
	return projectionSourceSync<
		Event,
		Source,
		HandlerError<Handlers[keyof Handlers]>,
		HandlerServices<Handlers[keyof Handlers]>
	>(source, handlers, options);
}

const readingAsProjector = (decoder: PayloadDecoder): PayloadDecoder => ({
	decode: (payload, context) =>
		readingAs("projector")(decoder.decode(payload, context)),
	...(decoder.decodeMany === undefined
		? {}
		: {
				decodeMany: (entries: ReadonlyArray<PayloadEntry>) =>
					readingAs("projector")(decoder.decodeMany!(entries)),
			}),
});

/**
 * Whether a source declares personal fields. A declaration the walk refuses
 * — a field with no subject, say — is still one: its store refuses it in
 * turn, and the projection is asked what forgetting does to it either way.
 */
const declaresPersonal = (source: EventSource<any, any>): boolean => {
	try {
		return (
			personalFields(source.events, { subject: source.subject }).length > 0
		);
	} catch {
		return true;
	}
};

/**
 * `projectionSource` and `projectionSourceSync`, below the face: handlers,
 * erased labels and the page-ahead `prepare` are the same either way.
 */
function projectionSourceFromTransform<
	Event extends Tagged,
	E,
	R,
	Mode extends PayloadMode,
>(
	source: EventSource<Event, Mode>,
	handlers: ProjectionHandlers<Event, E, R>,
	options: ProjectionSourceOptions,
	unmarked: Effect.Effect<PayloadDecoder | undefined, never, R>,
	hasTransform: boolean,
	mode: Mode | undefined,
): ProjectionSource<E, R, Mode> {
	// A projector is the system reading for itself: what it opens is not
	// recorded as a read unless the access log is told to.
	const transform = Effect.map(unmarked, (decoder) =>
		decoder === undefined ? undefined : readingAsProjector(decoder),
	);

	const byTag = handlers as Readonly<
		Record<
			string,
			| ((event: Event, stored: StoredEvent) => Effect.Effect<unknown, E, R>)
			| undefined
		>
	>;

	const upcasters = source.upcasters ?? {};

	/**
	 * The handler is given the event as stored, its payload as written, with
	 * the labels that read as erased in `erased`.
	 */
	const run = (
		stored: StoredEvent,
		payload: Schema.Json,
		erased: ReadonlyArray<string>,
	): Effect.Effect<boolean, E | DataError, R> => {
		const handler = byTag[stored.eventType];

		if (handler === undefined) return Effect.succeed(false);

		if (erased.length > 0 && options.erased === "skip") {
			return Effect.succeed(false);
		}

		const decoded = decodeStoredEvent(
			source.events,
			source.schemaVersion,
			upcasters,
			payload === stored.payload ? stored : { ...stored, payload },
		);

		if (Result.isFailure(decoded)) return Effect.fail(decoded.failure);

		const given = erased.length === 0 ? stored : { ...stored, erased };

		return Effect.as(handler(decoded.success, given), true);
	};

	const apply: ApplyStored<E, R> = (stored) => {
		// Skipped before it is decoded, as without a transform.
		if (byTag[stored.eventType] === undefined) return Effect.succeed(false);

		if (!hasTransform) return run(stored, stored.payload, []);

		return Effect.flatMap(transform, (decoder) =>
			decoder === undefined
				? run(stored, stored.payload, [])
				: Effect.flatMap(
						decoder.decode(stored.payload, eventPayloadContext(stored)),
						(decoded) => {
							const readable = readablePayload(decoded);

							return readable === undefined
								? Effect.succeed(false)
								: run(stored, readable.payload, readable.erased);
						},
					),
		);
	};

	const prepare = !hasTransform
		? undefined
		: (page: ReadonlyArray<StoredEvent>) => {
				const wanted = page.filter(
					(stored) =>
						stored.aggregateType === source.aggregateType &&
						byTag[stored.eventType] !== undefined,
				);

				return Effect.flatMap(transform, (decoder) =>
					Effect.map(
						decodePayloads(decoder, wanted),
						(decoded): ApplyStored<E, R> => {
							const byId = new Map(
								wanted.map((stored, index) => [stored.eventId, decoded[index]]),
							);

							return (stored) => {
								if (!byId.has(stored.eventId)) return apply(stored);

								const readable = byId.get(stored.eventId);

								return readable === undefined
									? Effect.succeed(false)
									: run(stored, readable.payload, readable.erased ?? []);
							};
						},
					),
				);
			};

	return {
		[projectionSourceMode]: mode,
		aggregateType: source.aggregateType,
		eventTypes: Object.keys(byTag).filter((tag) => byTag[tag] !== undefined),
		apply,
		prepare,
		personal: declaresPersonal(source),
		subjectsOf: (stored) => {
			try {
				return subjectsOfEvent({
					events: source.events,
					subject: source.subject,
					eventType: stored.eventType,
					payload: stored.payload,
					aggregateId: stored.aggregateId,
				}).map((entry) => entry.subject);
			} catch {
				return [];
			}
		},
	};
}

/**
 * The subjects a projection's sources find in events it handles out of
 * their place in the log — a parked aggregate's, a dead letter — once the
 * consumer has passed markers they may precede. A projection with no
 * `forget` of its own has none to run again.
 */
export const subjectsNamedBy = (
	projection: Projection<any, any, any>,
	events: ReadonlyArray<StoredEvent>,
): ReadonlyArray<string> => {
	if (
		typeof projection.forget !== "function" &&
		projection.correct === undefined
	) {
		return [];
	}

	const subjects = new Set<string>();

	for (const event of events) {
		for (const source of projection.sources) {
			if (source.aggregateType !== event.aggregateType) continue;

			for (const subject of source.subjectsOf?.(event) ?? []) {
				subjects.add(subject);
			}
		}
	}

	return [...subjects];
};

/**
 * A read model's definition, free of any store: the same value runs inline in
 * a command's transaction, behind a checkpoint, or through a rebuild.
 */
export interface Projection<
	E = never,
	R = never,
	Mode extends PayloadMode = PayloadMode,
> {
	readonly name: string;
	/**
	 * Which shape of the read model this is. A new version is built beside the
	 * live one, from the beginning of the log and into tables of its own, and
	 * keeps a place in the log of its own. Defaults to 1, which is what every
	 * projection was before it had versions.
	 */
	readonly version?: number | undefined;
	readonly sources: ReadonlyArray<ProjectionSource<E, R, Mode>>;
	/** Empties the read model so a rebuild can replay the log into it. */
	readonly reset?: Effect.Effect<unknown, E, R> | undefined;
	/**
	 * What the read model holds of one subject, for the subject's export
	 * (`exportSubject`). A read model over a source with declared fields and
	 * no `export` is listed as not covered instead, by name.
	 */
	readonly export?:
		| ((subject: string) => Effect.Effect<unknown, E, R>)
		| undefined;
	/**
	 * What the read model does when it reaches a subject's `SubjectForgotten`
	 * marker: a source on the marker's stream runs it, so it runs in the
	 * forgetting transaction when the projection is inline, at the marker
	 * when it is behind a checkpoint, and at the same place in a rebuild.
	 */
	readonly forget?: ProjectionForget<E, R> | undefined;
	/**
	 * What the read model does when it reaches a subject's `SubjectRestricted`
	 * marker (for example, flagging or hiding the subject's rows).
	 */
	readonly restrict?:
		| ((
				subject: string,
				event: SubjectRestrictedEvent,
		  ) => Effect.Effect<unknown, E, R>)
		| undefined;
	/**
	 * What the read model does when it reaches a subject's
	 * `SubjectRestrictionLifted` marker.
	 */
	readonly liftRestriction?:
		| ((
				subject: string,
				event: SubjectRestrictionLiftedEvent,
		  ) => Effect.Effect<unknown, E, R>)
		| undefined;
	/**
	 * What the read model does when it reaches a subject's `SubjectCorrected`
	 * marker: a source on the `$corrected` stream runs it, so it runs in the
	 * correcting transaction when the projection is inline, at the marker when
	 * it is behind a checkpoint, and at the same place in a rebuild.
	 */
	readonly correct?:
		| ((
				subject: string,
				correction: SubjectCorrectedEvent,
		  ) => Effect.Effect<unknown, E, R>)
		| undefined;
}

/**
 * What a read model does with a forgotten subject: delete the rows that are
 * theirs, found by the subject's id — or nothing, said out loud, when it
 * keeps nothing of theirs.
 */
export type ProjectionForget<E = never, R = never> =
	| ((subject: string) => Effect.Effect<unknown, E, R>)
	| "nothing to do";

/**
 * The name a version of a projection keeps its place under. The first keeps
 * the projection's own, so giving an existing projection a version changes
 * nothing; a later one is `name@version`.
 */
export function projectionVersionName(name: string, version = 1): string {
	if (!Number.isInteger(version) || version < 1) {
		throw new RangeError(
			`A projection's version is a positive integer, not ${version}`,
		);
	}

	return version === 1 ? name : `${name}@${version}`;
}

type SourceError<S> = S extends ProjectionSource<infer E, any> ? E : never;

type SourceServices<S> = S extends ProjectionSource<any, infer R> ? R : never;

type ProjectionMode<S> =
	S extends ProjectionSource<any, any, infer Mode> ? Mode : never;

export function defineProjection<
	const Sources extends ReadonlyArray<ProjectionSource<any, any>>,
	E = never,
	R = never,
>(definition: {
	readonly name: string;
	readonly version?: number | undefined;
	readonly on: Sources;
	readonly reset?: Effect.Effect<unknown, E, R>;
	readonly export?:
		| ((subject: string) => Effect.Effect<unknown, E, R>)
		| undefined;
	/**
	 * Run when the projection reaches a subject's `SubjectForgotten` marker,
	 * with the subject's id. Required, or `"nothing to do"`, of a projection
	 * over a source with declared personal fields.
	 */
	readonly forget?: ProjectionForget<E, R> | undefined;
	/**
	 * Run when the projection reaches a subject's `SubjectRestricted` marker,
	 * so a read model can flag or hide the subject's rows.
	 */
	readonly restrict?:
		| ((
				subject: string,
				event: SubjectRestrictedEvent,
		  ) => Effect.Effect<unknown, E, R>)
		| undefined;
	/**
	 * Run when the projection reaches a subject's `SubjectRestrictionLifted`
	 * marker, so a read model can restore the subject's rows.
	 */
	readonly liftRestriction?:
		| ((
				subject: string,
				event: SubjectRestrictionLiftedEvent,
		  ) => Effect.Effect<unknown, E, R>)
		| undefined;
	/**
	 * Run when the projection reaches a subject's `SubjectCorrected` marker,
	 * with the subject's id and the marker (what was addressed, reason, actor;
	 * never the value).
	 */
	readonly correct?:
		| ((
				subject: string,
				correction: SubjectCorrectedEvent,
		  ) => Effect.Effect<unknown, E, R>)
		| undefined;
}): Projection<
	SourceError<Sources[number]> | E,
	SourceServices<Sources[number]> | R,
	ProjectionMode<Sources[number]>
> {
	// Checked here, where a wrong version is written, and not first in a
	// projector or a bus.
	projectionVersionName(definition.name, definition.version);

	type Source = ProjectionSource<
		SourceError<Sources[number]> | E,
		SourceServices<Sources[number]> | R,
		ProjectionMode<Sources[number]>
	>;

	const sources = definition.on as unknown as ReadonlyArray<Source>;
	const forget = definition.forget;
	const restrict = definition.restrict;
	const liftRestriction = definition.liftRestriction;
	const correct = definition.correct;

	// Refused where it is defined: a read model over declared fields that
	// says nothing of forgetting would keep a forgotten subject's rows.
	if (forget === undefined) {
		const personal = sources.find((source) => source.personal === true);

		if (personal !== undefined) {
			throw new Error(
				`Projection ${definition.name} reads ${personal.aggregateType}, which declares personal fields: give it forget: (subject) => …, or forget: "nothing to do" when it keeps nothing of a subject`,
			);
		}
	}

	// Each lifecycle marker is an event like any other, so the hooks ride on a
	// source of their own: every projector, bus and rebuild reaches them in
	// log order.
	const subjectHandlers: {
		SubjectForgotten?: (
			event: SubjectForgottenEvent,
		) => Effect.Effect<unknown, E, R>;
		SubjectRestricted?: (
			event: SubjectRestrictedEvent,
		) => Effect.Effect<unknown, E, R>;
		SubjectRestrictionLifted?: (
			event: SubjectRestrictionLiftedEvent,
		) => Effect.Effect<unknown, E, R>;
	} = {};

	if (typeof forget === "function") {
		subjectHandlers.SubjectForgotten = (event) => forget(event.subject);
	}

	if (restrict !== undefined) {
		subjectHandlers.SubjectRestricted = (event) =>
			restrict(event.subject, event);
	}

	if (liftRestriction !== undefined) {
		subjectHandlers.SubjectRestrictionLifted = (event) =>
			liftRestriction(event.subject, event);
	}

	const lifecycleSource =
		Object.keys(subjectHandlers).length > 0
			? (projectionSource<SubjectEvent, E, R>(
					subjectSource,
					subjectHandlers,
				) as unknown as Source)
			: undefined;

	const correctionSource =
		correct !== undefined
			? (projectionSource<SubjectCorrectedEvent, E, R>(correctedSource, {
					SubjectCorrected: (event) => correct(event.subject, event),
				}) as unknown as Source)
			: undefined;

	const extra: Array<Source> = [];

	if (lifecycleSource !== undefined) extra.push(lifecycleSource);

	if (correctionSource !== undefined) extra.push(correctionSource);

	return {
		name: definition.name,
		version: definition.version,
		sources: extra.length === 0 ? sources : [...sources, ...extra],
		reset: definition.reset,
		export: definition.export,
		forget,
		restrict,
		liftRestriction,
		correct,
	};
}

/** Which rows of the log a projection can react to at all. */
export interface ProjectionInterest {
	readonly aggregateTypes: ReadonlyArray<string>;
	readonly eventTypes: ReadonlyArray<string>;
}

export function projectionInterest(
	projection: Projection<any, any>,
): ProjectionInterest {
	return {
		aggregateTypes: [
			...new Set(projection.sources.map((source) => source.aggregateType)),
		],
		eventTypes: [
			...new Set(projection.sources.flatMap((source) => source.eventTypes)),
		],
	};
}

const applyEach = <E, R>(
	sources: ReadonlyArray<{
		readonly aggregateType: string;
		readonly apply: ApplyStored<E, R>;
	}>,
	stored: StoredEvent,
): Effect.Effect<boolean, E | DataError, R> => {
	const matching = sources.filter(
		(source) => source.aggregateType === stored.aggregateType,
	);

	if (matching.length === 0) return Effect.succeed(false);

	return Effect.map(
		Effect.forEach(matching, (source) => source.apply(stored)),
		(handled) => handled.some(Boolean),
	);
};

/** Runs every handler the projection has for one stored event, in order. */
export function applyProjection<E, R>(
	projection: Projection<E, R>,
	stored: StoredEvent,
): Effect.Effect<boolean, E | DataError, R> {
	return applyEach(projection.sources, stored);
}

/**
 * `applyProjection` for a page of events: each source with a payload
 * transform decodes the page once, with one `decodeMany`, before any
 * handler runs. An event outside the page is decoded on its own.
 */
export const prepareProjection = <E, R>(
	projection: Projection<E, R>,
	page: ReadonlyArray<StoredEvent>,
): Effect.Effect<ApplyStored<E, R>, DataError, R> => {
	if (projection.sources.every((source) => source.prepare === undefined)) {
		return Effect.succeed((stored) => applyProjection(projection, stored));
	}

	return Effect.map(
		Effect.forEach(projection.sources, (source) =>
			source.prepare === undefined
				? Effect.succeed(source)
				: Effect.map(source.prepare(page), (apply) => ({
						aggregateType: source.aggregateType,
						apply,
					})),
		),
		(prepared): ApplyStored<E, R> =>
			(stored) =>
				applyEach(prepared, stored),
	);
};

/**
 * What a subscription or projector fails with once its checkpoint is gone, as
 * `retire` and `remove` take it. One already made never makes it again: at the
 * start, it would replay the whole log into a version that was retired. One
 * made afresh, as on a restart, does, so retire a version only once no
 * instance runs it.
 */
export interface SubscriptionRemoved {
	readonly _tag: "SubscriptionRemoved";
	readonly message: string;
	readonly subscription: string;
}

export const subscriptionRemoved = (
	subscription: string,
): SubscriptionRemoved => ({
	_tag: "SubscriptionRemoved",
	message: `Subscription ${subscription} has no checkpoint: it was retired or removed`,
	subscription,
});

export const isSubscriptionRemoved = (
	error: unknown,
): error is SubscriptionRemoved =>
	Predicate.isTagged(error, "SubscriptionRemoved");
