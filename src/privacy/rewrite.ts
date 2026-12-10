import {
	type DataError,
	type EventSubject,
	type PersonalSubject,
	type RewriteResult,
	type StoredEvent,
	aggregateSubject,
	declaredPersonalFields,
	isAggregateSubject,
	rewriteRunName,
	serializationError,
	type SerializationError,
	storageError,
	subjectsOfEvent,
} from "@lemol/framework/core";
import { Clock, Effect, Predicate, type Schema } from "effect";
import { keptValuePrefix } from "./kept-apart";
import { SubjectKeys } from "./keys";
import {
	type Location,
	childOf,
	fieldsFor,
	locate,
	planOf,
	setAt,
	stepsOf,
} from "./plan";
import { protectedValuePrefix } from "./protected-value";

/**
 * What a store needs to rewrite a stored payload on purpose, the same on
 * every store: where a source's declared fields sit in a payload as it was
 * stored, whose each is, and what each reads as once erased. Nothing here
 * reads or writes a store.
 *
 * A payload is read as stored, never upcast: a declaration names a place in
 * the current schema, and an event from an earlier version that keeps the
 * field elsewhere holds nothing at that place.
 *
 * @module privacy/rewrite
 */

/** A source's declarations, as a rewrite reads them. */
export interface RewriteDeclarations {
	readonly events: Schema.Top;
	readonly subject?: PersonalSubject | undefined;
}

/** One declared field, found at one place of a stored payload. */
export interface DeclaredLocation {
	/** The field's path, as the declarations name it. */
	readonly path: string;
	readonly label: string;
	/** Whose it is; `undefined` when its subject field holds no id. */
	readonly subject: string | undefined;
	/** Where it is in the payload. */
	readonly at: Location;
	/** Where the key that holds it is: `at` above the field's own `[]`. */
	readonly keyAt: Location;
	/** What it reads as once erased, encoded as the codec encodes it. */
	readonly erased: Schema.Json;
}

/**
 * Every place a declared field of the payload's event type holds a value in
 * this payload, as stored. An event of a type that declares nothing, or
 * whose stored shape keeps its fields elsewhere, answers none.
 */
export const declaredLocations = (
	declarations: RewriteDeclarations,
	payload: Schema.Json,
	aggregateId: string,
): ReadonlyArray<DeclaredLocation> => {
	const plan = planOf(
		declarations.events,
		declarations.subject ?? aggregateSubject,
	);

	return fieldsFor(plan, payload).flatMap((field) => {
		const each = field.steps.at(-1)?.each ?? 0;
		const named = isAggregateSubject(field.subject)
			? aggregateId
			: Predicate.isObject(payload)
				? (payload as Record<string, unknown>)[field.subject]
				: undefined;

		const subject =
			typeof named === "string" && named !== "" ? named : undefined;

		return locate(payload, field.steps).map(({ at }) => ({
			path: field.path,
			label: field.label,
			subject,
			at,
			keyAt: at.slice(0, at.length - each),
			erased: field.erased,
		}));
	});
};

/** Whether the event type of this payload declares any field at all. */
export const declaresEventFields = (
	declarations: RewriteDeclarations,
	eventType: string,
): boolean =>
	declaredPersonalFields(declarations.events, {
		subject: declarations.subject,
	}).some((field) => field.event === eventType);

const valueAt = (
	payload: Schema.Json,
	at: Location,
): Schema.Json | undefined => {
	let value: Schema.Json | undefined = payload;

	for (const step of at) {
		if (value === undefined) return undefined;

		value = childOf(value, String(step));
	}

	return value;
};

/** The payload with each location's value replaced by its erased value. */
export const eraseLocations = (
	payload: Schema.Json,
	locations: ReadonlyArray<DeclaredLocation>,
): Schema.Json => {
	let out = structuredClone(payload);

	for (const location of locations) {
		out = setAt(out, location.at, location.erased);
	}

	return out;
};

/**
 * The locations of a payload split by what a protection already holds. A
 * protected value is sealed (`encrypted()`) or kept apart (`keptApart()`)
 * already, and is to be left as it is; its location comes back with
 * `erased` holding that value, for `setLocationsAside` to put back. A key
 * holds its locations together (an array's elements are set aside as one),
 * so a key that holds any protected value is left whole, and `mixed` says
 * whether such a key held a value in the clear as well.
 */
export const splitProtected = (
	payload: Schema.Json,
	locations: ReadonlyArray<DeclaredLocation>,
): {
	readonly kept: ReadonlyArray<DeclaredLocation>;
	readonly clear: ReadonlyArray<DeclaredLocation>;
	readonly mixed: boolean;
} => {
	const keyOf = (location: DeclaredLocation) => JSON.stringify(location.keyAt);
	const held = (location: DeclaredLocation) => {
		const value = valueAt(payload, location.at);

		return (
			typeof value === "string" &&
			(value.startsWith(protectedValuePrefix) ||
				value.startsWith(keptValuePrefix))
		);
	};

	const keptKeys = new Set(locations.filter(held).map(keyOf));
	const kept = locations.filter((location) => keptKeys.has(keyOf(location)));

	return {
		kept: kept.map((location) => ({
			...location,
			erased: valueAt(payload, location.at) ?? null,
		})),
		clear: locations.filter((location) => !keptKeys.has(keyOf(location))),
		mixed: kept.some((location) => !held(location)),
	};
};

/**
 * The payload without the keys that hold these locations, so a protection
 * finds nothing of them to seal, and the function that puts them back into
 * what the protection answered, each location holding its `erased` value.
 */
export const setLocationsAside = (
	payload: Schema.Json,
	locations: ReadonlyArray<DeclaredLocation>,
): {
	readonly payload: Schema.Json;
	readonly restore: (sealed: Schema.Json) => Schema.Json;
} => {
	const erased = eraseLocations(payload, locations);
	const keys = new Map<string, Location>();

	for (const location of locations) {
		keys.set(JSON.stringify(location.keyAt), location.keyAt);
	}

	const out = structuredClone(payload);

	for (const keyAt of keys.values()) {
		const parent = valueAt(out, keyAt.slice(0, -1));
		const key = keyAt.at(-1);

		if (Predicate.isObject(parent) && typeof key === "string") {
			delete (parent as Record<string, Schema.Json>)[key];
		}
	}

	return {
		payload: out,
		restore: (sealed) => {
			let restored = structuredClone(sealed);

			for (const keyAt of keys.values()) {
				const value = valueAt(erased, keyAt);

				if (value !== undefined) restored = setAt(restored, keyAt, value);
			}

			return restored;
		},
	};
};

/**
 * The payload with each of `paths` replaced by its declared erased value,
 * or by `null` where the event's type declares nothing at that path. A path
 * is written as the declarations write theirs: dots between keys, `[]` for
 * each element of an array. A path that reaches nothing in the payload is
 * refused, so a mistyped one is not taken for done.
 */
export const redactPayload = (
	declarations: RewriteDeclarations | undefined,
	eventType: string,
	payload: Schema.Json,
	paths: ReadonlyArray<string>,
): { readonly payload: Schema.Json } | SerializationError => {
	const declared =
		declarations === undefined
			? []
			: (planOf(
					declarations.events,
					declarations.subject ?? aggregateSubject,
				).byEvent.get(eventType) ?? []);

	let out = structuredClone(payload);

	for (const path of paths) {
		const found = locate(out, stepsOf(path));

		if (found.length === 0) {
			return serializationError(
				`The ${eventType} event holds nothing at ${path} to redact`,
				undefined,
			);
		}

		const erased =
			declared.find((field) => field.path === path)?.erased ?? null;

		for (const { at } of found) out = setAt(out, at, erased);
	}

	return { payload: out };
};

/** A source whose stored events adopt the protection it now states. */
export interface AdoptableSource<P> {
	readonly aggregateType: string;
	readonly events: Schema.Codec<any, Schema.Json>;
	readonly subject?: PersonalSubject | undefined;
	readonly protect: P;
}

export interface AdoptProtectionResult extends RewriteResult {
	/**
	 * Events of a type that declares fields whose stored payload holds none
	 * at a place the declarations name, or names no subject to seal under:
	 * left as they were. Only those this start of the run read.
	 */
	readonly left: ReadonlyArray<string>;
}

/** The subjects whose key is gone: destroyed, or past its end. */
export const keyGoneSubjects = (
	subjects: ReadonlyArray<string>,
): Effect.Effect<ReadonlySet<string>, DataError, SubjectKeys> =>
	Effect.gen(function* () {
		const keys = yield* SubjectKeys;
		const now = yield* Clock.currentTimeMillis;
		const gone = new Set<string>();

		for (const subject of new Set(subjects)) {
			const status = yield* keys.status(subject);

			if (
				status.state === "destroyed" ||
				(status.state === "active" &&
					status.expiresAt !== undefined &&
					status.expiresAt <= now)
			) {
				gone.add(subject);
			}
		}

		return gone;
	});

/** What adopting one event needs of the store it is stored in. */
export interface AdoptStoredEventOptions<A, R, G> {
	/** Which of these subjects are forgotten, so not sealed but erased. */
	readonly gone: (
		subjects: ReadonlyArray<string>,
	) => Effect.Effect<ReadonlySet<string>, DataError, G>;
	/** Seals a payload as the source's protection seals a new event's. */
	readonly seal: (payload: Schema.Json) => Effect.Effect<A, DataError, R>;
	/** Where an event left as it was is reported; a set reports each once. */
	readonly left: Set<string>;
}

/**
 * One stored event's adoption, the same on every store: its declared fields
 * sealed by the protection as a new event's are, under the event's own
 * schema version, never upcast. A value a protection already holds stays as
 * it is; only what is in the clear is sealed. A field of a subject already
 * forgotten is set aside before sealing and written back as its erased
 * value: there is no key to seal it under, and minting one would bring the
 * subject back.
 *
 * Answers the payload to store, what `seal` answered (whatever the store
 * commits beside it), and the event's rows for the subject index, the
 * forgotten left out; `undefined` to leave the event.
 */
export const adoptStoredEvent = <
	A extends { readonly payload: Schema.Json },
	R,
	G,
>(
	source: AdoptableSource<unknown>,
	event: StoredEvent,
	options: AdoptStoredEventOptions<A, R, G>,
): Effect.Effect<
	| {
			readonly payload: Schema.Json;
			readonly sealed: A;
			readonly subjects: ReadonlyArray<EventSubject>;
	  }
	| undefined,
	DataError,
	R | G
> =>
	Effect.gen(function* () {
		const locations = declaredLocations(
			source,
			event.payload,
			event.aggregateId,
		);

		if (
			locations.length === 0 ||
			locations.some((location) => location.subject === undefined)
		) {
			if (declaresEventFields(source, event.eventType)) {
				options.left.add(event.eventId);
			}

			return undefined;
		}

		const { kept, clear, mixed } = splitProtected(event.payload, locations);

		if (mixed) options.left.add(event.eventId);

		const gone = yield* options.gone(
			clear.map((location) => location.subject!),
		);

		const erased = clear.filter((location) => gone.has(location.subject!));
		const aside = setLocationsAside(event.payload, [...erased, ...kept]);
		const sealed = yield* options.seal(aside.payload);

		const subjects = subjectsOfEvent({
			events: source.events,
			subject: source.subject,
			eventType: event.eventType,
			payload: event.payload,
			aggregateId: event.aggregateId,
		}).filter((row) => !gone.has(row.subject));

		return { payload: aside.restore(sealed.payload), sealed, subjects };
	});

/**
 * The name a redaction keeps its place under. The paths are in it, so a
 * second redaction of the same event, for the same reason, is not taken for
 * the first one resumed.
 */
export const redactRunName = (
	eventId: string,
	paths: ReadonlyArray<string>,
	reason: string,
): string =>
	rewriteRunName({
		select: { eventIds: [eventId] },
		reason: JSON.stringify([reason, paths.toSorted()]),
	});

/**
 * One stored event redacted at `paths`, by the declarations of the source
 * that wrote it: see `redactPayload`. An event of an aggregate type no
 * source names is refused, since its declared erased values are unknown.
 */
export const redactStoredEvent = (
	sources: ReadonlyArray<
		RewriteDeclarations & { readonly aggregateType: string }
	>,
	event: StoredEvent,
	paths: ReadonlyArray<string>,
): Effect.Effect<Schema.Json, DataError> => {
	const source = sources.find(
		(each) => each.aggregateType === event.aggregateType,
	);

	if (source === undefined) {
		return Effect.fail(
			storageError(
				`No source registered for aggregate type ${event.aggregateType}: its declared erased values are unknown`,
				undefined,
			) as DataError,
		);
	}

	const redacted = redactPayload(source, event.eventType, event.payload, paths);

	return "_tag" in redacted
		? Effect.fail(redacted as DataError)
		: Effect.succeed(redacted.payload);
};
