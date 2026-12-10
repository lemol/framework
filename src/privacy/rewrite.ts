import {
	type PersonalSubject,
	aggregateSubject,
	declaredPersonalFields,
	isAggregateSubject,
	serializationError,
	type SerializationError,
} from "@lemol/framework/core";
import { Predicate, type Schema } from "effect";
import { keptValuePrefix } from "./kept-apart";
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
