import {
	type PayloadContext,
	type PersonalSubject,
	PersonalDeclarationError,
	declaredPersonalFields,
	isAggregateSubject,
} from "@lemol/framework/core";
import { Effect, Option, Predicate, Schema } from "effect";
import { AccessLog } from "./access";
import { textSegment } from "./protected-value";

/**
 * A source's declarations, walked once and ready for a protection: where
 * each declared field is in a payload, whose it is, and what it reads as
 * once erased. Shared by `encrypted()` and `keptApart()`.
 *
 * @module privacy/plan
 */

/** One step of a declared field's path: a key, then as many `[]` as it has. */
export interface Step {
	readonly name: string;
	readonly each: number;
}

/** A declared field, ready to be protected. */
export interface PlannedField {
	readonly steps: ReadonlyArray<Step>;
	/** The path as the walker names it, `[]` markers and escapes kept. */
	readonly path: string;
	readonly category: string;
	readonly label: string;
	readonly labelSegment: string;
	readonly subject: PersonalSubject;
	readonly erased: Schema.Json;
	readonly erasedSegment: string;
}

export interface Plan {
	readonly byEvent: ReadonlyMap<string, ReadonlyArray<PlannedField>>;
	readonly all: ReadonlyArray<PlannedField>;
}

/** Splits a walker's path on its unescaped dots, keeping `[]` markers apart. */
export const stepsOf = (path: string): ReadonlyArray<Step> => {
	const names: Array<string> = [];
	let current = "";

	for (let index = 0; index < path.length; index++) {
		const char = path[index]!;

		if (char === "\\" && index + 1 < path.length) {
			current += path[index + 1];
			index++;
		} else if (char === ".") {
			names.push(current);
			current = "";
		} else {
			current += char;
		}
	}

	names.push(current);

	return names.map((name) => {
		let each = 0;
		let bare = name;

		while (bare.endsWith("[]")) {
			bare = bare.slice(0, -2);
			each++;
		}

		return { name: bare, each };
	});
};

export const planOf = (codec: Schema.Top, subject: PersonalSubject): Plan => {
	const byEvent = new Map<string, Array<PlannedField>>();
	const all: Array<PlannedField> = [];

	for (const field of declaredPersonalFields(codec, { subject })) {
		if (field.path === "") {
			throw new PersonalDeclarationError(
				field.event,
				field.path,
				"a whole event cannot be protected; declare its fields",
			);
		}

		if (field.transformedAt !== undefined) {
			throw new PersonalDeclarationError(
				field.event,
				field.path,
				`a transformation at ${field.transformedAt === "" ? "the root" : `"${field.transformedAt}"`} encodes the field somewhere its path does not name, so it cannot be sealed; declare the transformed value itself`,
			);
		}

		const erased = (() => {
			try {
				return Schema.encodeUnknownSync(
					Schema.toCodecJson(field.schema as Schema.Codec<unknown, unknown>),
				)(field.erased) as Schema.Json;
			} catch {
				throw new PersonalDeclarationError(
					field.event,
					field.path,
					"declared erased value cannot be encoded as JSON",
				);
			}
		})();

		const planned: PlannedField = {
			steps: stepsOf(field.path),
			path: field.path,
			category: field.category,
			label: field.label,
			labelSegment: textSegment(field.label),
			subject: field.subject,
			erased,
			erasedSegment: textSegment(JSON.stringify(erased)),
		};

		all.push(planned);
		byEvent.set(field.event, [...(byEvent.get(field.event) ?? []), planned]);
	}

	return { byEvent, all };
};

export type Location = ReadonlyArray<string | number>;

export const fieldsFor = (
	plan: Plan,
	payload: Schema.Json,
): ReadonlyArray<PlannedField> => {
	const tag = Predicate.isObject(payload)
		? (payload as { readonly _tag?: unknown })._tag
		: undefined;

	return typeof tag === "string" ? (plan.byEvent.get(tag) ?? []) : plan.all;
};

export const childOf = (
	value: Schema.Json,
	name: string,
): Schema.Json | undefined => {
	if (Array.isArray(value)) {
		return /^(0|[1-9][0-9]*)$/.test(name) ? value[Number(name)] : undefined;
	}

	if (Predicate.isObject(value) && Object.hasOwn(value, name)) {
		return (value as Record<string, Schema.Json>)[name];
	}

	return undefined;
};

/** Every place the field's path reaches in this payload, with its value. */
export const locate = (
	payload: Schema.Json,
	steps: ReadonlyArray<Step>,
): ReadonlyArray<{ readonly at: Location; readonly value: Schema.Json }> => {
	const found: Array<{ readonly at: Location; readonly value: Schema.Json }> =
		[];

	const expand = (
		value: Schema.Json,
		each: number,
		at: Location,
		next: (value: Schema.Json, at: Location) => void,
	): void => {
		if (each === 0) {
			next(value, at);

			return;
		}

		if (!Array.isArray(value)) return;

		value.forEach((element, index) => {
			expand(element, each - 1, [...at, index], next);
		});
	};

	const visit = (value: Schema.Json, index: number, at: Location): void => {
		if (index === steps.length) {
			found.push({ at, value });

			return;
		}

		const step = steps[index]!;
		const child = childOf(value, step.name);

		if (child === undefined) return;

		const name = Array.isArray(value) ? Number(step.name) : step.name;

		expand(child, step.each, [...at, name], (each, where) =>
			visit(each, index + 1, where),
		);
	};

	visit(payload, 0, []);

	return found;
};

/** Every string in the payload that starts with `prefix`, wherever it is. */
export const prefixedStrings = (
	payload: Schema.Json,
	prefix: string,
): ReadonlyArray<{ readonly at: Location; readonly text: string }> => {
	const found: Array<{ readonly at: Location; readonly text: string }> = [];

	const visit = (value: Schema.Json, at: Location): void => {
		if (typeof value === "string") {
			if (value.startsWith(prefix)) {
				found.push({ at, text: value });
			}

			return;
		}

		if (Array.isArray(value)) {
			value.forEach((element, index) => visit(element, [...at, index]));

			return;
		}

		if (Predicate.isObject(value)) {
			for (const [key, element] of Object.entries(value)) {
				visit(element as Schema.Json, [...at, key]);
			}
		}
	};

	visit(payload, []);

	return found;
};

/** Writes into a copy made for the purpose: a payload is never changed in place. */
export const setAt = (
	root: Schema.Json,
	at: Location,
	value: Schema.Json,
): Schema.Json => {
	if (at.length === 0) return value;

	let parent = root as Record<string | number, Schema.Json>;

	for (const key of at.slice(0, -1)) {
		parent = parent[key] as Record<string | number, Schema.Json>;
	}

	parent[at.at(-1)!] = value;

	return root;
};

export const describe = (context: PayloadContext): string =>
	context.kind === "event"
		? `event ${context.eventId} of ${context.aggregateType}`
		: `the snapshot of ${context.aggregateType} at version ${context.version}`;

export const subjectOf = (
	field: PlannedField,
	payload: Schema.Json,
	context: PayloadContext,
): string | undefined => {
	if (isAggregateSubject(field.subject)) return context.aggregateId;

	const value = Predicate.isObject(payload)
		? (payload as Record<string, unknown>)[field.subject]
		: undefined;

	return typeof value === "string" && value !== "" ? value : undefined;
};

/** The access log in scope when the transform is made, if there is one. */
export const builtAccessLog: Effect.Effect<AccessLog | undefined> = Effect.map(
	Effect.serviceOption(AccessLog),
	Option.getOrUndefined,
);

export const sameLocation = (a: Location, b: Location): boolean =>
	a.length === b.length && a.every((step, index) => step === b[index]);
