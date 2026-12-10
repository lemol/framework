import type { Schema } from "effect";
import { Predicate } from "effect";
import {
	declaredPersonalFields,
	isAggregateSubject,
	type PersonalSubject,
} from "./personal";

/**
 * One subject an event holds declared data of, with the paths that are
 * theirs. The index stores one row per event and subject, so every later
 * question — whose events, whose aggregates, whose range — starts from
 * these instead of scanning the log.
 */
export interface EventSubject {
	readonly subject: string;
	readonly paths: ReadonlyArray<string>;
}

/** What `subjectsOfEvent` needs to resolve an event's subjects. */
export interface SubjectsOfEventOptions {
	readonly events: Schema.Top;
	readonly subject?: PersonalSubject | undefined;
	readonly eventType: string;
	/**
	 * The event to read the subjects from: the codec-encoded payload at
	 * write time, the decoded, upcast event at read time. A subject field
	 * reads from the top level either way.
	 */
	readonly payload: unknown;
	readonly aggregateId: string;
}

/**
 * Which subjects an event holds declared data of, as the declarations
 * resolve them: a field about the aggregate reads as the aggregate's id, a
 * field about someone else as the id its subject field holds. Fields whose
 * subject cannot be read — no id where one belongs — are left out, the way
 * an unsealed payload leaves out what it cannot seal.
 */
export const subjectsOfEvent = (
	options: SubjectsOfEventOptions,
): ReadonlyArray<EventSubject> => {
	const fields = declaredPersonalFields(options.events, {
		subject: options.subject,
	}).filter((field) => field.event === options.eventType);

	const pathsBySubject = new Map<string, Array<string>>();

	for (const field of fields) {
		const subject = isAggregateSubject(field.subject)
			? options.aggregateId
			: Predicate.isObject(options.payload)
				? (options.payload as Record<string, unknown>)[field.subject]
				: undefined;

		if (typeof subject !== "string" || subject === "") continue;

		const paths = pathsBySubject.get(subject);

		if (paths === undefined) {
			pathsBySubject.set(subject, [field.path]);
		} else if (!paths.includes(field.path)) {
			paths.push(field.path);
		}
	}

	return [...pathsBySubject].map(([subject, paths]) => ({ subject, paths }));
};

/**
 * The target's own paths in the event, computed from the current
 * declarations over the decoded, upcast event — not from what the index
 * stored at write time. A field an upcaster renames still reads as the
 * subject's, because the declarations name where it lives now. Fields whose
 * subject cannot be read contribute nothing, and an unknown target reads as
 * no paths.
 */
export const subjectPaths = (
	options: SubjectsOfEventOptions & { readonly target: string },
): ReadonlyArray<string> => {
	for (const entry of subjectsOfEvent(options)) {
		if (entry.subject === options.target) return entry.paths;
	}

	return [];
};

interface PathStep {
	readonly name: string;
	readonly each: boolean;
}

/** Splits a declared path on its unescaped dots, keeping `[]` markers apart. */
const parseSubjectPath = (path: string): ReadonlyArray<PathStep> => {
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
		if (name.endsWith("[]")) {
			return { name: name.slice(0, -2), each: true };
		}

		return { name, each: false };
	});
};

type Location = ReadonlyArray<string | number>;

const childOf = (value: Schema.Json, name: string): Schema.Json | undefined => {
	if (Array.isArray(value)) {
		return /^(0|[1-9][0-9]*)$/.test(name) ? value[Number(name)] : undefined;
	}

	if (Predicate.isObject(value) && Object.hasOwn(value, name)) {
		return (value as Record<string, Schema.Json>)[name];
	}

	return undefined;
};

/** Every place the path's steps reach in this payload, with its value. */
const locateSubjectPath = (
	payload: Schema.Json,
	steps: ReadonlyArray<PathStep>,
): ReadonlyArray<{ readonly at: Location; readonly value: Schema.Json }> => {
	const found: Array<{ readonly at: Location; readonly value: Schema.Json }> =
		[];

	const visit = (value: Schema.Json, index: number, at: Location): void => {
		if (index === steps.length) {
			found.push({ at, value });

			return;
		}

		const step = steps[index]!;
		const child = childOf(value, step.name);

		if (child === undefined) return;

		if (!step.each) {
			visit(child, index + 1, [
				...at,
				Array.isArray(value) ? Number(step.name) : step.name,
			]);

			return;
		}

		if (!Array.isArray(child)) return;

		child.forEach((element, position) => {
			visit(element, index + 1, [...at, step.name, position]);
		});
	};

	visit(payload, 0, []);

	return found;
};

const setInto = (
	root: Record<string | number, Schema.Json>,
	at: Location,
	value: Schema.Json,
): void => {
	let parent = root;

	const keys = at.slice(0, -1);

	for (const [index, key] of keys.entries()) {
		const next = parent[key];

		if (Predicate.isObject(next) || Array.isArray(next)) {
			parent = next as Record<string | number, Schema.Json>;
		} else {
			const fresh =
				typeof at[index + 1] === "number"
					? ([] as unknown as Record<string | number, Schema.Json>)
					: ({} as Record<string | number, Schema.Json>);

			parent[key] = fresh as Schema.Json;
			parent = fresh;
		}
	}

	parent[at.at(-1)!] = value;
};

/**
 * The payload reduced to the subject's own paths, for the export's default:
 * everyone else's fields stay out, so the right to know never harms another
 * (GDPR Art. 15(4)). Paths the payload does not hold — an absent optional —
 * contribute nothing. The `_tag` is not a declared path and stays out; the
 * event's type travels beside the data.
 */
export const selectSubjectPaths = (
	payload: Schema.Json,
	paths: ReadonlyArray<string>,
): Schema.Json => {
	const out: Record<string | number, Schema.Json> = {};

	for (const path of paths) {
		for (const { at, value } of locateSubjectPath(
			payload,
			parseSubjectPath(path),
		)) {
			setInto(out, at, structuredClone(value));
		}
	}

	return out as Schema.Json;
};

/**
 * Every value a declared path reaches in a payload, in order: one for a
 * plain path, one per element under `[]`, none when the payload does not
 * hold it.
 */
export const valuesAtSubjectPath = (
	payload: Schema.Json,
	path: string,
): ReadonlyArray<Schema.Json> =>
	locateSubjectPath(payload, parseSubjectPath(path)).map(
		(found) => found.value,
	);
