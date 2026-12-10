import { Effect, type Schema } from "effect";
import {
	aggregateSubject,
	declaredPersonalFields,
	PersonalDeclarationError,
	type PersonalSubject,
	undeclaredFields,
} from "./personal";
import type { EventSource } from "./projection";
import { parseRetentionDuration, type RetentionDuration } from "./retention";

/**
 * How a category's fields must be protected at rest: `encrypted` and
 * `kept-apart` name the framework's protections, `either` takes one or the
 * other, `none` asks for nothing. Any other name is a protection of the
 * application's own, required by the name it is wired under.
 */
export type PolicyProtection =
	| "encrypted"
	| "kept-apart"
	| "either"
	| "none"
	| (string & {});

/** What a consumer may keep of a failure over the category's fields. */
export type PolicyFailureText = "safe" | "full";

/** Whether reading the category's protected values must be recorded. */
export type PolicyReads = "recorded" | "unrecorded";

/** Whether a subject's values in the category may be erased, and when. */
export type PolicyErasure = "allowed" | "deferred" | "never";

/**
 * Whether the category's sources must carry a retention rule, and the least
 * time a rule may keep the data for.
 */
export interface PolicyRetention {
	readonly required?: boolean | undefined;
	readonly minimum?: RetentionDuration | undefined;
}

/** What one category of data requires. */
export interface CategoryPolicy {
	readonly protection?: PolicyProtection | undefined;
	readonly failureText?: PolicyFailureText | undefined;
	readonly reads?: PolicyReads | undefined;
	readonly retention?: PolicyRetention | undefined;
	readonly erasure?: PolicyErasure | undefined;
	/** The policy treats the category as special (GDPR Art. 9). */
	readonly special?: boolean | undefined;
	/** The category may not be stored at all; a forbidden entry states nothing else. */
	readonly forbidden?: boolean | undefined;
}

/**
 * A policy as written: what each category requires, keyed by the category's
 * name. The set is open: a category the framework has never seen is named
 * here as a built-in one is.
 */
export interface PolicyDefinition {
	/**
	 * Every string, record and unknown JSON field must be declared
	 * `personal(…)` or `notPersonal(…)`.
	 */
	readonly strict?: boolean | undefined;
	/** Erasure for every category that states none of its own. */
	readonly erasure?: PolicyErasure | undefined;
	readonly categories: Readonly<Record<string, CategoryPolicy>>;
}

/** A policy `definePolicy` accepted. */
export interface Policy {
	readonly _tag: "Policy";
	readonly strict: boolean;
	readonly erasure?: PolicyErasure | undefined;
	readonly categories: Readonly<Record<string, CategoryPolicy>>;
}

/** The checks the framework runs; a rule of the application's own names itself. */
export type BuiltInPolicyRule =
	| "undeclared-field"
	| "unknown-category"
	| "forbidden-category";

export type PolicyRule = BuiltInPolicyRule | (string & {});

/**
 * Which schema a finding is about: a source's events or its snapshot, or —
 * for the checks over consumers — a projection, a queue or a read model.
 */
export type PolicyFindingSchema =
	| "events"
	| "snapshot"
	| "projection"
	| "queue"
	| "read-model";

/**
 * One thing a model lacks against a policy. Every check answers in this
 * form, the framework's and the application's own alike.
 */
export interface PolicyFinding {
	readonly rule: PolicyRule;
	/** The aggregate type, or the projection's, queue's or read model's name. */
	readonly source: string;
	readonly schema: PolicyFindingSchema;
	/** The event's tag; empty when the schema is not an event's. */
	readonly event: string;
	/**
	 * The field's path, as `personalFields` writes it — except that an
	 * `undeclared-field` path writes an empty name as `\""` and escapes a literal
	 * `[` in a property name, so
	 * it cannot read as an array step.
	 */
	readonly path: string;
	readonly category?: string | undefined;
	/** A sentence naming the source, the event, the path and the rule. */
	readonly message: string;
}

/**
 * A source as the policy reads it: a repository's config will do, its
 * snapshot codec included when it keeps snapshots.
 */
export interface PolicySource extends EventSource<any, any> {
	readonly snapshots?: { readonly codec: Schema.Top } | undefined;
}

/** What `checkPolicy` holds to the policy. */
export interface PolicyWiring {
	readonly sources?: ReadonlyArray<PolicySource> | undefined;
}

/** A model that breaks its policy, with every finding at once. */
export class PolicyViolation extends Error {
	readonly _tag = "PolicyViolation" as const;
	readonly findings: ReadonlyArray<PolicyFinding>;

	constructor(findings: ReadonlyArray<PolicyFinding>) {
		super(
			[
				`the model breaks its policy in ${findings.length} place${findings.length === 1 ? "" : "s"}:`,
				...findings.map((finding) => `- ${finding.message}`),
			].join("\n"),
		);

		this.name = "PolicyViolation";
		this.findings = findings;
	}
}

const failureTexts: ReadonlySet<string> = new Set(["safe", "full"]);
const readSettings: ReadonlySet<string> = new Set(["recorded", "unrecorded"]);
const erasures: ReadonlySet<string> = new Set(["allowed", "deferred", "never"]);

const refuse = (detail: string): never => {
	throw new RangeError(`invalid policy: ${detail}`);
};

const policyKeys: ReadonlySet<string> = new Set([
	"strict",
	"erasure",
	"categories",
]);

const categoryKeys: ReadonlySet<string> = new Set([
	"protection",
	"failureText",
	"reads",
	"retention",
	"erasure",
	"special",
	"forbidden",
]);

const retentionKeys: ReadonlySet<string> = new Set(["required", "minimum"]);

/**
 * A plain object: a literal, or one made with a null prototype. A class
 * instance, an array or an `Object.create(proto)` value is not, so every
 * setting it holds is an own property the checks below can see.
 */
const isPlainObject = (value: unknown): value is object => {
	if (typeof value !== "object" || value === null) return false;

	const prototype = Object.getPrototypeOf(value);

	return prototype === Object.prototype || prototype === null;
};

const refuseUnknownKeys = (
	where: string,
	value: object,
	known: ReadonlySet<string>,
): void => {
	for (const key of Object.getOwnPropertyNames(value)) {
		if (!known.has(key)) {
			refuse(
				`${where} states "${key}", which is not a setting; it takes ${[...known].join(", ")}`,
			);
		}
	}
};

const refuseNonBoolean = (where: string, value: unknown): void => {
	if (value !== undefined && typeof value !== "boolean") {
		refuse(`${where} must be true or false`);
	}
};

/**
 * Read each known own setting once, enumerable or not, into a plain object
 * that holds only the settings stated. What is validated is this copy, and it is
 * what is stored, so an accessor cannot answer one way to the check and
 * another to the policy.
 */
const settingsOf = (
	value: object,
	known: ReadonlySet<string>,
): Record<string, unknown> => {
	const settings: Record<string, unknown> = {};

	for (const key of known) {
		if (!Object.hasOwn(value, key)) continue;

		const setting = (value as Record<string, unknown>)[key];

		if (setting !== undefined) settings[key] = setting;
	}

	return settings;
};

const normalizeCategory = (name: string, input: unknown): CategoryPolicy => {
	if (name === "") refuse("a category name must not be empty");

	const at = `category "${name}"`;

	if (!isPlainObject(input)) refuse(`${at} must be a plain object of settings`);

	refuseUnknownKeys(at, input as object, categoryKeys);

	const entry = settingsOf(input as object, categoryKeys);

	refuseNonBoolean(`${at} forbidden`, entry.forbidden);
	refuseNonBoolean(`${at} special`, entry.special);

	if (entry.retention !== undefined) {
		if (!isPlainObject(entry.retention)) {
			refuse(`${at} retention must be a plain object of settings`);
		}

		refuseUnknownKeys(
			`${at} retention`,
			entry.retention as object,
			retentionKeys,
		);

		const retention = settingsOf(entry.retention as object, retentionKeys);

		refuseNonBoolean(`${at} retention required`, retention.required);

		if (retention.minimum !== undefined) {
			try {
				if (typeof retention.minimum !== "string") throw new TypeError();

				parseRetentionDuration(retention.minimum as RetentionDuration);
			} catch {
				const value =
					typeof retention.minimum === "string"
						? `"${retention.minimum}"`
						: "a non-string value";

				refuse(`${at} retention minimum ${value} is not a duration`);
			}
		}

		entry.retention = Object.freeze(retention);
	}

	const stated = Object.keys(entry).filter((key) => key !== "forbidden");

	if (entry.forbidden === true && stated.length > 0) {
		refuse(
			`${at} is forbidden and states ${stated.join(", ")}; a forbidden category may not be stored, so it requires nothing else`,
		);
	}

	if (
		entry.protection !== undefined &&
		(typeof entry.protection !== "string" || entry.protection === "")
	) {
		refuse(`${at} protection must be a non-empty name`);
	}

	if (
		entry.failureText !== undefined &&
		!failureTexts.has(entry.failureText as string)
	) {
		refuse(`${at} failureText must be "safe" or "full"`);
	}

	if (entry.reads !== undefined && !readSettings.has(entry.reads as string)) {
		refuse(`${at} reads must be "recorded" or "unrecorded"`);
	}

	if (entry.erasure !== undefined && !erasures.has(entry.erasure as string)) {
		refuse(`${at} erasure must be "allowed", "deferred" or "never"`);
	}

	return Object.freeze(entry) as CategoryPolicy;
};

/**
 * State what each category of data requires: its protection at rest,
 * whether its consumers keep only safe failure text, whether reads are
 * recorded, a retention rule and its minimum, whether erasure is allowed,
 * deferred or never, whether it is special — or that it may not be stored at
 * all. Takes plain objects — literals, or null-prototype objects — at every
 * level, and refuses a class instance or an inherited setting; refuses a
 * setting it does not know, a non-enumerable one included, naming the
 * category. Each setting is read once, and the policy keeps what was
 * checked; any category name is kept as one, `__proto__` included.
 */
export const definePolicy = (definition: PolicyDefinition): Policy => {
	if (!isPlainObject(definition)) {
		refuse("a policy must be a plain object of settings");
	}

	refuseUnknownKeys("policy", definition, policyKeys);

	const {
		strict,
		erasure,
		categories: given,
	} = settingsOf(definition, policyKeys);

	refuseNonBoolean("strict", strict);

	if (given === undefined) {
		refuse("a policy states its categories, as an object keyed by name");
	}

	if (!isPlainObject(given)) {
		refuse("a policy's categories must be a plain object keyed by name");
	}

	if (erasure !== undefined && !erasures.has(erasure as string)) {
		refuse(`erasure must be "allowed", "deferred" or "never"`);
	}

	const categories = Object.fromEntries(
		Object.getOwnPropertyNames(given).map((name) => [
			name,
			normalizeCategory(name, (given as Record<string, unknown>)[name]),
		]),
	) as Record<string, CategoryPolicy>;

	return Object.freeze({
		_tag: "Policy",
		strict: strict === true,
		...(erasure !== undefined ? { erasure: erasure as PolicyErasure } : {}),
		categories: Object.freeze(categories),
	});
};

const placeOf = (
	source: string,
	schema: PolicyFindingSchema,
	event: string,
	path: string,
): string => {
	const where =
		schema === "events"
			? `${source}.${event === "" ? "(event)" : event}`
			: `${source} ${schema}`;

	return `${where} "${path === "" ? "(root)" : path}"`;
};

interface Place {
	readonly source: string;
	readonly schema: PolicyFindingSchema;
	readonly codec: Schema.Top;
	readonly subject: PersonalSubject | undefined;
}

const placesOf = (source: PolicySource): ReadonlyArray<Place> => [
	{
		source: source.aggregateType,
		schema: "events",
		codec: source.events,
		subject: source.subject,
	},
	...(source.snapshots === undefined
		? []
		: [
				{
					source: source.aggregateType,
					schema: "snapshot" as const,
					codec: source.snapshots.codec,
					subject: aggregateSubject,
				},
			]),
];

const schemaFindings = (
	policy: Policy,
	place: Place,
): ReadonlyArray<PolicyFinding> => {
	const findings: Array<PolicyFinding> = [];

	const eventOf = (event: string) => (place.schema === "events" ? event : "");

	if (policy.strict) {
		for (const field of undeclaredFields(place.codec)) {
			const event = eventOf(field.event);

			findings.push({
				rule: "undeclared-field",
				source: place.source,
				schema: place.schema,
				event,
				path: field.path,
				message: `${placeOf(place.source, place.schema, event, field.path)} is declared neither personal nor notPersonal, which this policy requires in strict mode (undeclared-field)`,
			});
		}
	}

	for (const field of declaredPersonalFields(place.codec, {
		subject: place.subject,
	})) {
		const event = eventOf(field.event);
		const where = placeOf(place.source, place.schema, event, field.path);
		const entry = Object.hasOwn(policy.categories, field.category)
			? policy.categories[field.category]
			: undefined;

		const base = {
			source: place.source,
			schema: place.schema,
			event,
			path: field.path,
			category: field.category,
		};

		if (entry === undefined) {
			findings.push({
				...base,
				rule: "unknown-category",
				message: `${where} is declared ${field.category}, which this policy has no entry for (unknown-category)`,
			});

			continue;
		}

		if (entry.forbidden === true) {
			findings.push({
				...base,
				rule: "forbidden-category",
				message: `${where} is declared ${field.category}, which this policy forbids storing at all (forbidden-category)`,
			});
		}
	}

	return findings;
};

/**
 * Answer what the wiring lacks against the policy, as findings: in strict
 * mode a string, record or unknown JSON field declared neither way; a
 * declared category the policy has no entry for; a forbidden category in any
 * event or snapshot schema, whatever its wiring. Throws
 * `PersonalDeclarationError` where the declarations themselves are refused.
 */
export const policyFindings = (
	policy: Policy,
	wiring: PolicyWiring,
): ReadonlyArray<PolicyFinding> =>
	(wiring.sources ?? []).flatMap((source) =>
		placesOf(source).flatMap((place) => schemaFindings(policy, place)),
	);

/**
 * Hold the wiring to the policy where the layers are built. Fails with
 * `PolicyViolation`, carrying every finding at once, when the model breaks
 * it, whatever the environment; an application that would rather warn
 * catches it and logs the findings. Fails with `PersonalDeclarationError`
 * where a declaration is refused.
 */
export const checkPolicy = Effect.fnUntraced(function* (
	policy: Policy,
	wiring: PolicyWiring,
): Effect.fn.Return<void, PolicyViolation | PersonalDeclarationError> {
	const findings = yield* Effect.try({
		try: () => policyFindings(policy, wiring),
		catch: (error): PersonalDeclarationError => {
			if (error instanceof PersonalDeclarationError) return error;

			throw error;
		},
	});

	if (findings.length > 0) {
		return yield* Effect.fail(new PolicyViolation(findings));
	}
});
