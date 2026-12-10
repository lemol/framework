import { DateTime, Effect, type Schema } from "effect";
import {
	aggregateSubject,
	checkSourceSubject,
	declaredPersonalFields,
	type DescribePersonalDataOptions,
	type PersonalDataEntry,
	type PersonalDataSource,
	PersonalDeclarationError,
	type PersonalSubject,
	personalFields,
	undeclaredFields,
} from "./personal";
import type { EventSource } from "./projection";
import { isUnprotected, refuseProtectWithPayload } from "./protection";
import {
	addRetentionDuration,
	parseRetentionDuration,
	type CategoryRetentionRules,
	type RetentionDuration,
	resolveRetentionRule,
	validateCategoryRetentionRules,
	validateSourceRetention,
} from "./retention";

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

/**
 * What one category of data requires. A protection given as a list is met
 * by any name in it.
 */
export interface CategoryPolicy {
	readonly protection?:
		| PolicyProtection
		| ReadonlyArray<PolicyProtection>
		| undefined;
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
	/**
	 * What a declared category with no entry of its own requires. Without it,
	 * such a category is reported `unknown-category`.
	 */
	readonly declared?: CategoryPolicy | undefined;
	readonly categories: Readonly<Record<string, CategoryPolicy>>;
	/**
	 * Checks of the application's own, run after the framework's: each is
	 * given the declared fields and the wiring, and answers with findings.
	 */
	readonly rules?: ReadonlyArray<PolicyCheck> | undefined;
}

/** A policy `definePolicy` accepted. */
export interface Policy {
	readonly _tag: "Policy";
	readonly strict: boolean;
	readonly erasure?: PolicyErasure | undefined;
	readonly declared?: CategoryPolicy | undefined;
	readonly categories: Readonly<Record<string, CategoryPolicy>>;
	readonly rules: ReadonlyArray<PolicyCheck>;
}

/** The checks the framework runs; a rule of the application's own names itself. */
export type BuiltInPolicyRule =
	| "undeclared-field"
	| "unknown-category"
	| "forbidden-category"
	| "protection"
	| "failure-text"
	| "reads"
	| "retention"
	| "erasure";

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
	/**
	 * The clause the broken setting serves, when a preset states one: set by
	 * the check `layerPrivacy` runs where a place is built.
	 */
	readonly clause?: string | undefined;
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

/** A consumer and the sources it reads. Pass the same options used to run it. */
export interface PolicyConsumer {
	readonly name: string;
	readonly sources: ReadonlyArray<{ readonly aggregateType: string }>;
	readonly forget?: "nothing to do" | ((...args: any[]) => unknown) | undefined;
	readonly failureText?: PolicyFailureText | undefined;
}

/** What `checkPolicy` holds to the policy. */
export interface PolicyWiring {
	readonly sources?: ReadonlyArray<PolicySource> | undefined;
	readonly projections?: ReadonlyArray<PolicyConsumer> | undefined;
	readonly readModels?: ReadonlyArray<PolicyConsumer> | undefined;
	readonly queues?: ReadonlyArray<PolicyConsumer> | undefined;
	readonly subscriptions?: ReadonlyArray<PolicyConsumer> | undefined;
	/** Access log options; its presence means an access log is installed. */
	readonly access?:
		| {
				readonly record?:
					| { readonly queries?: boolean | undefined }
					| undefined;
		  }
		| undefined;
	/** Erasure options passed to the store. */
	readonly erasure?:
		| {
				readonly sources: ReadonlyArray<{ readonly aggregateType: string }>;
				readonly retention?: CategoryRetentionRules | undefined;
		  }
		| undefined;
	readonly retention?: CategoryRetentionRules | undefined;
}

/**
 * One declared field of the wiring, as a rule of the application's own is
 * given it: where it is, what it is, and the protection its source is wired
 * with — `encrypted`, `kept-apart`, a name of the application's own,
 * `unnamed` for a transform or protection given no name, or `none`.
 */
export interface PolicyField {
	readonly source: string;
	readonly schema: "events" | "snapshot";
	/** The event's tag; empty for a snapshot. */
	readonly event: string;
	readonly path: string;
	readonly category: string;
	readonly special: boolean;
	readonly subject: PersonalSubject;
	readonly protection: string;
}

/** What a rule of the application's own is given. */
export interface PolicyRuleInput {
	readonly policy: Policy;
	readonly fields: ReadonlyArray<PolicyField>;
	readonly wiring: PolicyWiring;
}

/**
 * A rule of the application's own: answers what the wiring lacks, as
 * findings in the form the framework's checks use, or none.
 */
export type PolicyCheck = (
	input: PolicyRuleInput,
) => ReadonlyArray<PolicyFinding>;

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
	"declared",
	"categories",
	"rules",
]);

/** Names a policy gives a meaning of its own, so no wiring may carry them. */
const reservedProtections: ReadonlySet<string> = new Set([
	"none",
	"either",
	"unnamed",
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

const refuseProtectionName = (at: string, name: unknown): void => {
	if (typeof name !== "string" || name === "") {
		refuse(`${at} protection must be a non-empty name`);
	}

	if (name === "unnamed") {
		refuse(
			`${at} protection "unnamed" names a protection given no name, which a policy cannot require; name the protection where it is wired`,
		);
	}
};

const normalizeProtection = (at: string, protection: unknown): unknown => {
	if (protection === undefined) return undefined;

	if (!Array.isArray(protection)) {
		refuseProtectionName(at, protection);

		return protection;
	}

	const names = [...(protection as ReadonlyArray<unknown>)];

	if (names.length === 0) {
		refuse(`${at} protection must name at least one protection`);
	}

	for (const name of names) {
		refuseProtectionName(at, name);

		if (reservedProtections.has(name as string)) {
			refuse(
				`${at} protection lists "${name as string}", which is a policy's own word and no protection's name`,
			);
		}
	}

	return Object.freeze(names);
};

const normalizeCategory = (
	name: string,
	input: unknown,
	at = `category "${name}"`,
): CategoryPolicy => {
	if (name === "") refuse("a category name must not be empty");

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

	if (entry.protection !== undefined) {
		entry.protection = normalizeProtection(at, entry.protection);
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

const normalizeRules = (given: unknown): ReadonlyArray<PolicyCheck> => {
	if (given === undefined) return Object.freeze([]);

	if (!Array.isArray(given)) refuse("rules must be an array of functions");

	const rules = [...(given as ReadonlyArray<unknown>)];

	for (const [index, rule] of rules.entries()) {
		if (typeof rule !== "function") refuse(`rule ${index} must be a function`);
	}

	return Object.freeze(rules as Array<PolicyCheck>);
};

/**
 * State what each category of data requires: its protection at rest,
 * whether its consumers keep only safe failure text, whether reads are
 * recorded, a retention rule and its minimum, whether erasure is allowed,
 * deferred or never, whether it is special — or that it may not be stored at
 * all. A protection is `encrypted`, `kept-apart`, `either`, `none`, or the
 * name of one of the application's own, as it is wired. `rules` are checks
 * of the application's own, run after the framework's. Takes plain objects — literals, or null-prototype objects — at every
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
		declared: givenDeclared,
		categories: given,
		rules: givenRules,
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

	const declared =
		givenDeclared === undefined
			? undefined
			: normalizeCategory("declared", givenDeclared, "declared");

	if (declared?.forbidden === true) {
		refuse(
			"declared may not be forbidden; forbid a category by name, so a declared field is a decision someone made",
		);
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
		...(declared !== undefined ? { declared } : {}),
		categories: Object.freeze(categories),
		rules: normalizeRules(givenRules),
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

/** The protection a source is wired with, by name, and how a finding says it. */
interface Wired {
	readonly name: string;
	readonly phrase: string;
}

const noProtection: Wired = {
	name: "none",
	phrase: "its source has no protection",
};

/**
 * Read the name of what protects the source: its `protect`, or else its
 * `payload` transform. `encrypted()` is named `encrypted` and
 * `keptApart()` `kept-apart`; a transform or protection of the
 * application's own is named where it is wired. Refuses a name that is not a
 * non-empty string, or one a policy reserves.
 */
const wiredProtection = (source: PolicySource): Wired => {
	refuseProtectWithPayload(source);
	const kind = source.protect !== undefined ? "protection" : "transform";
	const wired: unknown = source.protect ?? source.payload;

	if (wired === undefined) return noProtection;

	if (isUnprotected(source.protect)) {
		return { name: "none", phrase: "its source turns protection off" };
	}

	if (source.protect !== undefined) {
		if (typeof source.protect.bind !== "function") return noProtection;

		const bound = source.protect.bind({
			aggregateType: source.aggregateType,
			events: source.events,
			subject: source.subject,
			snapshots: source.snapshots?.codec,
		});

		if (!bound || !Effect.isEffect(bound.transform)) return noProtection;
	} else if (
		typeof source.payload?.encode !== "function" ||
		typeof source.payload?.decode !== "function"
	) {
		return noProtection;
	}

	const name = (wired as { readonly name?: unknown }).name;

	if (name === undefined) {
		return {
			name: "unnamed",
			phrase: `its source is protected by a ${kind} with no name`,
		};
	}

	if (typeof name !== "string" || name === "") {
		throw new RangeError(
			`${source.aggregateType} is wired with an empty protection name; name its ${kind}, or leave the name out`,
		);
	}

	if (reservedProtections.has(name)) {
		throw new RangeError(
			`${source.aggregateType} is wired with the protection name "${name}", which a policy reserves; name its ${kind} otherwise`,
		);
	}

	return { name, phrase: `its source is protected by ${name}` };
};

type RequiredProtection = CategoryPolicy["protection"];

const meetsProtection = (
	required: RequiredProtection,
	wired: string,
): boolean => {
	if (required === undefined || required === "none") return true;

	if (typeof required !== "string") return required.includes(wired);

	if (required === "either") {
		return wired === "encrypted" || wired === "kept-apart";
	}

	return wired === required;
};

const requirementPhrase = (
	required: Exclude<RequiredProtection, undefined>,
): string => {
	if (typeof required !== "string") {
		return required.length === 1
			? (required[0] as string)
			: `${required.slice(0, -1).join(", ")} or ${required.at(-1) as string}`;
	}

	return required === "either" ? "encrypted or kept-apart" : required;
};

/** The entry a category is held to: its own, else the policy's `declared`. */
const entryOf = (
	policy: Policy,
	category: string,
): CategoryPolicy | undefined =>
	Object.hasOwn(policy.categories, category)
		? policy.categories[category]
		: policy.declared;

interface Place {
	readonly source: string;
	readonly schema: "events" | "snapshot";
	readonly codec: Schema.Top;
	readonly subject: PersonalSubject | undefined;
	readonly wired: Wired;
}

const placesOf = (source: PolicySource): ReadonlyArray<Place> => {
	const wired = wiredProtection(source);

	return [
		{
			source: source.aggregateType,
			schema: "events",
			codec: source.events,
			subject: source.subject,
			wired,
		},
		...(source.snapshots === undefined
			? []
			: [
					{
						source: source.aggregateType,
						schema: "snapshot" as const,
						codec: source.snapshots.codec,
						subject: aggregateSubject,
						wired,
					},
				]),
	];
};

const schemaFindings = (
	policy: Policy,
	place: Place,
	fields: Array<PolicyField>,
	rows?: Array<{ field: PolicyField; findings: Array<PolicyFinding> }>,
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
		const entry = entryOf(policy, field.category);

		const base = {
			source: place.source,
			schema: place.schema,
			event,
			path: field.path,
			category: field.category,
		};

		const evaluated = Object.freeze({
			...base,
			special: field.special,
			subject: field.subject,
			protection: place.wired.name,
		});

		const start = findings.length;

		fields.push(evaluated);
		const own: Array<PolicyFinding> = [];

		rows?.push({ field: evaluated, findings: own });

		if (entry === undefined) {
			findings.push({
				...base,
				rule: "unknown-category",
				message: `${where} is declared ${field.category}, which this policy has no entry for (unknown-category)`,
			});

			own.push(...findings.slice(start));
			continue;
		}

		if (entry.forbidden === true) {
			findings.push({
				...base,
				rule: "forbidden-category",
				message: `${where} is declared ${field.category}, which this policy forbids storing at all (forbidden-category)`,
			});

			own.push(...findings.slice(start));
			continue;
		}

		if (!meetsProtection(entry.protection, place.wired.name)) {
			findings.push({
				...base,
				rule: "protection",
				message: `${where} is declared ${field.category}, which this policy requires ${requirementPhrase(entry.protection as Exclude<RequiredProtection, undefined>)}; ${place.wired.phrase} (protection)`,
			});
		}

		own.push(...findings.slice(start));
	}

	return findings;
};

const wiringFindings = (
	policy: Policy,
	wiring: PolicyWiring,
	fields: ReadonlyArray<PolicyField>,
): Array<PolicyFinding> => {
	const findings: Array<PolicyFinding> = [];

	validateCategoryRetentionRules(wiring.retention);
	validateCategoryRetentionRules(wiring.erasure?.retention);
	const emit = (
		field: PolicyField,
		rule: BuiltInPolicyRule,
		detail: string,
		consumer?: PolicyConsumer,
		schema?: PolicyFindingSchema,
	) => {
		findings.push({
			rule,
			source: consumer?.name ?? field.source,
			schema: schema ?? field.schema,
			event: field.event,
			path: field.path,
			category: field.category,
			message: `${consumer === undefined ? "" : `${consumer.name} over `}${placeOf(field.source, field.schema, field.event, field.path)} ${detail} (${rule})`,
		});
	};

	for (const field of fields) {
		const category = entryOf(policy, field.category);

		if (category === undefined || category.forbidden) continue;

		const source = wiring.sources?.find(
			(s) => s.aggregateType === field.source,
		);

		if (source === undefined) continue;

		validateSourceRetention(source.retention);
		const retention = resolveRetentionRule(
			source.retention,
			field.category,
			wiring.erasure?.retention ?? wiring.retention,
		);

		const requirement = category.retention;

		if (
			(requirement?.required === true || requirement?.minimum !== undefined) &&
			retention === undefined
		) {
			emit(field, "retention", "requires a retention rule");
		}

		if (requirement?.minimum !== undefined && retention !== undefined) {
			const anchor = DateTime.makeUnsafe("2000-01-01T00:00:00Z");

			if (
				retention.keepAtLeast === undefined ||
				DateTime.toEpochMillis(
					addRetentionDuration(anchor, retention.keepAtLeast),
				) <
					DateTime.toEpochMillis(
						addRetentionDuration(anchor, requirement.minimum),
					)
			) {
				emit(
					field,
					"retention",
					`requires a minimum of ${requirement.minimum}`,
				);
			}
		}

		if (
			category.reads === "recorded" &&
			(wiring.access === undefined || wiring.access.record?.queries === false)
		) {
			emit(field, "reads", "requires recorded reads");
		}

		const erasure = category.erasure ?? policy.erasure;
		const included =
			wiring.erasure?.sources.some((s) => s.aggregateType === field.source) ===
			true;

		if ((erasure === "allowed" || erasure === "deferred") && !included) {
			emit(field, "erasure", `requires ${erasure} erasure`);
		}

		if (
			erasure === "allowed" &&
			included &&
			retention?.keepAtLeast !== undefined
		) {
			emit(field, "erasure", "requires erasure without a retention minimum");
		}

		if (
			erasure === "deferred" &&
			included &&
			retention?.keepAtLeast === undefined
		) {
			emit(field, "erasure", "requires a retention minimum to defer erasure");
		}

		if (
			erasure === "never" &&
			(included || retention?.then === "forget-subject")
		) {
			emit(field, "erasure", "forbids erasure");
		}

		for (const [consumers, schema] of [
			[wiring.projections, "projection"],
			[wiring.readModels, "read-model"],
		] as const) {
			for (const consumer of consumers ?? []) {
				if (
					consumer.sources.some((s) => s.aggregateType === field.source) &&
					(erasure === "allowed" || erasure === "deferred") &&
					consumer.forget === undefined
				) {
					emit(field, "erasure", "requires a forget hook", consumer, schema);
				}
			}
		}

		for (const [consumers, schema] of [
			[wiring.queues, "queue"],
			[wiring.subscriptions, "queue"],
		] as const) {
			for (const consumer of consumers ?? []) {
				if (
					consumer.sources.some((s) => s.aggregateType === field.source) &&
					category.failureText === "safe" &&
					consumer.failureText !== "safe"
				) {
					emit(
						field,
						"failure-text",
						"requires safe failure text",
						consumer,
						schema,
					);
				}
			}
		}
	}

	return findings;
};

const findingSchemas: ReadonlySet<unknown> = new Set([
	"events",
	"snapshot",
	"projection",
	"queue",
	"read-model",
]);

const findingStrings = ["rule", "source", "event", "path", "message"] as const;

/** What a finding answered by a rule lacks, or `undefined` when it has it all. */
const findingFault = (finding: unknown): string | undefined => {
	if (typeof finding !== "object" || finding === null) return "being an object";

	const fields = finding as Record<string, unknown>;

	for (const key of findingStrings) {
		if (typeof fields[key] !== "string") return `a string ${key}`;
	}

	if (fields.rule === "" || fields.message === "") {
		return "a non-empty rule and message";
	}

	if (!findingSchemas.has(fields.schema)) {
		return "a schema of events, snapshot, projection, queue or read-model";
	}

	if (fields.category !== undefined && typeof fields.category !== "string") {
		return "a string category";
	}

	if (fields.clause !== undefined && typeof fields.clause !== "string") {
		return "a string clause";
	}

	return undefined;
};

const ruleFindings = (
	policy: Policy,
	fields: ReadonlyArray<PolicyField>,
	wiring: PolicyWiring,
): ReadonlyArray<PolicyFinding> =>
	policy.rules.flatMap((rule, index) => {
		const label = rule.name === "" ? String(index) : rule.name;
		const answered: unknown = rule({ policy, fields, wiring });

		if (!Array.isArray(answered)) {
			throw new TypeError(
				`policy rule ${label} answered something that is not a list of findings`,
			);
		}

		return (answered as ReadonlyArray<unknown>).map((finding) => {
			const value =
				typeof finding === "object" && finding !== null
					? Object.fromEntries(
							[...findingStrings, "schema", "category", "clause"]
								.filter(
									(key) =>
										key !== "clause" ||
										(finding as Record<string, unknown>)[key] !== undefined,
								)
								.map((key) => [key, (finding as Record<string, unknown>)[key]]),
						)
					: finding;

			const fault = findingFault(value);

			if (fault !== undefined) {
				throw new TypeError(
					`policy rule ${label} answered a finding without ${fault}`,
				);
			}

			return value as unknown as PolicyFinding;
		});
	});

/**
 * Answer what the wiring lacks against the policy, as findings: in strict
 * mode a string, record or unknown JSON field declared neither way; a
 * declared category the policy has no entry for; a forbidden category in any
 * event or snapshot schema, whatever its wiring; a field whose source, events
 * and snapshot alike, is not wired with the protection its category
 * requires. Then whatever the policy's own rules answer, in their order.
 * Throws `PersonalDeclarationError` where the declarations themselves are
 * refused, a `RangeError` where a source is wired under a name a policy
 * reserves, and a `TypeError` where a rule answers something that is not a
 * list of findings.
 */
export const policyFindings = (
	policy: Policy,
	wiring: PolicyWiring,
): ReadonlyArray<PolicyFinding> => {
	const fields: Array<PolicyField> = [];

	const findings = (wiring.sources ?? []).flatMap((source) =>
		placesOf(source).flatMap((place) => schemaFindings(policy, place, fields)),
	);

	findings.push(...wiringFindings(policy, wiring, fields));

	if (policy.rules.length === 0) return findings;

	return [...findings, ...ruleFindings(policy, Object.freeze(fields), wiring)];
};

/**
 * What the policy's own rules alone answer of the wiring, in their order:
 * the framework's checks are not run, though the fields every rule is given
 * are read as `policyFindings` reads them. A finding keeps the clause its
 * rule gave it.
 */
export const policyRuleFindings = (
	policy: Policy,
	wiring: PolicyWiring,
): ReadonlyArray<PolicyFinding> => {
	if (policy.rules.length === 0) return [];

	const fields: Array<PolicyField> = [];

	for (const source of wiring.sources ?? []) {
		for (const place of placesOf(source)) {
			schemaFindings(policy, place, fields);
		}
	}

	return ruleFindings(policy, Object.freeze(fields), wiring);
};

/**
 * Hold the wiring to the policy where the layers are built. Fails with
 * `PolicyViolation`, carrying every finding at once — the framework's and
 * the policy's own rules' — when the model breaks it, whatever the
 * environment; an application that would rather warn catches it and logs the
 * findings. Fails with `PersonalDeclarationError` where a declaration is
 * refused.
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

/**
 * Answer the whole of what a system's sources hold as JSON: source, event
 * type, path, category, whether the category is GDPR Art. 9 special, and the
 * subject the field is about. A declaration by itself protects nothing; this
 * is the raw material of a record of processing (GDPR Art. 30).
 *
 * Given a policy, each entry also names the protection its source is wired
 * with, and its status against the policy: `met` when no check — the
 * framework's or the policy's own rules — finds anything at that field, and
 * `unmet` with what they find.
 *
 * A source states its subject once — a field's name, or the aggregate — and a
 * field states its own only when it is about someone else. The walk refuses
 * what it cannot stand behind, naming the event type and the path.
 */
export const describePersonalData = (
	sources: ReadonlyArray<PersonalDataSource<any>>,
	options?: DescribePersonalDataOptions | undefined,
): ReadonlyArray<PersonalDataEntry> => {
	validateCategoryRetentionRules(options?.retention);

	const entries: Array<PersonalDataEntry> = [];
	const policy = options?.policy;
	const fields: Array<PolicyField> = [];
	const evaluated: Array<{
		source: PersonalDataSource<any>;
		rows: Array<{ field: PolicyField; findings: Array<PolicyFinding> }>;
	}> = [];

	for (const source of sources) {
		validateSourceRetention(source.retention);
		const eventFields = personalFields(source.events, {
			subject: source.subject,
		});

		checkSourceSubject(source, eventFields);

		if (policy === undefined) {
			for (const field of eventFields) {
				const retention = resolveRetentionRule(
					source.retention,
					field.category,
					options?.retention,
				);

				entries.push({
					source: source.aggregateType,
					event: field.event,
					path: field.path,
					category: field.category,
					special: field.special,
					subject: field.subject,
					...(retention !== undefined ? { retention } : {}),
				});
			}

			continue;
		}

		const rows: Array<{ field: PolicyField; findings: Array<PolicyFinding> }> =
			[];

		for (const place of placesOf(source)) {
			schemaFindings(policy, place, fields, rows);
		}

		evaluated.push({ source, rows });
	}

	if (policy === undefined) return entries;

	const custom = [
		...wiringFindings(
			policy,
			{ sources, retention: options?.retention },
			fields,
		).filter((finding) => finding.rule === "retention"),
		...ruleFindings(policy, Object.freeze(fields), { sources }),
	];

	const index = new Map<string, Array<PolicyFinding>>();

	const key = (
		source: string,
		schema: string,
		event: string,
		path: string,
		category: string | undefined,
	) => JSON.stringify([source, schema, event, path, category]);

	for (const finding of custom) {
		const k = key(
			finding.source,
			finding.schema,
			finding.event,
			finding.path,
			finding.category,
		);

		const list = index.get(k) ?? [];

		list.push(finding);
		index.set(k, list);
	}

	for (const { source, rows } of evaluated) {
		for (const { field, findings } of rows) {
			const retention = resolveRetentionRule(
				source.retention,
				field.category,
				options?.retention,
			);

			const found = [
				...findings,
				...(index.get(
					key(
						field.source,
						field.schema,
						field.event,
						field.path,
						field.category,
					),
				) ?? []),
				...(index.get(
					key(field.source, field.schema, field.event, field.path, undefined),
				) ?? []),
			];

			entries.push({
				source: field.source,
				event: field.event,
				path: field.path,
				category: field.category,
				special: field.special,
				subject: field.subject,
				...(field.schema === "snapshot" ? { schema: "snapshot" as const } : {}),
				...(retention !== undefined ? { retention } : {}),
				protection: field.protection,
				status: found.length === 0 ? "met" : "unmet",
				findings: found,
			});
		}
	}

	return entries;
};
