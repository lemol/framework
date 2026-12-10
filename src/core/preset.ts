import {
	type CategoryPolicy,
	definePolicy,
	type Policy,
	type PolicyCheck,
	type PolicyErasure,
	type PolicyFailureText,
	type PolicyReads,
} from "./policy";
import {
	parseRetentionDuration,
	type RetentionDuration,
	type RetentionRule,
	validateRetentionRule,
} from "./retention";

/**
 * A setting a preset can turn on. The ones a category states — `protection`
 * to `special` — make the preset's policy; the rest are read by the parts
 * the framework wires, and checked where those parts are built.
 */
export type PresetSettingName =
	| "protection"
	| "failure-text"
	| "reads"
	| "retention.required"
	| "retention.minimum"
	| "retention.rule"
	| "erasure"
	| "forbidden"
	| "special"
	| "strict"
	| "spans.aggregate-id"
	| "forget.hook"
	| "forget.scrub"
	| "export"
	| "reads.reader"
	| "reads.emergency"
	| "reads.keep"
	| "correction"
	| "dispatch.actor"
	| "log";

/**
 * Where a setting came from: the preset's own text, an option its caller
 * chose, an application's decision between two presets that disagree, or
 * a setting given at one place built under `layerPrivacy`.
 */
export type PresetFrom = "preset" | "option" | "decision" | "override";

/**
 * One setting of a preset, as `describePrivacy` lists it. `category` is
 * absent for a setting that holds for every declared category, or for the
 * whole application.
 */
export interface PresetSetting {
	readonly setting: PresetSettingName;
	readonly category?: string | undefined;
	readonly value: unknown;
	/** The preset the setting came from, or two of them joined by ` + `. */
	readonly preset: string;
	readonly from: PresetFrom;
	/** The clause the setting serves, or several joined by `; `. */
	readonly clause?: string | undefined;
	/** For an override: the source, queue or consumer it was given at. */
	readonly place?: string | undefined;
	/** For an override that weakens the preset: the reason on record. */
	readonly reason?: string | undefined;
}

/** A setting as written: its value, or the value with what it serves. */
export type Stated<A> =
	| A
	| {
			readonly value: A;
			readonly clause?: string | undefined;
			readonly from?: "preset" | "option" | undefined;
	  };

/**
 * A protection as a preset states it: a name, `either` (`encrypted` or
 * `kept-apart`), `none`, or a list of names any of which will do, the first
 * being the one applied where the preset turns protection on.
 */
export type PresetProtection = string | ReadonlyArray<string>;

/** Retention a category asks for. */
export interface PresetRetention {
	/** Every source holding the category carries a retention rule. */
	readonly required?: Stated<boolean> | undefined;
	/** The least time a rule may keep the category for. */
	readonly minimum?: Stated<RetentionDuration> | undefined;
	/** The rule given to a source that states none of its own. */
	readonly rule?: Stated<RetentionRule> | undefined;
}

/** What a preset asks of one category, or of every declared one. */
export interface PresetCategorySettings {
	readonly protection?: Stated<PresetProtection> | undefined;
	readonly failureText?: Stated<PolicyFailureText> | undefined;
	readonly reads?: Stated<PolicyReads> | undefined;
	readonly retention?: PresetRetention | undefined;
	readonly erasure?: Stated<PolicyErasure> | undefined;
}

/** A category's entry: its settings and the clause its bare settings serve. */
export interface PresetCategory extends PresetCategorySettings {
	readonly clause?: string | undefined;
	readonly special?: Stated<boolean> | undefined;
	/** The category may not be stored at all. */
	readonly forbidden?: Stated<boolean> | undefined;
}

/**
 * A preset as written. The category settings at the top hold for every
 * declared field; `categories` names what a category asks beyond them. The
 * rest are settings of the whole application.
 */
export interface PresetDefinition extends PresetCategorySettings {
	readonly name: string;
	readonly categories?: Readonly<Record<string, PresetCategory>> | undefined;
	/** Checks of the preset's own, run at start after the framework's. */
	readonly rules?: ReadonlyArray<PolicyCheck> | undefined;
	/** Every free-text field is declared personal or not personal. */
	readonly strict?: Stated<boolean> | undefined;
	/** How aggregate ids appear in the spans of consumers of declared sources. */
	readonly spans?: Stated<"plain" | "hashed" | "omit"> | undefined;
	/** Whether projections over declared sources must have a `forget` hook. */
	readonly forgetHook?: Stated<"optional" | "required"> | undefined;
	/** Whether `forget` also overwrites the subject's stored values. */
	readonly scrub?: Stated<boolean> | undefined;
	/** Whether a subject's data can be exported. */
	readonly export?: Stated<boolean> | undefined;
	/** Whether a read of protected values needs a declared reader. */
	readonly reader?: Stated<"optional" | "required"> | undefined;
	/** Purposes that are emergency access, always recorded. */
	readonly emergencyPurposes?: Stated<ReadonlyArray<string>> | undefined;
	/** The least time recorded reads are kept. */
	readonly keepReads?: Stated<RetentionDuration> | undefined;
	/** How a subject's data is corrected. */
	readonly correction?: Stated<"new-event"> | undefined;
	/** Whether every dispatch must name its actor. */
	readonly actor?: Stated<"optional" | "required"> | undefined;
	/** Whether the log is sealed. */
	readonly log?: Stated<"unsealed" | "sealed"> | undefined;
}

/**
 * A preset: what a regime asks of the framework, as a plain value. Its
 * `settings` can be read, printed and compared; its `policy` is what they
 * imply, its own rules included, and holds a model to them at start.
 */
export interface Preset {
	readonly _tag: "Preset";
	readonly name: string;
	readonly settings: ReadonlyArray<PresetSetting>;
	readonly rules: ReadonlyArray<PolicyCheck>;
	readonly policy: Policy;
}

/**
 * An application's decision where two presets ask for opposite things: per
 * setting, the value that holds for a category, `"*"` standing for every
 * declared category and for the whole application.
 */
export interface PresetDecisions {
	readonly decide: Readonly<
		Partial<Record<PresetSettingName, Readonly<Record<string, unknown>>>>
	>;
}

/**
 * Two presets ask for opposite things and nothing orders them. `combine`
 * fails with this until the application decides which holds.
 */
export class PresetConflict extends Error {
	readonly _tag = "PresetConflict" as const;
	readonly setting: PresetSettingName;
	readonly category: string | undefined;
	readonly presets: readonly [string, string];
	readonly values: readonly [unknown, unknown];

	constructor(first: PresetSetting, second: PresetSetting) {
		const where =
			first.category === undefined
				? "every declared category"
				: `category "${first.category}"`;

		const key = first.category ?? "*";

		super(
			`${first.preset} and ${second.preset} ask for opposite ${first.setting} settings for ${where}: ${JSON.stringify(first.value)} and ${JSON.stringify(second.value)}. Decide which holds: combine(…, { decide: { "${first.setting}": { "${key}": … } } })`,
		);

		this.name = "PresetConflict";
		this.setting = first.setting;
		this.category = first.category;
		this.presets = [first.preset, second.preset];
		this.values = [first.value, second.value];
	}
}

const refuse = (detail: string): never => {
	throw new RangeError(`invalid preset: ${detail}`);
};

/** How two values of one setting compare. */
type Merge =
	| { readonly kind: "first" | "second" | "equal" }
	| { readonly kind: "new"; readonly value: unknown }
	| { readonly kind: "conflict" };

interface Spec {
	readonly scope: "category" | "global";
	readonly normalize: (value: unknown, at: string) => unknown;
	readonly merge: (first: unknown, second: unknown) => Merge;
}

const first: Merge = { kind: "first" };
const second: Merge = { kind: "second" };
const equal: Merge = { kind: "equal" };
const conflict: Merge = { kind: "conflict" };

const isPlainObject = (value: unknown): value is Record<string, unknown> => {
	if (typeof value !== "object" || value === null) return false;

	const prototype = Object.getPrototypeOf(value);

	return prototype === Object.prototype || prototype === null;
};

/** Values in order of strictness: a later one is the stricter. */
const ordered = (
	scope: Spec["scope"],
	values: ReadonlyArray<unknown>,
): Spec => ({
	scope,
	normalize: (value, at) => {
		if (!values.includes(value)) {
			refuse(
				`${at} must be ${values.map((v) => JSON.stringify(v)).join(" or ")}`,
			);
		}

		return value;
	},
	merge: (a, b) => {
		const order = values.indexOf(a) - values.indexOf(b);

		return order === 0 ? equal : order > 0 ? first : second;
	},
});

const sameJson = (a: unknown, b: unknown): boolean =>
	JSON.stringify(a) === JSON.stringify(b);

/** Values with no order: equal ones agree, different ones conflict. */
const exact = (scope: Spec["scope"], normalize: Spec["normalize"]): Spec => ({
	scope,
	normalize,
	merge: (a, b) => (sameJson(a, b) ? equal : conflict),
});

/** Calendar and fixed durations only order when their units are comparable. */
const duration = (scope: Spec["scope"]): Spec => ({
	scope,
	normalize: (value, at) => {
		try {
			if (typeof value !== "string") throw new TypeError();

			parseRetentionDuration(value as RetentionDuration);
		} catch {
			refuse(`${at} must be a duration such as "6 years"`);
		}

		return value;
	},
	merge: (a, b) => {
		const scalar = (value: unknown) => {
			const parts = parseRetentionDuration(value as RetentionDuration);
			const months = (parts.years ?? 0) * 12 + (parts.months ?? 0);
			const fixed =
				(((((parts.weeks ?? 0) * 7 + (parts.days ?? 0)) * 24 +
					(parts.hours ?? 0)) *
					60 +
					(parts.minutes ?? 0)) *
					60 +
					(parts.seconds ?? 0)) *
					1000 +
				(parts.milliseconds ?? 0);

			return { months, fixed };
		};

		const x = scalar(a);
		const y = scalar(b);

		if (
			(x.months !== 0 && y.fixed !== 0) ||
			(y.months !== 0 && x.fixed !== 0)
		) {
			return conflict;
		}

		const order = x.months - y.months || x.fixed - y.fixed;

		return order === 0 ? equal : order > 0 ? first : second;
	},
});

const names = (value: unknown, at: string): ReadonlyArray<string> => {
	if (!Array.isArray(value)) refuse(`${at} must be a list of names`);

	const list = value as ReadonlyArray<unknown>;

	for (const name of list) {
		if (typeof name !== "string" || name === "") {
			refuse(`${at} must hold non-empty names`);
		}
	}

	return Object.freeze([...new Set(list as ReadonlyArray<string>)]);
};

const sameSet = (a: ReadonlyArray<string>, b: ReadonlyArray<string>) =>
	a.length === b.length && a.every((name) => b.includes(name));

/** A list whose union is the stricter: every purpose either names. */
const union = (scope: Spec["scope"]): Spec => ({
	scope,
	normalize: names,
	merge: (a, b) => {
		const x = a as ReadonlyArray<string>;
		const y = b as ReadonlyArray<string>;

		if (sameSet(x, y)) return equal;

		if (y.every((name) => x.includes(name))) return first;

		if (x.every((name) => y.includes(name))) return second;

		return {
			kind: "new",
			value: Object.freeze([...x, ...y.filter((n) => !x.includes(n))]),
		};
	},
});

const reservedProtections: ReadonlySet<string> = new Set(["either", "unnamed"]);

/**
 * A protection: `none`, or the names that meet it. The stricter of two is
 * the names both accept; none in common is a conflict.
 */
const protection: Spec = {
	scope: "category",
	normalize: (value, at) => {
		if (value === "none") return "none";

		if (value === "either") return Object.freeze(["encrypted", "kept-apart"]);

		const list =
			typeof value === "string" ? names([value], at) : names(value, at);

		if (list.length === 0) refuse(`${at} must name at least one protection`);

		for (const name of list) {
			if (name === "none" || reservedProtections.has(name)) {
				refuse(`${at} lists "${name}", which is no protection's name`);
			}
		}

		return list;
	},
	merge: (a, b) => {
		if (a === "none" && b === "none") return equal;

		if (b === "none") return first;

		if (a === "none") return second;

		const x = a as ReadonlyArray<string>;
		const y = b as ReadonlyArray<string>;
		const both = x.filter((name) => y.includes(name));

		if (both.length === 0) return conflict;

		if (sameSet(both, x)) return sameSet(x, y) ? equal : first;

		if (sameSet(both, y)) {
			return both.every((name, index) => name === y[index])
				? second
				: { kind: "new", value: Object.freeze(both) };
		}

		return { kind: "new", value: Object.freeze(both) };
	},
};

const retentionRule = exact("category", (value, at) => {
	if (!isPlainObject(value)) refuse(`${at} must be a retention rule`);

	try {
		const rule = validateRetentionRule(value as unknown as RetentionRule);

		if (typeof rule.from === "object") Object.freeze(rule.from);

		return Object.freeze(rule);
	} catch (error) {
		refuse(`${at} is not a retention rule: ${(error as Error).message}`);
	}
});

const specs: Readonly<Record<PresetSettingName, Spec>> = {
	protection,
	"failure-text": ordered("category", ["full", "safe"]),
	reads: ordered("category", ["unrecorded", "recorded"]),
	"retention.required": ordered("category", [false, true]),
	"retention.minimum": duration("category"),
	"retention.rule": retentionRule,
	erasure: exact("category", (value, at) => {
		if (value !== "allowed" && value !== "deferred" && value !== "never") {
			refuse(`${at} must be "allowed", "deferred" or "never"`);
		}

		return value;
	}),
	forbidden: ordered("category", [false, true]),
	special: ordered("category", [false, true]),
	strict: ordered("global", [false, true]),
	"spans.aggregate-id": ordered("global", ["plain", "hashed", "omit"]),
	"forget.hook": ordered("global", ["optional", "required"]),
	"forget.scrub": ordered("global", [false, true]),
	export: ordered("global", [false, true]),
	"reads.reader": ordered("global", ["optional", "required"]),
	"reads.emergency": union("global"),
	"reads.keep": duration("global"),
	correction: exact("global", (value, at) => {
		if (value !== "new-event") refuse(`${at} must be "new-event"`);

		return value;
	}),
	"dispatch.actor": ordered("global", ["optional", "required"]),
	log: ordered("global", ["unsealed", "sealed"]),
};

/**
 * `value` as the setting takes it, normalized as a preset holds it. Throws a
 * `RangeError` naming what is wrong where it is no value of the setting —
 * `"SAFE"` for failure text, a malformed retention rule — or where the
 * setting has no such name.
 */
export const presetSettingValue = (
	setting: PresetSettingName,
	value: unknown,
): unknown => {
	if (!Object.hasOwn(specs, setting)) {
		refuse(`there is no setting named ${JSON.stringify(setting)}`);
	}

	return specs[setting].normalize(value, setting);
};

/**
 * Whether `given` asks for at least what `required` does, as `combine`
 * orders the two: a protection the preset accepts, `safe` over `full`,
 * the longer minimum. An unordered pair — two erasures, two rules — is
 * not as strict unless the two are equal. `required` is a value as a
 * preset holds it; `given` is checked first, and one that is no value of
 * the setting throws as `presetSettingValue` does: bad input is not a
 * weaker value.
 */
export const isAsStrict = (
	setting: PresetSettingName,
	required: unknown,
	given: unknown,
): boolean => {
	const value = presetSettingValue(setting, given);
	const merged = specs[setting].merge(required, value);

	return merged.kind === "second" || merged.kind === "equal";
};

/** Category settings, as written and as named, in the order they are listed. */
const categoryKeys = [
	["protection", "protection"],
	["failureText", "failure-text"],
	["reads", "reads"],
	["erasure", "erasure"],
	["special", "special"],
	["forbidden", "forbidden"],
] as const;

const retentionKeys = [
	["required", "retention.required"],
	["minimum", "retention.minimum"],
	["rule", "retention.rule"],
] as const;

const globalKeys = [
	["strict", "strict"],
	["spans", "spans.aggregate-id"],
	["forgetHook", "forget.hook"],
	["scrub", "forget.scrub"],
	["export", "export"],
	["reader", "reads.reader"],
	["emergencyPurposes", "reads.emergency"],
	["keepReads", "reads.keep"],
	["correction", "correction"],
	["actor", "dispatch.actor"],
	["log", "log"],
] as const;

const topLevelOnly: ReadonlySet<string> = new Set(["special", "forbidden"]);

const refuseUnknownKeys = (
	at: string,
	value: Record<string, unknown>,
	known: ReadonlySet<string>,
): void => {
	for (const key of Object.getOwnPropertyNames(value)) {
		if (!known.has(key)) {
			refuse(`${at} states "${key}", which is not a setting`);
		}
	}
};

const statedKeys: ReadonlySet<string> = new Set(["value", "clause", "from"]);

/** Read a setting as written into an entry, or nothing when unstated. */
const entryOf = (
	preset: string,
	setting: PresetSettingName,
	category: string | undefined,
	given: unknown,
	defaultClause: string | undefined,
): PresetSetting | undefined => {
	if (given === undefined) return undefined;

	const at = `${preset}${category === undefined ? "" : ` category "${category}"`} ${setting}`;
	const wrapped = isPlainObject(given) && Object.hasOwn(given, "value");

	if (wrapped) refuseUnknownKeys(at, given, statedKeys);

	const stated = wrapped
		? given
		: { value: given, clause: undefined, from: undefined };

	const { clause, from } = stated;

	if (clause !== undefined && (typeof clause !== "string" || clause === "")) {
		refuse(`${at} clause must be a non-empty string`);
	}

	if (from !== undefined && from !== "preset" && from !== "option") {
		refuse(`${at} from must be "preset" or "option"`);
	}

	const value = specs[setting].normalize(stated.value, at);
	const served = (clause as string | undefined) ?? defaultClause;

	return Object.freeze({
		setting,
		...(category === undefined ? {} : { category }),
		value,
		preset,
		from: (from as PresetFrom | undefined) ?? "preset",
		...(served === undefined ? {} : { clause: served }),
	});
};

const categoryEntries = (
	preset: string,
	category: string | undefined,
	given: Record<string, unknown>,
	clause: string | undefined,
): Array<PresetSetting> => {
	const entries: Array<PresetSetting> = [];

	const push = (entry: PresetSetting | undefined) => {
		if (entry !== undefined) entries.push(entry);
	};

	for (const [key, setting] of categoryKeys.slice(0, 3)) {
		push(entryOf(preset, setting, category, given[key], clause));
	}

	const retention = given.retention;

	if (retention !== undefined) {
		const at = `${preset}${category === undefined ? "" : ` category "${category}"`} retention`;

		if (!isPlainObject(retention)) refuse(`${at} must be a plain object`);

		refuseUnknownKeys(
			at,
			retention as Record<string, unknown>,
			new Set(retentionKeys.map(([key]) => key)),
		);

		for (const [key, setting] of retentionKeys) {
			push(
				entryOf(
					preset,
					setting,
					category,
					(retention as Record<string, unknown>)[key],
					clause,
				),
			);
		}
	}

	for (const [key, setting] of categoryKeys.slice(3)) {
		push(entryOf(preset, setting, category, given[key], clause));
	}

	return entries;
};

/** What the policy reads of a category's settings. */
const policyEntry = (
	entries: ReadonlyArray<PresetSetting>,
): Record<string, unknown> => {
	const value = (setting: PresetSettingName) =>
		entries.find((entry) => entry.setting === setting)?.value;

	const entry: Record<string, unknown> = {};
	const retention: Record<string, unknown> = {};

	const set = (target: Record<string, unknown>, key: string, v: unknown) => {
		if (v !== undefined) target[key] = v;
	};

	set(entry, "protection", value("protection"));
	set(entry, "failureText", value("failure-text"));
	set(entry, "reads", value("reads"));
	set(retention, "required", value("retention.required"));
	set(retention, "minimum", value("retention.minimum"));

	if (Object.keys(retention).length > 0) entry.retention = retention;

	set(entry, "erasure", value("erasure"));

	if (value("special") === true) entry.special = true;

	if (value("forbidden") === true) entry.forbidden = true;

	return entry;
};

/**
 * The policy a preset's settings imply. A category is held to its own
 * settings and, for what it does not state, to the ones every declared
 * category is; a forbidden category to nothing else.
 */
const policyOf = (
	settings: ReadonlyArray<PresetSetting>,
	rules: ReadonlyArray<PolicyCheck>,
): Policy => {
	const top = settings.filter((entry) => entry.category === undefined);
	const declared = policyEntry(top);
	const categories: Record<string, CategoryPolicy> = Object.create(null);
	const groups = new Map<string, Array<PresetSetting>>();

	for (const entry of settings) {
		if (entry.category === undefined) continue;

		const group = groups.get(entry.category) ?? [];

		group.push(entry);
		groups.set(entry.category, group);
	}

	for (const [name, entries] of groups) {
		const own = policyEntry(entries);

		if (own.forbidden === true) {
			categories[name] = { forbidden: true };
			continue;
		}

		const merged: Record<string, unknown> = { ...declared, ...own };

		if (declared.retention !== undefined || own.retention !== undefined) {
			merged.retention = {
				...(declared.retention as object | undefined),
				...(own.retention as object | undefined),
			};
		}

		categories[name] = merged as CategoryPolicy;
	}

	return definePolicy({
		strict: top.find((entry) => entry.setting === "strict")?.value === true,
		declared: declared as CategoryPolicy,
		categories,
		rules,
	});
};

const makePreset = (
	name: string,
	settings: ReadonlyArray<PresetSetting>,
	rules: ReadonlyArray<PolicyCheck>,
): Preset =>
	Object.freeze({
		_tag: "Preset",
		name,
		settings: Object.freeze([...settings]),
		rules: Object.freeze([...rules]),
		policy: policyOf(settings, rules),
	});

const definitionKeys: ReadonlySet<string> = new Set([
	"name",
	"categories",
	"rules",
	"retention",
	...categoryKeys.map(([key]) => key).filter((key) => !topLevelOnly.has(key)),
	...globalKeys.map(([key]) => key),
]);

const categoryEntryKeys: ReadonlySet<string> = new Set([
	"clause",
	"retention",
	...categoryKeys.map(([key]) => key),
]);

/**
 * Write a preset: what a regime asks of the framework, each setting with the
 * clause it serves. `gdpr`, `hipaa` and `pciDss` are written with it, and so
 * is a regime of the application's own, with its own name, categories,
 * clauses and rules. A setting is its value, or `{ value, clause, from }`,
 * `from: "option"` marking a value the preset's caller chose; a category's
 * `clause` is what its bare settings serve.
 *
 * A preset combines settings the framework's parts already read, and checks
 * what it likes at start. A behaviour no part has is a change to the
 * framework, not a preset.
 */
export const definePreset = (definition: PresetDefinition): Preset => {
	if (!isPlainObject(definition)) refuse("a preset must be a plain object");

	const { name } = definition;

	if (typeof name !== "string" || name === "") {
		refuse("a preset has a name, a non-empty string");
	}

	refuseUnknownKeys(
		`${name}`,
		definition as unknown as Record<string, unknown>,
		definitionKeys,
	);

	const given = definition as unknown as Record<string, unknown>;
	const settings = categoryEntries(name, undefined, given, undefined);

	for (const [key, setting] of globalKeys) {
		const entry = entryOf(name, setting, undefined, given[key], undefined);

		if (entry !== undefined) settings.push(entry);
	}

	const defaults = new Map(
		settings
			.filter((item) => item.category === undefined)
			.map((item) => [item.setting, item]),
	);

	const categories = definition.categories;

	if (categories !== undefined && !isPlainObject(categories)) {
		refuse(`${name} categories must be a plain object keyed by name`);
	}

	for (const category of Object.getOwnPropertyNames(categories ?? {})) {
		const raw: unknown = (categories as Record<string, unknown>)[category];

		const at = `${name} category "${category}"`;

		if (category === "" || category === "*") {
			refuse(`${name} names a category "${category}", which is no name`);
		}

		if (!isPlainObject(raw)) refuse(`${at} must be a plain object`);

		const entry = raw as Record<string, unknown>;

		refuseUnknownKeys(at, entry, categoryEntryKeys);

		const { clause } = entry;

		if (clause !== undefined && (typeof clause !== "string" || clause === "")) {
			refuse(`${at} clause must be a non-empty string`);
		}

		const own = categoryEntries(
			name,
			category,
			entry,
			clause as string | undefined,
		);

		const forbidden = own.some(
			(item) => item.setting === "forbidden" && item.value === true,
		);

		for (const item of own) {
			if (forbidden && item.setting !== "forbidden") continue;

			const every = defaults.get(item.setting);

			if (every === undefined) {
				settings.push(item);
				continue;
			}

			const result = specs[item.setting].merge(every.value, item.value);

			if (result.kind === "conflict") {
				throw new PresetConflict({ ...every, category }, item);
			}

			const selected =
				result.kind === "first" || result.kind === "equal" ? every : item;

			const value = result.kind === "new" ? result.value : selected.value;

			settings.push(
				Object.freeze({
					...selected,
					category,
					value,
					...clauses(every, item),
				}),
			);
		}
	}

	const rules = definition.rules ?? [];

	if (!Array.isArray(rules) || rules.some((r) => typeof r !== "function")) {
		refuse(`${name} rules must be a list of functions`);
	}

	return makePreset(name, settings, rules);
};

const clauses = (
	a: PresetSetting,
	b: PresetSetting,
): { readonly clause?: string } => {
	const all = [
		...new Set(
			[a.clause, b.clause]
				.filter((clause): clause is string => clause !== undefined)
				.flatMap((clause) => clause.split("; ")),
		),
	];

	return all.length === 0 ? {} : { clause: all.join("; ") };
};

const keyOf = (setting: string, category: string | undefined) =>
	`${setting}\u0000${category ?? "*"}`;

const isPreset = (value: unknown): value is Preset =>
	typeof value === "object" &&
	value !== null &&
	(value as { readonly _tag?: unknown })._tag === "Preset";

/** Decisions checked, keyed by setting and category. */
const readDecisions = (
	given: PresetDecisions | undefined,
): Map<string, unknown> => {
	const decisions = new Map<string, unknown>();

	if (given === undefined) return decisions;

	if (!isPlainObject(given) || !isPlainObject(given.decide)) {
		refuse("decisions are { decide: { setting: { category: value } } }");
	}

	for (const setting of Object.getOwnPropertyNames(given.decide)) {
		if (!Object.hasOwn(specs, setting)) {
			refuse(`a decision names "${setting}", which is not a setting`);
		}

		const spec = specs[setting as PresetSettingName];
		const byCategory = (given.decide as Record<string, unknown>)[setting];

		if (!isPlainObject(byCategory)) {
			refuse(`the decision on ${setting} is keyed by category, or "*"`);
		}

		for (const category of Object.getOwnPropertyNames(byCategory)) {
			if (spec.scope === "global" && category !== "*") {
				refuse(
					`${setting} holds for the whole application; decide it under "*"`,
				);
			}

			decisions.set(
				keyOf(setting, category === "*" ? undefined : category),
				spec.normalize(
					(byCategory as Record<string, unknown>)[category],
					`the decision on ${setting} for ${category}`,
				),
			);
		}
	}

	return decisions;
};

const combineTwo = (
	a: Preset,
	b: Preset,
	decisions: ReadonlyMap<string, unknown>,
	used: Set<string>,
): Preset => {
	const own = (preset: Preset) =>
		new Map(
			preset.settings.map((entry) => [
				keyOf(entry.setting, entry.category),
				entry,
			]),
		);

	const inA = own(a);
	const inB = own(b);

	/** A preset's setting for a category: its own, else the one for every category. */
	const effective = (
		settings: ReadonlyMap<string, PresetSetting>,
		setting: PresetSettingName,
		category: string | undefined,
	): PresetSetting | undefined => {
		const stated = settings.get(keyOf(setting, category));

		if (stated !== undefined || category === undefined) return stated;

		if (specs[setting].scope !== "category") return undefined;

		const every = settings.get(keyOf(setting, undefined));

		return every === undefined ? undefined : { ...every, category };
	};

	const keys = [
		...a.settings,
		...b.settings.filter(
			(entry) => !inA.has(keyOf(entry.setting, entry.category)),
		),
	].map((entry) => [entry.setting, entry.category] as const);

	const forbiddenCategories = new Set(
		keys
			.filter(
				([setting, category]) =>
					category !== undefined &&
					setting === "forbidden" &&
					(inA.get(keyOf(setting, category))?.value === true ||
						inB.get(keyOf(setting, category))?.value === true),
			)
			.map(([, category]) => category),
	);

	const settings = keys
		.filter(
			([setting, category]) =>
				category === undefined ||
				!forbiddenCategories.has(category) ||
				setting === "forbidden",
		)
		.map(([setting, category]) => {
			const x = effective(inA, setting, category);
			const y = effective(inB, setting, category);

			if (x === undefined) return y as PresetSetting;

			if (y === undefined) return x;

			const merged = specs[setting].merge(x.value, y.value);
			const key = keyOf(setting, category);
			const joined = `${x.preset} + ${y.preset}`;

			const entry = (
				value: unknown,
				preset: string,
				from: PresetFrom,
			): PresetSetting =>
				Object.freeze({
					setting,
					...(category === undefined ? {} : { category }),
					value,
					preset,
					from,
					...clauses(x, y),
				});

			switch (merged.kind) {
				case "first":
				case "equal":
					return entry(x.value, x.preset, x.from);
				case "second":
					return entry(y.value, y.preset, y.from);
				case "new":
					return entry(merged.value, joined, x.from);
				case "conflict": {
					const fallback = keyOf(setting, undefined);
					const decisionKey = decisions.has(key) ? key : fallback;

					if (!decisions.has(decisionKey)) {
						throw new PresetConflict(
							x.category === undefined ? x : { ...x, category },
							y,
						);
					}

					const choice = decisions.get(decisionKey);

					if (!sameJson(choice, x.value) && !sameJson(choice, y.value)) {
						refuse(`a decision on ${setting} must select an offered value`);
					}

					used.add(decisionKey);

					if (decisionKey !== fallback && decisions.has(fallback)) {
						const defaultChoice = decisions.get(fallback);
						const declaredA = inA.get(fallback);
						const declaredB = inB.get(fallback);

						if (
							(declaredA !== undefined &&
								sameJson(defaultChoice, declaredA.value)) ||
							(declaredB !== undefined &&
								sameJson(defaultChoice, declaredB.value))
						) {
							used.add(fallback);
						}
					}

					return entry(choice, joined, "decision");
				}
			}
		});

	return makePreset(`${a.name} + ${b.name}`, settings, [
		...a.rules,
		...b.rules,
	]);
};

/**
 * Combine presets into one that asks for all they ask: per setting and
 * category, the stricter of two values — the protection both accept,
 * `safe` over `full`, recorded reads, the longer minimum, sealing, every
 * emergency purpose, a forbidden category over anything else it states.
 * Where two ask for opposite things — two erasures, two retention rules, two
 * protections with no name in common — it does not pick: it throws
 * `PresetConflict` naming the setting, until a last argument
 * `{ decide: { setting: { category: value } } }` says which holds for which
 * category (`"*"` for every one). A decision where nothing conflicts is
 * refused.
 */
export const combine = (
	...args: ReadonlyArray<Preset | PresetDecisions>
): Preset => {
	const last = args.at(-1);
	const given = last !== undefined && !isPreset(last) ? last : undefined;
	const presets = given === undefined ? args : args.slice(0, -1);

	if (presets.length === 0) refuse("combine takes at least one preset");

	for (const preset of presets) {
		if (!isPreset(preset)) {
			refuse("combine takes presets, and decisions only as its last argument");
		}
	}

	const decisions = readDecisions(given);
	const used = new Set<string>();
	const [head, ...rest] = presets as ReadonlyArray<Preset>;

	const combined = rest.reduce(
		(acc, next) => combineTwo(acc, next, decisions, used),
		head as Preset,
	);

	for (const key of decisions.keys()) {
		if (!used.has(key)) {
			const [setting, category] = key.split("\u0000");

			refuse(
				`a decision on ${setting} for ${category === "*" ? "every declared category" : `category "${category}"`} has nothing to decide: no two presets disagree there`,
			);
		}
	}

	return combined;
};
