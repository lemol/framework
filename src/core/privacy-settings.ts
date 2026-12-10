import { Context, Effect, Option, type Schema } from "effect";
import { aggregateSubject, declaredPersonalFields } from "./personal";
import type { PersonalSubject } from "./personal";
import {
	type BuiltInPolicyRule,
	type CategoryPolicy,
	type PolicyFinding,
	type PolicyFindingSchema,
	type PolicySource,
	PolicyViolation,
	policyFindings,
} from "./policy";
import {
	isAsStrict,
	type Preset,
	type PresetSetting,
	type PresetSettingName,
} from "./preset";
import { isUnprotected, type Protection } from "./protection";
import type { RetentionRule, SourceRetention } from "./retention";

/**
 * What a place built under a preset is: a repository's or a tagged store's
 * config will do, its snapshot codec included when it keeps snapshots.
 */
export interface PrivacyPlaceConfig {
	readonly aggregateType: string;
	readonly events: Schema.Top;
	readonly schemaVersion?: number | undefined;
	readonly subject?: PersonalSubject | undefined;
	readonly snapshots?: { readonly codec: Schema.Top } | undefined;
	readonly protect?: Protection<any> | undefined;
	readonly payload?: unknown;
	readonly retention?: SourceRetention | undefined;
}

/** A setting given at one place, held to the preset in force. */
export interface PrivacyOverride {
	readonly setting: PresetSettingName;
	readonly category?: string | undefined;
	/** The source, queue or consumer the setting is given at. */
	readonly place: string;
	/** What a finding about it is about; `events` by default. */
	readonly schema?: PolicyFindingSchema | undefined;
	readonly value: unknown;
	/**
	 * Why the place weakens the preset. Only failure text, aggregate ids in
	 * spans and export may be weakened, and only with a reason on record.
	 */
	readonly reason?: string | undefined;
}

/**
 * The settings a preset puts in force, as `layerPrivacy` provides them.
 * Every repository, snapshot and tagged store reads it with
 * `Effect.serviceOption` when it is built: absent, each does what it does
 * with no preset.
 */
export interface PrivacySettings {
	readonly preset: Preset;
	/**
	 * The protection the preset turns on for a source that states none:
	 * the first name every one of its declared fields accepts, when the
	 * layer can apply it, else nothing — the check then names each field.
	 */
	readonly protectionFor: (
		source: PrivacyPlaceConfig,
	) => Protection<never> | undefined;
	/** The retention a source that states none takes, when the preset gives one. */
	readonly retention: SourceRetention | undefined;
	/**
	 * Record a source built under the preset, with what its place states,
	 * and answer what it lacks against the preset: findings that name the
	 * source, the path and the clause.
	 */
	readonly register: (
		source: PolicySource & {
			readonly retention?: SourceRetention | undefined;
		},
		stated: {
			readonly protect: boolean;
			readonly retention: boolean;
		},
	) => ReadonlyArray<PolicyFinding>;
	/**
	 * Hold a setting given at one place to the preset: as strict is
	 * recorded, a weakening the decisions allow is recorded with its reason,
	 * and anything else is answered as a finding.
	 */
	readonly override: (
		override: PrivacyOverride,
	) => ReadonlyArray<PolicyFinding>;
	/** The sources built under the preset so far, as they were built. */
	readonly sources: () => ReadonlyArray<
		PolicySource & { readonly retention?: SourceRetention | undefined }
	>;
	/** The settings in force: the preset's, then each override at its place. */
	readonly describe: () => ReadonlyArray<PresetSetting>;
}

/**
 * The preset in force, provided by `layerPrivacy`. Its tag is in `core`
 * because the event stores read it and never import `privacy`.
 */
export const PrivacySettings = Context.Service<PrivacySettings>(
	"@lemol/framework/core/PrivacySettings",
);

/** The settings an override may weaken, with a reason on record. */
const weakenable: ReadonlySet<PresetSettingName> = new Set([
	"failure-text",
	"spans.aggregate-id",
	"export",
]);

/** The setting a framework check holds a field to, by its rule. */
const settingOfRule: Partial<Record<BuiltInPolicyRule, PresetSettingName>> = {
	protection: "protection",
	"forbidden-category": "forbidden",
	"undeclared-field": "strict",
	retention: "retention.minimum",
	"failure-text": "failure-text",
	reads: "reads",
	erasure: "erasure",
};

/** The checks that hold one source, as it is built, to the preset. */
const placeRules: ReadonlySet<string> = new Set([
	"undeclared-field",
	"unknown-category",
	"forbidden-category",
	"protection",
]);

/** The other built-in rules: the wiring they need is checked where it is built. */
const wiringRules: ReadonlySet<string> = new Set([
	"failure-text",
	"reads",
	"erasure",
]);

/**
 * Whether a finding is the place's to answer as it is built: the schema's
 * checks, a retention rule only where the place states its own, and every
 * rule of the preset's own.
 */
const heldAtPlace = (rule: string, statesRetention: boolean): boolean => {
	if (placeRules.has(rule)) return true;

	if (rule === "retention") return statesRetention;

	return !wiringRules.has(rule);
};

const names = (
	protection: CategoryPolicy["protection"],
): ReadonlyArray<string> | undefined => {
	if (protection === undefined || protection === "none") return undefined;

	if (typeof protection !== "string") return protection;

	return protection === "either" ? ["encrypted", "kept-apart"] : [protection];
};

/** The preset's retention rule entries, as a source's retention. */
const retentionOf = (preset: Preset): SourceRetention | undefined => {
	const rules = preset.settings.filter(
		(entry) => entry.setting === "retention.rule",
	);

	const every = rules.find((entry) => entry.category === undefined)?.value as
		| RetentionRule
		| undefined;

	const byCategory = Object.fromEntries(
		rules
			.filter((entry) => entry.category !== undefined)
			.map((entry) => [entry.category, entry.value as RetentionRule]),
	);

	if (Object.keys(byCategory).length === 0) return every;

	return { ...(every === undefined ? {} : { default: every }), byCategory };
};

/** What applies the protections a preset names, as `layerPrivacy` makes them. */
export interface PrivacyProtections {
	/** The protection by its name, ready to bind, or nothing when it cannot be applied. */
	readonly apply: (name: string) => Protection<never> | undefined;
}

/**
 * The settings of one preset, holding every place built under it. Made by
 * `layerPrivacy`, which knows how to apply the protections the preset
 * names; `apply` answers nothing for a name it cannot apply.
 */
export const makePrivacySettings = (
	preset: Preset,
	protections: PrivacyProtections,
): PrivacySettings => {
	const policy = preset.policy;
	const overrides: Array<PresetSetting> = [];
	const sources: Array<
		PolicySource & { readonly retention?: SourceRetention | undefined }
	> = [];

	const entryOf = (setting: PresetSettingName, category?: string) =>
		(category === undefined
			? undefined
			: preset.settings.find(
					(entry) => entry.setting === setting && entry.category === category,
				)) ??
		preset.settings.find(
			(entry) => entry.setting === setting && entry.category === undefined,
		);

	const withClause = (finding: PolicyFinding): PolicyFinding => {
		const setting = settingOfRule[finding.rule as BuiltInPolicyRule];
		const entry =
			setting === undefined ? undefined : entryOf(setting, finding.category);

		const clause =
			entry?.clause ??
			(finding.rule === "retention"
				? entryOf("retention.required", finding.category)?.clause
				: undefined);

		return {
			...finding,
			...(clause === undefined ? {} : { clause }),
			message: `${finding.message}, under ${preset.name}${clause === undefined ? "" : `: ${clause}`}`,
		};
	};

	const protectionFor = (
		source: PrivacyPlaceConfig,
	): Protection<never> | undefined => {
		const fields = [
			...declaredPersonalFields(source.events, { subject: source.subject }),
			...(source.snapshots === undefined
				? []
				: declaredPersonalFields(source.snapshots.codec, {
						subject: aggregateSubject,
					})),
		];

		let accepted: ReadonlyArray<string> | undefined;

		for (const field of fields) {
			const entry = Object.hasOwn(policy.categories, field.category)
				? policy.categories[field.category]
				: policy.declared;

			if (entry === undefined || entry.forbidden === true) continue;

			const required = names(entry.protection);

			if (required === undefined) continue;

			accepted =
				accepted === undefined
					? required
					: accepted.filter((name) => required.includes(name));
		}

		const first = accepted?.[0];

		return first === undefined ? undefined : protections.apply(first);
	};

	const protectionName = (source: PolicySource): string => {
		if (isUnprotected(source.protect)) return "none";

		const wired = (source.protect ?? source.payload) as
			| { readonly name?: unknown }
			| undefined;

		return typeof wired?.name === "string" ? wired.name : "unnamed";
	};

	const record = (entry: PresetSetting) => {
		overrides.push(Object.freeze(entry));
	};

	return {
		preset,
		protectionFor,
		retention: retentionOf(preset),
		register: (source, stated) => {
			sources.push(source);

			if (stated.protect) {
				const clause = entryOf("protection")?.clause;

				record({
					setting: "protection",
					value: protectionName(source),
					preset: preset.name,
					from: "override",
					place: source.aggregateType,
					...(clause === undefined ? {} : { clause }),
				});
			}

			if (stated.retention) {
				const clause = entryOf("retention.rule")?.clause;

				record({
					setting: "retention.rule",
					value: source.retention,
					preset: preset.name,
					from: "override",
					place: source.aggregateType,
					...(clause === undefined ? {} : { clause }),
				});
			}

			return policyFindings(policy, { sources: [source] })
				.filter((finding) => heldAtPlace(finding.rule, stated.retention))
				.map(withClause);
		},
		override: (given) => {
			const entry = entryOf(given.setting, given.category);
			const clause = entry?.clause;

			const recorded = {
				setting: given.setting,
				...(given.category === undefined ? {} : { category: given.category }),
				value: given.value,
				preset: preset.name,
				from: "override" as const,
				place: given.place,
				...(given.reason === undefined ? {} : { reason: given.reason }),
				...(clause === undefined ? {} : { clause }),
			};

			if (
				entry === undefined ||
				isAsStrict(given.setting, entry.value, given.value)
			) {
				record(recorded);

				return [];
			}

			const hasReason =
				typeof given.reason === "string" && given.reason.trim() !== "";

			if (weakenable.has(given.setting) && hasReason) {
				record(recorded);

				return [];
			}

			const detail = weakenable.has(given.setting)
				? "which weakens it without a reason on record"
				: "which weakens it, and the preset's setting may not be weakened";

			return [
				{
					rule: given.setting,
					source: given.place,
					schema: given.schema ?? "events",
					event: "",
					path: "",
					...(given.category === undefined ? {} : { category: given.category }),
					...(clause === undefined ? {} : { clause }),
					message: `${given.place} sets ${given.setting}${given.category === undefined ? "" : ` for ${given.category}`} to ${JSON.stringify(given.value)} where ${preset.name} sets ${JSON.stringify(entry.value)}, ${detail}${clause === undefined ? "" : `: ${clause}`}`,
				},
			];
		},
		sources: () => [...sources],
		describe: () => [...preset.settings, ...overrides],
	};
};

/** What a place takes from the preset in force. */
export interface PrivacyPlacement<C> {
	/** The config, with the preset's retention where it states none. */
	readonly config: C;
	/**
	 * The protection the preset turns on, for a place that states none of
	 * its own: bind it where the place would bind its `protect`.
	 */
	readonly protect: Protection<never> | undefined;
}

/**
 * Read the preset in force, if any, for a place being built: what it
 * protects with and keeps for, where the place states nothing of its own.
 * The place is recorded and held to the preset; a place that breaks it
 * dies with `PolicyViolation`, every finding naming the source, the path
 * and the clause, so the layers that build it fail at start. With no
 * preset the config comes back as given, less an `unprotected()`.
 */
export const underPrivacy = <C extends PrivacyPlaceConfig>(
	config: C,
): Effect.Effect<PrivacyPlacement<C>> =>
	Effect.flatMap(Effect.serviceOption(PrivacySettings), (option) => {
		const own = isUnprotected(config.protect)
			? { ...config, protect: undefined }
			: config;

		if (Option.isNone(option)) {
			return Effect.succeed({ config: own, protect: undefined });
		}

		const settings = option.value;
		const statesProtect =
			config.protect !== undefined || config.payload !== undefined;

		return Effect.suspend(() => {
			const protect = statesProtect
				? undefined
				: settings.protectionFor(config);

			const retention = config.retention ?? settings.retention;

			const placed = {
				...own,
				...(retention === undefined ? {} : { retention }),
			} as C;

			const findings = settings.register(
				{
					...(config as unknown as PolicySource),
					...(retention === undefined ? {} : { retention }),
					...(statesProtect ? {} : { protect }),
				},
				{
					protect: statesProtect,
					retention: config.retention !== undefined,
				},
			);

			return findings.length > 0
				? Effect.die(new PolicyViolation(findings))
				: Effect.succeed({ config: placed, protect });
		});
	});
