import { Context, Effect, Option, type Schema, Scope } from "effect";
import { aggregateSubject, declaredPersonalFields } from "./personal";
import type { PersonalSubject } from "./personal";
import {
	type BuiltInPolicyRule,
	type CategoryPolicy,
	type Policy,
	type PolicyFinding,
	type PolicyFindingSchema,
	type PolicySource,
	PolicyViolation,
	policyFindings,
	policyRuleFindings,
} from "./policy";
import {
	isAsStrict,
	type Preset,
	type PresetSetting,
	type PresetSettingName,
	presetSettingValue,
} from "./preset";
import { isUnprotected, type Protection } from "./protection";
import {
	isScopedSourceRetention,
	resolveRetentionRule,
	type RetentionRule,
	type SourceRetention,
} from "./retention";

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

/** The face of a protection a store binds: Postgres', synchronous SQLite's or a batch store's. */
export type PrivacyFace = "transform" | "syncTransform" | "batchTransform";

/** Where a place is built. */
export interface PrivacyPlaceAt {
	/**
	 * The database handle the store writes through — the `SqlClient`,
	 * `SqliteDatabase` or `SqliteAsyncDatabase` it reads. A source built on
	 * a handle a preset is in force for, outside `layerPrivacy`, is refused.
	 */
	readonly store: object;
	/** The face of the preset's protection the store binds. */
	readonly face: PrivacyFace;
}

/** A setting given at one place, held to the preset in force. */
export interface PrivacyOverride {
	readonly setting: PresetSettingName;
	readonly category?: string | undefined;
	/** The source, queue or consumer the setting is given at. */
	readonly place: string;
	/** What a finding about it is about; `events` by default. */
	readonly schema?: PolicyFindingSchema | undefined;
	/** Where at the place the setting is given; the setting's name by default. */
	readonly path?: string | undefined;
	readonly value: unknown;
	/**
	 * Why the place weakens the preset. Only failure text, aggregate ids in
	 * spans and export may be weakened, and only with a reason on record.
	 */
	readonly reason?: string | undefined;
}

/** What a place takes from the preset in force. */
export interface PrivacyPlacement<C> {
	/**
	 * The config, less an `unprotected()`, with the retention in force for
	 * each declared category: the place's own where it states one, else the
	 * preset's.
	 */
	readonly config: C;
	/** The protection the preset turns on, for a place that states none of its own. */
	readonly protect: Protection<never> | undefined;
	/** That protection bound for the place's face: the store's payload transform. */
	readonly payload: unknown;
}

/** A source as the preset holds it, with the retention in force for it. */
export type PrivacySource = PolicySource & {
	readonly retention?: SourceRetention | undefined;
};

/**
 * The settings a preset puts in force, as `layerPrivacy` provides them.
 * Every repository, snapshot and tagged store reads it with
 * `Effect.serviceOption` when it is built: absent, each does what it does
 * with no preset.
 */
export interface PrivacySettings {
	readonly preset: Preset;
	/**
	 * Build a place under the preset: its protection where it states none
	 * (the first the preset allows that the layer can apply), its retention
	 * per declared category, and the check that holds it to the preset.
	 * A place that breaks it dies with `PolicyViolation`, every finding
	 * naming the source, the path and the clause. The place is recorded
	 * only once every check passed and its protection is bound.
	 */
	readonly place: (
		config: PrivacyPlaceConfig,
		at: PrivacyPlaceAt,
	) => Effect.Effect<PrivacyPlacement<PrivacyPlaceConfig>>;
	/**
	 * What a source built outside the preset, on a database it is in force
	 * for, lacks: a finding for each declared field, naming the source, the
	 * path and the clause.
	 */
	readonly outside: (source: PolicySource) => ReadonlyArray<PolicyFinding>;
	/**
	 * Hold a setting given at one place to the preset: a value the setting
	 * does not take is a finding; as strict is recorded; a weakening the
	 * decisions allow is recorded with its reason; anything else is a
	 * finding.
	 */
	readonly override: (
		override: PrivacyOverride,
	) => ReadonlyArray<PolicyFinding>;
	/** The sources built under the preset, as they are in force: one per aggregate type. */
	readonly sources: () => ReadonlyArray<PrivacySource>;
	/** The settings in force: the preset's, then each accepted override at its place. */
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
};

/**
 * The framework's checks that hold one source, as it is built, to the
 * preset. A retention finding is the place's only where a rule is in force
 * for the category; reads, erasure, failure text and a missing required
 * rule need wiring the place does not have, and are held where it is built.
 */
const placeRules: ReadonlySet<string> = new Set([
	"undeclared-field",
	"unknown-category",
	"forbidden-category",
	"protection",
]);

const names = (
	protection: CategoryPolicy["protection"],
): ReadonlyArray<string> | undefined => {
	if (protection === undefined || protection === "none") return undefined;

	if (typeof protection !== "string") return protection;

	return protection === "either" ? ["encrypted", "kept-apart"] : [protection];
};

/** A declared field of a source, in its events or its snapshot. */
interface SourceField {
	readonly schema: "events" | "snapshot";
	readonly event: string;
	readonly path: string;
	readonly category: string;
}

const fieldsOf = (source: PrivacyPlaceConfig): ReadonlyArray<SourceField> => [
	...declaredPersonalFields(source.events, { subject: source.subject }).map(
		(field) => ({
			schema: "events" as const,
			event: field.event,
			path: field.path,
			category: field.category,
		}),
	),
	...(source.snapshots === undefined
		? []
		: declaredPersonalFields(source.snapshots.codec, {
				subject: aggregateSubject,
			}).map((field) => ({
				schema: "snapshot" as const,
				event: "",
				path: field.path,
				category: field.category,
			}))),
];

const whereOf = (source: string, field: SourceField): string =>
	`${field.schema === "events" ? `${source}.${field.event === "" ? "(event)" : field.event}` : `${source} snapshot`} "${field.path === "" ? "(root)" : field.path}"`;

/** A protection that is only its name: what the check reads of one. */
const namedOnly = (name: string): Protection<never> => ({
	_tag: "Protection",
	name,
	bind: () => ({ transform: Effect.succeed(undefined as never) }),
});

/** What applies the protections a preset names, as `layerPrivacy` makes them. */
export interface PrivacyProtections {
	/** The protection by its name, ready to bind, or nothing when it cannot be applied. */
	readonly apply: (name: string) => Protection<never> | undefined;
	/**
	 * What the layer lacks to bind the protection for a store of this face —
	 * the service, and what provides it — or nothing when it has it all.
	 */
	readonly lacks?:
		| ((name: string, face: PrivacyFace) => string | undefined)
		| undefined;
}

/**
 * Each database handle a preset is in force for, and the sources built on
 * it outside one. Both last only as long as what made them: a claim until
 * the `layerPrivacy` that made it is released, a note until the scope its
 * source was built in closes.
 */
interface Ledger {
	settings: PrivacySettings | undefined;
	readonly outside: Set<PolicySource>;
}

const ledgers = new WeakMap<object, Ledger>();

/** The handles each settings claimed, so its layer can release them. */
const claims = new WeakMap<PrivacySettings, Set<object>>();

const ledgerOf = (store: object): Ledger => {
	const known = ledgers.get(store);

	if (known !== undefined) return known;

	const made: Ledger = { settings: undefined, outside: new Set() };

	ledgers.set(store, made);

	return made;
};

/**
 * Put `settings` in force for each database handle given — `layerPrivacy`
 * passes every service it is built with — and answer what every source
 * built on one of them outside the preset lacks.
 */
export const claimPrivacyStores = (
	settings: PrivacySettings,
	stores: Iterable<unknown>,
): ReadonlyArray<PolicyFinding> => {
	const findings: Array<PolicyFinding> = [];
	const seen = new Set<string>();

	for (const store of stores) {
		if (
			store === null ||
			(typeof store !== "object" && typeof store !== "function")
		) {
			continue;
		}

		const ledger = ledgerOf(store);
		const claimed = claims.get(settings) ?? new Set<object>();

		ledger.settings = settings;
		claimed.add(store);
		claims.set(settings, claimed);

		for (const source of ledger.outside) {
			if (seen.has(source.aggregateType)) continue;

			seen.add(source.aggregateType);
			findings.push(...settings.outside(source));
		}
	}

	return findings;
};

/**
 * Take `settings` out of force for every handle it claimed, where no later
 * preset has claimed it since. `layerPrivacy` runs it when its scope
 * closes, so a handle outlives the composition that held it to a preset.
 */
export const releasePrivacyStores = (settings: PrivacySettings): void => {
	for (const store of claims.get(settings) ?? []) {
		const ledger = ledgerOf(store);

		if (ledger.settings === settings) ledger.settings = undefined;
	}

	claims.delete(settings);
};

/**
 * Hold a source built with no preset in its context to the database it is
 * built on: where a preset is in force for that handle, a source with a
 * declared field is refused with `PolicyViolation`. A repository
 * constructed directly calls it; it is held only to the preset in force
 * when it is constructed.
 */
export const refuseOutsidePrivacy = (
	store: object,
	source: PolicySource,
): void => {
	const settings = ledgerOf(store).settings;

	if (settings === undefined) return;

	const findings = settings.outside(source);

	if (findings.length > 0) throw new PolicyViolation(findings);
};

/**
 * `refuseOutsidePrivacy` for a source a maker builds. Built in a scope — a
 * layer — a source the handle's preset cannot yet see is noted until that
 * scope closes, so a preset put in force for the handle meanwhile refuses
 * it then. Built with no scope, it is held only to the preset in force now.
 */
const holdOutsidePrivacy = (
	store: object,
	source: PolicySource,
): Effect.Effect<void> =>
	Effect.flatMap(Effect.serviceOption(Scope.Scope), (scope) =>
		Effect.suspend(() => {
			const ledger = ledgerOf(store);

			if (ledger.settings !== undefined || Option.isNone(scope)) {
				refuseOutsidePrivacy(store, source);

				return Effect.void;
			}

			ledger.outside.add(source);

			return Scope.addFinalizer(
				scope.value,
				Effect.sync(() => {
					ledger.outside.delete(source);
				}),
			);
		}),
	);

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
	const frameworkPolicy: Policy = { ...policy, rules: [] };
	const overrides = new Map<string, PresetSetting>();
	const sources = new Map<string, PrivacySource>();
	const checkedSources = new Map<string, PolicySource>();

	const entryOf = (setting: PresetSettingName, category?: string) =>
		(category === undefined
			? undefined
			: preset.settings.find(
					(entry) => entry.setting === setting && entry.category === category,
				)) ??
		preset.settings.find(
			(entry) => entry.setting === setting && entry.category === undefined,
		);

	/** The clauses of a setting over the categories given, joined. */
	const clausesOf = (
		settings: ReadonlyArray<PresetSettingName>,
		categories: ReadonlyArray<string>,
	): string | undefined => {
		const found = new Set<string>();

		for (const category of categories.length === 0 ? [undefined] : categories) {
			for (const setting of settings) {
				const clause = entryOf(setting, category)?.clause;

				if (clause !== undefined) {
					found.add(clause);
					break;
				}
			}
		}

		return found.size === 0 ? undefined : [...found].join("; ");
	};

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

	const finding = (
		rule: string,
		source: string,
		field: SourceField,
		clause: string | undefined,
		detail: string,
	): PolicyFinding => ({
		rule,
		source,
		schema: field.schema,
		event: field.event,
		path: field.path,
		category: field.category,
		...(clause === undefined ? {} : { clause }),
		message: `${whereOf(source, field)} is declared ${field.category}, ${detail} (${rule}), under ${preset.name}${clause === undefined ? "" : `: ${clause}`}`,
	});

	/**
	 * The first protection every declared field accepts, in the preset's
	 * order, that the layer can apply; nothing where none can be, and the
	 * check then names each field.
	 */
	const protectionFor = (
		fields: ReadonlyArray<SourceField>,
	):
		| { readonly name: string; readonly protect: Protection<never> }
		| undefined => {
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

		for (const name of accepted ?? []) {
			const protect = protections.apply(name);

			if (protect !== undefined) return { name, protect };
		}

		return undefined;
	};

	/**
	 * The retention in force for each declared category: the place's own
	 * where it states one, else the preset's rule for the category or for
	 * every declared one. A source that declares nothing keeps what it
	 * states. A rule of the place's own that differs from the preset's is
	 * a finding: the preset does not let a place change it.
	 */
	const retentionFor = (
		config: PrivacyPlaceConfig,
		fields: ReadonlyArray<SourceField>,
	): {
		readonly retention: SourceRetention | undefined;
		readonly findings: ReadonlyArray<PolicyFinding>;
	} => {
		const stated = config.retention;

		if (fields.length === 0) return { retention: stated, findings: [] };

		const categories = [...new Set(fields.map((field) => field.category))];

		const ownOf = (category: string) =>
			stated === undefined ? undefined : resolveRetentionRule(stated, category);

		const findings: Array<PolicyFinding> = [];

		for (const category of categories) {
			const given = ownOf(category);
			const entry = entryOf("retention.rule", category);

			if (given === undefined || entry === undefined) continue;

			if (isAsStrict("retention.rule", entry.value, given)) continue;

			const field = fields.find((each) => each.category === category)!;

			findings.push(
				finding(
					"retention.rule",
					config.aggregateType,
					field,
					entry.clause,
					`and ${config.aggregateType} states the retention rule ${JSON.stringify(given)} where ${preset.name} sets ${JSON.stringify(entry.value)}, which a place may not change`,
				),
			);
		}

		if (stated !== undefined && !isScopedSourceRetention(stated)) {
			return { retention: stated, findings };
		}

		const general = entryOf("retention.rule")?.value as
			| RetentionRule
			| undefined;

		const byCategory: Record<string, RetentionRule> = {};

		for (const category of categories) {
			const rule =
				ownOf(category) ??
				(entryOf("retention.rule", category)?.value as
					| RetentionRule
					| undefined);

			if (rule !== undefined) byCategory[category] = rule;
		}

		const specific = categories.some(
			(category) =>
				ownOf(category) !== undefined ||
				preset.settings.some(
					(entry) =>
						entry.setting === "retention.rule" && entry.category === category,
				),
		);

		const fallback = stated?.default ?? general;

		if (!specific) return { retention: fallback, findings };

		return {
			retention: {
				...(fallback === undefined ? {} : { default: fallback }),
				byCategory: { ...stated?.byCategory, ...byCategory },
			},
			findings,
		};
	};

	const protectionName = (config: PrivacyPlaceConfig): string => {
		if (isUnprotected(config.protect)) return "none";

		const wired = (config.protect ?? config.payload) as
			| { readonly name?: unknown }
			| undefined;

		return typeof wired?.name === "string" ? wired.name : "unnamed";
	};

	const record = (entry: PresetSetting) => {
		overrides.set(
			`${entry.setting}\u0000${entry.category ?? ""}\u0000${entry.place ?? ""}`,
			Object.freeze(entry),
		);
	};

	const bindFace = (
		protect: Protection<never>,
		config: PrivacyPlaceConfig,
		face: PrivacyFace,
	): Effect.Effect<unknown> => {
		const bound = protect.bind({
			aggregateType: config.aggregateType,
			events: config.events,
			subject: config.subject,
			snapshots: config.snapshots?.codec,
		}) as unknown as Record<string, Effect.Effect<unknown> | undefined>;

		const effect = bound[face];

		if (effect === undefined) {
			return Effect.die(
				new Error(
					`${config.aggregateType} takes its protection from the preset in force, which has no ${face === "syncTransform" ? "synchronous" : face === "batchTransform" ? "batch" : "asynchronous"} face for this store`,
				),
			);
		}

		return effect;
	};

	const settings: PrivacySettings = {
		preset,
		place: (config, at) =>
			Effect.suspend(() => {
				const own = isUnprotected(config.protect)
					? { ...config, protect: undefined }
					: config;

				const statesProtect =
					config.protect !== undefined || config.payload !== undefined;

				const fields = fieldsOf(config);
				const chosen = statesProtect ? undefined : protectionFor(fields);
				const { retention, findings: changed } = retentionFor(config, fields);

				const source: PrivacySource = {
					...(own as unknown as PolicySource),
					...(retention === undefined ? {} : { retention }),
					...(statesProtect
						? {}
						: { protect: chosen?.protect, payload: undefined }),
				};

				// The framework's checks, over the name of what protects the source.
				const checked: PolicySource = statesProtect
					? { ...source, protect: config.protect }
					: {
							...source,
							protect:
								chosen === undefined ? undefined : namedOnly(chosen.name),
						};

				const findings = [
					...changed,
					...policyFindings(frameworkPolicy, { sources: [checked] })
						.filter(
							(each) =>
								placeRules.has(each.rule) ||
								(each.rule === "retention" &&
									each.category !== undefined &&
									resolveRetentionRule(retention, each.category) !== undefined),
						)
						.map(withClause),
				];

				if (findings.length > 0) {
					return Effect.die(new PolicyViolation(findings));
				}

				const lacking =
					chosen === undefined
						? undefined
						: protections.lacks?.(chosen.name, at.face);

				if (lacking !== undefined) {
					const clause = clausesOf(
						["protection"],
						[...new Set(fields.map((field) => field.category))],
					);

					return Effect.die(
						new PolicyViolation([
							{
								rule: "protection",
								source: config.aggregateType,
								schema: "events",
								event: "",
								path: "",
								...(clause === undefined ? {} : { clause }),
								message: `${config.aggregateType} takes ${chosen!.name} from ${preset.name}, and layerPrivacy was not given ${lacking}: provide it under layerPrivacy (protection), under ${preset.name}${clause === undefined ? "" : `: ${clause}`}`,
							},
						]),
					);
				}

				const payload =
					chosen === undefined
						? Effect.succeed(undefined)
						: bindFace(chosen.protect, config, at.face);

				return Effect.flatMap(payload, (bound) =>
					Effect.suspend(() => {
						// The preset's own rules see every source in force, this one
						// with them: a rule over the whole application answers here.
						// Each is read by the name of what protects it, as the check is.
						const assembled = [
							...[...checkedSources.values()].filter(
								(each) => each.aggregateType !== source.aggregateType,
							),
							checked,
						];

						const ruled = policyRuleFindings(policy, { sources: assembled });
						const outside = claimPrivacyStores(settings, [at.store]);
						const refused = [...ruled, ...outside];

						if (refused.length > 0) {
							return Effect.die(new PolicyViolation(refused));
						}

						const categories = [
							...new Set(fields.map((field) => field.category)),
						];

						sources.delete(source.aggregateType);
						sources.set(source.aggregateType, source);
						checkedSources.delete(source.aggregateType);
						checkedSources.set(source.aggregateType, checked);

						if (statesProtect) {
							const clause = clausesOf(["protection"], categories);

							record({
								setting: "protection",
								value: protectionName(config),
								preset: preset.name,
								from: "override",
								place: config.aggregateType,
								...(clause === undefined ? {} : { clause }),
							});
						}

						if (config.retention !== undefined && fields.length > 0) {
							const clause = clausesOf(
								["retention.rule", "retention.minimum", "retention.required"],
								categories,
							);

							record({
								setting: "retention.rule",
								value: config.retention,
								preset: preset.name,
								from: "override",
								place: config.aggregateType,
								...(clause === undefined ? {} : { clause }),
							});
						}

						return Effect.succeed({
							config: {
								...own,
								...(retention === undefined ? {} : { retention }),
							} as PrivacyPlaceConfig,
							protect: chosen?.protect,
							payload: bound,
						});
					}),
				);
			}),
		outside: (source) =>
			fieldsOf(source as PrivacyPlaceConfig).map((field) =>
				finding(
					"outside-preset",
					source.aggregateType,
					field,
					clausesOf(["protection", "forbidden"], [field.category]),
					`and ${source.aggregateType} is built outside layerPrivacy on a database ${preset.name} is in force for, so the preset neither protects nor holds it`,
				),
			),
		override: (given) => {
			const clause = entryOf(given.setting, given.category)?.clause;
			const path =
				given.path ??
				(given.category === undefined
					? given.setting
					: `${given.setting}[${given.category}]`);

			const refuse = (detail: string): ReadonlyArray<PolicyFinding> => [
				{
					rule: given.setting,
					source: given.place,
					schema: given.schema ?? "events",
					event: "",
					path,
					...(given.category === undefined ? {} : { category: given.category }),
					...(clause === undefined ? {} : { clause }),
					message: `${given.place} sets ${given.setting}${given.category === undefined ? "" : ` for ${given.category}`} to ${JSON.stringify(given.value)}, ${detail}, under ${preset.name}${clause === undefined ? "" : `: ${clause}`}`,
				},
			];

			try {
				presetSettingValue(given.setting, given.value);
			} catch (error) {
				return refuse(
					`which is no value of the setting (${(error as Error).message})`,
				);
			}

			const entry = entryOf(given.setting, given.category);

			const recorded: PresetSetting = {
				setting: given.setting,
				...(given.category === undefined ? {} : { category: given.category }),
				value: given.value,
				preset: preset.name,
				from: "override",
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

			return refuse(
				`where ${preset.name} sets ${JSON.stringify(entry.value)}, ${
					weakenable.has(given.setting)
						? "which weakens it without a reason on record"
						: "which weakens it, and the preset's setting may not be weakened"
				}`,
			);
		},
		sources: () => [...sources.values()],
		describe: () => [...preset.settings, ...overrides.values()],
	};

	return settings;
};

/**
 * Read the preset in force, if any, for a place being built: what it
 * protects with and keeps for, where the place states nothing of its own.
 * The place is held to the preset, and recorded once it passes; a place
 * that breaks it dies with `PolicyViolation`, every finding naming the
 * source, the path and the clause, so the layers that build it fail at
 * start. With no preset the config comes back as given, less an
 * `unprotected()` — unless a preset is in force for the database it is
 * built on, which refuses a source built outside it.
 */
export const underPrivacy = <C extends PrivacyPlaceConfig>(
	config: C,
	at: PrivacyPlaceAt,
): Effect.Effect<PrivacyPlacement<C>> =>
	Effect.flatMap(Effect.serviceOption(PrivacySettings), (option) => {
		if (Option.isSome(option)) {
			return option.value.place(config, at) as Effect.Effect<
				PrivacyPlacement<C>
			>;
		}

		return Effect.as(
			holdOutsidePrivacy(at.store, config as unknown as PolicySource),
			{
				config: isUnprotected(config.protect)
					? { ...config, protect: undefined }
					: config,
				protect: undefined,
				payload: undefined,
			},
		);
	});
