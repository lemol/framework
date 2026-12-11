import { Context, Effect, Option, type Schema, Scope } from "effect";
import {
	type AggregateIdFormatter,
	type AggregateIdMode,
	aggregateIdFormatterOf,
	type FailureText,
	makeAggregateIdFormatter,
} from "./observability";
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
import {
	type Projection,
	type ProjectionFace,
	type ProjectionSource,
	projectionSourceDeclared,
} from "./projection";
import { isUnprotected, type Protection } from "./protection";
import {
	isScopedSourceRetention,
	resolveRetentionRule,
	type RetentionDuration,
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

/** What a place is: a source a repository builds, or a consumer of sources. */
export type PrivacyPlaceKind = "source" | "consumer";

/** A source as a consumer names it: its events where it has them. */
export interface PrivacyConsumerSource {
	readonly aggregateType: string;
	readonly events?: Schema.Top | undefined;
	readonly subject?: PersonalSubject | undefined;
	/**
	 * Whether it declares personal fields, for a source given without its
	 * events. A source given by its aggregate type alone, that no repository
	 * under the preset has built, is held as declared: a consumer on a node
	 * of its own still keeps values out.
	 */
	readonly personal?: boolean | undefined;
}

/** What a consumer is, for the start check and `describePrivacy`. */
export type PrivacyConsumerKind =
	| "projection"
	| "subscription"
	| "queue"
	| "outbox"
	| "process-manager";

/** A consumer built under a preset, and the sources it reads. */
export interface PrivacyConsumer {
	/** Its name: the projection's, the subscription's or the queue's. */
	readonly place: string;
	readonly kind: PrivacyConsumerKind;
	/**
	 * The sources it reads. Left out, or empty, it reads every source in the
	 * log, and is held as a consumer of declared ones.
	 */
	readonly sources?: ReadonlyArray<PrivacyConsumerSource> | undefined;
	/** A projection's `forget` hook, or `"nothing to do"`. */
	readonly forget?: unknown;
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
	/**
	 * How the place writes its aggregate ids in spans and logs: the store's
	 * way, or, for a source with declared fields under a preset that asks
	 * for more, the preset's. A mode the store's options state is held to
	 * the preset as an override, with its reason.
	 */
	readonly aggregateIds: AggregateIdFormatter;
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
	/**
	 * Register a consumer built under the preset, for the start check: a
	 * projection over a declared source with no `forget` hook, where the
	 * preset requires one, is a finding naming the projection, the source
	 * and the clause. The consumer is recorded only when it passes, by
	 * itself: two consumers at one place — a turnover, or two tables of one
	 * name — are each in force until each is released.
	 */
	readonly consumer: (
		consumer: PrivacyConsumer,
	) => ReadonlyArray<PolicyFinding>;
	/**
	 * Take a consumer out of force — its scope closed — with the overrides
	 * it recorded. Another consumer at the same place keeps its own.
	 */
	readonly release: (consumer: PrivacyConsumer) => void;
	/** The consumers registered under the preset and in force. */
	readonly consumers: () => ReadonlyArray<PrivacyConsumer>;
	/**
	 * The categories `sources` declare: those of the fields their events
	 * declare; for a source given by its aggregate type alone, those of the
	 * source built under the preset with that type, or every one (`"*"`)
	 * when there is none; every one for no sources at all. Read once per
	 * events schema.
	 */
	readonly categoriesOf: (
		sources: ReadonlyArray<PrivacyConsumerSource> | undefined,
	) => ReadonlyArray<string>;
	/**
	 * How many times the sources built under the preset have changed: a
	 * consumer that answered from them answers again once it moves, since a
	 * source it knows by name alone may declare more than it did.
	 */
	readonly revision: () => number;
	/**
	 * Hold the settings given at one place, all at once, to the preset: each
	 * is judged as `override` judges it, and only when every one passes do
	 * they replace what was recorded at the place for `settings`. One that
	 * fails records nothing, and the findings say why; an empty list clears
	 * the place, so a consumer started again with the preset's defaults
	 * lists none. Places are kept by kind: a consumer's never clears a
	 * source's of the same name. Given an `owner`, the place's entries are
	 * that owner's alone: a consumer replaces and clears only what it
	 * recorded, and another at the same place keeps its own.
	 */
	readonly replace: (
		place: string,
		settings: ReadonlyArray<PresetSettingName>,
		overrides: ReadonlyArray<PrivacyOverride>,
		kind?: PrivacyPlaceKind | undefined,
		owner?: object | undefined,
	) => ReadonlyArray<PolicyFinding>;
	/**
	 * The protection a consumer reads `source` through when the source
	 * states none: the one the preset gives its repository, bound for the
	 * consumer's face. That is a reader of every form the preset accepts
	 * for the source and the layer knows (`PrivacyProtections.read`), so a
	 * consumer built before its repository, or on a node of its own, reads
	 * what was written whichever form the repository chose. Nothing where
	 * the source declares nothing the preset protects. A form the layer
	 * cannot open on the consumer's face — `encrypted` on SQLite's
	 * synchronous face with no `SyncSubjectKeys` — is left to the read: a
	 * value stored in it fails there, naming what to provide. Dies with
	 * `PolicyViolation` where the layer can open no form the preset accepts
	 * on that face, or the source's repository under the preset, built
	 * first, states or takes a form the reader cannot open.
	 */
	readonly readerProtection: (
		source: PrivacyConsumerSource & { readonly events: Schema.Top },
		face: PrivacyFace,
	) => Effect.Effect<Protection<never> | undefined>;
	/** The settings in force: the preset's, then each accepted override at its place. */
	readonly describe: () => ReadonlyArray<PresetSetting>;
	/**
	 * Whether `forget` overwrites the subject's stored values when it is not
	 * told: the preset's `forget.scrub`, `false` where it states none. With
	 * no preset `forget` scrubs only when asked.
	 */
	readonly scrubDefault: () => boolean;
	/** Whether a read of protected values needs a declared reader. */
	readonly accessRequire: () => boolean;
	/** Purposes that are emergency access, always recorded. */
	readonly emergencyPurposes: () => ReadonlyArray<string>;
	/** How long recorded reads are kept, where the preset says. */
	readonly readsKeep: () => RetentionDuration | undefined;
	/** Whether every dispatch must name its actor. */
	readonly requiresActor: () => boolean;
	/** Whether the log is sealed. */
	readonly requiresSealed: () => boolean;
	/** Whether a correction is a new event, never an overwrite. */
	readonly correctionNewEvent: () => boolean;
	/**
	 * Whether any declared category must have its reads recorded: an access
	 * log is then in force for the databases the preset claims.
	 */
	readonly requiresAccessLog: () => boolean;
	/**
	 * Marks the database handle as sealed, or as holding the access record:
	 * a sealer, or an access log, calls it when it is built. The mark lasts
	 * as long as the handle.
	 */
	readonly markSealed: (store: object) => void;
	readonly markAccess: (store: object) => void;
	/**
	 * What the databases the preset claims still lack for its sealed log and
	 * its recorded reads: one finding per unsealed database, and one where
	 * no access log holds its records. Empty where nothing is required, or
	 * all of it is there. The start check fails with them.
	 */
	readonly sealedFindings: () => ReadonlyArray<PolicyFinding>;
	/**
	 * Fails with `PolicyViolation` where `sealedFindings` is not empty, so
	 * the layers that hold the application to the preset fail at start when
	 * its sealed log, or its recorded reads, have nowhere to go.
	 */
	readonly checkSealed: () => Effect.Effect<void>;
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
	 * What a consumer reads a source through, given every protection the
	 * preset accepts for it: one that opens each of them it knows, telling
	 * the stored forms apart by what each value says it is, so a consumer
	 * reads what was written whichever of them the source's repository
	 * chose, and whenever, or wherever, that repository is built. `opens`
	 * names the ones it knows. A form in `unavailable` — by its name, what
	 * the layer lacks to open it on the consumer's face — is not bound: a
	 * value stored in it fails the read, naming that. Without it a consumer
	 * reads through `apply`'s.
	 */
	readonly read?:
		| ((
				names: ReadonlyArray<string>,
				unavailable?: ReadonlyMap<string, string> | undefined,
		  ) =>
				| {
						readonly protect: Protection<never>;
						readonly opens: ReadonlyArray<string>;
				  }
				| undefined)
		| undefined;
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

/**
 * The database handles a sealer, or an access log, holds: a seal, or a
 * record, for the log on that handle. A handle is sealed, or recorded, from
 * when its sealer or log is built, for as long as the handle lives, whatever
 * layer built first. The start check reads them for the handles a preset
 * claims.
 */
const sealedHandles = new WeakSet<object>();

const accessHandles = new WeakSet<object>();

/**
 * The handles a source was built on: the event stores a preset holds. The
 * start check for a sealed log, and for recorded reads, reads only these
 * among the handles a preset claims — `layerPrivacy` claims every service
 * it is built with, and only a handle a source was built on holds a log.
 */
const eventStores = new WeakSet<object>();

/** The aggregate types built on each handle, for findings that name them. */
const eventSourceNames = new WeakMap<object, Set<string>>();

/**
 * Marks the database handle as sealed: its sealer calls it when it is built,
 * on the handle it seals. The mark lasts as long as the handle.
 */
export const markLogSealed = (store: object): void => {
	sealedHandles.add(store);
};

/**
 * Marks the database handle as holding the access record: its access log
 * calls it when it is built, on the handle it writes. The mark lasts as long
 * as the handle.
 */
export const markAccessLog = (store: object): void => {
	accessHandles.add(store);
};

/**
 * The error a dispatch without an actor fails with where the preset in
 * force requires one: every dispatch names its actor (HIPAA 45 CFR
 * 164.312(b)). One copy, so the synchronous, batch and Postgres buses and
 * the queue's enqueue refuse alike.
 */
export const dispatchWithoutActorMessage = (preset: Preset): string => {
	const entry = preset.settings.find(
		(item) => item.setting === "dispatch.actor",
	);

	return `A dispatch without an actor is refused, where ${preset.name} requires one${entry?.clause === undefined ? "" : `: ${entry.clause}`}: name who dispatches (dispatch.actor)`;
};

/**
 * The message a `correct` fails with where the preset in force requires a
 * new event instead: `correct` replaces kept-apart values in place. One
 * copy, so the SQLite and Postgres erasures refuse alike.
 */
export const correctionNewEventMessage = (preset: Preset): string => {
	const entry = preset.settings.find((item) => item.setting === "correction");

	return `correct replaces kept-apart values in place, where ${preset.name} requires a new event${entry?.clause === undefined ? "" : `: ${entry.clause}`}: dispatch a correcting event instead`;
};

/**
 * Whether `forget` overwrites the subject's stored values for `asked`: the
 * preset's `forget.scrub` when `asked` says nothing, forced on where the
 * preset scrubs. A per-call `scrub: false` under a scrubbing preset is not
 * a quiet opt-out: the preset holds, so the scrub still runs.
 */
export const scrubWanted = (
	asked: boolean | undefined,
	scrubDefault: boolean,
): boolean => (scrubDefault ? true : (asked ?? false));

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
	/** Each consumer in force, by itself: two may share a place. */
	const consumers = new Set<PrivacyConsumer>();
	/** Moves each time a source is built under the preset. */
	let revision = 0;
	/** The sources whose repository states a protection of its own, by its name. */
	const ownProtected = new Map<string, string>();

	const categoriesOf = (
		given: ReadonlyArray<PrivacyConsumerSource> | undefined,
	): ReadonlyArray<string> => {
		// A consumer of every source reads declared ones among them.
		if (given === undefined || given.length === 0) return ["*"];

		const found = new Set<string>();

		for (const source of given) {
			const built = sources.get(source.aggregateType);
			const events = source.events ?? built?.events;

			if (events === undefined) {
				// Unknown here — a repository on another node, or none built
				// yet: held as declared, in every category, unless it says not.
				if (source.personal !== false) found.add("*");

				continue;
			}

			for (const category of schemaCategories(
				events,
				source.events === undefined ? built?.subject : source.subject,
			)) {
				found.add(category);
			}
		}

		return [...found];
	};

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
		for (const name of acceptedFor(fields) ?? []) {
			const protect = protections.apply(name);

			if (protect !== undefined) return { name, protect };
		}

		return undefined;
	};

	/** Every protection the declared fields all accept, in the preset's order. */
	const acceptedFor = (
		fields: ReadonlyArray<SourceField>,
	): ReadonlyArray<string> | undefined => {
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

		return accepted;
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

	/** A number for each owner of overrides: a consumer, by itself. */
	const ownerIds = new WeakMap<object, number>();
	let owned = 0;

	const ownerOf = (owner: object | undefined): string => {
		if (owner === undefined) return "";

		let id = ownerIds.get(owner);

		if (id === undefined) {
			owned += 1;
			id = owned;
			ownerIds.set(owner, id);
		}

		return String(id);
	};

	// Each override is kept under the kind of its place, so a consumer
	// named like an aggregate type clears only its own, and under its owner,
	// so two consumers at one place each keep theirs.
	const keyOf = (
		entry: PresetSetting,
		kind: PrivacyPlaceKind,
		owner: object | undefined,
	) =>
		`${kind}\u0000${ownerOf(owner)}\u0000${entry.setting}\u0000${entry.category ?? ""}\u0000${entry.place ?? ""}`;

	const record = (
		entry: PresetSetting,
		kind: PrivacyPlaceKind = "source",
		owner?: object | undefined,
	) => {
		overrides.set(keyOf(entry, kind, owner), Object.freeze(entry));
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

	/** Whether a setting given at one place holds to the preset; nothing recorded. */
	const judge = (
		given: PrivacyOverride,
	): {
		readonly findings: ReadonlyArray<PolicyFinding>;
		readonly recorded: PresetSetting;
	} => {
		const clause = entryOf(given.setting, given.category)?.clause;
		const path =
			given.path ??
			(given.category === undefined
				? given.setting
				: `${given.setting}[${given.category}]`);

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

		const refuse = (detail: string) => ({
			recorded,
			findings: [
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
			],
		});

		try {
			presetSettingValue(given.setting, given.value);
		} catch (error) {
			return refuse(
				`which is no value of the setting (${(error as Error).message})`,
			);
		}

		const entry = entryOf(given.setting, given.category);

		if (
			entry === undefined ||
			isAsStrict(given.setting, entry.value, given.value)
		) {
			return { recorded, findings: [] };
		}

		const hasReason =
			typeof given.reason === "string" && given.reason.trim() !== "";

		if (weakenable.has(given.setting) && hasReason) {
			return { recorded, findings: [] };
		}

		return refuse(
			`where ${preset.name} sets ${JSON.stringify(entry.value)}, ${
				weakenable.has(given.setting)
					? "which weakens it without a reason on record"
					: "which weakens it, and the preset's setting may not be weakened"
			}`,
		);
	};

	const replace = (
		place: string,
		names: ReadonlyArray<PresetSettingName>,
		given: ReadonlyArray<PrivacyOverride>,
		kind: PrivacyPlaceKind = "source",
		owner?: object | undefined,
	): ReadonlyArray<PolicyFinding> => {
		const judged = given.map(judge);
		const findings = judged.flatMap((each) => each.findings);

		if (findings.length > 0) return findings;

		const prefix = `${kind}\u0000${ownerOf(owner)}\u0000`;

		for (const [key, entry] of overrides) {
			if (
				key.startsWith(prefix) &&
				entry.place === place &&
				names.includes(entry.setting)
			) {
				overrides.delete(key);
			}
		}

		for (const each of judged) record(each.recorded, kind, owner);

		return [];
	};

	const settings: PrivacySettings = {
		preset,
		place: (config, at) =>
			Effect.suspend(() => {
				eventStores.add(at.store);

				let claimed = eventSourceNames.get(at.store);

				if (claimed === undefined) {
					claimed = new Set();
					eventSourceNames.set(at.store, claimed);
				}

				claimed.add(config.aggregateType);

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

				// Aggregate ids in the place's spans: the store's, held to the
				// preset where they are stated, else the preset's where stricter.
				const spans = spanSettings(
					settings,
					config.aggregateType,
					"events",
					[...new Set(fields.map((field) => field.category))],
					aggregateIdFormatterOf(at.store),
				);

				const findings = [
					...changed,
					...spans.overrides.flatMap((each) => judge(each).findings),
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
						revision += 1;
						checkedSources.delete(source.aggregateType);
						checkedSources.set(source.aggregateType, checked);
						replace(
							config.aggregateType,
							["spans.aggregate-id"],
							spans.overrides,
						);

						if (statesProtect && !isUnprotected(config.protect)) {
							ownProtected.set(source.aggregateType, protectionName(config));
						} else {
							ownProtected.delete(source.aggregateType);
						}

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
							aggregateIds: spans.aggregateIds,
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
			const judged = judge(given);

			if (judged.findings.length === 0) record(judged.recorded);

			return judged.findings;
		},
		sources: () => [...sources.values()],
		consumer: (given) => {
			const hook = entryOf("forget.hook");
			const findings: Array<PolicyFinding> = [];

			if (
				given.kind === "projection" &&
				given.forget === undefined &&
				hook !== undefined &&
				hook.value === "required"
			) {
				const declared = (given.sources ?? []).filter(
					(source) => categoriesOf([source]).length > 0,
				);

				for (const source of declared) {
					findings.push({
						rule: "forget.hook",
						source: source.aggregateType,
						schema: "projection",
						event: "",
						path: given.place,
						...(hook.clause === undefined ? {} : { clause: hook.clause }),
						message: `projection ${given.place} reads ${source.aggregateType}, which declares personal fields, and has no forget hook, which ${preset.name} requires${hook.clause === undefined ? "" : `: ${hook.clause}`}`,
					});
				}
			}

			if (findings.length === 0) consumers.add(given);

			return findings;
		},
		release: (given) => {
			if (!consumers.delete(given)) return;

			replace(given.place, consumerSettings, [], "consumer", given);
		},
		consumers: () => [...consumers],
		categoriesOf: (given) => categoriesOf(given),
		revision: () => revision,
		replace,
		readerProtection: (source, face) =>
			Effect.suspend(() => {
				let fields: ReadonlyArray<SourceField>;

				try {
					fields = fieldsOf({ ...source, events: source.events });
				} catch {
					// Its repository refuses the declaration, and so the preset.
					return Effect.succeed(undefined);
				}

				if (fields.length === 0) return Effect.succeed(undefined);

				const categories = [...new Set(fields.map((field) => field.category))];
				const clause = clausesOf(["protection"], categories);

				const refuse = (detail: string) =>
					Effect.die(
						new PolicyViolation([
							{
								rule: "protection",
								source: source.aggregateType,
								schema: "projection",
								event: "",
								path: "",
								...(clause === undefined ? {} : { clause }),
								message: `a consumer reads ${source.aggregateType} through no protection of its own, ${detail}, under ${preset.name}${clause === undefined ? "" : `: ${clause}`}`,
							},
						]),
					);

				const accepted = acceptedFor(fields) ?? [];

				// What the layer cannot open on this face, by form: left to
				// the read, unless it is all the consumer could read.
				const unavailable = new Map<string, string>();

				for (const name of accepted) {
					const lacking = protections.lacks?.(name, face);

					if (lacking !== undefined) unavailable.set(name, lacking);
				}

				const reader = protections.read?.(accepted, unavailable);
				const own = ownProtected.get(source.aggregateType);

				// A protection the reader cannot open is one the consumer
				// cannot know: it states it in its source.
				if (own !== undefined && !(reader?.opens.includes(own) ?? false)) {
					return refuse(
						`where its repository states ${own}, which the consumer cannot open: give the consumer's source the same protect`,
					);
				}

				const chosen =
					reader === undefined
						? protectionFor(fields)
						: { name: reader.opens[0]!, protect: reader.protect };

				if (chosen === undefined) return Effect.succeed(undefined);

				const lackingFor = (name: string) =>
					refuse(
						`and reads it through ${name} from ${preset.name}, which layerPrivacy was not given ${unavailable.get(name)} for: provide it under layerPrivacy`,
					);

				// The form its repository under the preset is known to write
				// is one the consumer has to open.
				const written =
					own ?? checkedSources.get(source.aggregateType)?.protect?.name;

				if (written !== undefined && unavailable.has(written)) {
					return lackingFor(written);
				}

				const forms = reader?.opens ?? [chosen.name];

				// Without a reader, or with none of its forms open here, the
				// consumer could read nothing it is given.
				const blocked =
					reader === undefined
						? forms.find((name) => unavailable.has(name))
						: forms.every((name) => unavailable.has(name))
							? forms[0]
							: undefined;

				if (blocked !== undefined) return lackingFor(blocked);

				return Effect.succeed(chosen.protect);
			}),
		describe: () => [...preset.settings, ...overrides.values()],
		scrubDefault: () => entryOf("forget.scrub")?.value === true,
		accessRequire: () => entryOf("reads.reader")?.value === "required",
		emergencyPurposes: () =>
			(entryOf("reads.emergency")?.value as
				| ReadonlyArray<string>
				| undefined) ?? [],
		readsKeep: () =>
			entryOf("reads.keep")?.value as RetentionDuration | undefined,
		requiresActor: () => entryOf("dispatch.actor")?.value === "required",
		requiresSealed: () => entryOf("log")?.value === "sealed",
		correctionNewEvent: () => entryOf("correction")?.value === "new-event",
		requiresAccessLog: () =>
			preset.settings.some(
				(entry) => entry.setting === "reads" && entry.value === "recorded",
			),
		markSealed: (store) => {
			markLogSealed(store);
		},
		markAccess: (store) => {
			markAccessLog(store);
		},
		sealedFindings: () => {
			const findings: Array<PolicyFinding> = [];
			const logEntry = entryOf("log");
			const needsSealed = logEntry?.value === "sealed";
			const needsAccess = preset.settings.some(
				(entry) => entry.setting === "reads" && entry.value === "recorded",
			);

			if (!needsSealed && !needsAccess) return [];

			for (const store of claims.get(settings) ?? []) {
				if (!eventStores.has(store)) continue;

				const names = [...(eventSourceNames.get(store) ?? [])];
				const listed = names.length === 0 ? "the log" : names.join(", ");

				const source = names[0] ?? "log";

				if (needsSealed && !sealedHandles.has(store)) {
					findings.push({
						rule: "log",
						source,
						schema: "events",
						event: "",
						path: "",
						...(logEntry?.clause === undefined
							? {}
							: { clause: logEntry.clause }),
						message: `${listed} is held to a sealed log, and no sealer seals its database, under ${preset.name}${logEntry?.clause === undefined ? "" : `: ${logEntry.clause}`}: provide a log sealer (integrity-pg / integrity-sqlite)`,
					});
				}

				if (needsAccess && !accessHandles.has(store)) {
					const clause = clausesOf(["reads"], ["*"]);

					findings.push({
						rule: "reads",
						source,
						schema: "events",
						event: "",
						path: "",
						...(clause === undefined ? {} : { clause }),
						message: `${listed} declares fields whose reads are recorded, and no access log holds its records, under ${preset.name}${clause === undefined ? "" : `: ${clause}`}: provide an access log (privacy-pg / privacy-sqlite)`,
					});
				}
			}

			return findings;
		},
		checkSealed: () =>
			Effect.suspend(() => {
				const findings = settings.sealedFindings();

				if (findings.length > 0) {
					return Effect.die(new PolicyViolation(findings));
				}

				return Effect.void;
			}),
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
				aggregateIds: aggregateIdFormatterOf(at.store),
			},
		);
	});

/** The settings a consumer gives at run time, which its place holds. */
const consumerSettings: ReadonlyArray<PresetSettingName> = [
	"failure-text",
	"spans.aggregate-id",
];

/** The categories each events schema declares, by the subject it is read with. */
const categoriesBySchema = new WeakMap<
	object,
	Map<unknown, ReadonlyArray<string>>
>();

/**
 * The categories an events schema declares, walked once per schema and
 * subject: a consumer reads them when it starts, a repository when it is
 * built. A declaration the walk refuses is still one: every category.
 */
const schemaCategories = (
	events: Schema.Top,
	subject: PersonalSubject | undefined,
): ReadonlyArray<string> => {
	let bySubject = categoriesBySchema.get(events);

	if (bySubject === undefined) {
		bySubject = new Map();
		categoriesBySchema.set(events, bySubject);
	}

	const known = bySubject.get(subject);

	if (known !== undefined) return known;

	let categories: ReadonlyArray<string>;

	try {
		categories = [
			...new Set(
				declaredPersonalFields(events, { subject }).map(
					(field) => field.category,
				),
			),
		];
	} catch {
		categories = ["*"];
	}

	bySubject.set(subject, categories);

	return categories;
};

/**
 * The preset's entries for `setting` over `categories`: each category's
 * own, else the one for every category; every entry of the setting for
 * `"*"`.
 */
const entriesFor = (
	settings: PrivacySettings,
	setting: PresetSettingName,
	categories: ReadonlyArray<string>,
): ReadonlyArray<PresetSetting> => {
	const all = settings.preset.settings.filter(
		(entry) => entry.setting === setting,
	);

	const found = new Map<string | undefined, PresetSetting>();

	for (const category of categories) {
		const entries =
			category === "*"
				? all
				: [
						all.find((entry) => entry.category === category) ??
							all.find((entry) => entry.category === undefined),
					];

		for (const entry of entries) {
			if (entry !== undefined) found.set(entry.category, entry);
		}
	}

	return [...found.values()];
};

/** One formatter per preset and mode: every place under it hashes alike. */
const presetFormatters = new WeakMap<
	PrivacySettings,
	Map<AggregateIdMode, AggregateIdFormatter>
>();

const presetFormatter = (
	settings: PrivacySettings,
	mode: AggregateIdMode,
): AggregateIdFormatter => {
	let byMode = presetFormatters.get(settings);

	if (byMode === undefined) {
		byMode = new Map();
		presetFormatters.set(settings, byMode);
	}

	let formatter = byMode.get(mode);

	if (formatter === undefined) {
		formatter = makeAggregateIdFormatter({ aggregateId: mode });
		byMode.set(mode, formatter);
	}

	return formatter;
};

const idModes: ReadonlyArray<AggregateIdMode> = ["plain", "hashed", "omit"];

/**
 * How a place over `categories` writes aggregate ids in spans. A mode the
 * store's options state is the place's own setting: it is kept, and held to
 * the preset as an override — a weaker one needs the store's
 * `aggregateIdReason`. A mode left to the default yields to the preset's
 * where that asks for more.
 */
const spanSettings = (
	settings: PrivacySettings,
	place: string,
	schema: PolicyFindingSchema,
	categories: ReadonlyArray<string>,
	store: AggregateIdFormatter,
): {
	readonly aggregateIds: AggregateIdFormatter;
	readonly overrides: ReadonlyArray<PrivacyOverride>;
} => {
	if (categories.length === 0) return { aggregateIds: store, overrides: [] };

	const entries = entriesFor(settings, "spans.aggregate-id", categories);

	if (store.stated === true) {
		return {
			aggregateIds: store,
			overrides: (entries.length === 0 ? [undefined] : entries).map(
				(entry) => ({
					setting: "spans.aggregate-id",
					...(entry?.category === undefined
						? {}
						: { category: entry.category }),
					place,
					schema,
					path: "aggregateId",
					value: store.mode,
					reason: store.reason,
				}),
			),
		};
	}

	const holds = (mode: AggregateIdMode) =>
		entries.every((entry) =>
			isAsStrict("spans.aggregate-id", entry.value, mode),
		);

	if (holds(store.mode)) return { aggregateIds: store, overrides: [] };

	const mode = idModes.find(holds) ?? "omit";

	return { aggregateIds: presetFormatter(settings, mode), overrides: [] };
};

/**
 * The failure text a consumer over `categories` runs with. Left out, the
 * preset's: `"safe"` where any entry asks for it. Given, it is held to the
 * preset as an override; `"full"`, or a formatter of the application's
 * own, which may print anything, is weaker than `"safe"`.
 */
const failureSettings = (
	settings: PrivacySettings,
	place: string,
	schema: PolicyFindingSchema,
	categories: ReadonlyArray<string>,
	given: FailureText | undefined,
	reason: string | undefined,
): {
	readonly failureText: FailureText;
	readonly overrides: ReadonlyArray<PrivacyOverride>;
} => {
	const entries = entriesFor(settings, "failure-text", categories);

	if (given === undefined) {
		return {
			failureText: entries.some((entry) => entry.value === "safe")
				? "safe"
				: "full",
			overrides: [],
		};
	}

	const value = typeof given === "function" ? "full" : given;

	return {
		failureText: given,
		overrides: (entries.length === 0 ? [undefined] : entries).map((entry) => ({
			setting: "failure-text",
			...(entry?.category === undefined ? {} : { category: entry.category }),
			place,
			schema,
			path: "failureText",
			value,
			reason,
		})),
	};
};

/** What a consumer gives at run time: its run, relay or work options. */
export interface ConsumerRunPrivacy {
	/** The failure text given at the place, if any. */
	readonly failureText?: FailureText | undefined;
	/** Why the place's failure text is weaker than the preset's. */
	readonly failureTextReason?: string | undefined;
}

/** What a consumer runs with. */
export interface ConsumerPrivacy {
	readonly failureText: FailureText;
	readonly aggregateIds: AggregateIdFormatter;
}

/**
 * A consumer as the preset in force when it was built holds it: made by
 * `consumerUnderPrivacy`, which registers it, and kept by the consumer for
 * every run, wherever the run is called from.
 */
export interface ConsumerUnderPrivacy {
	readonly place: string;
	/** The preset in force when the consumer was built; none without one. */
	readonly settings: PrivacySettings | undefined;
	/**
	 * The failure text and the span ids a run goes with, held to the preset
	 * before anything is delivered: failure text left out is the preset's;
	 * one given, and aggregate ids the store's options state, are judged as
	 * overrides at the place, all of them at once, and replace what an
	 * earlier run of this consumer recorded there; another consumer at the
	 * same place keeps its own. One the preset refuses dies with
	 * `PolicyViolation` naming the place, the path and the clause. With no
	 * preset, or for a consumer of no declared source, what the place gives
	 * (`"full"` by default) and its store's. The same options are judged
	 * once while the sources under the preset stay as they are; a source
	 * built since is read again, so a run asks before each batch it
	 * delivers and before it reports a failure.
	 */
	readonly resolve: (
		options?: ConsumerRunPrivacy | undefined,
	) => Effect.Effect<ConsumerPrivacy>;
}

/**
 * Build a consumer under the preset in force, if any: it is registered
 * for the start check — a projection over a declared source with no
 * `forget` hook, where the preset requires one, dies with
 * `PolicyViolation`, so the layers that build it fail at start — and the
 * preset is kept for its runs. Built in a scope, it is taken out of force,
 * with its overrides, when the scope closes. With no preset, nothing is
 * registered and each run goes as the place says.
 */
export const consumerUnderPrivacy = (
	consumer: PrivacyConsumer & {
		/** How the consumer's store writes aggregate ids in spans. */
		readonly aggregateIds: AggregateIdFormatter;
	},
): Effect.Effect<ConsumerUnderPrivacy> =>
	Effect.gen(function* () {
		const option = yield* Effect.serviceOption(PrivacySettings);

		if (Option.isNone(option)) {
			return {
				place: consumer.place,
				settings: undefined,
				resolve: (options) =>
					Effect.succeed({
						failureText: options?.failureText ?? "full",
						aggregateIds: consumer.aggregateIds,
					}),
			};
		}

		const settings = option.value;
		const findings = settings.consumer(consumer);

		if (findings.length > 0) {
			return yield* Effect.die(new PolicyViolation(findings));
		}

		const scope = yield* Effect.serviceOption(Scope.Scope);

		if (Option.isSome(scope)) {
			yield* Scope.addFinalizer(
				scope.value,
				Effect.sync(() => settings.release(consumer)),
			);
		}

		const schema: PolicyFindingSchema =
			consumer.kind === "projection" ? "projection" : "queue";

		let last:
			| {
					readonly failureText: FailureText | undefined;
					readonly reason: string | undefined;
					readonly revision: number;
					readonly answer: ConsumerPrivacy;
			  }
			| undefined;

		const resolve = (options?: ConsumerRunPrivacy) =>
			Effect.suspend(() => {
				const failureText = options?.failureText;
				const reason = options?.failureTextReason;
				// Read before the sources are: a source built meanwhile moves it.
				const revision = settings.revision();

				// The same options over the same sources answer alike; a source
				// built since may declare what the consumer reads by name alone.
				if (
					last !== undefined &&
					last.failureText === failureText &&
					last.reason === reason &&
					last.revision === revision &&
					settings.consumers().includes(consumer)
				) {
					return Effect.succeed(last.answer);
				}

				const categories = settings.categoriesOf(consumer.sources);

				if (categories.length === 0) {
					settings.replace(
						consumer.place,
						consumerSettings,
						[],
						"consumer",
						consumer,
					);

					const answer = {
						failureText: failureText ?? "full",
						aggregateIds: consumer.aggregateIds,
					};

					last = { failureText, reason, revision, answer };

					return Effect.succeed(answer);
				}

				const failure = failureSettings(
					settings,
					consumer.place,
					schema,
					categories,
					failureText,
					reason,
				);

				const spans = spanSettings(
					settings,
					consumer.place,
					schema,
					categories,
					consumer.aggregateIds,
				);

				const refused = settings.replace(
					consumer.place,
					consumerSettings,
					[...failure.overrides, ...spans.overrides],
					"consumer",
					consumer,
				);

				if (refused.length > 0) {
					return Effect.die(new PolicyViolation(refused));
				}

				// Registered again, if a scope released it: a run is in force.
				if (!settings.consumers().includes(consumer)) {
					settings.consumer(consumer);
				}

				const answer = {
					failureText: failure.failureText,
					aggregateIds: spans.aggregateIds,
				};

				last = { failureText, reason, revision, answer };

				return Effect.succeed(answer);
			});

		return { place: consumer.place, settings, resolve };
	});

/** The `PrivacyConsumer` view of a projection's sources. */
const consumerSources = (
	sources: ReadonlyArray<ProjectionSource<any, any, any>>,
): ReadonlyArray<PrivacyConsumerSource> =>
	sources.map((source) => {
		const declared = source[projectionSourceDeclared];

		return {
			aggregateType: source.aggregateType,
			...(declared === undefined
				? {}
				: { events: declared.events, subject: declared.subject }),
			personal: source.personal === true,
		};
	});

/**
 * Build a consumer of a projection — a projector, a process manager, a
 * bus that runs it inline — under the preset in force, if any. It is
 * registered as `consumerUnderPrivacy` registers it, and its sources that
 * state no protection of their own read through the one the preset gives
 * their repositories, bound for the consumer's face, so a handler is given
 * the values as they were written. With no preset the projection comes
 * back as it is.
 */
export const projectionUnderPrivacy = <P extends Projection<any, any, any>>(
	projection: P,
	consumer: {
		readonly place: string;
		readonly kind?: PrivacyConsumerKind | undefined;
		/** How the consumer reads: the effectful face, or SQLite's synchronous one. */
		readonly face: ProjectionFace;
		readonly aggregateIds: AggregateIdFormatter;
	},
): Effect.Effect<{
	readonly projection: P;
	readonly privacy: ConsumerUnderPrivacy;
}> =>
	Effect.gen(function* () {
		const kind = consumer.kind ?? "projection";

		const privacy = yield* consumerUnderPrivacy({
			place: consumer.place,
			kind,
			sources: consumerSources(projection.sources),
			...(kind === "projection" ? { forget: projection.forget } : {}),
			aggregateIds: consumer.aggregateIds,
		});

		const settings = privacy.settings;

		if (settings === undefined) return { projection, privacy };

		const face: PrivacyFace =
			consumer.face === "sync" ? "syncTransform" : "transform";

		const sources = yield* Effect.forEach(projection.sources, (source) => {
			const declared = source[projectionSourceDeclared];

			if (declared === undefined) return Effect.succeed(source);

			return Effect.flatMap(
				settings.readerProtection(
					{
						aggregateType: source.aggregateType,
						events: declared.events,
						subject: declared.subject,
					},
					face,
				),
				(protect) =>
					protect === undefined
						? Effect.succeed(source)
						: Effect.sync(() => declared.rebind(protect, consumer.face)),
			);
		});

		return {
			projection: { ...projection, sources } as P,
			privacy,
		};
	});

const consumersOf = new WeakMap<object, ConsumerUnderPrivacy>();

/**
 * Bind a consumer's privacy to what its maker answers — a projector, a
 * subscription, a queue — so the layer that runs it can check its run
 * options first (`checkConsumerPrivacy`). Returns `owner`.
 */
export const bindConsumerPrivacy = <A extends object>(
	owner: A,
	privacy: ConsumerUnderPrivacy,
): A => {
	consumersOf.set(owner, privacy);

	return owner;
};

/** The privacy bound to `owner` with `bindConsumerPrivacy`, if any. */
export const consumerPrivacyOf = (
	owner: object,
): ConsumerUnderPrivacy | undefined => consumersOf.get(owner);

/**
 * What a run of `owner` would be held to, checked alone: a layer that runs
 * a consumer calls it before it forks the run, so a setting the preset
 * refuses fails the layer at start and not a fiber no one awaits. The run
 * then finds it judged. Nothing for a consumer built with no preset.
 */
export const checkConsumerPrivacy = (
	owner: object,
	options?: ConsumerRunPrivacy | undefined,
): Effect.Effect<void> => {
	const privacy = consumersOf.get(owner);

	return privacy === undefined
		? Effect.void
		: Effect.asVoid(privacy.resolve(options));
};
