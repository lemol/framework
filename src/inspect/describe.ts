import {
	type CategoryRetentionRules,
	type Policy,
	type PolicySource,
	type PolicyWiring,
	type Projection,
	type RetentionRule,
	describePersonalData,
	isScopedSourceRetention,
	policyFindings,
	resolveRetentionRule,
} from "@lemol/framework/core";
import type { Schema } from "effect";
import {
	type AggregateDescription,
	CONTRACT_VERSION,
	type CommandDescription,
	type Decision,
	type Finding,
	type PersonalDataDescription,
	type ProcessDescription,
	type ProjectionDescription,
	type Reads,
	type RetentionDescription,
	type SystemDescription,
} from "./contract";
import { type InspectedModel, mergeDecisions } from "./decisions";
import { describeEvents, fieldsOf, subjectText } from "./fields";
import { frameworkLifecycles } from "./lifecycles";

/** A source as a description reads it: a repository's config will do. */
export type DescribedSource = PolicySource;

/** A read model and how it is run, which its definition does not say. */
export interface DescribedProjection {
	readonly projection: Projection<any, any, any>;
	readonly runs?: ProjectionDescription["runs"] | undefined;
}

/** What a process manager's reaction answers: a source and its event tags. */
interface ReactionSource {
	readonly aggregateType: string;
	readonly eventTypes: ReadonlyArray<string>;
}

/**
 * A process manager: its name and its reactions, as `react(...)` answers
 * them, or already as sources. `issues` names the commands it answers with;
 * a handler returns them, so nothing else can say which.
 */
export interface DescribedProcess {
	readonly name: string;
	readonly reactions: ReadonlyArray<
		ReactionSource | ((emit: any) => ReactionSource)
	>;
	readonly issues?: ReadonlyArray<string> | undefined;
}

/** One entry of a workflow registry, as far as a description reads it. */
interface DescribedWorkflow {
	readonly kind?: unknown;
	readonly commandSchema?: Schema.Top | undefined;
	readonly model?:
		| { readonly commands: Schema.Top; readonly events: Schema.Top }
		| undefined;
}

/** Everything a system declares, gathered in one place to be described. */
export interface SystemDefinition {
	readonly name: string;
	readonly sources: ReadonlyArray<DescribedSource>;
	/** The registry a command bus is given. */
	readonly workflows?: Readonly<Record<string, DescribedWorkflow>> | undefined;
	/**
	 * What a registry cannot say of a command: the aggregate type it decides
	 * over, when its model's codec is not a source's own.
	 */
	readonly commands?:
		| Readonly<Record<string, { readonly aggregate?: string | undefined }>>
		| undefined;
	/** The command tags a bus lets through a restriction. */
	readonly allowWhenRestricted?: ReadonlyArray<string> | undefined;
	readonly projections?:
		| ReadonlyArray<DescribedProjection | Projection<any, any, any>>
		| undefined;
	readonly processes?: ReadonlyArray<DescribedProcess> | undefined;
	/** By aggregate type: what the aggregate views need. */
	readonly models?: Readonly<Record<string, InspectedModel>> | undefined;
	/** System-wide retention rules, by category. */
	readonly retention?: CategoryRetentionRules | undefined;
	/** A policy to hold the wiring to; its findings join the description's own. */
	readonly policy?: Policy | undefined;
	/** The rest of the wiring a policy reads: queues, access, erasure. */
	readonly wiring?:
		| Omit<PolicyWiring, "sources" | "projections" | "retention">
		| undefined;
	/** Decisions already observed, such as `specEvidence(...).decisions()`. */
	readonly decisions?: ReadonlyArray<Decision> | undefined;
}

const protectionOf = (source: DescribedSource): string => {
	if (source.protect !== undefined) return source.protect.name ?? "unnamed";

	const payload = source.payload as
		| {
				readonly encode?: unknown;
				readonly decode?: unknown;
				readonly name?: unknown;
		  }
		| undefined;

	if (
		typeof payload?.encode !== "function" ||
		typeof payload.decode !== "function"
	) {
		return "none";
	}

	return typeof payload.name === "string" ? payload.name : "unnamed";
};

const retentionOf = (
	category: string,
	rule: RetentionRule,
): RetentionDescription => ({
	category,
	keep: rule.after,
	from: typeof rule.from === "string" ? rule.from : rule.from.event,
	then: rule.scrub === true ? `${rule.then} (scrub)` : rule.then,
	...(rule.keepAtLeast !== undefined ? { keepAtLeast: rule.keepAtLeast } : {}),
});

const sourceWideRule = (source: DescribedSource): RetentionRule | undefined => {
	if (source.retention === undefined) return undefined;

	return isScopedSourceRetention(source.retention)
		? source.retention.default
		: source.retention;
};

const describeAggregate = (
	source: DescribedSource,
	definition: SystemDefinition,
	decisions: ReadonlyArray<Decision>,
): AggregateDescription => {
	const events = describeEvents(source.events, source.subject);
	const upcasters = source.upcasters ?? {};

	const categories = [
		...new Set(
			events.flatMap((event) =>
				event.fields.flatMap((field) =>
					field.personal === undefined ? [] : [field.personal.category],
				),
			),
		),
	];

	const wide = sourceWideRule(source);

	const retention = [
		...(wide === undefined ? [] : [retentionOf("*", wide)]),
		...categories.flatMap((category) => {
			const rule = resolveRetentionRule(
				source.retention,
				category,
				definition.retention,
			);

			return rule === undefined || rule === wide
				? []
				: [retentionOf(category, rule)];
		}),
	];

	const model = definition.models?.[source.aggregateType];

	const seen = decisions
		.filter((decision) => decision.aggregate === source.aggregateType)
		.flatMap((decision) => [
			...(decision.phase !== undefined ? [decision.phase] : []),
			...(decision.outcome.kind === "events" &&
			decision.outcome.phase !== undefined
				? [decision.outcome.phase]
				: []),
		]);

	return {
		type: source.aggregateType,
		schemaVersion: source.schemaVersion,
		protection: protectionOf(source),
		...(source.subject !== undefined
			? { subject: subjectText(source.subject) }
			: {}),
		snapshots: source.snapshots !== undefined,
		events: events.map((event) => ({
			type: event.type,
			fields: event.fields,
			upcastsFrom: Object.keys(upcasters[event.type] ?? {})
				.map(Number)
				.toSorted((a, b) => a - b),
		})),
		retention,
		phases: [...new Set([...(model?.phases ?? []), ...seen])],
		hasModel: model !== undefined,
	};
};

const describeCommands = (
	definition: SystemDefinition,
): ReadonlyArray<CommandDescription> => {
	const allowed = new Set(definition.allowWhenRestricted ?? []);

	return Object.entries(definition.workflows ?? {}).map(([type, workflow]) => {
		const decision = workflow.kind === "decision";
		const schema = decision ? workflow.commandSchema : workflow.model?.commands;

		const aggregate =
			definition.commands?.[type]?.aggregate ??
			definition.sources.find(
				(source) => source.events === workflow.model?.events,
			)?.aggregateType;

		return {
			type,
			fields: schema === undefined ? [] : fieldsOf(schema.ast),
			workflow: decision ? "decision" : "aggregate",
			...(aggregate !== undefined ? { aggregate } : {}),
			allowedWhenRestricted: allowed.has(type),
		};
	});
};

const readsOf = (
	sources: ReadonlyArray<ReactionSource>,
): ReadonlyArray<Reads> => {
	const byAggregate = new Map<string, Set<string>>();

	for (const source of sources) {
		const events = byAggregate.get(source.aggregateType) ?? new Set<string>();

		for (const event of source.eventTypes) events.add(event);

		byAggregate.set(source.aggregateType, events);
	}

	return [...byAggregate].map(([aggregate, events]) => ({
		aggregate,
		events: [...events],
	}));
};

const asDescribed = (
	entry: DescribedProjection | Projection<any, any, any>,
): DescribedProjection =>
	"projection" in entry ? entry : { projection: entry };

const describeProjection = (
	entry: DescribedProjection,
): ProjectionDescription => {
	const { projection } = entry;

	return {
		name: projection.name,
		version: projection.version ?? 1,
		runs: entry.runs ?? "unknown",
		reads: readsOf(projection.sources),
		hooks: {
			forget:
				projection.forget === undefined
					? "missing"
					: projection.forget === "nothing to do"
						? "nothing to do"
						: "function",
			restrict: projection.restrict !== undefined,
			liftRestriction: projection.liftRestriction !== undefined,
			correct: projection.correct !== undefined,
			export: projection.export !== undefined,
			reset: projection.reset !== undefined,
		},
	};
};

const describeProcess = (process: DescribedProcess): ProcessDescription => ({
	name: process.name,
	reads: readsOf(
		process.reactions.map((reaction) =>
			typeof reaction === "function" ? reaction(() => undefined) : reaction,
		),
	),
	issues: [...(process.issues ?? [])],
});

const describePersonal = (
	definition: SystemDefinition,
): ReadonlyArray<PersonalDataDescription> => {
	const protections = new Map(
		definition.sources.map((source) => [
			source.aggregateType,
			protectionOf(source),
		]),
	);

	// With a policy the snapshots' own declarations are listed beside the
	// events': a snapshot holds what its events held.
	return describePersonalData(definition.sources, {
		retention: definition.retention,
		...(definition.policy !== undefined ? { policy: definition.policy } : {}),
	}).map((entry) => ({
		schema: entry.schema ?? "events",
		source: entry.source,
		event: entry.event,
		path: entry.path,
		category: entry.category,
		special: entry.special,
		subject: subjectText(entry.subject),
		protection: protections.get(entry.source) ?? "none",
		...(entry.retention !== undefined
			? { retention: retentionOf(entry.category, entry.retention) }
			: {}),
	}));
};

/** What the description itself can tell is missing, with no policy to ask. */
const ownFindings = (
	personal: ReadonlyArray<PersonalDataDescription>,
	projections: ReadonlyArray<ProjectionDescription>,
): ReadonlyArray<Finding> => {
	const findings: Array<Finding> = [];
	const declaring = new Set(personal.map((entry) => entry.source));

	for (const projection of projections) {
		if (projection.hooks.forget !== "missing") continue;

		for (const read of projection.reads) {
			if (!declaring.has(read.aggregate)) continue;

			findings.push({
				rule: "projection-without-forget",
				origin: "description",
				source: projection.name,
				event: "",
				path: "",
				message: `${projection.name} reads ${read.aggregate}, which declares personal fields, and says nothing of a forgotten subject: give it a forget, or "nothing to do"`,
			});
		}
	}

	const unretained = new Map<string, Set<string>>();
	const unprotected = new Map<string, Set<string>>();

	for (const entry of personal) {
		if (entry.retention === undefined) {
			unretained.set(
				entry.source,
				(unretained.get(entry.source) ?? new Set()).add(entry.category),
			);
		}

		if (entry.protection === "none") {
			unprotected.set(
				entry.source,
				(unprotected.get(entry.source) ?? new Set()).add(entry.category),
			);
		}
	}

	for (const [source, categories] of unretained) {
		findings.push({
			rule: "personal-data-without-retention",
			origin: "description",
			source,
			event: "",
			path: "",
			message: `${source} declares personal fields with no retention rule for: ${[...categories].toSorted().join(", ")}`,
		});
	}

	for (const [source, categories] of unprotected) {
		findings.push({
			rule: "personal-data-in-the-clear",
			origin: "description",
			source,
			event: "",
			path: "",
			message: `${source} stores declared personal fields in the clear (${[...categories].toSorted().join(", ")}): forgetting a subject cannot erase them from its events`,
		});
	}

	return findings;
};

/**
 * Describes what a system declares, as plain JSON: its aggregates and their
 * events, its commands, read models and process managers, the personal data
 * it holds and how that is protected and kept, the lifecycles the framework
 * owns, and what the description can tell is missing. Pure, with no store:
 * it reads definitions and runs nothing.
 *
 * Fails as `describePersonalData` does, with `PersonalDeclarationError` or
 * `RetentionRuleError`, where a declaration or a rule is refused.
 */
export const describeSystem = (
	definition: SystemDefinition,
): SystemDescription => {
	const commands = describeCommands(definition);

	const aggregateOf = new Map(
		commands.map((command) => [command.type, command.aggregate ?? ""]),
	);

	const initialPhase = (aggregate: string): string | undefined => {
		const model = definition.models?.[aggregate];

		return model?.phase?.(model.initial("")) ?? undefined;
	};

	// A recording tells a refusal by its command alone, and a stream's first
	// decision with no phase before it: the definitions say which aggregate
	// the command addresses and where that aggregate starts.
	const decisions = mergeDecisions(
		(definition.decisions ?? []).map((decision) => {
			const aggregate =
				decision.aggregate === ""
					? (aggregateOf.get(decision.command) ?? "")
					: decision.aggregate;

			const phase =
				decision.phase ??
				(decision.after === undefined && decision.outcome.kind === "events"
					? initialPhase(aggregate)
					: undefined);

			return {
				...decision,
				aggregate,
				...(phase !== undefined ? { phase } : {}),
			};
		}),
	);

	const described = (definition.projections ?? []).map(asDescribed);
	const projections = described.map(describeProjection);
	const personalData = describePersonal(definition);

	const policy =
		definition.policy === undefined
			? []
			: policyFindings(definition.policy, {
					...definition.wiring,
					sources: definition.sources,
					projections: described.map(({ projection }) => ({
						name: projection.name,
						sources: projection.sources,
						forget: projection.forget,
					})),
					retention: definition.retention,
				}).map((finding): Finding => ({
					rule: finding.rule,
					origin: "policy",
					source: finding.source,
					event: finding.event,
					path: finding.path,
					...(finding.category !== undefined
						? { category: finding.category }
						: {}),
					message: finding.message,
				}));

	return {
		version: CONTRACT_VERSION,
		name: definition.name,
		aggregates: definition.sources.map((source) =>
			describeAggregate(source, definition, decisions),
		),
		commands,
		projections,
		processes: (definition.processes ?? []).map(describeProcess),
		personalData,
		findings: [...ownFindings(personalData, projections), ...policy],
		lifecycles: frameworkLifecycles,
		decisions,
	};
};
