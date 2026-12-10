import {
	type CategoryRetentionRules,
	type DataError,
	type RetentionRule,
	declaredPersonalFields,
	evaluateRetention,
	isScopedSourceRetention,
	parseRetentionDuration,
	resolveRetentionRule,
	storageError,
	validateRetentionRule,
} from "@lemol/framework/core";
import { DateTime, Duration, Effect, Layer, Schedule } from "effect";
import type { ErasureSource, ForgetOptions } from "./erasure";

/**
 * The retention sweeper's plan, the same on every store: which rules each
 * source carries, which aggregates a page of the log makes due, and what a
 * run then does — forget a subject, or archive an aggregate. A store finds
 * the candidates and carries out the actions; this module decides between.
 *
 * A rule never deletes an event and never tombstones: `forget-subject`
 * destroys the subject's key through `forget`, and `archive` sets the flag
 * `archive` sets. Both leave every event in place, so a consumer behind them
 * still sees it at its position.
 *
 * @module privacy/retention
 */

/** One thing a retention run does, or would do. */
export type RetentionAction =
	| {
			readonly then: "forget-subject";
			readonly subject: string;
			/** The aggregate whose rule made the subject due. */
			readonly aggregate: readonly [string, string];
			/** When the rule fell due, as ISO. */
			readonly dueAt: string;
	  }
	| {
			readonly then: "archive";
			readonly aggregate: readonly [string, string];
			/** When the rule fell due, as ISO. */
			readonly dueAt: string;
	  };

/** What `retentionDue` is asked. */
export interface RetentionDueOptions {
	/** The instant to judge at; the clock's now when omitted. */
	readonly at?: Date | undefined;
	/** Aggregates read per page. Defaults to 100. */
	readonly batchSize?: number | undefined;
}

/** What one sweep is asked. */
export interface RetentionSweepOptions {
	/** Aggregates read, and acted on, per batch. Defaults to 100. */
	readonly batchSize?: number | undefined;
}

/**
 * The sweeper and its dry run, as every store's erasure offers them. `R` is
 * what `forget` needs: the inline projections' services.
 */
export interface RetentionSweeper<R = never> {
	/**
	 * Lists what a sweep at `at` would do, in the order it would do it,
	 * without doing any of it.
	 */
	readonly retentionDue: (
		options?: RetentionDueOptions | undefined,
	) => Effect.Effect<ReadonlyArray<RetentionAction>, DataError>;
	/**
	 * One run at the clock's now, in bounded batches: reads a page of
	 * aggregates, forgets each due subject and archives each due aggregate,
	 * then reads the next. Answers what this run changed: a subject another
	 * node forgot first, or an aggregate it archived first, is left out, so
	 * any number of instances can sweep at once and each change is told once.
	 */
	readonly sweepRetention: (
		options?: RetentionSweepOptions | undefined,
	) => Effect.Effect<ReadonlyArray<RetentionAction>, DataError, R>;
}

/** One rule of a source and the categories it governs there. */
export interface RetentionGroup {
	readonly rule: RetentionRule;
	/** The declared categories this rule governs; `"all"` for every subject. */
	readonly categories: ReadonlySet<string> | "all";
}

/** What the sweeper does with one source. */
export interface RetentionPlan {
	readonly aggregateType: string;
	readonly groups: ReadonlyArray<RetentionGroup>;
	/** The closing events any rule counts from. */
	readonly closingEvents: ReadonlyArray<string>;
	/** Whether a rule forgets subjects: candidates then need them. */
	readonly forgets: boolean;
	/** Whether a rule archives: candidates then need the archived flag. */
	readonly archives: boolean;
	/** A declared field's category, by `eventType` and path. */
	readonly categoryOf: ReadonlyMap<string, string>;
}

/** One of an aggregate's subjects not yet forgotten, as the index names them. */
export interface RetentionSubject {
	readonly subject: string;
	readonly eventType: string;
	readonly paths: ReadonlyArray<string>;
}

/** One aggregate as a store reads it for the sweeper. */
export interface RetentionCandidate {
	readonly aggregateId: string;
	readonly firstAt: Date;
	readonly lastAt: Date;
	/** The latest instant of each closing event the aggregate holds. */
	readonly closing: ReadonlyMap<string, Date>;
	/** Whether it holds an event not archived. */
	readonly live: boolean;
	readonly subjects: ReadonlyArray<RetentionSubject>;
}

/** What a store gives the sweeper: a page of candidates and two actions. */
export interface RetentionStore<R> {
	/**
	 * Up to `limit` aggregates of the plan's type after `afterId`, by id,
	 * whose first event is no later than `cutoff` and which still hold
	 * something a rule could end: a subject not forgotten, when the plan
	 * forgets, or an event not archived, when it archives.
	 */
	readonly candidates: (
		plan: RetentionPlan,
		cutoff: Date,
		afterId: string | undefined,
		limit: number,
	) => Effect.Effect<ReadonlyArray<RetentionCandidate>, DataError>;
	/** Forgets the subject; answers whether this call appended the marker. */
	readonly forget: (
		subject: string,
		options: ForgetOptions,
	) => Effect.Effect<boolean, DataError, R>;
	/** Archives the aggregate; answers whether this call flagged an event. */
	readonly archive: (
		aggregateType: string,
		aggregateId: string,
	) => Effect.Effect<boolean, DataError>;
}

/** Who the marker of a subject forgotten by rule names. */
export const retentionActor = "retention";

/** The marker's reason for a subject a source's rule made due. */
export const retentionForgetOptions = (
	aggregateType: string,
): ForgetOptions => ({
	reason: `retention rule of ${aggregateType}`,
	actor: retentionActor,
});

const DEFAULT_BATCH_SIZE = 100;

/**
 * Month and year arithmetic clamps at a month's end, so `at - after` can
 * land a few days before an anchor that is already due: the cutoff leaves
 * that much room, and each candidate is judged exactly.
 */
const cutoffSlack: Partial<DateTime.DateTime.PartsForMath> = { days: 7 };

/** A batch size, or a `RangeError` saying why it is not one. */
export const toRetentionBatchSize = (batchSize: number | undefined): number => {
	const size = batchSize ?? DEFAULT_BATCH_SIZE;

	if (!Number.isSafeInteger(size) || size < 1) {
		throw new RangeError(
			`A retention batch must be a positive whole number of aggregates, not ${size}`,
		);
	}

	return size;
};

const declaredOrNone = (source: ErasureSource) => {
	try {
		return declaredPersonalFields(source.events, { subject: source.subject });
	} catch {
		return [];
	}
};

const fieldKey = (eventType: string, path: string) =>
	JSON.stringify([eventType, path]);

/**
 * The plan of each source a rule reaches: a rule of its own, or a
 * category rule over one of its declared fields. A category's rule is the
 * one `describePersonalData` reports for it; a source's own rule, or its
 * default, also governs a source with no declared field, so an aggregate
 * with nothing personal in it can still be archived. Throws a
 * `RetentionRuleError` for a malformed rule.
 */
export const makeRetentionPlans = (
	sources: ReadonlyArray<ErasureSource>,
	categoryRules?: CategoryRetentionRules | undefined,
): ReadonlyArray<RetentionPlan> => {
	const plans: Array<RetentionPlan> = [];

	for (const source of sources) {
		const fields = declaredOrNone(source);
		const categoryOf = new Map<string, string>();

		const byRule = new Map<
			string,
			{ rule: RetentionRule; categories: Set<string> }
		>();

		for (const field of fields) {
			categoryOf.set(fieldKey(field.event, field.path), field.category);

			const rule = resolveRetentionRule(
				source.retention,
				field.category,
				categoryRules,
			);

			if (rule === undefined) continue;

			const key = JSON.stringify(rule);
			const group = byRule.get(key);

			if (group === undefined) {
				byRule.set(key, { rule, categories: new Set([field.category]) });
			} else {
				group.categories.add(field.category);
			}
		}

		const groups: Array<RetentionGroup> = [...byRule.values()];

		if (fields.length === 0 && source.retention !== undefined) {
			const own = isScopedSourceRetention(source.retention)
				? source.retention.default
				: source.retention;

			if (own !== undefined) {
				groups.push({ rule: validateRetentionRule(own), categories: "all" });
			}
		}

		if (groups.length === 0) continue;

		plans.push({
			aggregateType: source.aggregateType,
			groups,
			closingEvents: [
				...new Set(
					groups.flatMap((group) =>
						typeof group.rule.from === "object" ? [group.rule.from.event] : [],
					),
				),
			],
			forgets: groups.some((group) => group.rule.then === "forget-subject"),
			archives: groups.some((group) => group.rule.then === "archive"),
			categoryOf,
		});
	}

	return plans;
};

/**
 * The latest first event an aggregate due at `at` can have: every anchor
 * is at or after the first event, so one first written after this is due
 * under no rule of the plan.
 */
export const retentionCutoff = (plan: RetentionPlan, at: Date): Date => {
	let cutoff = 0;

	for (const group of plan.groups) {
		const shifted = DateTime.add(
			DateTime.subtract(
				DateTime.fromDateUnsafe(at),
				parseRetentionDuration(group.rule.after),
			),
			cutoffSlack,
		);

		const millis = DateTime.toEpochMillis(shifted);

		cutoff = Number.isFinite(millis) ? Math.max(cutoff, millis) : at.getTime();
	}

	return new Date(Math.min(cutoff, at.getTime()));
};

const governs = (
	plan: RetentionPlan,
	group: RetentionGroup,
	subject: RetentionSubject,
): boolean => {
	if (group.categories === "all") return true;

	const categories = group.categories;

	return subject.paths.some((path) => {
		const category = plan.categoryOf.get(fieldKey(subject.eventType, path));

		return category !== undefined && categories.has(category);
	});
};

/**
 * What one candidate makes due at `at`: each subject a due `forget-subject`
 * rule governs there, sorted and not in `seen` — which it adds them to — and
 * then the aggregate, once, when a due `archive` rule finds it live.
 */
export const dueRetentionActions = (
	plan: RetentionPlan,
	candidate: RetentionCandidate,
	at: Date,
	seen: Set<string>,
): ReadonlyArray<RetentionAction> => {
	const now = DateTime.fromDateUnsafe(at);
	const forgetting = new Map<string, string>();
	const aggregate = [plan.aggregateType, candidate.aggregateId] as const;

	const input = {
		eventAt: DateTime.fromDateUnsafe(candidate.firstAt),
		lastEventAt: DateTime.fromDateUnsafe(candidate.lastAt),
		events: [...candidate.closing].map(([type, when]) => ({
			type,
			at: DateTime.fromDateUnsafe(when),
		})),
	};

	let archiveDueAt: string | undefined;

	for (const group of plan.groups) {
		const evaluation = evaluateRetention(group.rule, input, now);

		if (evaluation === undefined || !evaluation.due) continue;

		const dueAt = DateTime.formatIso(evaluation.dueAt);

		if (group.rule.then === "archive") {
			if (candidate.live && archiveDueAt === undefined) archiveDueAt = dueAt;

			continue;
		}

		for (const subject of candidate.subjects) {
			if (forgetting.has(subject.subject)) continue;

			if (governs(plan, group, subject)) forgetting.set(subject.subject, dueAt);
		}
	}

	const actions: Array<RetentionAction> = [];

	for (const subject of [...forgetting.keys()].toSorted()) {
		if (seen.has(subject)) continue;

		seen.add(subject);
		actions.push({
			then: "forget-subject",
			subject,
			aggregate,
			dueAt: forgetting.get(subject)!,
		});
	}

	if (archiveDueAt !== undefined) {
		actions.push({ then: "archive", aggregate, dueAt: archiveDueAt });
	}

	return actions;
};

/**
 * Walks every plan in pages of `batchSize` candidates and hands each page's
 * due actions to `onPage` before the next page is read.
 */
const walk = <E, R>(
	plans: ReadonlyArray<RetentionPlan>,
	store: RetentionStore<any>,
	at: Date,
	batchSize: number,
	onPage: (
		actions: ReadonlyArray<RetentionAction>,
	) => Effect.Effect<void, E, R>,
): Effect.Effect<void, E | DataError, R> =>
	Effect.gen(function* () {
		const seen = new Set<string>();

		for (const plan of plans) {
			const cutoff = retentionCutoff(plan, at);
			let afterId: string | undefined;

			for (;;) {
				const page = yield* store.candidates(plan, cutoff, afterId, batchSize);

				const actions = page.flatMap((candidate) =>
					dueRetentionActions(plan, candidate, at, seen),
				);

				if (actions.length > 0) yield* onPage(actions);

				if (page.length < batchSize) break;

				afterId = page.at(-1)!.aggregateId;
			}
		}
	});

const planFailed = (error: unknown): DataError =>
	storageError(error instanceof Error ? error.message : String(error), error);

/**
 * The sweeper over one store's candidates and actions. Throws a
 * `RetentionRuleError` for a malformed rule, as the store's erasure does at
 * start.
 */
export const makeRetentionSweeper = <R>(
	sources: ReadonlyArray<ErasureSource>,
	categoryRules: CategoryRetentionRules | undefined,
	store: RetentionStore<R>,
): RetentionSweeper<R> => {
	const plans = makeRetentionPlans(sources, categoryRules);

	const batchOf = (batchSize: number | undefined) =>
		Effect.try({
			try: () => toRetentionBatchSize(batchSize),
			catch: planFailed,
		});

	const retentionDue: RetentionSweeper<R>["retentionDue"] = (options) =>
		Effect.gen(function* () {
			const batchSize = yield* batchOf(options?.batchSize);

			const at = options?.at ?? DateTime.toDateUtc(yield* DateTime.now);

			const due: Array<RetentionAction> = [];

			yield* walk(plans, store, at, batchSize, (actions) =>
				Effect.sync(() => {
					due.push(...actions);
				}),
			);

			return due;
		});

	const sweepRetention: RetentionSweeper<R>["sweepRetention"] = (options) =>
		Effect.gen(function* () {
			const batchSize = yield* batchOf(options?.batchSize);
			const at = DateTime.toDateUtc(yield* DateTime.now);
			const done: Array<RetentionAction> = [];

			yield* walk(plans, store, at, batchSize, (actions) =>
				Effect.gen(function* () {
					for (const action of actions) {
						const changed =
							action.then === "archive"
								? yield* store.archive(...action.aggregate)
								: yield* store.forget(
										action.subject,
										retentionForgetOptions(action.aggregate[0]),
									);

						if (changed) done.push(action);
					}
				}),
			);

			return done;
		});

	return { retentionDue, sweepRetention };
};

/** How often the sweeper layer runs, and how big its batches are. */
export interface RetentionSweeperLayerOptions extends RetentionSweepOptions {
	/**
	 * How often to sweep. Defaults to an hour; zero, negative or infinite is
	 * refused with a `RangeError`.
	 */
	readonly every?: Duration.Input | undefined;
}

/**
 * Sweeps for as long as the layer lives, now and then every `every`, beside
 * the idempotency keys' cleanup. Safe on every instance at once; a failed
 * round is logged and the next one tries again. Throws a `RangeError` for a
 * batch size that is not a positive whole number, or an `every` that is not
 * a finite, positive interval.
 */
export const layerRetentionSweeper = <R>(
	sweeper: RetentionSweeper<R>,
	options: RetentionSweeperLayerOptions = {},
): Layer.Layer<never, never, R> => {
	toRetentionBatchSize(options.batchSize);

	const interval = Duration.fromInputUnsafe(options.every ?? "1 hour");

	if (
		!Duration.isFinite(interval) ||
		Duration.isLessThanOrEqualTo(interval, Duration.zero)
	) {
		throw new RangeError(
			`A retention sweep must run every finite, positive interval, not ${Duration.format(interval)}`,
		);
	}

	return Layer.effectDiscard(
		sweeper.sweepRetention({ batchSize: options.batchSize }).pipe(
			Effect.catchCause((cause) =>
				Effect.logWarning("Failed to sweep retention", cause),
			),
			Effect.repeat(Schedule.spaced(interval)),
			Effect.interruptible,
			Effect.annotateLogs({
				module: "@lemol/framework/privacy",
				fiber: "retention sweeper",
			}),
			Effect.forkScoped,
		),
	);
};
