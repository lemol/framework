import {
	type CategoryRetentionRules,
	type DataError,
	type RetentionRule,
	type SubjectStatus,
	declaredPersonalFields,
	evaluateRetention,
	isOnHold,
	isScopedSourceRetention,
	onHold,
	parseRetentionDuration,
	resolveRetentionRule,
	storageError,
	validateRetentionRule,
} from "@lemol/framework/core";
import { DateTime, Duration, Effect, Layer, Schedule } from "effect";
import type {
	ErasureRequest,
	ErasureSource,
	ForgetOptions,
	ForgetOutcome,
	Forgotten,
} from "./erasure";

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
 * A rule's `keepAtLeast` is a duty to keep: `forget` inside it restricts the
 * subject and defers the request, and the sweeper completes the request
 * when the minimum ends. A rule that falls due for a subject still kept by
 * another aggregate's minimum waits for that one.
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
	  }
	| {
			/** An erasure request `forget` deferred, completed now its minimum ended. */
			readonly then: "forget-deferred";
			readonly subject: string;
			/** The date the request was deferred until, as ISO. */
			readonly dueAt: string;
	  };

/** A request of the ledger deferred until a date, and not yet met. */
export interface DeferredRequest {
	readonly subject: string;
	readonly until: Date;
}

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
	 * One run at the clock's now, in bounded batches: first completes each
	 * deferred request whose date has come — or moves its date, when a
	 * minimum it is under now ends later — then reads a page of aggregates,
	 * forgets each due subject and archives each due aggregate, then reads
	 * the next. Answers what this run changed: a subject another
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
	/**
	 * The aggregates of the plan's type the index finds `subject` in, with
	 * only that subject among their subjects: what its minimum is judged on.
	 */
	readonly subjectCandidates: (
		plan: RetentionPlan,
		subject: string,
	) => Effect.Effect<ReadonlyArray<RetentionCandidate>, DataError>;
	/**
	 * Up to `limit` requests deferred until no later than `at` and not yet
	 * met, by date then subject, after `after` in that order.
	 */
	readonly deferredRequests: (
		at: Date,
		after: DeferredRequest | undefined,
		limit: number,
	) => Effect.Effect<ReadonlyArray<DeferredRequest>, DataError>;
	/** Moves a deferred request's date, when a minimum now ends later. */
	readonly redefer: (
		subject: string,
		until: Date,
	) => Effect.Effect<void, DataError>;
	/**
	 * Forgets the subject, its minimum already judged; answers whether this
	 * call appended the marker.
	 */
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

/** The marker's reason for a deferred request the sweeper completes. */
export const deferredForgetOptions: ForgetOptions = {
	reason: "erasure request deferred by a retention minimum",
	actor: retentionActor,
};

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

const anchorInputOf = (candidate: RetentionCandidate) => ({
	eventAt: DateTime.fromDateUnsafe(candidate.firstAt),
	lastEventAt: DateTime.fromDateUnsafe(candidate.lastAt),
	events: [...candidate.closing].map(([type, when]) => ({
		type,
		at: DateTime.fromDateUnsafe(when),
	})),
});

/** When a subject's data may go, by every minimum it is under at `at`. */
export type RetentionKeptUntil = (
	subject: string,
	at: Date,
) => Effect.Effect<Date | undefined, DataError>;

/**
 * The latest end of a `keepAtLeast` still in force at `at` over any of the
 * subject's data: each aggregate the index finds the subject in, under each
 * rule with a minimum that governs one of the subject's fields there.
 * Undefined when no minimum holds the subject; with no rule that has one,
 * the store is not asked.
 */
export const makeRetentionKeptUntil = (
	plans: ReadonlyArray<RetentionPlan>,
	store: Pick<RetentionStore<never>, "subjectCandidates">,
): RetentionKeptUntil => {
	const minimums = plans.flatMap((plan) => {
		const groups = plan.groups.filter(
			(group) => group.rule.keepAtLeast !== undefined,
		);

		return groups.length === 0 ? [] : [{ plan, groups }];
	});

	return (subject, at) =>
		Effect.gen(function* () {
			const now = DateTime.fromDateUnsafe(at);
			let latest: DateTime.Utc | undefined;

			for (const { plan, groups } of minimums) {
				const candidates = yield* store.subjectCandidates(plan, subject);

				for (const candidate of candidates) {
					const input = anchorInputOf(candidate);

					const own = candidate.subjects.filter(
						(entry) => entry.subject === subject,
					);

					for (const group of groups) {
						if (!own.some((entry) => governs(plan, group, entry))) continue;

						const evaluation = evaluateRetention(group.rule, input, now);
						const keepUntil = evaluation?.keepUntil;

						if (
							evaluation?.withinMinimum === true &&
							keepUntil !== undefined &&
							(latest === undefined ||
								DateTime.isGreaterThan(keepUntil, latest))
						) {
							latest = keepUntil;
						}
					}
				}
			}

			return latest === undefined ? undefined : DateTime.toDateUtc(latest);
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

	const input = anchorInputOf(candidate);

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
 * What the sweeper leaves alone: a held subject is never forgotten, and a
 * held aggregate never archived, while the hold stands. Absent, the walk
 * judges every candidate on its rule alone.
 */
export interface RetentionHolds {
	readonly isSubjectHeld: (
		subject: string,
	) => Effect.Effect<boolean, DataError>;
	readonly isAggregateHeld: (
		aggregateType: string,
		aggregateId: string,
	) => Effect.Effect<boolean, DataError>;
}

/**
 * Walks the deferred requests whose date has come, then every plan, in
 * pages of `batchSize`, and hands each page's due actions to `onPage`
 * before the next page is read. A subject still under a minimum is left
 * out: a deferred request's date is moved when `moving`, which only a
 * sweep is. A held subject or aggregate is left out the same way, except
 * a held request whose minimum moved still moves: the date stays true
 * while the hold stands, so the release completes it on time.
 */
const walk = <E, R>(
	plans: ReadonlyArray<RetentionPlan>,
	store: RetentionStore<any>,
	keptUntil: RetentionKeptUntil,
	at: Date,
	batchSize: number,
	moving: boolean,
	onPage: (
		actions: ReadonlyArray<RetentionAction>,
	) => Effect.Effect<void, E, R>,
	held?: RetentionHolds | undefined,
): Effect.Effect<void, E | DataError, R> =>
	Effect.gen(function* () {
		const seen = new Set<string>();
		let afterRequest: DeferredRequest | undefined;

		for (;;) {
			const page = yield* store.deferredRequests(at, afterRequest, batchSize);
			const actions: Array<RetentionAction> = [];

			for (const request of page) {
				if (seen.has(request.subject)) continue;

				const kept = yield* keptUntil(request.subject, at);

				if (kept !== undefined) {
					if (moving) yield* store.redefer(request.subject, kept);

					continue;
				}

				if (
					held !== undefined &&
					(yield* held.isSubjectHeld(request.subject))
				) {
					seen.add(request.subject);

					continue;
				}

				seen.add(request.subject);
				actions.push({
					then: "forget-deferred",
					subject: request.subject,
					dueAt: request.until.toISOString(),
				});
			}

			if (actions.length > 0) yield* onPage(actions);

			if (page.length < batchSize) break;

			afterRequest = page.at(-1)!;
		}

		for (const plan of plans) {
			const cutoff = retentionCutoff(plan, at);
			let afterId: string | undefined;

			for (;;) {
				const page = yield* store.candidates(plan, cutoff, afterId, batchSize);
				const actions: Array<RetentionAction> = [];

				for (const candidate of page) {
					for (const action of dueRetentionActions(plan, candidate, at, seen)) {
						if (
							action.then === "forget-subject" &&
							(yield* keptUntil(action.subject, at)) !== undefined
						) {
							continue;
						}

						if (held !== undefined) {
							if (
								action.then === "archive" &&
								(yield* held.isAggregateHeld(...action.aggregate))
							) {
								continue;
							}

							if (
								action.then !== "archive" &&
								(yield* held.isSubjectHeld(action.subject))
							) {
								seen.add(action.subject);

								continue;
							}
						}

						actions.push(action);
					}
				}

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
	held?: RetentionHolds | undefined,
): RetentionSweeper<R> => {
	const plans = makeRetentionPlans(sources, categoryRules);
	const keptUntil = makeRetentionKeptUntil(plans, store);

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

			yield* walk(
				plans,
				store,
				keptUntil,
				at,
				batchSize,
				false,
				(actions) =>
					Effect.sync(() => {
						due.push(...actions);
					}),
				held,
			);

			return due;
		});

	const sweepRetention: RetentionSweeper<R>["sweepRetention"] = (options) =>
		Effect.gen(function* () {
			const batchSize = yield* batchOf(options?.batchSize);
			const at = DateTime.toDateUtc(yield* DateTime.now);
			const done: Array<RetentionAction> = [];

			yield* walk(
				plans,
				store,
				keptUntil,
				at,
				batchSize,
				true,
				(actions) =>
					Effect.gen(function* () {
						for (const action of actions) {
							// A hold placed after the walk still stops the action:
							// the store fails it with `OnHold`, and the sweep
							// leaves it for after the release.
							const changed = yield* (
								action.then === "archive"
									? store.archive(...action.aggregate)
									: action.then === "forget-deferred"
										? store.forget(action.subject, deferredForgetOptions)
										: store.forget(
												action.subject,
												retentionForgetOptions(action.aggregate[0]),
											)
							).pipe(Effect.catchIf(isOnHold, () => Effect.succeed(false)));

							if (changed) done.push(action);
						}
					}),
				held,
			);

			return done;
		});

	return { retentionDue, sweepRetention };
};

/** What `forgetOrDefer` is made of, on one store. */
export interface DeferringErasure<R> {
	readonly keptUntil: RetentionKeptUntil;
	readonly subjectStatus: (
		subject: string,
	) => Effect.Effect<SubjectStatus, DataError>;
	/**
	 * The standing hold's reason over the subject — a subject hold, or an
	 * aggregate hold on one of its aggregates — or undefined when none
	 * stands. A forgotten subject is never held. Absent, nothing is held.
	 */
	readonly heldReasonOf?:
		| ((subject: string) => Effect.Effect<string | undefined, DataError>)
		| undefined;
	/**
	 * Restricts the subject for the request's reason and actor, and records
	 * the request deferred until `until`, keeping its first date: answers the
	 * ledger's entry.
	 */
	readonly defer: (
		subject: string,
		until: Date,
		options: ForgetOptions,
	) => Effect.Effect<ErasureRequest, DataError, R>;
	/**
	 * Records the refused request deferred until `until` — the end of a
	 * minimum, or now — keeping its first date, so the ledger shows it held
	 * while the hold stands and the first sweep after the release completes
	 * it. Restricts nothing. Absent, the request is not recorded before the
	 * `OnHold` failure.
	 */
	readonly recordHeld?:
		| ((
				subject: string,
				until: Date,
				options: ForgetOptions,
		  ) => Effect.Effect<ErasureRequest, DataError, R>)
		| undefined;
	/** Forgets the subject, its minimum already judged. */
	readonly forget: (
		subject: string,
		options: ForgetOptions,
	) => Effect.Effect<Forgotten, DataError, R>;
}

/**
 * `forget` as every store offers it: under a hold it records the request
 * deferred — until its minimum ends, or now — and fails with `OnHold`,
 * leaving the data alone, so the first sweep after the release erases it;
 * inside a minimum, at
 * the clock's now, it restricts the subject and defers the request instead
 * of erasing; a subject already forgotten is forgotten again, which changes
 * nothing.
 */
export const forgetOrDefer =
	<R>(parts: DeferringErasure<R>) =>
	(
		subject: string,
		options: ForgetOptions,
	): Effect.Effect<ForgetOutcome, DataError, R> =>
		Effect.gen(function* () {
			if ((yield* parts.subjectStatus(subject)) !== "forgotten") {
				const held =
					parts.heldReasonOf === undefined
						? undefined
						: yield* parts.heldReasonOf(subject);

				const at = DateTime.toDateUtc(yield* DateTime.now);
				const until = yield* parts.keptUntil(subject, at);

				if (held !== undefined) {
					if (parts.recordHeld !== undefined) {
						yield* parts.recordHeld(subject, until ?? at, options);
					}

					return yield* Effect.fail(onHold({ subject, reason: held }));
				}

				if (until !== undefined) {
					const request = yield* parts.defer(subject, until, options);

					return {
						status: "deferred",
						subject,
						until: until.toISOString(),
						restricted: true,
						requestedAt: request.requestedAt,
						forgottenAt: undefined,
						appended: false,
						snapshotsDeleted: 0,
						tagsDeleted: 0,
					} as const;
				}
			}

			return yield* parts.forget(subject, options);
		});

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
