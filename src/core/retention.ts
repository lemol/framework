import { DateTime, Effect } from "effect";
import type { KnownPersonalCategory } from "./personal";

/** Supported units in a retention duration string (calendar and clock units). */
export type RetentionUnit =
	| "milli"
	| "millis"
	| "millisecond"
	| "milliseconds"
	| "second"
	| "seconds"
	| "minute"
	| "minutes"
	| "hour"
	| "hours"
	| "day"
	| "days"
	| "week"
	| "weeks"
	| "month"
	| "months"
	| "year"
	| "years";

/**
 * A human-readable retention period such as `"7 years"`, `"6 months"`, or
 * `"30 days"`, applied with UTC calendar arithmetic.
 */
export type RetentionDuration = `${number} ${RetentionUnit}`;

/**
 * What a retention rule is counted from:
 * - `"event"`: the event's own instant
 * - `"last-event"`: the aggregate's last event
 * - `{ event }`: a named closing event, falling back to the aggregate's last
 *   event when that event has not been recorded
 */
export type RetentionFrom = "event" | "last-event" | { readonly event: string };

/**
 * What happens when a retention rule falls due. A rule never deletes events
 * and never destroys period-scoped keys: `"forget-subject"` destroys the
 * subject's key and `"archive"` flags the aggregate.
 */
export type RetentionThen = "forget-subject" | "archive";

/** A retention rule declared on a source or on a category of declared field. */
export interface RetentionRule {
	/** Minimum time data must be kept before erasure may complete. */
	readonly keepAtLeast?: RetentionDuration | undefined;
	/** How long after `from` the rule falls due. */
	readonly after: RetentionDuration;
	/** What instant `after` and `keepAtLeast` are counted from. */
	readonly from: RetentionFrom;
	/** What to do when the rule falls due. */
	readonly then: RetentionThen;
	/**
	 * Whether `forget(subject, { scrub: true })` may overwrite the stored
	 * values this rule covers. `false` keeps the records whole, sealed under
	 * a key already destroyed, for as long as they are kept: the source's
	 * events are left out of the scrub. True when absent.
	 */
	readonly scrub?: boolean | undefined;
}

/** Retention rules keyed by personal data category name. */
export type CategoryRetentionRules = Readonly<
	Partial<Record<KnownPersonalCategory, RetentionRule>> &
		Record<string, RetentionRule | undefined>
>;

/**
 * Per-category retention rules declared on a source, with an optional
 * source-wide default for categories not named in `byCategory`.
 */
export interface ScopedSourceRetention {
	readonly default?: RetentionRule | undefined;
	readonly byCategory: CategoryRetentionRules;
}

/** Retention declared on a source: one rule for all fields, or rules by category. */
export type SourceRetention = RetentionRule | ScopedSourceRetention;

/** Raised when a declared retention rule is malformed or uses a disallowed action. */
export class RetentionRuleError extends Error {
	readonly _tag = "RetentionRuleError" as const;

	constructor(reason: string) {
		super(`invalid retention rule: ${reason}`);

		this.name = "RetentionRuleError";
	}
}

/** Minimal event timestamp shape for evaluating retention over an aggregate's history. */
export interface RetentionEvent {
	readonly type: string;
	readonly at: DateTime.Utc;
}

/** What a retention rule is counted from for one evaluation. */
export interface RetentionAnchorInput {
	/** The event's instant, used when `from` is `"event"`. */
	readonly eventAt?: DateTime.Utc | undefined;
	/**
	 * The aggregate's last event instant, used for `"last-event"` and as
	 * fallback when a named closing event is absent.
	 */
	readonly lastEventAt?: DateTime.Utc | undefined;
	/**
	 * The aggregate's events, when available: supplies `lastEventAt` and any
	 * named closing event.
	 */
	readonly events?: ReadonlyArray<RetentionEvent> | undefined;
}

/** Which anchor supplied the starting instant of a retention evaluation. */
export type RetentionAnchorSource = "event" | "closing-event" | "last-event";

/** Resolved anchor instant and where it came from. */
export interface RetentionAnchor {
	readonly at: DateTime.Utc;
	readonly source: RetentionAnchorSource;
}

/** Pure outcome of evaluating a retention rule at a given instant. */
export interface RetentionEvaluation {
	readonly anchor: DateTime.Utc;
	readonly anchorSource: RetentionAnchorSource;
	readonly dueAt: DateTime.Utc;
	readonly keepUntil?: DateTime.Utc | undefined;
	readonly due: boolean;
	readonly withinMinimum: boolean;
	readonly then: RetentionThen;
}

const unitToPart: ReadonlyMap<string, keyof DateTime.DateTime.PartsForMath> =
	new Map<RetentionUnit, keyof DateTime.DateTime.PartsForMath>([
		["milli", "milliseconds"],
		["millis", "milliseconds"],
		["millisecond", "milliseconds"],
		["milliseconds", "milliseconds"],
		["second", "seconds"],
		["seconds", "seconds"],
		["minute", "minutes"],
		["minutes", "minutes"],
		["hour", "hours"],
		["hours", "hours"],
		["day", "days"],
		["days", "days"],
		["week", "weeks"],
		["weeks", "weeks"],
		["month", "months"],
		["months", "months"],
		["year", "years"],
		["years", "years"],
	]);

const referenceInstant = DateTime.makeUnsafe("2000-01-01T00:00:00.000Z");

const durationPattern = /^(\d+)\s+([a-z]+)$/;

const allowedActions: ReadonlySet<string> = new Set<RetentionThen>([
	"forget-subject",
	"archive",
]);

/** Whether a `SourceRetention` is a scoped category map rather than a single rule. */
export const isScopedSourceRetention = (
	retention: SourceRetention,
): retention is ScopedSourceRetention => "byCategory" in retention;

/** Parse a `RetentionDuration` string into `DateTime.DateTime.PartsForMath`. */
export const parseRetentionDuration = (
	input: RetentionDuration,
): Partial<DateTime.DateTime.PartsForMath> => {
	const match = durationPattern.exec(input.trim());

	if (match === null) {
		throw new RetentionRuleError(
			`duration "${String(input)}" must be a non-negative integer followed by a unit (e.g. "7 years", "30 days")`,
		);
	}

	const amount = Number(match[1]);
	const unit = match[2]!;
	const part = unitToPart.get(unit);

	if (!Number.isSafeInteger(amount) || amount < 0) {
		throw new RetentionRuleError(
			`duration "${String(input)}" amount must be a non-negative integer`,
		);
	}

	if (part === undefined) {
		throw new RetentionRuleError(
			`duration "${String(input)}" uses unsupported unit "${String(unit)}"`,
		);
	}

	const parts: Partial<DateTime.DateTime.PartsForMath> = { [part]: amount };
	const shifted = DateTime.add(referenceInstant, parts);

	if (!Number.isFinite(DateTime.toEpochMillis(shifted))) {
		throw new RetentionRuleError(
			`duration "${String(input)}" overflows representable dates`,
		);
	}

	return parts;
};

/** Add a `RetentionDuration` to a UTC instant using calendar arithmetic. */
export const addRetentionDuration = (
	instant: DateTime.Utc,
	duration: RetentionDuration,
): DateTime.Utc => {
	const shifted = DateTime.add(instant, parseRetentionDuration(duration));

	if (!Number.isFinite(DateTime.toEpochMillis(shifted))) {
		throw new RetentionRuleError(
			`duration "${String(duration)}" overflows representable dates`,
		);
	}

	return shifted;
};

/** Validate a retention rule and return a clean JSON-safe copy. */
export const validateRetentionRule = (rule: RetentionRule): RetentionRule => {
	parseRetentionDuration(rule.after);

	if (rule.keepAtLeast !== undefined) {
		parseRetentionDuration(rule.keepAtLeast);
	}

	if (
		rule.from !== "event" &&
		rule.from !== "last-event" &&
		(typeof rule.from !== "object" ||
			rule.from === null ||
			typeof rule.from.event !== "string" ||
			rule.from.event.trim().length === 0)
	) {
		throw new RetentionRuleError(
			'from must be "event", "last-event", or { event: "<non-empty name>" }',
		);
	}

	if (!allowedActions.has(rule.then)) {
		throw new RetentionRuleError(
			`then "${String(rule.then)}" is not allowed; use "forget-subject" or "archive"`,
		);
	}

	if (rule.scrub !== undefined && typeof rule.scrub !== "boolean") {
		throw new RetentionRuleError(
			`scrub must be true or false, not ${String(rule.scrub)}`,
		);
	}

	const from: RetentionFrom =
		typeof rule.from === "string" ? rule.from : { event: rule.from.event };

	return {
		...(rule.keepAtLeast !== undefined
			? { keepAtLeast: rule.keepAtLeast }
			: {}),
		after: rule.after,
		from,
		then: rule.then,
		...(rule.scrub !== undefined ? { scrub: rule.scrub } : {}),
	};
};

/** Validate every rule in a category retention map. */
export const validateCategoryRetentionRules = (
	rules: CategoryRetentionRules | undefined,
): void => {
	if (rules === undefined) return;

	for (const rule of Object.values(rules)) {
		if (rule !== undefined) validateRetentionRule(rule);
	}
};

/** Validate a source's retention declaration. */
export const validateSourceRetention = (
	retention: SourceRetention | undefined,
): void => {
	if (retention === undefined) return;

	if (isScopedSourceRetention(retention)) {
		if (retention.default !== undefined) {
			validateRetentionRule(retention.default);
		}

		validateCategoryRetentionRules(retention.byCategory);

		return;
	}

	validateRetentionRule(retention);
};

/**
 * Resolve the effective retention rule for one field category on a source.
 *
 * Precedence:
 * 1. `sourceRetention.byCategory[category]`
 * 2. `categoryRules[category]`
 * 3. `sourceRetention` (single rule) or `sourceRetention.default`
 */
export const resolveRetentionRule = (
	sourceRetention: SourceRetention | undefined,
	category: string,
	categoryRules?: CategoryRetentionRules | undefined,
): RetentionRule | undefined => {
	if (
		sourceRetention !== undefined &&
		isScopedSourceRetention(sourceRetention)
	) {
		const sourceCategoryRule = Object.hasOwn(
			sourceRetention.byCategory,
			category,
		)
			? sourceRetention.byCategory[category]
			: undefined;

		if (sourceCategoryRule !== undefined) {
			return validateRetentionRule(sourceCategoryRule);
		}
	}

	const globalCategoryRule =
		categoryRules !== undefined && Object.hasOwn(categoryRules, category)
			? categoryRules[category]
			: undefined;

	if (globalCategoryRule !== undefined) {
		return validateRetentionRule(globalCategoryRule);
	}

	if (sourceRetention === undefined) return undefined;

	if (isScopedSourceRetention(sourceRetention)) {
		return sourceRetention.default === undefined
			? undefined
			: validateRetentionRule(sourceRetention.default);
	}

	return validateRetentionRule(sourceRetention);
};

const earliestOf = (
	events: ReadonlyArray<RetentionEvent> | undefined,
): DateTime.Utc | undefined => {
	if (events === undefined || events.length === 0) return undefined;

	let earliest = events[0]!.at;

	for (let index = 1; index < events.length; index++) {
		const candidate = events[index]!.at;

		if (DateTime.isLessThan(candidate, earliest)) earliest = candidate;
	}

	return earliest;
};

const latestOf = (
	events: ReadonlyArray<RetentionEvent> | undefined,
): DateTime.Utc | undefined => {
	if (events === undefined || events.length === 0) return undefined;

	let latest = events[0]!.at;

	for (let index = 1; index < events.length; index++) {
		const candidate = events[index]!.at;

		if (DateTime.isGreaterThan(candidate, latest)) latest = candidate;
	}

	return latest;
};

const latestOfType = (
	events: ReadonlyArray<RetentionEvent> | undefined,
	eventType: string,
): DateTime.Utc | undefined => {
	if (events === undefined || events.length === 0) return undefined;

	let latest: DateTime.Utc | undefined;

	for (const event of events) {
		if (event.type !== eventType) continue;

		if (latest === undefined || DateTime.isGreaterThan(event.at, latest)) {
			latest = event.at;
		}
	}

	return latest;
};

/**
 * Resolve the starting instant for a retention rule. A named closing event
 * falls back to the aggregate's last event when absent.
 */
export const resolveRetentionAnchor = (
	from: RetentionFrom,
	input: RetentionAnchorInput,
): RetentionAnchor | undefined => {
	if (from === "event") {
		const at = input.eventAt ?? earliestOf(input.events);

		return at === undefined ? undefined : { at, source: "event" };
	}

	if (from === "last-event") {
		const at = input.lastEventAt ?? latestOf(input.events);

		return at === undefined ? undefined : { at, source: "last-event" };
	}

	const closedAt = latestOfType(input.events, from.event);

	if (closedAt !== undefined) {
		return { at: closedAt, source: "closing-event" };
	}

	const fallbackAt = input.lastEventAt ?? latestOf(input.events);

	return fallbackAt === undefined
		? undefined
		: { at: fallbackAt, source: "last-event" };
};

/**
 * Purely evaluate whether a retention rule is due at `at`, and whether its
 * `keepAtLeast` minimum is still in force. Returns `undefined` when there is
 * no anchor event to count from.
 */
export const evaluateRetention = (
	rule: RetentionRule,
	input: RetentionAnchorInput,
	at: DateTime.Utc,
): RetentionEvaluation | undefined => {
	const validated = validateRetentionRule(rule);
	const anchor = resolveRetentionAnchor(validated.from, input);

	if (anchor === undefined) return undefined;

	const afterDueAt = addRetentionDuration(anchor.at, validated.after);

	const keepUntil =
		validated.keepAtLeast === undefined
			? undefined
			: addRetentionDuration(anchor.at, validated.keepAtLeast);

	const withinMinimum =
		keepUntil !== undefined && DateTime.isLessThan(at, keepUntil);

	const dueAt =
		keepUntil !== undefined && DateTime.isGreaterThan(keepUntil, afterDueAt)
			? keepUntil
			: afterDueAt;

	const due = DateTime.isGreaterThanOrEqualTo(at, dueAt);

	return {
		anchor: anchor.at,
		anchorSource: anchor.source,
		dueAt,
		...(keepUntil !== undefined ? { keepUntil } : {}),
		due,
		withinMinimum,
		then: validated.then,
	};
};

/** Evaluate a retention rule against the current `Clock` (`TestClock` in tests). */
export const evaluateRetentionNow = (
	rule: RetentionRule,
	input: RetentionAnchorInput,
): Effect.Effect<RetentionEvaluation | undefined> =>
	Effect.map(DateTime.now, (now) => evaluateRetention(rule, input, now));
