import { describe, expect, test } from "bun:test";
import { DateTime, Effect, Result, Schema } from "effect";
import { TestClock } from "effect/testing";
import {
	type CategoryRetentionRules,
	PersonalDeclarationError,
	type PersonalDataSource,
	type RetentionRule,
	RetentionRuleError,
	addRetentionDuration,
	evaluateRetention,
	evaluateRetentionNow,
	parseRetentionDuration,
	personal,
	resolveRetentionRule,
	validateRetentionRule,
	warnUnretainedSources,
} from "../../src/core";
import { makeTelemetry } from "../support/telemetry";

const utc = (iso: string): DateTime.Utc => DateTime.makeUnsafe(iso);

const CustomerRegistered = Schema.TaggedStruct("CustomerRegistered", {
	id: Schema.String,
	name: personal(Schema.String, { category: "name", erased: "" }),
	email: personal(Schema.String, {
		category: "contact",
		erased: "erased@invalid.example",
	}),
});

const AccountClosed = Schema.TaggedStruct("AccountClosed", {
	id: Schema.String,
	reason: Schema.String,
});

const CustomerEvent = Schema.Union([CustomerRegistered, AccountClosed]);

const PlainPing = Schema.TaggedStruct("PlainPing", {
	id: Schema.String,
});

const sevenYearRule: RetentionRule = {
	keepAtLeast: "7 years",
	after: "7 years",
	from: { event: "AccountClosed" },
	then: "forget-subject",
};

const thirtyDayArchiveRule: RetentionRule = {
	after: "30 days",
	from: "event",
	then: "archive",
};

describe("retention rule durations and validation", () => {
	test("parses supported singular and plural retention units", () => {
		expect(parseRetentionDuration("7 years")).toEqual({ years: 7 });
		expect(parseRetentionDuration("1 year")).toEqual({ years: 1 });
		expect(parseRetentionDuration("6 months")).toEqual({ months: 6 });
		expect(parseRetentionDuration("1 month")).toEqual({ months: 1 });
		expect(parseRetentionDuration("2 weeks")).toEqual({ weeks: 2 });
		expect(parseRetentionDuration("30 days")).toEqual({ days: 30 });
		expect(parseRetentionDuration("12 hours")).toEqual({ hours: 12 });
		expect(parseRetentionDuration("5 minutes")).toEqual({ minutes: 5 });
		expect(parseRetentionDuration("10 seconds")).toEqual({ seconds: 10 });
		expect(parseRetentionDuration("500 millis")).toEqual({ milliseconds: 500 });
		expect(parseRetentionDuration("0 days")).toEqual({ days: 0 });
	});

	test("applies calendar arithmetic in UTC", () => {
		const start = utc("2026-03-01T00:00:00.000Z");

		expect(DateTime.formatIso(addRetentionDuration(start, "7 years"))).toBe(
			"2033-03-01T00:00:00.000Z",
		);

		expect(DateTime.formatIso(addRetentionDuration(start, "6 months"))).toBe(
			"2026-09-01T00:00:00.000Z",
		);

		expect(
			DateTime.formatIso(
				addRetentionDuration(utc("2024-02-29T12:00:00.000Z"), "1 year"),
			),
		).toBe("2025-02-28T12:00:00.000Z");
	});

	test("rejects malformed durations, empty closing event names, and disallowed actions", () => {
		expect(() => parseRetentionDuration("-1 days" as never)).toThrow(
			RetentionRuleError,
		);

		expect(() => parseRetentionDuration("1.5 years" as never)).toThrow(
			RetentionRuleError,
		);

		expect(() => parseRetentionDuration("7 centuries" as never)).toThrow(
			RetentionRuleError,
		);

		expect(() => parseRetentionDuration("1 constructor" as never)).toThrow(
			RetentionRuleError,
		);

		expect(() => parseRetentionDuration("1 toString" as never)).toThrow(
			RetentionRuleError,
		);

		expect(() => parseRetentionDuration("99999999999 years" as never)).toThrow(
			RetentionRuleError,
		);

		expect(() =>
			parseRetentionDuration("9999999999999999 millis" as never),
		).toThrow(RetentionRuleError);

		expect(() =>
			evaluateRetention(
				{
					after: "99999999999 years",
					from: "event",
					then: "archive",
				},
				{ eventAt: utc("2026-01-01T00:00:00.000Z") },
				utc("2026-01-01T00:00:00.000Z"),
			),
		).toThrow(RetentionRuleError);

		expect(() =>
			addRetentionDuration(
				DateTime.makeUnsafe(8_600_000_000_000_000),
				"2000 years",
			),
		).toThrow(RetentionRuleError);

		expect(() =>
			validateRetentionRule({
				after: "30 days",
				from: { event: "   " },
				then: "forget-subject",
			}),
		).toThrow(RetentionRuleError);

		expect(() =>
			validateRetentionRule({
				after: "30 days",
				from: "event",
				then: "tombstone" as never,
			}),
		).toThrow(RetentionRuleError);

		expect(() =>
			validateRetentionRule({
				after: "30 days",
				from: "event",
				then: "destroy-period-keys" as never,
			}),
		).toThrow(RetentionRuleError);
	});

	test("keeps a rule's scrub, and refuses one that is not true or false", () => {
		const rule: RetentionRule = {
			after: "10 years",
			from: "event",
			then: "forget-subject",
			scrub: false,
		};

		expect(validateRetentionRule(rule)).toEqual(rule);
		expect(
			validateRetentionRule({ ...rule, scrub: undefined }),
		).not.toHaveProperty("scrub");

		expect(() =>
			validateRetentionRule({ ...rule, scrub: "no" as never }),
		).toThrow(RetentionRuleError);
	});
});

describe("resolveRetentionRule", () => {
	test("resolves source-level, category-level, and scoped source rules with precedence", () => {
		const contactRule: RetentionRule = {
			after: "1 year",
			from: "last-event",
			then: "forget-subject",
		};

		const sourceContactOverride: RetentionRule = {
			after: "90 days",
			from: "event",
			then: "forget-subject",
		};

		const globalCategories: CategoryRetentionRules = {
			contact: contactRule,
		};

		// Single source rule applies to every category when no category rule exists.
		expect(resolveRetentionRule(sevenYearRule, "name")).toEqual(sevenYearRule);

		// Global category rule overrides source default when source has no category override.
		expect(
			resolveRetentionRule(sevenYearRule, "contact", globalCategories),
		).toEqual(contactRule);

		expect(
			resolveRetentionRule(sevenYearRule, "name", globalCategories),
		).toEqual(sevenYearRule);

		// Source byCategory overrides both global category rule and source default.
		const scoped = {
			default: sevenYearRule,
			byCategory: {
				contact: sourceContactOverride,
			},
		};

		expect(resolveRetentionRule(scoped, "contact", globalCategories)).toEqual(
			sourceContactOverride,
		);

		expect(resolveRetentionRule(scoped, "name", globalCategories)).toEqual(
			sevenYearRule,
		);

		// Source with only byCategory leaves uncovered categories undefined.
		expect(
			resolveRetentionRule({ byCategory: { contact: contactRule } }, "name"),
		).toBeUndefined();
	});
});

describe("pure retention evaluation", () => {
	test("evaluates from the event's instant", () => {
		const eventAt = utc("2026-03-01T00:00:00.000Z");

		const dayBefore = evaluateRetention(
			thirtyDayArchiveRule,
			{ eventAt },
			utc("2026-03-30T00:00:00.000Z"),
		);

		expect(dayBefore).toBeDefined();
		expect(dayBefore?.anchorSource).toBe("event");
		expect(dayBefore?.due).toBe(false);
		expect(dayBefore?.then).toBe("archive");
		expect(DateTime.formatIso(dayBefore!.dueAt)).toBe(
			"2026-03-31T00:00:00.000Z",
		);

		const onDueDate = evaluateRetention(
			thirtyDayArchiveRule,
			{ eventAt },
			utc("2026-03-31T00:00:00.000Z"),
		);

		expect(onDueDate?.due).toBe(true);
		expect(onDueDate?.withinMinimum).toBe(false);
	});

	test("evaluates from the aggregate's last event", () => {
		const rule: RetentionRule = {
			after: "1 year",
			from: "last-event",
			then: "forget-subject",
		};

		const events = [
			{ type: "CustomerRegistered", at: utc("2025-01-01T00:00:00.000Z") },
			{ type: "EmailChanged", at: utc("2025-06-15T00:00:00.000Z") },
		];

		const afterFirstNotLast = evaluateRetention(
			rule,
			{ events },
			utc("2026-02-01T00:00:00.000Z"),
		);

		expect(afterFirstNotLast?.anchorSource).toBe("last-event");
		expect(DateTime.formatIso(afterFirstNotLast!.anchor)).toBe(
			"2025-06-15T00:00:00.000Z",
		);
		expect(afterFirstNotLast?.due).toBe(false);

		const atDue = evaluateRetention(
			rule,
			{ events },
			utc("2026-06-15T00:00:00.000Z"),
		);

		expect(atDue?.due).toBe(true);
	});

	test("evaluates from a named closing event and falls back to the last event when absent", () => {
		const eventsWithoutClosing = [
			{ type: "CustomerRegistered", at: utc("2026-01-01T00:00:00.000Z") },
			{ type: "InvoiceIssued", at: utc("2026-03-01T00:00:00.000Z") },
		];

		const fallbackBefore = evaluateRetention(
			sevenYearRule,
			{ events: eventsWithoutClosing },
			utc("2033-02-28T00:00:00.000Z"),
		);

		expect(fallbackBefore?.anchorSource).toBe("last-event");
		expect(DateTime.formatIso(fallbackBefore!.anchor)).toBe(
			"2026-03-01T00:00:00.000Z",
		);
		expect(fallbackBefore?.due).toBe(false);
		expect(fallbackBefore?.withinMinimum).toBe(true);

		const fallbackDue = evaluateRetention(
			sevenYearRule,
			{ events: eventsWithoutClosing },
			utc("2033-03-01T00:00:00.000Z"),
		);

		expect(fallbackDue?.anchorSource).toBe("last-event");
		expect(fallbackDue?.due).toBe(true);
		expect(fallbackDue?.withinMinimum).toBe(false);

		// When AccountClosed is present, count from the latest AccountClosed event.
		const eventsWithClosing = [
			{ type: "CustomerRegistered", at: utc("2026-01-01T00:00:00.000Z") },
			{ type: "AccountClosed", at: utc("2026-04-10T00:00:00.000Z") },
			{ type: "SettlementRecorded", at: utc("2026-05-01T00:00:00.000Z") },
		];

		const closedDue = evaluateRetention(
			sevenYearRule,
			{ events: eventsWithClosing },
			utc("2033-04-10T00:00:00.000Z"),
		);

		expect(closedDue?.anchorSource).toBe("closing-event");
		expect(DateTime.formatIso(closedDue!.anchor)).toBe(
			"2026-04-10T00:00:00.000Z",
		);
		expect(closedDue?.due).toBe(true);
		expect(closedDue?.withinMinimum).toBe(false);
	});

	test("returns undefined when an aggregate has no events", () => {
		expect(
			evaluateRetention(
				sevenYearRule,
				{ events: [] },
				utc("2035-01-01T00:00:00.000Z"),
			),
		).toBeUndefined();
	});

	test("advances with TestClock across not-due, within-minimum, and due states", async () => {
		const rule: RetentionRule = {
			keepAtLeast: "10 days",
			after: "30 days",
			from: { event: "AccountClosed" },
			then: "forget-subject",
		};

		const program = Effect.gen(function* () {
			yield* TestClock.setTime(Date.parse("2026-03-01T00:00:00.000Z"));

			const closedAt = yield* DateTime.now;

			const events = [
				{ type: "CustomerRegistered", at: utc("2026-01-01T00:00:00.000Z") },
				{ type: "AccountClosed", at: closedAt },
			];

			// 5 days after closing: within minimum and not due.
			yield* TestClock.adjust("5 days");

			const atDay5 = yield* evaluateRetentionNow(rule, { events });

			// 15 days after closing: past keepAtLeast, still not due for after.
			yield* TestClock.adjust("10 days");

			const atDay15 = yield* evaluateRetentionNow(rule, { events });

			// 29 days after closing: one day short of due.
			yield* TestClock.adjust("14 days");

			const atDay29 = yield* evaluateRetentionNow(rule, { events });

			// 30 days after closing: due.
			yield* TestClock.adjust("1 day");

			const atDay30 = yield* evaluateRetentionNow(rule, { events });

			return { atDay5, atDay15, atDay29, atDay30 };
		}).pipe(Effect.provide(TestClock.layer()));

		const result = await Effect.runPromise(program);

		expect(result.atDay5?.withinMinimum).toBe(true);
		expect(result.atDay5?.due).toBe(false);

		expect(result.atDay15?.withinMinimum).toBe(false);
		expect(result.atDay15?.due).toBe(false);

		expect(result.atDay29?.withinMinimum).toBe(false);
		expect(result.atDay29?.due).toBe(false);

		expect(result.atDay30?.withinMinimum).toBe(false);
		expect(result.atDay30?.due).toBe(true);
		expect(result.atDay30?.anchorSource).toBe("closing-event");
	});

	test("clamps dueAt to keepUntil when keepAtLeast exceeds after", () => {
		const rule: RetentionRule = {
			keepAtLeast: "10 years",
			after: "1 year",
			from: "event",
			then: "forget-subject",
		};

		const eventAt = utc("2026-01-01T00:00:00.000Z");

		const duringMinimum = evaluateRetention(
			rule,
			{ eventAt },
			utc("2028-01-01T00:00:00.000Z"),
		);

		expect(duringMinimum).toBeDefined();
		expect(DateTime.formatIso(duringMinimum!.keepUntil!)).toBe(
			"2036-01-01T00:00:00.000Z",
		);
		expect(DateTime.formatIso(duringMinimum!.dueAt)).toBe(
			"2036-01-01T00:00:00.000Z",
		);
		expect(duringMinimum?.withinMinimum).toBe(true);
		expect(duringMinimum?.due).toBe(false);

		const atMinimumEnd = evaluateRetention(
			rule,
			{ eventAt },
			utc("2036-01-01T00:00:00.000Z"),
		);

		expect(DateTime.formatIso(atMinimumEnd!.dueAt)).toBe(
			"2036-01-01T00:00:00.000Z",
		);
		expect(atMinimumEnd?.withinMinimum).toBe(false);
		expect(atMinimumEnd?.due).toBe(true);
	});
});

describe("warnUnretainedSources", () => {
	test("logs one warning per source with declared personal fields and no retention rule", async () => {
		const telemetry = makeTelemetry();

		const unretainedCustomer: PersonalDataSource<typeof CustomerEvent.Type> = {
			aggregateType: "Customer",
			events: Schema.toCodecJson(CustomerEvent),
			schemaVersion: 1,
			subject: "id",
		};

		const retainedInvoice: PersonalDataSource<typeof CustomerEvent.Type> = {
			...unretainedCustomer,
			aggregateType: "Invoice",
			retention: sevenYearRule,
		};

		const plainSource: PersonalDataSource<typeof PlainPing.Type> = {
			aggregateType: "Ping",
			events: Schema.toCodecJson(PlainPing),
			schemaVersion: 1,
		};

		await Effect.runPromise(
			warnUnretainedSources([
				unretainedCustomer,
				retainedInvoice,
				plainSource,
			]).pipe(Effect.provide(telemetry.layer)),
		);

		const warnings = telemetry.logs.filter((log) => log.level === "Warn");

		expect(warnings).toHaveLength(1);
		expect(warnings[0]?.message).toBe(
			"Customer declares personal fields and has no retention rule",
		);
	});

	test("surfaces PersonalDeclarationError instead of turning a refused declaration into a warning", async () => {
		const telemetry = makeTelemetry();

		const NoSubject = Schema.TaggedStruct("NoSubject", {
			id: Schema.String,
			name: personal(Schema.String, { category: "name", erased: "" }),
		});

		const brokenSource: PersonalDataSource<typeof NoSubject.Type> = {
			aggregateType: "Broken",
			events: Schema.toCodecJson(NoSubject),
			schemaVersion: 1,
		};

		const outcome = await Effect.runPromise(
			Effect.result(
				warnUnretainedSources([brokenSource]).pipe(
					Effect.provide(telemetry.layer),
				),
			),
		);

		expect(Result.isFailure(outcome)).toBe(true);
		expect(
			Result.isFailure(outcome) &&
				outcome.failure instanceof PersonalDeclarationError,
		).toBe(true);

		expect(telemetry.logs.filter((log) => log.level === "Warn")).toHaveLength(
			0,
		);
	});

	test("fails with typed RetentionRuleError when a source or category rule is malformed", async () => {
		const telemetry = makeTelemetry();

		const source: PersonalDataSource<typeof CustomerEvent.Type> = {
			aggregateType: "Customer",
			events: Schema.toCodecJson(CustomerEvent),
			schemaVersion: 1,
			subject: "id",
		};

		const badCategory = await Effect.runPromise(
			Effect.result(
				warnUnretainedSources([source], {
					retention: {
						name: {
							after: "7 centuries" as RetentionRule["after"],
							from: "event",
							then: "archive",
						},
					},
				}).pipe(Effect.provide(telemetry.layer)),
			),
		);

		expect(Result.isFailure(badCategory)).toBe(true);
		expect(
			Result.isFailure(badCategory) &&
				badCategory.failure instanceof RetentionRuleError,
		).toBe(true);

		const badSource = await Effect.runPromise(
			Effect.result(
				warnUnretainedSources([
					{
						...source,
						retention: {
							after: "1 year",
							from: "event",
							then: "tombstone" as RetentionRule["then"],
						},
					},
				]).pipe(Effect.provide(telemetry.layer)),
			),
		);

		expect(Result.isFailure(badSource)).toBe(true);
		expect(
			Result.isFailure(badSource) &&
				badSource.failure instanceof RetentionRuleError,
		).toBe(true);
		expect(telemetry.logs.filter((log) => log.level === "Warn")).toHaveLength(
			0,
		);
	});

	test("does not warn when category rules cover all declared fields, and warns once when a category is uncovered", async () => {
		const telemetryCovered = makeTelemetry();
		const telemetryPartial = makeTelemetry();

		const source: PersonalDataSource<typeof CustomerEvent.Type> = {
			aggregateType: "Customer",
			events: Schema.toCodecJson(CustomerEvent),
			schemaVersion: 1,
			subject: "id",
		};

		await Effect.runPromise(
			warnUnretainedSources([source], {
				retention: {
					name: sevenYearRule,
					contact: thirtyDayArchiveRule,
				},
			}).pipe(Effect.provide(telemetryCovered.layer)),
		);

		expect(
			telemetryCovered.logs.filter((log) => log.level === "Warn"),
		).toHaveLength(0);

		await Effect.runPromise(
			warnUnretainedSources([source], {
				retention: {
					name: sevenYearRule,
				},
			}).pipe(Effect.provide(telemetryPartial.layer)),
		);

		const partialWarnings = telemetryPartial.logs.filter(
			(log) => log.level === "Warn",
		);

		expect(partialWarnings).toHaveLength(1);
		expect(partialWarnings[0]?.message).toContain("Customer");
		expect(partialWarnings[0]?.message).toContain("contact");
	});
});
