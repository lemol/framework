import { describe, expect, test } from "bun:test";
import { Effect, Schema } from "effect";
import {
	combine,
	definePreset,
	notPersonal,
	personal,
	type PolicyCheck,
	PresetConflict,
	policyFindings,
	type Protection,
} from "../../src/core";

const named = (name: string): Protection => ({
	_tag: "Protection",
	name,
	bind: () => ({
		transform: Effect.succeed({
			encode: Effect.succeed,
			decode: Effect.succeed,
		} as never),
	}),
});

const Visit = Schema.TaggedStruct("Visit", {
	id: notPersonal(Schema.String),
	name: personal(Schema.String, { category: "name", erased: "" }),
	note: personal(Schema.String, { category: "health", erased: "" }),
});

const patients = (protect?: Protection) => ({
	aggregateType: "Patient",
	events: Visit as unknown as Schema.Codec<any, Schema.Json>,
	schemaVersion: 1,
	subject: "id",
	...(protect === undefined ? {} : { protect }),
});

const everyDispatchNamesAPurpose: PolicyCheck = () => [];

const provincial = definePreset({
	name: "provincial-health",
	categories: {
		health: {
			clause: "s. 12(1)",
			protection: "encrypted",
			reads: "recorded",
			retention: { minimum: { value: "10 years", from: "option" } },
		},
		"health-card-number": { protection: "kept-apart", clause: "s. 34" },
	},
	failureText: { value: "safe", clause: "s. 7" },
	erasure: { value: "deferred", clause: "s. 40" },
	rules: [everyDispatchNamesAPurpose],
});

describe("definePreset", () => {
	test("answers with a flat list of settings, each naming its preset, its origin and its clause", () => {
		expect(provincial._tag).toBe("Preset");
		expect(provincial.name).toBe("provincial-health");
		expect(provincial.settings).toEqual([
			{
				setting: "failure-text",
				value: "safe",
				preset: "provincial-health",
				from: "preset",
				clause: "s. 7",
			},
			{
				setting: "erasure",
				value: "deferred",
				preset: "provincial-health",
				from: "preset",
				clause: "s. 40",
			},
			{
				setting: "protection",
				category: "health",
				value: ["encrypted"],
				preset: "provincial-health",
				from: "preset",
				clause: "s. 12(1)",
			},
			{
				setting: "reads",
				category: "health",
				value: "recorded",
				preset: "provincial-health",
				from: "preset",
				clause: "s. 12(1)",
			},
			{
				setting: "retention.minimum",
				category: "health",
				value: "10 years",
				preset: "provincial-health",
				from: "option",
				clause: "s. 12(1)",
			},
			{
				setting: "protection",
				category: "health-card-number",
				value: ["kept-apart"],
				preset: "provincial-health",
				from: "preset",
				clause: "s. 34",
			},
		]);
		expect(provincial.rules).toEqual([everyDispatchNamesAPurpose]);
	});

	test("is a plain value: frozen, printable and comparable", () => {
		expect(Object.isFrozen(provincial)).toBe(true);
		expect(Object.isFrozen(provincial.settings)).toBe(true);
		expect(Object.isFrozen(provincial.settings[0])).toBe(true);
		expect(JSON.parse(JSON.stringify(provincial.settings))).toEqual(
			provincial.settings,
		);
	});

	test("carries the policy its settings imply, its rules included", () => {
		const { policy } = provincial;

		expect(policy.declared).toEqual({
			failureText: "safe",
			erasure: "deferred",
		});
		expect(policy.categories.health).toEqual({
			protection: ["encrypted"],
			failureText: "safe",
			reads: "recorded",
			retention: { minimum: "10 years" },
			erasure: "deferred",
		});
		expect(policy.rules).toEqual([everyDispatchNamesAPurpose]);
		expect(
			policyFindings(policy, { sources: [patients()] }).map((f) => [
				f.rule,
				f.path,
			]),
		).toEqual([
			["protection", "note"],
			["erasure", "name"],
			["retention", "note"],
			["reads", "note"],
			["erasure", "note"],
		]);
	});

	test("a forbidden category requires nothing else in the policy", () => {
		const preset = definePreset({
			name: "strict-shop",
			protection: "either",
			categories: { "card-verification": { forbidden: true } },
		});

		expect(preset.policy.categories["card-verification"]).toEqual({
			forbidden: true,
		});
	});

	test("refuses what it does not know, naming where", () => {
		expect(() => definePreset({ name: "" } as never)).toThrow(/name/);
		expect(() => definePreset({ name: "x", colour: "red" } as never)).toThrow(
			/colour/,
		);
		expect(() =>
			definePreset({
				name: "x",
				categories: { health: { colour: "red" } },
			} as never),
		).toThrow(/health.*colour/);
		expect(() =>
			definePreset({ name: "x", failureText: "loud" } as never),
		).toThrow(/failure-text/);
		expect(() =>
			definePreset({ name: "x", spans: { value: "masked" } } as never),
		).toThrow(/spans/);
		expect(() =>
			definePreset({
				name: "x",
				retention: { rule: { after: "soon" } },
			} as never),
		).toThrow(/retention/);
		expect(() =>
			definePreset({
				name: "x",
				failureText: { value: "safe", from: "elsewhere" },
			} as never),
		).toThrow(/from/);
	});
});

describe("combine", () => {
	const gdprLike = definePreset({
		name: "gdpr-like",
		protection: { value: "either", clause: "Art. 32" },
		failureText: { value: "safe", clause: "Art. 5" },
		erasure: { value: "allowed", clause: "Art. 17" },
		spans: { value: "hashed", clause: "Art. 25" },
		scrub: { value: true, clause: "Art. 17" },
	});

	const cardLike = definePreset({
		name: "card-like",
		categories: {
			"card-number": {
				protection: {
					value: ["encrypted", "kept-apart", "keyed-hash"],
					clause: "3.5.1",
				},
				reads: { value: "recorded", clause: "10.2.1" },
			},
			"card-verification": { forbidden: { value: true, clause: "3.3.1" } },
		},
		keepReads: { value: "12 months", clause: "10.5.1" },
		log: { value: "sealed", clause: "10.3.4" },
		spans: { value: "plain", clause: "10.2" },
	});

	test("takes the stricter of two settings, with the clauses of both", () => {
		const both = combine(gdprLike, cardLike);

		const find = (setting: string, category?: string) =>
			both.settings.filter(
				(s) => s.setting === setting && s.category === category,
			);

		expect(both.name).toBe("gdpr-like + card-like");
		expect(find("spans.aggregate-id")).toEqual([
			{
				setting: "spans.aggregate-id",
				value: "hashed",
				preset: "gdpr-like",
				from: "preset",
				clause: "Art. 25; 10.2",
			},
		]);
		expect(find("protection", "card-number")).toEqual([
			{
				setting: "protection",
				category: "card-number",
				value: ["encrypted", "kept-apart"],
				preset: "gdpr-like",
				from: "preset",
				clause: "Art. 32; 3.5.1",
			},
		]);
		expect(find("log")[0]?.value).toBe("sealed");
		expect(find("forget.scrub")[0]?.value).toBe(true);
		expect(both.policy.categories["card-verification"]).toEqual({
			forbidden: true,
		});
		expect(both.policy.categories["card-number"]?.failureText).toBe("safe");
		expect(both.policy.declared?.protection).toEqual([
			"encrypted",
			"kept-apart",
		]);
	});

	test("equal settings keep the first preset's entry and both clauses", () => {
		const other = definePreset({
			name: "other",
			failureText: { value: "safe", clause: "s. 9" },
		});

		expect(
			combine(gdprLike, other).settings.find(
				(s) => s.setting === "failure-text",
			),
		).toEqual({
			setting: "failure-text",
			value: "safe",
			preset: "gdpr-like",
			from: "preset",
			clause: "Art. 5; s. 9",
		});
	});

	test("the longer minimum and the union of emergency purposes win", () => {
		const a = definePreset({
			name: "a",
			retention: { minimum: "6 years" },
			emergencyPurposes: ["emergency", "code-blue"],
		});

		const b = definePreset({
			name: "b",
			retention: { minimum: "10 years" },
			emergencyPurposes: ["break-glass", "emergency"],
		});

		const both = combine(a, b);

		expect(
			both.settings.find((s) => s.setting === "retention.minimum")?.value,
		).toBe("10 years");
		expect(
			both.settings.find((s) => s.setting === "reads.emergency")?.value,
		).toEqual(["emergency", "code-blue", "break-glass"]);
	});

	test("does not pick between opposite asks: it fails where it is called, naming the setting", () => {
		const never = definePreset({
			name: "keep-all",
			categories: {
				health: { erasure: { value: "deferred", clause: "164.526" } },
			},
		});

		const failure = (() => {
			try {
				combine(gdprLike, never);
			} catch (error) {
				return error;
			}
		})();

		expect(failure).toBeInstanceOf(PresetConflict);
		expect((failure as PresetConflict).setting).toBe("erasure");
		expect((failure as PresetConflict).category).toBe("health");
		expect((failure as PresetConflict).message).toContain("gdpr-like");
		expect((failure as PresetConflict).message).toContain("keep-all");
	});

	test("an application's decision per category settles it", () => {
		const never = definePreset({
			name: "keep-all",
			categories: { health: { erasure: "deferred" } },
		});

		const decided = combine(gdprLike, never, {
			decide: { erasure: { health: "deferred" } },
		});

		expect(
			decided.settings.find(
				(s) => s.setting === "erasure" && s.category === "health",
			),
		).toEqual({
			setting: "erasure",
			category: "health",
			value: "deferred",
			preset: "gdpr-like + keep-all",
			from: "decision",
			clause: "Art. 17",
		});
		expect(decided.policy.categories.health?.erasure).toBe("deferred");
		expect(decided.policy.declared?.erasure).toBe("allowed");
	});

	test("refuses a decision where nothing conflicts, and one with a value the setting does not take", () => {
		expect(() =>
			combine(gdprLike, cardLike, { decide: { erasure: { "*": "never" } } }),
		).toThrow(/nothing to decide/);

		const never = definePreset({
			name: "keep-all",
			categories: { health: { erasure: "deferred" } },
		});

		expect(() =>
			combine(gdprLike, never, { decide: { erasure: { health: "maybe" } } }),
		).toThrow(/erasure/);
	});

	test("two protections with no name in common conflict", () => {
		const a = definePreset({ name: "a", protection: "encrypted" });
		const b = definePreset({ name: "b", protection: "kept-apart" });

		expect(() => combine(a, b)).toThrow(PresetConflict);
		expect(
			combine(a, b, { decide: { protection: { "*": ["kept-apart"] } } }).policy
				.declared?.protection,
		).toEqual(["kept-apart"]);
	});

	test("a preset of one is itself, and rules of every preset are kept", () => {
		const rule: PolicyCheck = () => [];

		const a = definePreset({ name: "a", rules: [rule] });

		expect(combine(a)).toEqual(a);
		expect(combine(a, provincial).rules).toEqual([
			rule,
			everyDispatchNamesAPurpose,
		]);
	});

	test("holds the combined policy to every preset", () => {
		const both = combine(gdprLike, cardLike);

		expect(
			policyFindings(both.policy, {
				sources: [patients(named("keyed-hash"))],
			}).map((f) => [f.rule, f.path]),
		).toContainEqual(["protection", "name"]);
	});
});

test("merges declared floors, preserves protection order and validates decisions", () => {
	const p = definePreset({
		name: "p",
		protection: "encrypted",
		failureText: "safe",
		categories: { health: { protection: "none", failureText: "full" } },
	});

	expect(p.policy.categories.health?.protection).toEqual(["encrypted"]);
	expect(p.policy.categories.health?.failureText).toBe("safe");
	const a = definePreset({
		name: "a",
		categories: {
			health: {
				protection: ["encrypted", "kept-apart", "keyed-hash"],
				erasure: "allowed",
			},
		},
	});

	const b = definePreset({
		name: "b",
		categories: {
			health: { protection: ["kept-apart", "encrypted"], erasure: "deferred" },
		},
	});

	expect(
		combine(a, b, { decide: { erasure: { "*": "deferred" } } }).policy
			.categories.health?.protection,
	).toEqual(["encrypted", "kept-apart"]);
	expect(() =>
		combine(a, b, { decide: { erasure: { health: "never" } } }),
	).toThrow();
});

test("copies retention rules and rejects incomparable calendar minimums", () => {
	const rule = {
		after: "1 year" as const,
		from: { event: "Paid" },
		then: "archive" as const,
	};

	const p = definePreset({ name: "p", retention: { rule } });

	rule.from.event = "Other";
	expect((p.settings[0]!.value as typeof rule).from.event).toBe("Paid");
	const a = definePreset({ name: "a", retention: { minimum: "30 days" } });
	const b = definePreset({ name: "b", retention: { minimum: "1 month" } });

	expect(() => combine(a, b)).toThrow(PresetConflict);
});

test("forbidden categories suppress conflicting inherited and own settings in either order", () => {
	const a = definePreset({
		name: "a",
		protection: "encrypted",
		erasure: "allowed",
		categories: { health: { forbidden: true } },
	});

	const b = definePreset({
		name: "b",
		categories: { health: { protection: "kept-apart", erasure: "never" } },
	});

	for (const result of [combine(a, b), combine(b, a)]) {
		expect(result.policy.categories.health).toEqual({ forbidden: true });
		expect(
			result.settings
				.filter((entry) => entry.category === "health")
				.map((entry) => entry.setting),
		).toEqual(["forbidden"]);
	}
});

test("preserves arbitrary category keys and allows unmentioned declarations", () => {
	const preset = definePreset({
		name: "own",
		categories: { ["__proto__"]: { protection: "encrypted" } },
	});

	expect(Object.hasOwn(preset.policy.categories, "__proto__")).toBe(true);

	const Event = Schema.TaggedStruct("Event", {
		id: notPersonal(Schema.String),
		secret: personal(Schema.String, {
			category: { name: "__proto__", special: false },
			erased: "",
		}),
		ordinary: personal(Schema.String, { category: "name", erased: "" }),
	});

	expect(
		policyFindings(preset.policy, {
			sources: [
				{
					...patients(named("encrypted")),
					events: Event as unknown as Schema.Codec<any, Schema.Json>,
				},
			],
		}),
	).toEqual([]);
});

test("normalizes retention rules before comparison", () => {
	const a = definePreset({
		name: "a",
		retention: {
			rule: { after: "1 year", from: { event: "Paid" }, then: "archive" },
		},
	});

	const b = definePreset({
		name: "b",
		retention: {
			rule: { then: "archive", from: { event: "Paid" }, after: "1 year" },
		},
	});

	const c = definePreset({
		name: "c",
		retention: {
			rule: { after: "1 year", from: { event: "Closed" }, then: "archive" },
		},
	});

	expect(() => combine(a, b)).not.toThrow();
	expect(() => combine(a, c)).toThrow(PresetConflict);
});
