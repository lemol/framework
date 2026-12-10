import { describe, expect, test } from "bun:test";
import {
	combine,
	definePreset,
	notPersonal,
	type PolicyCheck,
	type PolicyFinding,
	type Preset,
	PresetConflict,
	type Protection,
	personal,
	policyFindings,
	type RetentionRule,
} from "@lemol/framework/core";
import { gdpr, hipaa, pciDss } from "@lemol/framework/privacy";
import { Effect, Schema } from "effect";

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

const sourceOf = (
	aggregateType: string,
	events: Schema.Top,
	protect?: Protection,
	extra: object = {},
) => ({
	aggregateType,
	events: events as unknown as Schema.Codec<any, Schema.Json>,
	schemaVersion: 1,
	subject: "id",
	...(protect === undefined ? {} : { protect }),
	...extra,
});

const setting = (preset: Preset, name: string, category?: string) =>
	preset.settings.find((s) => s.setting === name && s.category === category);

const rulesOf = (findings: ReadonlyArray<PolicyFinding>) =>
	findings.map((f) => [f.rule, f.source, f.path]);

const retention: RetentionRule = {
	after: "3 years",
	from: "last-event",
	then: "forget-subject",
};

/**
 * `gdpr` as an application would write it, from the public subpath alone:
 * the preset shipped uses nothing this cannot.
 */
const ownGdpr = (
	options: { scrub?: boolean; retention?: RetentionRule } = {},
) =>
	definePreset({
		name: "gdpr",
		protection: { value: "either", clause: "GDPR Art. 32(1)(a)" },
		failureText: { value: "safe", clause: "GDPR Art. 5(1)(f)" },
		retention: {
			required: { value: true, clause: "GDPR Art. 5(1)(e)" },
			...(options.retention === undefined
				? {}
				: {
						rule: {
							value: options.retention,
							clause: "GDPR Art. 5(1)(e)",
							from: "option" as const,
						},
					}),
		},
		erasure: { value: "allowed", clause: "GDPR Art. 17(1)" },
		spans: { value: "hashed", clause: "GDPR Art. 25(1)" },
		forgetHook: { value: "required", clause: "GDPR Art. 17(1)" },
		scrub: {
			value: options.scrub ?? true,
			clause: "GDPR Art. 17(1)",
			from: options.scrub === undefined ? "preset" : "option",
		},
		export: { value: true, clause: "GDPR Art. 15(3), 20(1)" },
	});

describe("gdpr", () => {
	test("turns on what the regime asks, each with the clause it serves", () => {
		const preset = gdpr();

		expect(preset.name).toBe("gdpr");
		expect(setting(preset, "protection")).toMatchObject({
			value: ["encrypted", "kept-apart"],
			clause: "GDPR Art. 32(1)(a)",
		});
		expect(setting(preset, "failure-text")?.value).toBe("safe");
		expect(setting(preset, "spans.aggregate-id")?.value).toBe("hashed");
		expect(setting(preset, "forget.hook")?.value).toBe("required");
		expect(setting(preset, "erasure")?.value).toBe("allowed");
		expect(setting(preset, "forget.scrub")).toMatchObject({
			value: true,
			from: "preset",
		});
		expect(setting(preset, "retention.required")?.value).toBe(true);
		expect(setting(preset, "export")?.value).toBe(true);

		for (const entry of preset.settings) {
			expect(entry.clause, entry.setting).toStartWith("GDPR Art. ");
		}
	});

	test("its options are recorded as options", () => {
		const preset = gdpr({ scrub: false, retention });

		expect(setting(preset, "forget.scrub")).toMatchObject({
			value: false,
			from: "option",
		});
		expect(setting(preset, "retention.rule")).toMatchObject({
			value: retention,
			from: "option",
		});
	});

	test("built again from the public subpaths alone, it gives the same settings", () => {
		expect(ownGdpr().settings).toEqual(gdpr().settings);
		expect(ownGdpr({ scrub: false, retention }).settings).toEqual(
			gdpr({ scrub: false, retention }).settings,
		);
		expect(ownGdpr().policy).toEqual(gdpr().policy);
	});

	test("holds every declared field, whatever its category, to protection and a retention rule", () => {
		const Registered = Schema.TaggedStruct("Registered", {
			id: notPersonal(Schema.String),
			name: personal(Schema.String, { category: "name", erased: "" }),
			loyalty: personal(Schema.String, {
				category: { name: "loyalty-tier", special: false },
				erased: "",
			}),
		});

		const findings = policyFindings(gdpr().policy, {
			sources: [sourceOf("Customer", Registered)],
		});

		expect(rulesOf(findings)).toContainEqual([
			"protection",
			"Customer",
			"loyalty",
		]);
		expect(rulesOf(findings)).toContainEqual(["retention", "Customer", "name"]);
		expect(findings.some((f) => f.rule === "unknown-category")).toBe(false);
		expect(
			policyFindings(gdpr().policy, {
				sources: [
					sourceOf("Customer", Registered, named("kept-apart"), {
						retention,
					}),
				],
				erasure: { sources: [{ aggregateType: "Customer" }] },
			}),
		).toEqual([]);
	});
});

describe("hipaa", () => {
	test("takes its minimum retention and sets what the regime asks of health data", () => {
		const preset = hipaa({ keepAtLeast: "6 years" });

		expect(setting(preset, "protection", "health")?.value).toEqual([
			"encrypted",
		]);
		expect(setting(preset, "reads", "health")?.value).toBe("recorded");
		expect(setting(preset, "retention.minimum", "health")).toMatchObject({
			value: "6 years",
			from: "option",
		});
		expect(setting(preset, "erasure", "health")?.value).toBe("deferred");
		expect(setting(preset, "reads.reader")?.value).toBe("required");
		expect(setting(preset, "reads.emergency")?.value).toEqual(["emergency"]);
		expect(setting(preset, "correction")?.value).toBe("new-event");
		expect(setting(preset, "dispatch.actor")?.value).toBe("required");
		expect(setting(preset, "log")?.value).toBe("sealed");

		expect(
			setting(preset, "retention.minimum", "health")?.clause,
		).toBeUndefined();
		expect(setting(preset, "erasure", "health")?.clause).toBeUndefined();
	});

	test("takes emergency purposes of the application's own", () => {
		expect(
			setting(
				hipaa({ keepAtLeast: "6 years", emergencyPurposes: ["break-glass"] }),
				"reads.emergency",
			),
		).toMatchObject({ value: ["break-glass"], from: "option" });
	});

	test("does not compile, nor run, without a period", () => {
		// @ts-expect-error hipaa takes keepAtLeast
		expect(() => hipaa()).toThrow(/keepAtLeast/);
		// @ts-expect-error hipaa takes keepAtLeast
		expect(() => hipaa({})).toThrow(/keepAtLeast/);
	});

	test("holds health data to encryption, recorded reads and the minimum", () => {
		const Visit = Schema.TaggedStruct("Visit", {
			id: notPersonal(Schema.String),
			diagnosis: personal(Schema.String, { category: "health", erased: "" }),
		});

		const findings = policyFindings(hipaa({ keepAtLeast: "6 years" }).policy, {
			sources: [sourceOf("Patient", Visit, named("kept-apart"))],
		});

		expect(new Set(findings.map((f) => f.rule))).toEqual(
			new Set(["protection", "retention", "reads", "erasure"]),
		);
	});
});

describe("pciDss", () => {
	const Paid = Schema.TaggedStruct("Paid", {
		id: notPersonal(Schema.String),
		pan: personal(Schema.String, { category: "card-number", erased: "" }),
	});

	const WithCode = Schema.TaggedStruct("Charged", {
		id: notPersonal(Schema.String),
		track: personal(Schema.String, {
			category: { name: "track-data", special: false },
			erased: "",
		}),
		cvv: personal(Schema.String, {
			category: { name: "card-verification", special: false },
			erased: "",
		}),
	});

	test("accepts the three framework protection names for card numbers", () => {
		for (const name of ["encrypted", "kept-apart", "keyed-hash"]) {
			const findings = policyFindings(pciDss().policy, {
				sources: [sourceOf("Payment", Paid, named(name))],
				access: {},
			});

			expect(findings, name).toEqual([]);
		}

		expect(
			rulesOf(
				policyFindings(pciDss().policy, {
					sources: [sourceOf("Payment", Paid)],
					access: {},
				}),
			),
		).toEqual([["protection", "Payment", "pan"]]);
	});

	test("forbids security codes and track data in any schema", () => {
		const findings = policyFindings(pciDss().policy, {
			sources: [sourceOf("Payment", WithCode, named("encrypted"))],
		});

		expect(rulesOf(findings)).toEqual([
			["forbidden-category", "Payment", "track"],
			["forbidden-category", "Payment", "cvv"],
		]);
		expect(setting(pciDss(), "forbidden", "track-data")?.clause).toBe(
			"PCI DSS 3.3.1.1",
		);
	});

	test("records reads, keeps them twelve months and seals the log", () => {
		const preset = pciDss();

		expect(setting(preset, "reads", "card-number")?.value).toBe("recorded");
		expect(setting(preset, "reads.keep")?.value).toBe("12 months");
		expect(setting(preset, "log")?.value).toBe("sealed");
		expect(setting(preset, "failure-text", "card-number")?.value).toBe("safe");

		for (const entry of preset.settings) {
			expect(entry.clause, entry.setting).toStartWith("PCI DSS ");
		}
	});

	test("takes the application's card categories", () => {
		const preset = pciDss({ cardCategories: ["pan", "masked-pan"] });

		expect(setting(preset, "protection", "card-number")).toBeUndefined();
		expect(setting(preset, "protection", "pan")).toMatchObject({
			from: "option",
		});
		expect(setting(preset, "protection", "masked-pan")).toBeDefined();
	});
});

describe("combining the three", () => {
	test("gdpr and pciDss: the card number is encrypted or kept apart, never only hashed", () => {
		const both = combine(gdpr(), pciDss());

		expect(setting(both, "protection", "card-number")).toMatchObject({
			value: ["encrypted", "kept-apart"],
			preset: "gdpr",
			clause: "GDPR Art. 32(1)(a); PCI DSS 3.5.1",
		});
		expect(both.policy.categories["card-verification"]).toEqual({
			forbidden: true,
		});
	});

	test("gdpr and hipaa fail on erasure until the application decides it per category, and then pass", () => {
		const keepAtLeast = "6 years" as const;

		expect(() => combine(gdpr(), hipaa({ keepAtLeast }))).toThrow(
			PresetConflict,
		);

		try {
			combine(gdpr(), hipaa({ keepAtLeast }));
		} catch (error) {
			expect((error as PresetConflict).setting).toBe("erasure");
			expect((error as PresetConflict).category).toBe("health");
		}

		const decided = combine(gdpr(), hipaa({ keepAtLeast }), {
			decide: { erasure: { health: "deferred" } },
		});

		expect(setting(decided, "erasure", "health")).toMatchObject({
			value: "deferred",
			from: "decision",
		});
		expect(decided.policy.categories.health?.erasure).toBe("deferred");
		expect(decided.policy.declared?.erasure).toBe("allowed");
	});
});

describe("a preset written in the application", () => {
	const ReferralNoted = Schema.TaggedStruct("ReferralNoted", {
		id: notPersonal(Schema.String),
		card: personal(Schema.String, {
			category: { name: "health-card-number", special: false },
			erased: "",
		}),
	});

	const everyDispatchNamesAPurpose: PolicyCheck = ({ wiring }) =>
		(wiring.sources ?? []).flatMap((source) =>
			(source as { purpose?: string }).purpose === undefined
				? [
						{
							rule: "purpose",
							source: source.aggregateType,
							schema: "events" as const,
							event: "",
							path: "",
							message: `${source.aggregateType} names no purpose (purpose)`,
						},
					]
				: [],
		);

	const provincialHealth = (options: {
		readonly keepAtLeast: "10 years" | "20 years";
	}) =>
		definePreset({
			name: "provincial-health",
			categories: {
				health: {
					clause: "s. 12(1)",
					protection: "encrypted",
					reads: "recorded",
					retention: {
						minimum: { value: options.keepAtLeast, from: "option" },
					},
				},
				"health-card-number": { protection: "kept-apart", clause: "s. 34" },
			},
			failureText: { value: "safe", clause: "s. 7" },
			rules: [everyDispatchNamesAPurpose],
		});

	test("is combined with gdpr, keeps its name, categories and clauses", () => {
		const both = combine(
			gdpr({ retention }),
			provincialHealth({ keepAtLeast: "10 years" }),
		);

		expect(both.name).toBe("gdpr + provincial-health");
		expect(setting(both, "protection", "health-card-number")).toMatchObject({
			value: ["kept-apart"],
			preset: "provincial-health",
			clause: "GDPR Art. 32(1)(a); s. 34",
		});
		expect(both.rules).toContain(everyDispatchNamesAPurpose);
	});

	test("its rule refuses what it lacks, beside the framework's findings", () => {
		const both = combine(
			gdpr({ retention }),
			provincialHealth({ keepAtLeast: "10 years" }),
		);

		const findings = policyFindings(both.policy, {
			sources: [
				sourceOf("Referral", ReferralNoted, named("kept-apart"), {
					retention,
				}),
			],
			erasure: { sources: [{ aggregateType: "Referral" }] },
		});

		expect(rulesOf(findings)).toEqual([["purpose", "Referral", ""]]);
	});
});

test("scoped presets accept unrelated declared categories alongside governed fields", () => {
	const Mixed = Schema.TaggedStruct("Mixed", {
		id: notPersonal(Schema.String),
		name: personal(Schema.String, { category: "name", erased: "" }),
		health: personal(Schema.String, { category: "health", erased: "" }),
		pan: personal(Schema.String, {
			category: "card-number",
			erased: "",
		}),
	});

	for (const preset of [hipaa({ keepAtLeast: "1 year" }), pciDss()]) {
		const findings = policyFindings(preset.policy, {
			sources: [sourceOf("Mixed", Mixed, named("encrypted"))],
			access: {},
		});

		expect(
			findings.some((finding) => finding.rule === "unknown-category"),
		).toBe(false);
	}
});

test("a category decision overrides a wildcard decision for the declared default", () => {
	const preset = combine(gdpr(), hipaa({ keepAtLeast: "1 year" }), {
		decide: { erasure: { health: "deferred", "*": "allowed" } },
	});

	expect(setting(preset, "erasure", "health")?.value).toBe("deferred");
	expect(setting(preset, "erasure")?.value).toBe("allowed");
});
