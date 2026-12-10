import { describe, expect, test } from "bun:test";
import {
	definePreset,
	makePrivacySettings,
	personal,
	type PolicyFinding,
	PolicyViolation,
	type PrivacyPlaceConfig,
	PrivacySettings,
	type Protection,
	type RetentionRule,
	underPrivacy,
	unprotected,
} from "@lemol/framework/core";
import { gdpr, pciDss } from "@lemol/framework/privacy";
import { Cause, Effect, Exit, Schema } from "effect";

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

const Registered = Schema.TaggedStruct("Registered", {
	id: Schema.String,
	email: personal(Schema.String, { category: "contact", erased: "" }),
	note: Schema.String,
});

const Paid = Schema.TaggedStruct("Paid", {
	id: Schema.String,
	pan: personal(Schema.String, { category: "card-number", erased: "" }),
});

const Verified = Schema.TaggedStruct("Verified", {
	id: Schema.String,
	cvv: personal(Schema.String, {
		category: { name: "card-verification", special: false },
		erased: "",
	}),
});

const Counted = Schema.TaggedStruct("Counted", { id: Schema.String });

const codec = (schema: Schema.Top) =>
	Schema.toCodecJson(schema as never) as unknown as Schema.Codec<
		any,
		Schema.Json
	>;

const source = (
	aggregateType: string,
	events: Schema.Top,
	extra = {},
): PrivacyPlaceConfig => ({
	aggregateType,
	events: codec(events),
	schemaVersion: 1,
	subject: "id",
	...extra,
});

const encryptedStandIn = named("encrypted");

const settingsOf = (preset = gdpr()) =>
	makePrivacySettings(preset, {
		apply: (name) => (name === "encrypted" ? encryptedStandIn : undefined),
	});

const placed = <C extends Parameters<typeof underPrivacy>[0]>(
	config: C,
	settings = settingsOf(),
) =>
	Effect.runSyncExit(
		underPrivacy(config).pipe(Effect.provideService(PrivacySettings, settings)),
	);

const violation = (exit: Exit.Exit<unknown>): PolicyViolation => {
	if (!Exit.isFailure(exit)) throw new Error("expected the place to fail");

	const defect = Cause.squash(exit.cause);

	if (!(defect instanceof PolicyViolation)) throw defect;

	return defect;
};

const rulesOf = (findings: ReadonlyArray<PolicyFinding>) =>
	findings.map((f) => [f.rule, f.source, f.path, f.clause]);

describe("underPrivacy with no settings", () => {
	test("hands the config back as it was given", () => {
		const config = source("Customer", Registered);
		const exit = Effect.runSyncExit(underPrivacy(config));

		expect(exit).toEqual(Exit.succeed({ config, protect: undefined }));
	});

	test("drops unprotected(), which stores nothing differently", () => {
		const config = source("Customer", Registered, { protect: unprotected() });
		const exit = Effect.runSyncExit(underPrivacy(config));

		expect(Exit.isSuccess(exit) && exit.value.config.protect).toBeUndefined();
	});
});

describe("underPrivacy under a preset", () => {
	test("gives a source with declared fields the preset's protection", () => {
		const exit = placed(source("Customer", Registered));

		expect(Exit.isSuccess(exit) && exit.value.protect).toBe(encryptedStandIn);
	});

	test("gives a source with no declared field nothing", () => {
		const exit = placed(source("Counter", Counted));

		expect(Exit.isSuccess(exit) && exit.value.protect).toBeUndefined();
	});

	test("keeps a protection the place states that the preset accepts, as an override", () => {
		const settings = settingsOf();
		const exit = placed(
			source("Customer", Registered, { protect: named("kept-apart") }),
			settings,
		);

		expect(Exit.isSuccess(exit) && exit.value.protect).toBeUndefined();
		expect(Exit.isSuccess(exit) && exit.value.config.protect?.name).toBe(
			"kept-apart",
		);
		expect(
			settings.describe().filter((entry) => entry.from === "override"),
		).toEqual([
			{
				setting: "protection",
				value: "kept-apart",
				preset: "gdpr",
				from: "override",
				place: "Customer",
				clause: "GDPR Art. 32(1)(a)",
			},
		]);
	});

	test("refuses a place that turns protection off, naming the source, the path and the clause", () => {
		const error = violation(
			placed(source("Customer", Registered, { protect: unprotected() })),
		);

		expect(rulesOf(error.findings)).toEqual([
			["protection", "Customer", "email", "GDPR Art. 32(1)(a)"],
		]);
		expect(error.message).toContain('Customer.Registered "email"');
		expect(error.message).toContain("GDPR Art. 32(1)(a)");
	});

	test("refuses a hand-written transform the preset does not name", () => {
		const payload = {
			encode: Effect.succeed,
			decode: Effect.succeed,
		};

		const error = violation(
			placed(source("Customer", Registered, { payload })),
		);

		expect(rulesOf(error.findings)).toEqual([
			["protection", "Customer", "email", "GDPR Art. 32(1)(a)"],
		]);
	});

	test("refuses a forbidden category in any schema, the snapshot's included", () => {
		const settings = settingsOf(pciDss());

		const events = violation(placed(source("Payment", Verified), settings));

		expect(rulesOf(events.findings)).toEqual([
			["forbidden-category", "Payment", "cvv", "PCI DSS 3.3.1.2"],
		]);

		const snapshot = violation(
			placed(
				source("Payment", Paid, {
					snapshots: {
						codec: codec(
							Schema.Struct({
								cvv: personal(Schema.String, {
									category: { name: "card-verification", special: false },
									erased: "",
								}),
							}),
						),
					},
				}),
				settings,
			),
		);

		expect(snapshot.findings.map((f) => [f.rule, f.schema])).toEqual([
			["forbidden-category", "snapshot"],
		]);
	});

	test("protects a card number under pciDss", () => {
		const exit = placed(source("Payment", Paid), settingsOf(pciDss()));

		expect(Exit.isSuccess(exit) && exit.value.protect).toBe(encryptedStandIn);
	});

	test("records each source built under it", () => {
		const settings = settingsOf();

		placed(source("Customer", Registered), settings);
		placed(source("Counter", Counted), settings);

		expect(settings.sources().map((each) => each.aggregateType)).toEqual([
			"Customer",
			"Counter",
		]);
		expect(settings.sources()[0]?.protect).toBe(encryptedStandIn);
	});

	test("gives a source that states none the preset's retention rule", () => {
		const rule: RetentionRule = {
			after: "3 years",
			from: "last-event",
			then: "forget-subject",
		};

		const exit = placed(
			source("Customer", Registered),
			settingsOf(gdpr({ retention: rule })),
		);

		expect(Exit.isSuccess(exit) && exit.value.config.retention).toEqual(rule);
	});

	test("holds a retention rule the place states to the preset's minimum", () => {
		const preset = definePreset({
			name: "archive-law",
			categories: {
				contact: {
					retention: { minimum: "6 years" },
					clause: "s. 9",
				},
			},
		});

		const short: RetentionRule = {
			after: "1 year",
			keepAtLeast: "1 year",
			from: "last-event",
			then: "forget-subject",
		};

		const error = violation(
			placed(
				source("Customer", Registered, { retention: short }),
				settingsOf(preset),
			),
		);

		expect(rulesOf(error.findings)).toEqual([
			["retention", "Customer", "email", "s. 9"],
		]);
	});

	test("runs the preset's own rules over each source", () => {
		const preset = definePreset({
			name: "no-notes",
			rules: [
				({ wiring }) =>
					(wiring.sources ?? [])
						.filter((each) => each.aggregateType === "Customer")
						.map((each) => ({
							rule: "no-customers",
							source: each.aggregateType,
							schema: "events" as const,
							event: "",
							path: "",
							message: `${each.aggregateType} is not allowed (no-customers)`,
						})),
			],
		});

		const error = violation(
			placed(source("Customer", Registered), settingsOf(preset)),
		);

		expect(error.findings.map((f) => f.rule)).toEqual(["no-customers"]);
	});
});

describe("an override at one place", () => {
	test("may be as strict as the preset", () => {
		const settings = settingsOf();

		expect(
			settings.override({
				setting: "failure-text",
				place: "billing-queue",
				schema: "queue",
				value: "safe",
			}),
		).toEqual([]);
	});

	test("may weaken failure text, spans and export only with a reason, which is recorded", () => {
		const settings = settingsOf();

		const without = settings.override({
			setting: "failure-text",
			place: "billing-queue",
			schema: "queue",
			value: "full",
		});

		expect(rulesOf(without)).toEqual([
			["failure-text", "billing-queue", "", "GDPR Art. 5(1)(f)"],
		]);

		expect(
			settings.override({
				setting: "spans.aggregate-id",
				place: "billing-queue",
				schema: "queue",
				value: "plain",
				reason: "ids are opaque here",
			}),
		).toEqual([]);

		expect(
			settings.describe().filter((entry) => entry.from === "override"),
		).toEqual([
			{
				setting: "spans.aggregate-id",
				value: "plain",
				preset: "gdpr",
				from: "override",
				place: "billing-queue",
				reason: "ids are opaque here",
				clause: "GDPR Art. 25(1)",
			},
		]);
	});

	test("may never weaken what the decisions forbid weakening, reason or not", () => {
		const settings = settingsOf();

		const findings = settings.override({
			setting: "forget.scrub",
			place: "Customer",
			value: false,
			reason: "we would rather not",
		});

		expect(rulesOf(findings)).toEqual([
			["forget.scrub", "Customer", "", "GDPR Art. 17(1)"],
		]);
		expect(findings[0]?.message).toContain("may not be weakened");
	});
});

test("describe lists an application's own preset by its own name", () => {
	const own = definePreset({
		name: "provincial-health",
		categories: { health: { protection: "encrypted", clause: "s. 12(1)" } },
	});

	expect(settingsOf(own).describe()).toEqual([
		{
			setting: "protection",
			category: "health",
			value: ["encrypted"],
			preset: "provincial-health",
			from: "preset",
			clause: "s. 12(1)",
		},
	]);
});
