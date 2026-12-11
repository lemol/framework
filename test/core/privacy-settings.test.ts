import { describe, expect, test } from "bun:test";
import {
	definePreset,
	makeAggregateIdFormatter,
	makePrivacySettings,
	personal,
	type PolicyFinding,
	PolicyViolation,
	type PrivacyPlaceConfig,
	PrivacySettings,
	type Protection,
	bindAggregateIdFormatter,
	type PrivacyFace,
	type PrivacyProtections,
	type RetentionRule,
	claimPrivacyStores,
	combine,
	consumerUnderPrivacy,
	refuseOutsidePrivacy,
	releasePrivacyStores,
	underPrivacy,
	unprotected,
} from "@lemol/framework/core";
import { gdpr, pciDss } from "@lemol/framework/privacy";
import { Cause, Effect, Exit, Schema, Scope } from "effect";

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

const settingsOf = (
	preset = gdpr(),
	protections: PrivacyProtections = {
		apply: (name) => (name === "encrypted" ? encryptedStandIn : undefined),
	},
) => makePrivacySettings(preset, protections);

const at = (
	store: object = {},
	face: PrivacyFace = "transform",
): { readonly store: object; readonly face: PrivacyFace } => ({ store, face });

const placed = <C extends Parameters<typeof underPrivacy>[0]>(
	config: C,
	settings = settingsOf(),
	where = at(),
) =>
	Effect.runSyncExit(
		underPrivacy(config, where).pipe(
			Effect.provideService(PrivacySettings, settings),
		),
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
		const exit = Effect.runSyncExit(underPrivacy(config, at()));

		expect(exit).toEqual(
			Exit.succeed({
				config,
				protect: undefined,
				payload: undefined,
				aggregateIds: makeAggregateIdFormatter(),
			}),
		);
	});

	test("drops unprotected(), which stores nothing differently", () => {
		const config = source("Customer", Registered, { protect: unprotected() });
		const exit = Effect.runSyncExit(underPrivacy(config, at()));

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
			["failure-text", "billing-queue", "failure-text", "GDPR Art. 5(1)(f)"],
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
			["forget.scrub", "Customer", "forget.scrub", "GDPR Art. 17(1)"],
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

const Admitted = Schema.TaggedStruct("Admitted", {
	id: Schema.String,
	email: personal(Schema.String, { category: "contact", erased: "" }),
	diagnosis: personal(Schema.String, { category: "health", erased: "" }),
});

const rule = (after: string, keepAtLeast?: string): RetentionRule => ({
	after: after as RetentionRule["after"],
	...(keepAtLeast === undefined
		? {}
		: { keepAtLeast: keepAtLeast as RetentionRule["after"] }),
	from: "last-event",
	then: "forget-subject",
});

const overridesOf = (settings: ReturnType<typeof settingsOf>) =>
	settings.describe().filter((entry) => entry.from === "override");

describe("the protection a preset turns on", () => {
	test("is the first the preset allows that the layer can apply, in the preset's order", () => {
		const own = definePreset({
			name: "apart-first",
			protection: { value: ["kept-apart", "encrypted"], clause: "s. 1" },
		});

		const exit = placed(source("Customer", Registered), settingsOf(own));

		expect(Exit.isSuccess(exit) && exit.value.protect).toBe(encryptedStandIn);
	});

	test("is nothing where the layer can apply none the preset allows, and the check names each field", () => {
		const own = definePreset({
			name: "apart-only",
			protection: { value: ["kept-apart"], clause: "s. 1" },
		});

		const error = violation(
			placed(source("Customer", Registered), settingsOf(own)),
		);

		expect(rulesOf(error.findings)).toEqual([
			["protection", "Customer", "email", "s. 1"],
		]);
	});

	test("is bound for the place's face, and a face the layer lacks the keys for is refused naming the source and the preset", () => {
		const settings = settingsOf(gdpr(), {
			apply: (name) => (name === "encrypted" ? encryptedStandIn : undefined),
			lacks: (_name, face) =>
				face === "syncTransform" ? "SyncSubjectKeys" : undefined,
		});

		const bound = placed(source("Customer", Registered), settings);

		expect(Exit.isSuccess(bound) && bound.value.payload).toEqual({
			encode: Effect.succeed,
			decode: Effect.succeed,
		});

		const error = violation(
			placed(source("Ledger", Registered), settings, at({}, "syncTransform")),
		);

		expect(rulesOf(error.findings)).toEqual([
			["protection", "Ledger", "", "GDPR Art. 32(1)(a)"],
		]);
		expect(error.message).toContain("SyncSubjectKeys");
		expect(error.message).toContain("gdpr");
		expect(settings.sources().map((each) => each.aggregateType)).toEqual([
			"Customer",
		]);
	});
});

describe("the retention a place takes", () => {
	test("is held to the preset's minimum when it is the preset's own rule", () => {
		const own = definePreset({
			name: "short-rule",
			categories: {
				contact: {
					retention: { rule: rule("1 day"), minimum: "6 years" },
					clause: "s. 9",
				},
			},
		});

		const error = violation(
			placed(source("Customer", Registered), settingsOf(own)),
		);

		expect(rulesOf(error.findings)).toEqual([
			["retention", "Customer", "email", "s. 9"],
		]);
	});

	test("may not replace the preset's rule with another, and may state the same", () => {
		const threeYears = rule("3 years");
		const settings = settingsOf(gdpr({ retention: threeYears }));

		const error = violation(
			placed(
				source("Customer", Registered, { retention: rule("1 day") }),
				settings,
			),
		);

		expect(rulesOf(error.findings)).toEqual([
			["retention.rule", "Customer", "email", "GDPR Art. 5(1)(e)"],
		]);

		const same = placed(
			source("Customer", Registered, { retention: rule("3 years") }),
			settings,
		);

		expect(Exit.isSuccess(same) && same.value.config.retention).toEqual(
			threeYears,
		);
	});

	test("keeps the preset's rule for a category the place leaves unset", () => {
		const healthRule = rule("10 years", "6 years");
		const contactRule = rule("1 year");

		const own = definePreset({
			name: "ward",
			categories: {
				contact: { protection: "encrypted" },
				health: {
					protection: "encrypted",
					retention: { rule: healthRule, minimum: "6 years" },
					clause: "s. 12",
				},
			},
		});

		const settings = settingsOf(own);

		const exit = placed(
			source("Patient", Admitted, {
				retention: { byCategory: { contact: contactRule } },
			}),
			settings,
		);

		expect(Exit.isSuccess(exit) && exit.value.config.retention).toEqual({
			byCategory: { contact: contactRule, health: healthRule },
		});
		expect(settings.sources()[0]?.retention).toEqual({
			byCategory: { contact: contactRule, health: healthRule },
		});
	});

	test("from the preset reaches only a source that declares a field", () => {
		const settings = settingsOf(gdpr({ retention: rule("1 day") }));
		const catalog = placed(source("PublicCatalog", Counted), settings);

		expect(Exit.isSuccess(catalog) && catalog.value.config.retention).toBe(
			undefined,
		);
		expect(settings.sources()[0]?.retention).toBeUndefined();

		const own = rule("2 days");
		const kept = placed(
			source("PublicLog", Counted, { retention: own }),
			settings,
		);

		expect(Exit.isSuccess(kept) && kept.value.config.retention).toEqual(own);
	});
});

describe("a preset's own rules", () => {
	const twoAtMost = ({
		wiring,
	}: {
		readonly wiring: {
			readonly sources?: ReadonlyArray<{ aggregateType: string }> | undefined;
		};
	}) =>
		(wiring.sources ?? []).length > 1
			? [
					{
						rule: "one-source",
						source: wiring.sources![1]!.aggregateType,
						schema: "events" as const,
						event: "",
						path: "",
						clause: "own clause",
						message: "one source at most (one-source)",
					},
				]
			: [];

	test("see every source built under the preset, and keep their clause", () => {
		const own = definePreset({ name: "single", rules: [twoAtMost] });
		const settings = settingsOf(combine(gdpr(), own));

		expect(
			Exit.isSuccess(placed(source("Customer", Registered), settings)),
		).toBe(true);

		const error = violation(placed(source("Counter", Counted), settings));

		expect(rulesOf(error.findings)).toEqual([
			["one-source", "Counter", "", "own clause"],
		]);
		expect(settings.sources().map((each) => each.aggregateType)).toEqual([
			"Customer",
		]);
	});

	test("answer under a name of their own, even one a framework check defers", () => {
		const own = definePreset({
			name: "custom",
			rules: [
				({ fields }) =>
					fields
						.filter((field) => field.path === "email")
						.map((field) => ({
							rule: "reads",
							source: field.source,
							schema: field.schema,
							event: field.event,
							path: field.path,
							message: "no email (reads)",
						})),
			],
		});

		const error = violation(
			placed(source("Customer", Registered), settingsOf(own)),
		);

		expect(rulesOf(error.findings)).toEqual([
			["reads", "Customer", "email", undefined],
		]);
	});
});

describe("what describePrivacy lists", () => {
	test("leaves out a place that was refused, however often it is tried", () => {
		const settings = settingsOf();

		for (let attempt = 0; attempt < 2; attempt++) {
			violation(
				placed(
					source("Customer", Registered, { protect: unprotected() }),
					settings,
				),
			);
		}

		expect(settings.sources()).toEqual([]);
		expect(overridesOf(settings)).toEqual([]);
	});

	test("lists an accepted override under a preset of categories by its place and its clause, once", () => {
		const own = definePreset({
			name: "provincial-health",
			categories: {
				contact: { protection: ["kept-apart", "encrypted"], clause: "s. 34" },
			},
		});

		const settings = settingsOf(own);

		for (let attempt = 0; attempt < 2; attempt++) {
			placed(
				source("Customer", Registered, { protect: named("kept-apart") }),
				settings,
			);
		}

		expect(settings.sources().length).toBe(1);
		expect(overridesOf(settings)).toEqual([
			{
				setting: "protection",
				value: "kept-apart",
				preset: "provincial-health",
				from: "override",
				place: "Customer",
				clause: "s. 34",
			},
		]);
	});
});

describe("an override's value", () => {
	test("is refused where the setting takes no such value, reason or not, and is not recorded", () => {
		const settings = settingsOf();

		for (const value of ["unsafe", "SAFE"]) {
			const findings = settings.override({
				setting: "failure-text",
				place: "billing-queue",
				schema: "queue",
				value,
				reason: "we read it",
			});

			expect(rulesOf(findings)).toEqual([
				["failure-text", "billing-queue", "failure-text", "GDPR Art. 5(1)(f)"],
			]);
			expect(findings[0]?.message).toContain("no value of the setting");
		}

		expect(
			rulesOf(
				settings.override({
					setting: "reads.keep",
					place: "audit",
					value: "forever",
				}),
			),
		).toEqual([["reads.keep", "audit", "reads.keep", undefined]]);

		expect(overridesOf(settings)).toEqual([]);
	});

	test("that weakens needs a reason with words in it", () => {
		const settings = settingsOf();

		for (const reason of ["", "   "]) {
			expect(
				settings.override({
					setting: "failure-text",
					place: "billing-queue",
					schema: "queue",
					value: "full",
					reason,
				}),
			).toHaveLength(1);
		}

		expect(
			settings.override({
				setting: "export",
				place: "Archive",
				value: false,
				reason: "archived records are exported elsewhere",
			}),
		).toEqual([]);
	});
});

describe("a source built outside the preset", () => {
	test("on a database the preset is in force for is refused, naming the source, the path and the clause", () => {
		const store = {};
		const settings = settingsOf();

		expect(claimPrivacyStores(settings, [store])).toEqual([]);

		let thrown: unknown;

		try {
			refuseOutsidePrivacy(
				store,
				source("Customer", Registered) as Parameters<
					typeof refuseOutsidePrivacy
				>[1],
			);
		} catch (error) {
			thrown = error;
		}

		expect(thrown).toBeInstanceOf(PolicyViolation);
		expect(rulesOf((thrown as PolicyViolation).findings)).toEqual([
			["outside-preset", "Customer", "email", "GDPR Art. 32(1)(a)"],
		]);
	});

	test("in a scope still open before the preset is put in force is refused when it is", () => {
		const store = {};
		const scope = Effect.runSync(Scope.make());

		Effect.runSync(
			underPrivacy(source("Customer", Registered), at(store)).pipe(
				Effect.provideService(Scope.Scope, scope),
			),
		);

		expect(rulesOf(claimPrivacyStores(settingsOf(), [store]))).toEqual([
			["outside-preset", "Customer", "email", "GDPR Art. 32(1)(a)"],
		]);
	});

	test("in a scope still open is refused when a source under the preset is built on the same database", () => {
		const store = {};
		const scope = Effect.runSync(Scope.make());

		Effect.runSync(
			underPrivacy(source("Customer", Registered), at(store)).pipe(
				Effect.provideService(Scope.Scope, scope),
			),
		);

		const error = violation(
			placed(source("Order", Registered), settingsOf(), at(store)),
		);

		expect(rulesOf(error.findings)).toEqual([
			["outside-preset", "Customer", "email", "GDPR Art. 32(1)(a)"],
		]);
	});

	test("in a scope that has closed is forgotten: a preset put in force later starts", () => {
		const store = {};
		const scope = Effect.runSync(Scope.make());

		Effect.runSync(
			underPrivacy(source("Customer", Registered), at(store)).pipe(
				Effect.provideService(Scope.Scope, scope),
			),
		);
		Effect.runSync(Scope.close(scope, Exit.void));

		expect(claimPrivacyStores(settingsOf(), [store])).toEqual([]);
		expect(
			Exit.isSuccess(
				placed(source("Order", Registered), settingsOf(), at(store)),
			),
		).toBe(true);
	});

	test("with no scope is held only to the preset in force when it is built", () => {
		const store = {};

		expect(
			Exit.isSuccess(
				Effect.runSyncExit(
					underPrivacy(source("Customer", Registered), at(store)),
				),
			),
		).toBe(true);
		expect(claimPrivacyStores(settingsOf(), [store])).toEqual([]);
	});

	test("after the preset that held its database is released is let be", () => {
		const store = {};
		const settings = settingsOf();

		claimPrivacyStores(settings, [store]);
		releasePrivacyStores(settings);

		expect(
			Exit.isSuccess(
				Effect.runSyncExit(
					underPrivacy(source("Customer", Registered), at(store)),
				),
			),
		).toBe(true);
		expect(() =>
			refuseOutsidePrivacy(
				store,
				source("Customer", Registered) as Parameters<
					typeof refuseOutsidePrivacy
				>[1],
			),
		).not.toThrow();
	});

	test("on a database a place under the preset claimed is let be once that preset is released", () => {
		const store = {};
		const settings = settingsOf();

		expect(
			Exit.isSuccess(placed(source("Order", Registered), settings, at(store))),
		).toBe(true);

		releasePrivacyStores(settings);

		expect(
			Exit.isSuccess(
				Effect.runSyncExit(
					underPrivacy(source("Customer", Registered), at(store)),
				),
			),
		).toBe(true);
	});

	test("is still refused by a later preset when an earlier one is released", () => {
		const store = {};
		const earlier = settingsOf();
		const later = settingsOf();

		claimPrivacyStores(earlier, [store]);
		claimPrivacyStores(later, [store]);
		releasePrivacyStores(earlier);

		expect(() =>
			refuseOutsidePrivacy(
				store,
				source("Customer", Registered) as Parameters<
					typeof refuseOutsidePrivacy
				>[1],
			),
		).toThrow(PolicyViolation);
	});

	test("with no declared field, or on another database, is let be", () => {
		const store = {};

		claimPrivacyStores(settingsOf(), [store]);

		expect(() =>
			refuseOutsidePrivacy(
				store,
				source("Counter", Counted) as Parameters<
					typeof refuseOutsidePrivacy
				>[1],
			),
		).not.toThrow();
		expect(() =>
			refuseOutsidePrivacy(
				{},
				source("Customer", Registered) as Parameters<
					typeof refuseOutsidePrivacy
				>[1],
			),
		).not.toThrow();
	});
});

describe("consumerUnderPrivacy", () => {
	const Examined = Schema.TaggedStruct("Examined", {
		id: Schema.String,
		email: personal(Schema.String, { category: "contact", erased: "" }),
		diagnosis: personal(Schema.String, { category: "health", erased: "" }),
	});

	/** Contact may print in full; health may not. */
	const mixed = definePreset({
		name: "mixed",
		categories: {
			contact: { failureText: "full", clause: "c. 1" },
			health: { failureText: "safe", clause: "h. 1" },
		},
		spans: "hashed",
	});

	const examined = {
		aggregateType: "Visit",
		events: codec(Examined),
		subject: "id",
	};

	const consumerUnder = (
		settings: ReturnType<typeof settingsOf>,
		sources: ReadonlyArray<{ readonly aggregateType: string }> | undefined,
		aggregateIds = makeAggregateIdFormatter(),
		place = "visits",
	) =>
		Effect.runSync(
			consumerUnderPrivacy({
				place,
				kind: "subscription",
				sources,
				aggregateIds,
			}).pipe(Effect.provideService(PrivacySettings, settings)),
		);

	const overridesOf = (settings: ReturnType<typeof settingsOf>) =>
		settings.describe().filter((entry) => entry.from === "override");

	test("judges every category before it records any: a refusal leaves nothing listed", () => {
		const settings = settingsOf(mixed);
		const consumer = consumerUnder(settings, [examined]);
		const exit = Effect.runSyncExit(consumer.resolve({ failureText: "full" }));

		expect(rulesOf(violation(exit).findings)).toEqual([
			["failure-text", "visits", "failureText", "h. 1"],
		]);
		expect(overridesOf(settings)).toEqual([]);
	});

	test("lists what a run is in force with, and nothing once it starts again with the preset's own", () => {
		const settings = settingsOf(mixed);
		const reason = "the tracker is inside the agreement";

		const loud = consumerUnder(settings, [examined]);

		Effect.runSync(
			loud.resolve({ failureText: "full", failureTextReason: reason }),
		);

		expect(
			overridesOf(settings).map((entry) => [
				entry.setting,
				entry.category,
				entry.value,
			]),
		).toEqual([
			["failure-text", "contact", "full"],
			["failure-text", "health", "full"],
		]);

		// Started again with nothing given.
		const answer = Effect.runSync(loud.resolve());

		expect(answer.failureText).toBe("safe");
		expect(overridesOf(settings)).toEqual([]);
	});

	test("two consumers at one place each keep what they set, in either order, until each closes", () => {
		const reason = "approved incident sink";

		/** The failure-text overrides at `visits`, as `[value, reason]`. */
		const listed = (settings: ReturnType<typeof settingsOf>) =>
			overridesOf(settings)
				.filter((entry) => entry.setting === "failure-text")
				.map((entry) => [entry.value, entry.reason]);

		const build = (settings: ReturnType<typeof settingsOf>) =>
			consumerUnderPrivacy({
				place: "visits",
				kind: "subscription",
				sources: [examined],
				aggregateIds: makeAggregateIdFormatter(),
			}).pipe(Effect.provideService(PrivacySettings, settings));

		// The loud one first, then a quiet one at the same place.
		const first = settingsOf(gdpr());

		Effect.runSync(
			Effect.scoped(
				Effect.gen(function* () {
					const loud = yield* build(first);

					yield* loud.resolve({
						failureText: "full",
						failureTextReason: reason,
					});

					yield* Effect.scoped(
						Effect.gen(function* () {
							const quiet = yield* build(first);

							expect((yield* quiet.resolve()).failureText).toBe("safe");
							expect(listed(first)).toEqual([["full", reason]]);
							expect(first.consumers()).toHaveLength(2);
						}),
					);

					// The quiet one closed: the loud one's is still on record.
					expect(listed(first)).toEqual([["full", reason]]);
					expect(first.consumers()).toHaveLength(1);
				}),
			),
		);

		expect(listed(first)).toEqual([]);
		expect(first.consumers()).toEqual([]);

		// The quiet one first, then the loud one; the loud one closes first.
		const second = settingsOf(gdpr());

		Effect.runSync(
			Effect.scoped(
				Effect.gen(function* () {
					const quiet = yield* build(second);

					yield* quiet.resolve();

					yield* Effect.scoped(
						Effect.gen(function* () {
							const loud = yield* build(second);

							yield* loud.resolve({
								failureText: "full",
								failureTextReason: reason,
							});

							// The quiet one runs again: the loud one's stays.
							yield* quiet.resolve({ failureText: "safe" });

							expect(listed(second)).toEqual(
								expect.arrayContaining([
									["full", reason],
									["safe", undefined],
								]),
							);
							expect(listed(second)).toHaveLength(2);
						}),
					);

					expect(listed(second)).toEqual([["safe", undefined]]);
					expect(second.consumers()).toHaveLength(1);
				}),
			),
		);

		expect(listed(second)).toEqual([]);
	});

	test("answers again once a source it reads by name alone is built with a declared field, the same options and all", () => {
		const settings = settingsOf(gdpr());
		const consumer = consumerUnder(settings, [{ aggregateType: "Visit" }]);

		// Visit, as built first, declares nothing.
		expect(Exit.isSuccess(placed(source("Visit", Counted), settings))).toBe(
			true,
		);

		const before = Effect.runSync(consumer.resolve());

		expect([before.failureText, before.aggregateIds.mode]).toEqual([
			"full",
			"plain",
		]);

		// A later version of Visit declares an email.
		expect(
			Exit.isSuccess(
				placed(
					source("Visit", Registered, { protect: encryptedStandIn }),
					settings,
				),
			),
		).toBe(true);

		const after = Effect.runSync(consumer.resolve());

		expect([after.failureText, after.aggregateIds.mode]).toEqual([
			"safe",
			"hashed",
		]);
	});

	test("holds a source it knows by name alone, and no sources at all, as declared", () => {
		const settings = settingsOf(gdpr());

		for (const sources of [[{ aggregateType: "Elsewhere" }], [], undefined]) {
			const answer = Effect.runSync(consumerUnder(settings, sources).resolve());

			expect(answer.failureText).toBe("safe");
			expect(answer.aggregateIds.mode).toBe("hashed");
		}

		// A source it is told declares nothing is held as it says.
		const told = Effect.runSync(
			consumerUnder(settings, [
				{ aggregateType: "Counter", personal: false } as never,
			]).resolve(),
		);

		expect(told.failureText).toBe("full");
		expect(told.aggregateIds.mode).toBe("plain");
	});

	test("keeps span ids its store states, held as an override: a weaker mode needs the store's reason", () => {
		const settings = settingsOf(gdpr());

		// Left to the default, the preset's.
		expect(
			Effect.runSync(consumerUnder(settings, [examined]).resolve()).aggregateIds
				.mode,
		).toBe("hashed");

		// Stated stricter, kept and listed.
		const omitted = Effect.runSync(
			Effect.scoped(
				Effect.flatMap(
					consumerUnderPrivacy({
						place: "visits",
						kind: "subscription",
						sources: [examined],
						aggregateIds: makeAggregateIdFormatter({ aggregateId: "omit" }),
					}),
					(consumer) => consumer.resolve(),
				),
			).pipe(Effect.provideService(PrivacySettings, settings)),
		);

		expect(omitted.aggregateIds.mode).toBe("omit");
		// Listed while it was in force; its scope closed, it is gone.
		expect(overridesOf(settings)).toEqual([]);

		const kept = consumerUnder(
			settings,
			[examined],
			makeAggregateIdFormatter({ aggregateId: "omit" }),
		);

		Effect.runSync(kept.resolve());

		expect(overridesOf(settings)).toMatchObject([
			{ setting: "spans.aggregate-id", value: "omit", place: "visits" },
		]);

		// Stated weaker, refused without a reason.
		const refused = Effect.runSyncExit(
			consumerUnder(
				settings,
				[examined],
				makeAggregateIdFormatter({ aggregateId: "plain" }),
			).resolve(),
		);

		expect(rulesOf(violation(refused).findings)).toEqual([
			["spans.aggregate-id", "visits", "aggregateId", expect.any(String)],
		]);

		// And kept, with one.
		const reason = "ids here are opaque";
		const plain = Effect.runSync(
			consumerUnder(
				settings,
				[examined],
				makeAggregateIdFormatter({
					aggregateId: "plain",
					aggregateIdReason: reason,
				}),
			).resolve(),
		);

		expect(plain.aggregateIds.mode).toBe("plain");
		// Beside the one still in force that omits them.
		expect(
			overridesOf(settings).map((entry) => [entry.value, entry.reason]),
		).toEqual([
			["omit", undefined],
			["plain", reason],
		]);
	});

	test("is taken out of force, with what it set, when the scope it was built in closes", () => {
		const settings = settingsOf(gdpr());

		Effect.runSync(
			Effect.scoped(
				Effect.gen(function* () {
					const consumer = yield* consumerUnderPrivacy({
						place: "visits",
						kind: "subscription",
						sources: [examined],
						aggregateIds: makeAggregateIdFormatter(),
					});

					yield* consumer.resolve({ failureText: "safe" });

					expect(settings.consumers().map((each) => each.place)).toEqual([
						"visits",
					]);
					expect(overridesOf(settings)).toHaveLength(1);
				}),
			).pipe(Effect.provideService(PrivacySettings, settings)),
		);

		expect(settings.consumers()).toEqual([]);
		expect(overridesOf(settings)).toEqual([]);
	});

	test("a consumer named like an aggregate type never clears that source's own overrides", () => {
		const settings = settingsOf(gdpr());
		const reason = "ids here are opaque";

		const store = bindAggregateIdFormatter(
			{},
			makeAggregateIdFormatter({
				aggregateId: "plain",
				aggregateIdReason: reason,
			}),
		);

		expect(
			Exit.isSuccess(
				placed(
					source("Visit", Registered, { protect: encryptedStandIn }),
					settings,
					at(store),
				),
			),
		).toBe(true);

		const sourceOverride = {
			setting: "spans.aggregate-id",
			value: "plain",
			place: "Visit",
			reason,
		};

		expect(overridesOf(settings)).toContainEqual(
			expect.objectContaining(sourceOverride),
		);

		// A consumer at a place of the same name, run and released.
		Effect.runSync(
			Effect.scoped(
				Effect.gen(function* () {
					const consumer = yield* consumerUnderPrivacy({
						place: "Visit",
						kind: "subscription",
						sources: [examined],
						aggregateIds: makeAggregateIdFormatter(),
					});

					yield* consumer.resolve({ failureText: "safe" });
				}),
			).pipe(Effect.provideService(PrivacySettings, settings)),
		);

		expect(overridesOf(settings)).toContainEqual(
			expect.objectContaining(sourceOverride),
		);
	});
});

describe("the protection a consumer reads a source through", () => {
	const keptStandIn = named("kept-apart");
	const reader = named("reader");

	/** What the reader was last told it cannot open. */
	let deferred: ReadonlyMap<string, string> | undefined;

	const reading = (
		opens: ReadonlyArray<string>,
		lacks?: PrivacyProtections["lacks"],
	) =>
		settingsOf(gdpr(), {
			apply: (name) => (name === "encrypted" ? encryptedStandIn : undefined),
			read: (names, unavailable) => {
				deferred = unavailable;

				const known = names.filter((name) => opens.includes(name));

				return known.length === 0
					? undefined
					: { protect: reader, opens: known };
			},
			lacks,
		});

	/** No synchronous keys: `encrypted` cannot be opened on SQLite's synchronous face. */
	const noSyncKeys: PrivacyProtections["lacks"] = (name, face) =>
		name === "encrypted" && face === "syncTransform"
			? "SyncSubjectKeys"
			: undefined;

	const registered = {
		aggregateType: "Customer",
		events: codec(Registered),
		subject: "id",
	};

	const readThrough = (settings: ReturnType<typeof settingsOf>) =>
		Effect.runSyncExit(settings.readerProtection(registered, "transform"));

	test("is the reader of every form the preset accepts, whether or not the repository is built yet", () => {
		const settings = reading(["encrypted", "kept-apart"]);

		// Before the repository: the reader.
		expect(readThrough(settings)).toEqual(Exit.succeed(reader));

		// After one that keeps its values apart: the reader still.
		expect(
			Exit.isSuccess(
				placed(
					source("Customer", Registered, { protect: keptStandIn }),
					settings,
				),
			),
		).toBe(true);
		expect(readThrough(settings)).toEqual(Exit.succeed(reader));
	});

	test("refuses, once the repository is built, a form of its own the reader cannot open", () => {
		const settings = reading(["encrypted"]);

		expect(
			Exit.isSuccess(
				placed(
					source("Customer", Registered, { protect: keptStandIn }),
					settings,
				),
			),
		).toBe(true);

		expect(rulesOf(violation(readThrough(settings)).findings)).toEqual([
			["protection", "Customer", "", "GDPR Art. 32(1)(a)"],
		]);
		expect(violation(readThrough(settings)).message).toContain(
			"states kept-apart, which the consumer cannot open",
		);
	});

	test("leaves a form it cannot open on the consumer's face to the read, and refuses only where it can open none, or the one the repository writes", () => {
		const sync = (settings: ReturnType<typeof settingsOf>) =>
			Effect.runSyncExit(
				settings.readerProtection(registered, "syncTransform"),
			);

		// Kept apart can still be read: the reader, told encrypted cannot.
		const both = reading(["encrypted", "kept-apart"], noSyncKeys);

		expect(sync(both)).toEqual(Exit.succeed(reader));
		expect([...(deferred ?? new Map())]).toEqual([
			["encrypted", "SyncSubjectKeys"],
		]);

		// The effectful face lacks nothing.
		expect(readThrough(both)).toEqual(Exit.succeed(reader));
		expect(deferred?.size).toBe(0);

		// Nothing it could read: refused at build, naming what to provide.
		const sealedOnly = reading(["encrypted"], noSyncKeys);

		expect(violation(sync(sealedOnly)).message).toContain("SyncSubjectKeys");

		// The repository took encrypted from the preset: the consumer has to open it.
		const taken = reading(["encrypted", "kept-apart"], noSyncKeys);

		expect(Exit.isSuccess(placed(source("Customer", Registered), taken))).toBe(
			true,
		);
		expect(rulesOf(violation(sync(taken)).findings)).toEqual([
			["protection", "Customer", "", "GDPR Art. 32(1)(a)"],
		]);
		expect(violation(sync(taken)).message).toContain(
			"through encrypted from gdpr, which layerPrivacy was not given SyncSubjectKeys",
		);

		// One that keeps its values apart asks nothing the layer lacks.
		const kept = reading(["encrypted", "kept-apart"], noSyncKeys);

		expect(
			Exit.isSuccess(
				placed(
					source("Customer", Registered, { protect: named("kept-apart") }),
					kept,
				),
			),
		).toBe(true);
		expect(sync(kept)).toEqual(Exit.succeed(reader));
	});
});
