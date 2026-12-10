import { describe, expect, test } from "bun:test";
import { Cause, Effect, Exit, Schema } from "effect";
import {
	checkPolicy,
	definePolicy,
	describePersonalData,
	notPersonal,
	type PayloadTransform,
	type PolicyFinding,
	type PolicyRuleInput,
	PolicyViolation,
	personal,
	policyFindings,
	type Protection,
} from "../../src/core";
import { encrypted, keptApart } from "../../src/privacy";

const policy = definePolicy({
	strict: true,
	categories: {
		name: { protection: "either", failureText: "safe" },
		health: { protection: "encrypted", reads: "recorded", special: true },
		tokenized: { protection: "tokenized" },
		note: { protection: "none" },
	},
});

const declaredId = notPersonal(Schema.String);

const DiagnosisRecorded = Schema.TaggedStruct("DiagnosisRecorded", {
	id: declaredId,
	diagnosis: personal(Schema.String, { category: "health", erased: "" }),
});

const sourceOf = (events: Schema.Top, extra: object = {}) => ({
	aggregateType: "Patient",
	events: events as Schema.Codec<any, Schema.Json>,
	schemaVersion: 1,
	subject: "id",
	...extra,
});

const failureOf = (effect: Effect.Effect<void, unknown>): unknown => {
	const exit = Effect.runSyncExit(effect);

	if (Exit.isSuccess(exit)) return undefined;

	return Cause.squash(exit.cause);
};

const identity: PayloadTransform = {
	encode: (payload) => Effect.succeed(payload),
	decode: (payload) => Effect.succeed(payload),
};

const ownProtection = (name?: string): Protection => ({
	_tag: "Protection",
	...(name === undefined ? {} : { name }),
	bind: () => ({ transform: Effect.succeed(identity) }),
});

describe("checkPolicy: protection", () => {
	test("a health field with no encryption fails, naming source, event, path and rule", () => {
		const findings = policyFindings(policy, {
			sources: [sourceOf(DiagnosisRecorded)],
		});

		expect(findings).toEqual([
			{
				rule: "protection",
				source: "Patient",
				schema: "events",
				event: "DiagnosisRecorded",
				path: "diagnosis",
				category: "health",
				message:
					'Patient.DiagnosisRecorded "diagnosis" is declared health, which this policy requires encrypted; its source has no protection (protection)',
			},
		]);
	});

	test("the same source wired with encryption passes", () => {
		expect(
			policyFindings(policy, {
				sources: [sourceOf(DiagnosisRecorded, { protect: encrypted() })],
			}),
		).toEqual([]);
		expect(
			Exit.isSuccess(
				Effect.runSyncExit(
					checkPolicy(policy, {
						sources: [sourceOf(DiagnosisRecorded, { protect: encrypted() })],
					}),
				),
			),
		).toBe(true);
	});

	test("kept apart does not satisfy encrypted, and names what it is", () => {
		const findings = policyFindings(policy, {
			sources: [sourceOf(DiagnosisRecorded, { protect: keptApart() })],
		});

		expect(findings).toHaveLength(1);
		expect(findings[0]?.message).toContain(
			"which this policy requires encrypted; its source is protected by kept-apart",
		);
	});

	test("the failure stops the start with the finding", () => {
		const error = failureOf(
			checkPolicy(policy, { sources: [sourceOf(DiagnosisRecorded)] }),
		);

		expect(error).toBeInstanceOf(PolicyViolation);
		expect((error as PolicyViolation).findings[0]?.rule).toBe("protection");
	});

	test("either takes encryption or values kept apart, and nothing else", () => {
		const Named = Schema.TaggedStruct("PatientNamed", {
			id: declaredId,
			name: personal(Schema.String, { category: "name", erased: "" }),
		});

		expect(
			policyFindings(policy, {
				sources: [sourceOf(Named, { protect: encrypted() })],
			}),
		).toEqual([]);
		expect(
			policyFindings(policy, {
				sources: [sourceOf(Named, { protect: keptApart() })],
			}),
		).toEqual([]);

		const unprotected = policyFindings(policy, { sources: [sourceOf(Named)] });

		expect(unprotected.map((finding) => finding.rule)).toEqual(["protection"]);
		expect(unprotected[0]?.message).toContain(
			"which this policy requires encrypted or kept-apart",
		);

		const unnamed = policyFindings(policy, {
			sources: [sourceOf(Named, { payload: identity })],
		});

		expect(unnamed[0]?.message).toContain(
			"its source is protected by a transform with no name",
		);
	});

	test("a category that requires no protection passes unwired", () => {
		const Noted = Schema.TaggedStruct("NoteTaken", {
			id: declaredId,
			note: personal(Schema.String, {
				category: { name: "note", special: false },
				erased: "",
			}),
		});

		expect(policyFindings(policy, { sources: [sourceOf(Noted)] })).toEqual([]);
	});

	test("a snapshot carrying the category is held to it through its source's wiring", () => {
		const State = Schema.Struct({
			id: declaredId,
			lastDiagnosis: personal(Schema.String, {
				category: "health",
				erased: "",
			}),
		});

		const unprotected = policyFindings(policy, {
			sources: [sourceOf(DiagnosisRecorded, { snapshots: { codec: State } })],
		});

		expect(unprotected).toContainEqual(
			expect.objectContaining({
				rule: "protection",
				schema: "snapshot",
				event: "",
				path: "lastDiagnosis",
				message:
					'Patient snapshot "lastDiagnosis" is declared health, which this policy requires encrypted; its source has no protection (protection)',
			}),
		);

		expect(
			policyFindings(policy, {
				sources: [
					sourceOf(DiagnosisRecorded, {
						snapshots: { codec: State },
						protect: encrypted(),
					}),
				],
			}),
		).toEqual([]);
	});
});

describe("checkPolicy: a protection of the application's own", () => {
	const Paid = Schema.TaggedStruct("PaymentTaken", {
		id: declaredId,
		pan: personal(Schema.String, {
			category: { name: "tokenized", special: false },
			erased: "",
		}),
	});

	test("passes when a source is wired with a transform under its name", () => {
		expect(
			policyFindings(policy, {
				sources: [
					sourceOf(Paid, { payload: { ...identity, name: "tokenized" } }),
				],
			}),
		).toEqual([]);
	});

	test("passes when a source is wired with a protection under its name", () => {
		expect(
			policyFindings(policy, {
				sources: [sourceOf(Paid, { protect: ownProtection("tokenized") })],
			}),
		).toEqual([]);
	});

	test("fails by its name when not", () => {
		for (const [extra, wired] of [
			[{}, "its source has no protection"],
			[{ protect: encrypted() }, "its source is protected by encrypted"],
			[
				{ payload: { ...identity, name: "masked" } },
				"its source is protected by masked",
			],
			[
				{ protect: ownProtection() },
				"its source is protected by a protection with no name",
			],
		] as const) {
			const findings = policyFindings(policy, {
				sources: [sourceOf(Paid, extra)],
			});

			expect(findings).toEqual([
				expect.objectContaining({
					rule: "protection",
					event: "PaymentTaken",
					path: "pan",
					category: "tokenized",
				}),
			]);
			expect(findings[0]?.message).toContain(
				`which this policy requires tokenized; ${wired}`,
			);
		}
	});

	test("a wired name the policy reserves is refused", () => {
		for (const name of ["none", "either", ""]) {
			expect(() =>
				policyFindings(policy, {
					sources: [sourceOf(Paid, { payload: { ...identity, name } })],
				}),
			).toThrow(/Patient.*protection name/);
		}
	});
});

describe("checkPolicy: rules of the application's own", () => {
	const audited: PolicyFinding = {
		rule: "health-audited",
		source: "Patient",
		schema: "events",
		event: "DiagnosisRecorded",
		path: "diagnosis",
		category: "health",
		message:
			'Patient.DiagnosisRecorded "diagnosis" is health, which this application audits; Patient has no audit trail (health-audited)',
	};

	test("a rule is given the declared fields and the wiring", () => {
		const seen: Array<PolicyRuleInput> = [];

		const own = definePolicy({
			categories: { health: { protection: "encrypted" } },
			rules: [
				(input) => {
					seen.push(input);

					return [];
				},
			],
		});

		const source = sourceOf(DiagnosisRecorded, { protect: encrypted() });

		expect(policyFindings(own, { sources: [source] })).toEqual([]);
		expect(seen).toHaveLength(1);
		expect(seen[0]?.wiring.sources?.[0]).toBe(source);
		expect(seen[0]?.policy).toBe(own);
		expect(seen[0]?.fields).toEqual([
			{
				source: "Patient",
				schema: "events",
				event: "DiagnosisRecorded",
				path: "diagnosis",
				category: "health",
				special: true,
				subject: "id",
				protection: "encrypted",
			},
		]);
	});

	test("a finding it answers stops the start beside the built-in ones", () => {
		const own = definePolicy({
			categories: policy.categories,
			rules: [
				({ fields }) =>
					fields
						.filter((field) => field.category === "health")
						.map(() => audited),
			],
		});

		const error = failureOf(
			checkPolicy(own, { sources: [sourceOf(DiagnosisRecorded)] }),
		) as PolicyViolation;

		expect(error).toBeInstanceOf(PolicyViolation);
		expect(error.findings.map((finding) => finding.rule)).toEqual([
			"protection",
			"health-audited",
		]);
		expect(error.findings[1]).toEqual(audited);
		expect(error.message).toContain(audited.message);
	});

	test("a rule that answers nothing lets the start go on", () => {
		const own = definePolicy({
			categories: policy.categories,
			rules: [() => []],
		});

		expect(
			Exit.isSuccess(
				Effect.runSyncExit(
					checkPolicy(own, {
						sources: [sourceOf(DiagnosisRecorded, { protect: encrypted() })],
					}),
				),
			),
		).toBe(true);
	});

	test("definePolicy refuses rules that are not functions", () => {
		expect(() =>
			definePolicy({ categories: {}, rules: ["audited" as never] }),
		).toThrow(/rule 0 must be a function/);
		expect(() => definePolicy({ categories: {}, rules: {} as never })).toThrow(
			/rules must be an array of functions/,
		);
	});

	test("an answer not in the findings' form is refused, naming the rule", () => {
		function auditTrail(): ReadonlyArray<PolicyFinding> {
			return [{ rule: "audited" } as never];
		}

		const own = definePolicy({ categories: {}, rules: [auditTrail] });

		expect(() => policyFindings(own, { sources: [] })).toThrow(
			/rule auditTrail answered a finding without/,
		);
	});
});

describe("describePersonalData with a policy", () => {
	test("reports each field's protection and status against it", () => {
		const Admitted = Schema.TaggedStruct("PatientAdmitted", {
			id: declaredId,
			name: personal(Schema.String, { category: "name", erased: "" }),
			ward: personal(Schema.String, { category: "location", erased: "" }),
		});

		const Event = Schema.Union([Admitted, DiagnosisRecorded]);

		const entries = describePersonalData(
			[sourceOf(Schema.toCodecJson(Event), { protect: keptApart() })],
			{ policy },
		);

		expect(
			entries.map(({ event, path, protection, status, findings }) => ({
				event,
				path,
				protection,
				status,
				rules: findings?.map((finding) => finding.rule),
			})),
		).toEqual([
			{
				event: "PatientAdmitted",
				path: "name",
				protection: "kept-apart",
				status: "met",
				rules: [],
			},
			{
				event: "PatientAdmitted",
				path: "ward",
				protection: "kept-apart",
				status: "unmet",
				rules: ["unknown-category"],
			},
			{
				event: "DiagnosisRecorded",
				path: "diagnosis",
				protection: "kept-apart",
				status: "unmet",
				rules: ["protection"],
			},
		]);
	});

	test("an unwired source reads as none, and a rule's finding counts against its field", () => {
		const own = definePolicy({
			categories: { health: { protection: "none" } },
			rules: [
				({ fields }) =>
					fields.map((field) => ({
						rule: "reviewed",
						source: field.source,
						schema: field.schema,
						event: field.event,
						path: field.path,
						message: `${field.path} is not reviewed (reviewed)`,
					})),
			],
		});

		const [entry] = describePersonalData([sourceOf(DiagnosisRecorded)], {
			policy: own,
		});

		expect(entry?.protection).toBe("none");
		expect(entry?.status).toBe("unmet");
		expect(entry?.findings?.map((finding) => finding.rule)).toEqual([
			"reviewed",
		]);
	});

	test("without a policy the entries are as they were", () => {
		const [entry] = describePersonalData([sourceOf(DiagnosisRecorded)]);

		expect(entry).not.toHaveProperty("protection");
		expect(entry).not.toHaveProperty("status");
	});
});

describe("policy review regressions", () => {
	test("inventories snapshot fields with their evaluated protection", () => {
		const State = Schema.Struct({
			diagnosis: personal(Schema.String, { category: "health", erased: "" }),
		});

		const Event = Schema.TaggedStruct("Seen", { id: declaredId });

		for (const [protect, status] of [
			[undefined, "unmet"],
			[encrypted(), "met"],
		] as const) {
			const entries = describePersonalData(
				[sourceOf(Event, { snapshots: { codec: State }, protect })],
				{ policy },
			);

			expect(
				entries.find((entry) => entry.schema === "snapshot"),
			).toMatchObject({ path: "diagnosis", status });
		}
	});
	test("keeps findings with their source and category and reads protection once", () => {
		const Variant = Schema.Union([
			Schema.Struct({
				data: personal(Schema.String, { category: "health", erased: "" }),
			}),
			Schema.Struct({
				data: personal(Schema.String, { category: "name", erased: "" }),
			}),
		]);

		let reads = 0;
		const protectedSource = sourceOf(
			Schema.TaggedStruct("Variant", { id: declaredId, ambiguous: Variant }),
			{
				payload: {
					...identity,
					get name() {
						return ++reads === 1 ? "encrypted" : "masked";
					},
				},
			},
		);

		const entries = describePersonalData(
			[sourceOf(DiagnosisRecorded), protectedSource],
			{ policy },
		);

		expect(reads).toBe(1);
		expect(
			entries
				.filter((entry) => entry.event === "Variant")
				.map((entry) => [entry.category, entry.protection, entry.status]),
		).toEqual([
			["health", "encrypted", "met"],
			["name", "encrypted", "met"],
		]);
		const duplicate = describePersonalData(
			[
				sourceOf(DiagnosisRecorded),
				sourceOf(DiagnosisRecorded, { protect: encrypted() }),
			],
			{ policy },
		);

		expect(duplicate.map((entry) => entry.status)).toEqual(["unmet", "met"]);
		const variants = describePersonalData(
			[
				sourceOf(
					Schema.TaggedStruct("Variant", {
						id: declaredId,
						ambiguous: Variant,
					}),
				),
			],
			{ policy },
		);

		expect(
			variants.map((entry) => [
				entry.category,
				entry.findings?.map((finding) => finding.category),
			]),
		).toEqual([
			["health", ["health"]],
			["name", ["name"]],
		]);
	});
	test("does not credit a decoder alone and refuses competing wiring", () => {
		expect(
			policyFindings(policy, {
				sources: [
					sourceOf(DiagnosisRecorded, {
						payload: { name: "encrypted", decode: identity.decode },
					}),
				],
			})[0]?.rule,
		).toBe("protection");
		expect(() =>
			policyFindings(policy, {
				sources: [
					sourceOf(DiagnosisRecorded, {
						payload: identity,
						protect: encrypted(),
					}),
				],
			}),
		).toThrow(/both protect and payload/);
	});
	test("retains validated custom finding values", () => {
		let reads = 0;
		const own = definePolicy({
			categories: {},
			rules: [
				() => [
					{
						rule: "audit",
						source: "Patient",
						schema: "events",
						event: "E",
						path: "p",
						get message() {
							return ++reads === 1 ? "valid" : (undefined as never);
						},
					},
				],
			],
		});

		const error = failureOf(checkPolicy(own, {})) as PolicyViolation;

		expect(error.message).toContain("valid");
		expect(reads).toBe(1);
	});
});
