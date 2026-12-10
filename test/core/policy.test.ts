import { describe, expect, test } from "bun:test";
import { Cause, Effect, Exit, Schema } from "effect";
import {
	checkPolicy,
	definePolicy,
	notPersonal,
	PersonalDeclarationError,
	type PolicyDefinition,
	type PolicyFinding,
	type PolicyRetention,
	PolicyViolation,
	personal,
	policyFindings,
} from "../../src/core";

const policy = definePolicy({
	strict: true,
	categories: {
		name: { protection: "either", failureText: "safe" },
		contact: { protection: "either", failureText: "safe" },
		health: { protection: "encrypted", reads: "recorded", special: true },
		"card-verification": { forbidden: true },
	},
});

const sourceOf = (events: Schema.Top, extra: object = {}) => ({
	aggregateType: "Patient",
	events: events as Schema.Codec<any, Schema.Json>,
	schemaVersion: 1,
	subject: "id",
	...extra,
});

const declaredId = notPersonal(Schema.String);

const failureOf = (
	effect: Effect.Effect<void, unknown>,
): PolicyViolation | PersonalDeclarationError | undefined => {
	const exit = Effect.runSyncExit(effect);

	if (Exit.isSuccess(exit)) return undefined;

	return Cause.squash(exit.cause) as PolicyViolation | PersonalDeclarationError;
};

describe("definePolicy", () => {
	test("keeps the categories it is given, including ones of the application's own", () => {
		const own = definePolicy({
			categories: {
				"loyalty-tier": { protection: "none" },
				"card-verification": { forbidden: true },
			},
		});

		expect(own.strict).toBe(false);
		expect(Object.keys(own.categories)).toEqual([
			"loyalty-tier",
			"card-verification",
		]);
		expect(own.categories["card-verification"]?.forbidden).toBe(true);
	});

	for (const [name, minimum] of [
		["a boxed string", new String("30 days")],
		["a trim object", { trim: () => "30 days" }],
		["a null-prototype object", Object.create(null)],
		[
			"an object with throwing conversion",
			{
				[Symbol.toPrimitive]: () => {
					throw new Error("boom");
				},
			},
		],
	] as const) {
		test(`retention minimum refuses ${name}`, () => {
			expect(() =>
				definePolicy({
					categories: { health: { retention: { minimum: minimum as never } } },
				}),
			).toThrow(/health.*retention minimum.*not a duration/);
		});
	}

	test("retention minimum accepts a primitive duration string", () => {
		expect(
			definePolicy({
				categories: { health: { retention: { minimum: "30 days" } } },
			}).categories.health?.retention?.minimum,
		).toBe("30 days");
	});

	test("takes the whole per-category shape", () => {
		const full = definePolicy({
			erasure: "allowed",
			categories: {
				health: {
					protection: "encrypted",
					failureText: "safe",
					reads: "recorded",
					retention: { required: true, minimum: "6 years" },
					erasure: "deferred",
					special: true,
				},
				ledger: { protection: "redacted-by-us", erasure: "never" },
			},
		});

		expect(full.erasure).toBe("allowed");
		expect(full.categories.health).toEqual({
			protection: "encrypted",
			failureText: "safe",
			reads: "recorded",
			retention: { required: true, minimum: "6 years" },
			erasure: "deferred",
			special: true,
		});
		expect(full.categories.ledger?.protection).toBe("redacted-by-us");
	});

	test("refuses a forbidden category that also states requirements", () => {
		expect(() =>
			definePolicy({
				categories: {
					"card-verification": { forbidden: true, protection: "encrypted" },
				},
			}),
		).toThrow(/card-verification.*forbidden/);
	});

	test("refuses a setting it does not know", () => {
		expect(() =>
			definePolicy({
				categories: { name: { failureText: "brief" as "safe" } },
			}),
		).toThrow(/name.*failureText/);

		expect(() =>
			definePolicy({
				categories: { name: { reads: "sometimes" as "recorded" } },
			}),
		).toThrow(/name.*reads/);

		expect(() =>
			definePolicy({
				categories: { name: { erasure: "maybe" as "allowed" } },
			}),
		).toThrow(/name.*erasure/);

		expect(() =>
			definePolicy({ erasure: "maybe" as "allowed", categories: {} }),
		).toThrow(/erasure/);

		expect(() =>
			definePolicy({ categories: { name: { protection: "" } } }),
		).toThrow(/name.*protection/);

		expect(() =>
			definePolicy({
				categories: {
					name: { retention: { minimum: "soon" as "1 days" } },
				},
			}),
		).toThrow(/name.*retention/);

		expect(() => definePolicy({ categories: { "": {} } })).toThrow(
			/category name/,
		);
	});

	test("refuses a key it does not know, naming the category and the key", () => {
		const loose = (value: unknown) => value as PolicyDefinition;

		expect(() => definePolicy(loose({ strcit: true, categories: {} }))).toThrow(
			/policy states "strcit"/,
		);

		expect(() => definePolicy(loose({ strict: true }))).toThrow(/categories/);

		expect(() =>
			definePolicy(
				loose({ categories: { health: { protecton: "encrypted" } } }),
			),
		).toThrow(/category "health" states "protecton"/);

		expect(() =>
			definePolicy(
				loose({
					categories: { health: { retention: { minimun: "6 years" } } },
				}),
			),
		).toThrow(/category "health" retention states "minimun"/);

		expect(() =>
			definePolicy(loose({ categories: { health: "encrypted" } })),
		).toThrow(/category "health"/);

		expect(() =>
			definePolicy(loose({ categories: { health: { retention: "6 years" } } })),
		).toThrow(/category "health" retention/);
	});

	test("refuses a flag that is not a boolean, naming the category and the key", () => {
		const loose = (value: unknown) => value as PolicyDefinition;

		expect(() =>
			definePolicy(loose({ strict: "yes", categories: {} })),
		).toThrow(/strict must be true or false/);

		expect(() =>
			definePolicy(loose({ categories: { health: { forbidden: "yes" } } })),
		).toThrow(/category "health" forbidden must be true or false/);

		expect(() =>
			definePolicy(loose({ categories: { health: { special: "yes" } } })),
		).toThrow(/category "health" special must be true or false/);

		expect(() =>
			definePolicy(
				loose({ categories: { health: { retention: { required: 1 } } } }),
			),
		).toThrow(/category "health" retention required must be true or false/);
	});

	test("accepts every key it knows, a spread one included", () => {
		const base = {
			protection: "encrypted",
			failureText: "safe",
			reads: "recorded",
			retention: { required: true, minimum: "6 years" },
			erasure: "deferred",
			special: true,
		} as const;

		const policy = definePolicy({
			strict: false,
			erasure: "allowed",
			categories: { health: { ...base }, card: { forbidden: true } },
		});

		expect(policy.categories.health).toEqual(base);
	});

	describe('a category named "__proto__" is a category like any other', () => {
		const field = personal(Schema.String, {
			category: { name: "__proto__", special: false },
			erased: "",
		});

		const Noted = Schema.TaggedStruct("PatientNoted", {
			id: declaredId,
			field,
		});

		const parsed = JSON.parse(
			'{"__proto__": {"protection": "none"}}',
		) as Record<string, { protection: string }>;

		test("an allowed entry, from a computed or parsed key, is kept and found", () => {
			for (const categories of [
				{ ["__proto__"]: { protection: "none" } },
				parsed,
			]) {
				const own = definePolicy({ strict: true, categories });

				expect(Object.hasOwn(own.categories, "__proto__")).toBe(true);
				expect(own.categories["__proto__"]).toEqual({ protection: "none" });
				expect(policyFindings(own, { sources: [sourceOf(Noted)] })).toEqual([]);
			}
		});

		test("a forbidden entry is kept and fails the field", () => {
			const own = definePolicy({
				categories: { ["__proto__"]: { forbidden: true } },
			});

			expect(Object.hasOwn(own.categories, "__proto__")).toBe(true);
			expect(
				policyFindings(own, { sources: [sourceOf(Noted)] }).map(
					(finding) => finding.rule,
				),
			).toEqual(["forbidden-category"]);
		});
	});

	describe("takes plain objects, and reads each setting once", () => {
		const cvc = personal(Schema.String, {
			category: "health",
			erased: "",
		});

		const Paid = Schema.TaggedStruct("PaymentTaken", { id: declaredId, cvc });

		const rulesOf = (own: ReturnType<typeof definePolicy>) =>
			policyFindings(own, { sources: [sourceOf(Paid)] }).map(
				(finding) => finding.rule,
			);

		test("a getter that changes between reads is read once", () => {
			let reads = 0;

			const entry = {
				get forbidden() {
					reads += 1;

					return reads === 1;
				},
			};

			const own = definePolicy({ categories: { health: entry } });

			expect(reads).toBe(1);
			expect(own.categories.health?.forbidden).toBe(true);
			expect(rulesOf(own)).toEqual(["forbidden-category"]);
		});

		test("a null-prototype object is plain", () => {
			const entry = Object.assign(Object.create(null) as object, {
				forbidden: true,
			});

			const own = definePolicy({ categories: { health: entry } });

			expect(rulesOf(own)).toEqual(["forbidden-category"]);
		});

		test("a class instance as a category is refused, naming the category", () => {
			class Forbidden {
				get forbidden(): true {
					return true;
				}
			}

			expect(() =>
				definePolicy({ categories: { health: new Forbidden() } }),
			).toThrow(/category "health" must be a plain object of settings/);
		});

		test("a class getter misspelled on the policy is refused", () => {
			class Strict {
				get strcit(): boolean {
					return true;
				}

				get categories(): object {
					return {};
				}
			}

			expect(() => definePolicy(new Strict() as never)).toThrow(
				/policy must be a plain object of settings/,
			);
		});

		test("a class getter misspelled on a category is refused", () => {
			class Typo {
				get protecton(): string {
					return "encrypted";
				}
			}

			expect(() =>
				definePolicy({ categories: { health: new Typo() as never } }),
			).toThrow(/category "health" must be a plain object of settings/);
		});

		test("an inherited setting on a category is refused", () => {
			expect(() =>
				definePolicy({
					categories: {
						health: Object.create({ protecton: "encrypted" }) as never,
					},
				}),
			).toThrow(/category "health" must be a plain object of settings/);
			expect(() =>
				definePolicy({
					categories: {
						health: Object.create({ forbidden: true }) as never,
					},
				}),
			).toThrow(/category "health" must be a plain object of settings/);
		});

		test("a non-enumerable misspelled setting on a category is refused", () => {
			const entry = Object.defineProperty({}, "protecton", {
				value: "encrypted",
				enumerable: false,
			});

			expect(() => definePolicy({ categories: { health: entry } })).toThrow(
				/category "health" states "protecton", which is not a setting/,
			);
		});

		test("a non-enumerable known setting is read", () => {
			const entry = Object.defineProperty({}, "forbidden", {
				value: true,
				enumerable: false,
			});

			const own = definePolicy({ categories: { health: entry } });

			expect(rulesOf(own)).toEqual(["forbidden-category"]);
		});

		test("a class getter misspelled on a retention is refused", () => {
			class Retention {
				get minimun(): string {
					return "6 years";
				}
			}

			expect(() =>
				definePolicy({
					categories: {
						health: { retention: new Retention() as PolicyRetention },
					},
				}),
			).toThrow(
				/category "health" retention must be a plain object of settings/,
			);
		});

		test("an inherited retention is refused", () => {
			const retention = Object.create({
				required: true,
				minimum: "6 years",
			}) as PolicyRetention;

			expect(() =>
				definePolicy({ categories: { health: { retention } } }),
			).toThrow(
				/category "health" retention must be a plain object of settings/,
			);
		});

		test("a non-enumerable category is kept", () => {
			const categories = Object.defineProperty({}, "health", {
				value: { forbidden: true },
				enumerable: false,
			});

			const own = definePolicy({ categories });

			expect(rulesOf(own)).toEqual(["forbidden-category"]);
		});

		test("categories that are not a plain object are refused", () => {
			class Categories {
				get health(): object {
					return { forbidden: true };
				}
			}

			expect(() =>
				definePolicy({ categories: new Categories() as never }),
			).toThrow(/categories must be a plain object keyed by name/);
		});
	});
});

describe("checkPolicy: completeness in strict mode", () => {
	const cases = [
		["string", Schema.String, "hello"],
		["record", Schema.Record(Schema.String, Schema.Number), {}],
		["unknown JSON", Schema.Json, null],
		["unknown", Schema.Unknown, null],
	] as const;

	for (const [kind, field, erased] of cases) {
		test(`an undeclared ${kind} field fails, naming source, event, path and rule`, () => {
			const Admitted = Schema.TaggedStruct("PatientAdmitted", {
				id: declaredId,
				note: field,
			});

			const findings = policyFindings(policy, {
				sources: [sourceOf(Admitted)],
			});

			expect(findings).toEqual([
				expect.objectContaining({
					rule: "undeclared-field",
					source: "Patient",
					schema: "events",
					event: "PatientAdmitted",
					path: "note",
				}),
			]);

			const error = failureOf(
				checkPolicy(policy, { sources: [sourceOf(Admitted)] }),
			);

			expect(error).toBeInstanceOf(PolicyViolation);
			expect((error as PolicyViolation).findings).toEqual(findings);
			expect(error?.message).toContain('Patient.PatientAdmitted "note"');
		});

		test(`an undeclared ${kind} field passes once declared personal`, () => {
			const Admitted = Schema.TaggedStruct("PatientAdmitted", {
				id: declaredId,
				note: personal(field as Schema.Top, { category: "health", erased }),
			});

			// health requires encryption: wire a protection by that name, so
			// what is left to find is completeness alone.
			const protect = {
				_tag: "Protection",
				name: "encrypted",
				bind: () => ({
					transform: Effect.succeed({
						encode: (payload: any) => Effect.succeed(payload),
						decode: (payload: any) => Effect.succeed(payload),
					}),
				}),
			} as never;

			expect(
				policyFindings(policy, { sources: [sourceOf(Admitted, { protect })] }),
			).toEqual([]);
		});

		test(`an undeclared ${kind} field passes once declared not personal`, () => {
			const Admitted = Schema.TaggedStruct("PatientAdmitted", {
				id: declaredId,
				note: notPersonal(field as Schema.Top),
			});

			expect(
				Exit.isSuccess(
					Effect.runSyncExit(
						checkPolicy(policy, { sources: [sourceOf(Admitted)] }),
					),
				),
			).toBe(true);
		});
	}

	test("outside strict mode an undeclared field is not a finding", () => {
		const lenient = definePolicy({ categories: policy.categories });

		const Admitted = Schema.TaggedStruct("PatientAdmitted", {
			id: Schema.String,
			note: Schema.String,
		});

		expect(policyFindings(lenient, { sources: [sourceOf(Admitted)] })).toEqual(
			[],
		);
	});

	test("fields that hold no free text need no declaration", () => {
		const Measured = Schema.TaggedStruct("PatientMeasured", {
			id: declaredId,
			kind: Schema.Literals(["weight", "height"]),
			value: Schema.Number,
			fasting: Schema.Boolean,
			at: Schema.Date,
		});

		expect(
			policyFindings(policy, {
				sources: [sourceOf(Schema.toCodecJson(Measured))],
			}),
		).toEqual([]);
	});

	test("walks nested structs, arrays, optional fields, unions and transformations", () => {
		const Admitted = Schema.TaggedStruct("PatientAdmitted", {
			id: declaredId,
			ward: Schema.Struct({ name: Schema.String, bed: Schema.Number }),
			tags: Schema.Array(Schema.String),
			pair: Schema.Tuple([Schema.Number, Schema.String]),
			nickname: Schema.optional(Schema.String),
			"a.b": Schema.String,
			packed: Schema.fromJsonString(Schema.Struct({ inner: Schema.String })),
			declaredWhole: notPersonal(Schema.Struct({ inner: Schema.String })),
		});

		const Discharged = Schema.TaggedStruct("PatientDischarged", {
			id: declaredId,
			reason: Schema.String,
		});

		const findings = policyFindings(policy, {
			sources: [sourceOf(Schema.Union([Admitted, Discharged]))],
		});

		expect(
			findings.map((finding) => `${finding.event} ${finding.path}`),
		).toEqual([
			"PatientAdmitted ward.name",
			"PatientAdmitted tags[]",
			"PatientAdmitted pair.1",
			"PatientAdmitted nickname",
			"PatientAdmitted a\\.b",
			"PatientAdmitted packed.inner",
			"PatientDischarged reason",
		]);
	});

	test("tagged class variants retain their event names", () => {
		class First extends Schema.TaggedClass<First>()("First", {
			note: Schema.String,
		}) {}
		class Second extends Schema.TaggedClass<Second>()("Second", {
			note: Schema.String,
		}) {}

		for (const [schema, expected] of [
			[
				Schema.Union([First, Second]),
				[
					["First", "note"],
					["Second", "note"],
				],
			],
			[First, [["First", "note"]]],
			[Schema.suspend(() => First), [["First", "note"]]],
		] as const) {
			expect(
				policyFindings(policy, { sources: [sourceOf(schema)] }).map((f) => [
					f.event,
					f.path,
				]),
			).toEqual(expected.map((pair) => [...pair]));
		}
	});

	test("a record rest does not hide explicit properties", () => {
		const Mixed = Schema.StructWithRest(
			Schema.Struct({ note: Schema.String }),
			[Schema.Record(Schema.String, Schema.Number)],
		);

		expect(
			policyFindings(policy, { sources: [sourceOf(Mixed)] }).map((f) => f.path),
		).toEqual(["", "note"]);
	});

	test("an empty property stays distinct from the root", () => {
		const Mixed = Schema.Struct({
			"": Schema.Struct({ note: Schema.String }),
			note: Schema.String,
		});

		expect(
			policyFindings(policy, { sources: [sourceOf(Mixed)] }).map((f) => f.path),
		).toEqual(['\\"".note', "note"]);
	});

	for (const [schema, expected] of [
		[
			Schema.Struct({
				"": Schema.Struct({ note: Schema.String }),
				".note": Schema.String,
			}),
			['\\"".note', "\\.note"],
		],
		[
			Schema.Struct({ "": Schema.Array(Schema.String), "[]": Schema.String }),
			['\\""[]', "\\[]"],
		],
		[
			Schema.StructWithRest(Schema.Struct({ "": Schema.String }), [
				Schema.Record(Schema.String, Schema.Number),
			]),
			["", '\\""'],
		],
	] as const) {
		test(`empty segment stays distinct from ${expected[1]}`, () => {
			expect(
				policyFindings(policy, { sources: [sourceOf(schema)] }).map(
					(f) => f.path,
				),
			).toEqual([...expected]);
		});
	}

	test("a literal key that reads like an array step is a field of its own", () => {
		const Added = Schema.TaggedStruct("Added", {
			id: declaredId,
			tags: Schema.Array(Schema.String),
			"tags[]": Schema.String,
		});

		expect(
			policyFindings(policy, { sources: [sourceOf(Added)] }).map((finding) => [
				finding.event,
				finding.path,
			]),
		).toEqual([
			["Added", "tags[]"],
			["Added", "tags\\[]"],
		]);
	});

	test("an event and path that would join into the same key stay apart", () => {
		const First = Schema.TaggedStruct("A\u0000B", {
			id: declaredId,
			C: Schema.String,
		});

		const Second = Schema.TaggedStruct("A", {
			id: declaredId,
			"B\u0000C": Schema.String,
		});

		expect(
			policyFindings(policy, {
				sources: [sourceOf(Schema.Union([First, Second]))],
			}).map((finding) => [finding.event, finding.path]),
		).toEqual([
			["A\u0000B", "C"],
			["A", "B\u0000C"],
		]);
	});

	test("a field declared optional and not personal is declared", () => {
		const Admitted = Schema.TaggedStruct("PatientAdmitted", {
			id: declaredId,
			nickname: Schema.optional(notPersonal(Schema.String)),
			alias: notPersonal(Schema.optional(Schema.String)),
			code: notPersonal(Schema.String.check(Schema.isMinLength(1))),
		});

		expect(policyFindings(policy, { sources: [sourceOf(Admitted)] })).toEqual(
			[],
		);
	});

	test("a recursive schema reports a field once", () => {
		interface Note {
			readonly text: string;
			readonly replies: ReadonlyArray<Note>;
		}

		const Note: Schema.Codec<Note> = Schema.Struct({
			text: Schema.String,
			replies: Schema.Array(Schema.suspend((): Schema.Codec<Note> => Note)),
		});

		const Annotated = Schema.TaggedStruct("PatientAnnotated", {
			id: declaredId,
			note: Note,
		});

		expect(
			policyFindings(policy, { sources: [sourceOf(Annotated)] }).map(
				(finding) => finding.path,
			),
		).toEqual(["note.text"]);
	});

	test("checks the snapshot codec as well, naming it", () => {
		const Admitted = Schema.TaggedStruct("PatientAdmitted", {
			id: declaredId,
		});

		const State = Schema.Struct({ id: declaredId, summary: Schema.String });

		const findings = policyFindings(policy, {
			sources: [sourceOf(Admitted, { snapshots: { codec: State } })],
		});

		expect(findings).toEqual([
			expect.objectContaining({
				rule: "undeclared-field",
				source: "Patient",
				schema: "snapshot",
				event: "",
				path: "summary",
			}),
		]);
		expect(findings[0]?.message).toContain('Patient snapshot "summary"');
	});
});

describe("checkPolicy: categories", () => {
	test("a declared category with no entry in the policy fails", () => {
		const Admitted = Schema.TaggedStruct("PatientAdmitted", {
			id: declaredId,
			ward: personal(Schema.String, { category: "location", erased: "" }),
			tier: personal(Schema.String, {
				category: { name: "loyalty-tier", special: false },
				erased: "",
			}),
		});

		const findings = policyFindings(policy, { sources: [sourceOf(Admitted)] });

		expect(findings).toEqual([
			expect.objectContaining({
				rule: "unknown-category",
				source: "Patient",
				schema: "events",
				event: "PatientAdmitted",
				path: "ward",
				category: "location",
			}),
			expect.objectContaining({
				rule: "unknown-category",
				path: "tier",
				category: "loyalty-tier",
			}),
		]);
		expect(findings[0]?.message).toContain("location");
	});

	test("a category of the application's own with an entry passes", () => {
		const own = definePolicy({
			strict: true,
			categories: { "loyalty-tier": { protection: "none" } },
		});

		const Joined = Schema.TaggedStruct("MemberJoined", {
			id: declaredId,
			tier: personal(Schema.String, {
				category: { name: "loyalty-tier", special: false },
				erased: "",
			}),
		});

		expect(policyFindings(own, { sources: [sourceOf(Joined)] })).toEqual([]);
	});

	test("a forbidden category fails whatever the wiring", () => {
		const cvc = personal(Schema.String, {
			category: { name: "card-verification", special: false },
			erased: "",
		});

		const Paid = Schema.TaggedStruct("PaymentTaken", {
			id: declaredId,
			cvc,
		});

		const State = Schema.Struct({ id: declaredId, lastCvc: cvc });

		const protect = { _tag: "Protection", bind: () => ({}) } as never;

		for (const extra of [
			{},
			{ protect },
			{ snapshots: { codec: State }, protect },
		]) {
			const findings = policyFindings(policy, {
				sources: [sourceOf(Paid, extra)],
			});

			expect(findings).toContainEqual(
				expect.objectContaining({
					rule: "forbidden-category",
					source: "Patient",
					schema: "events",
					event: "PaymentTaken",
					path: "cvc",
					category: "card-verification",
				}),
			);
		}

		const withSnapshot = policyFindings(policy, {
			sources: [sourceOf(Paid, { snapshots: { codec: State }, protect })],
		});

		expect(withSnapshot).toContainEqual(
			expect.objectContaining({
				rule: "forbidden-category",
				schema: "snapshot",
				path: "lastCvc",
			}),
		);
		expect(
			withSnapshot.every((finding) => finding.rule === "forbidden-category"),
		).toBe(true);
	});

	test("every finding is reported at once, in one failure", () => {
		const Admitted = Schema.TaggedStruct("PatientAdmitted", {
			id: declaredId,
			note: Schema.String,
			ward: personal(Schema.String, { category: "location", erased: "" }),
		});

		const error = failureOf(
			checkPolicy(policy, { sources: [sourceOf(Admitted)] }),
		) as PolicyViolation;

		expect(error._tag).toBe("PolicyViolation");
		expect(
			error.findings.map((finding: PolicyFinding) => finding.rule),
		).toEqual(["undeclared-field", "unknown-category"]);
		expect(error.message).toContain("undeclared-field");
		expect(error.message).toContain("unknown-category");
	});

	test("a declaration the walk refuses fails as it does elsewhere", () => {
		const Admitted = Schema.TaggedStruct("PatientAdmitted", {
			ward: personal(Schema.String, { category: "name", erased: "" }),
		});

		const error = failureOf(
			checkPolicy(policy, {
				sources: [sourceOf(Admitted, { subject: undefined })],
			}),
		);

		expect(error).toBeInstanceOf(PersonalDeclarationError);
	});
});
