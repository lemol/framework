import { describe, expect, test } from "bun:test";
import { Schema } from "effect";
import {
	aggregateSubject,
	classifyPersonalCategory,
	isAggregateSubject,
	isSpecialPersonalCategory,
	knownPersonalCategories,
	personal,
	personalAnnotationKey,
	resolvePersonalLabel,
	specialPersonalCategories,
} from "../../src/core";

describe("personal declarations", () => {
	test("annotates without changing primitive codec encoding or decoding", () => {
		const field = personal(Schema.String, {
			category: "name",
			erased: "",
		});

		expect(Schema.resolveAnnotations(field)?.[personalAnnotationKey]).toEqual({
			category: "name",
			erased: "",
		});
		expect(Schema.encodeSync(field)("Ada")).toBe("Ada");
		expect(Schema.decodeUnknownSync(field)("Ada")).toBe("Ada");
	});

	test("preserves encoding and decoding across checks, transformations, containers, optionals, and tagged structs", () => {
		const nonEmpty = Schema.String.check(Schema.isMinLength(1));
		const declaredNonEmpty = personal(nonEmpty, {
			category: "name",
			erased: "REDACTED",
		});

		expect(Schema.encodeSync(declaredNonEmpty)("Ada")).toBe("Ada");
		expect(Schema.decodeUnknownSync(declaredNonEmpty)("Ada")).toBe("Ada");
		expect(() => Schema.decodeUnknownSync(declaredNonEmpty)("")).toThrow();

		const declaredTransform = personal(Schema.NumberFromString, {
			category: "financial",
			erased: 0,
		});

		expect(Schema.encodeSync(declaredTransform)(42)).toBe("42");
		expect(Schema.decodeUnknownSync(declaredTransform)("42")).toBe(42);

		const addressSchema = Schema.Struct({
			street: Schema.String,
			city: Schema.String,
		});

		const declaredAddress = personal(addressSchema, {
			category: "address",
			erased: { street: "", city: "" },
		});

		const address = { street: "10 Downing St", city: "London" };

		expect(Schema.encodeSync(declaredAddress)(address)).toEqual(address);
		expect(Schema.decodeUnknownSync(declaredAddress)(address)).toEqual(address);

		const declaredList = personal(Schema.Array(Schema.String), {
			category: "contact",
			erased: [],
		});

		expect(Schema.encodeSync(declaredList)(["a@b.test"])).toEqual(["a@b.test"]);
		expect(Schema.decodeUnknownSync(declaredList)(["a@b.test"])).toEqual([
			"a@b.test",
		]);

		const declaredNullable = personal(Schema.NullOr(Schema.String), {
			category: "contact",
			erased: null,
		});

		expect(Schema.encodeSync(declaredNullable)(null)).toBeNull();
		expect(Schema.decodeUnknownSync(declaredNullable)("ada@example.test")).toBe(
			"ada@example.test",
		);

		const PlainEvent = Schema.TaggedStruct("CustomerRegistered", {
			id: Schema.String,
			name: Schema.String,
			nickname: Schema.optional(Schema.String),
			referredBy: Schema.String,
			referrerNote: Schema.String,
		});

		const DeclaredEvent = Schema.TaggedStruct("CustomerRegistered", {
			id: Schema.String,
			name: personal(Schema.String, {
				category: "name",
				subject: aggregateSubject,
				erased: "",
				label: "customer_name",
			}),
			nickname: personal(Schema.optional(Schema.String), {
				category: "name",
				erased: undefined,
			}),
			referredBy: Schema.String,
			referrerNote: personal(Schema.String, {
				category: "free-text",
				subject: "referredBy",
				erased: "",
			}),
		});

		const plainCodec = Schema.toCodecJson(PlainEvent);
		const declaredCodec = Schema.toCodecJson(DeclaredEvent);
		const event = {
			_tag: "CustomerRegistered" as const,
			id: "cust-1",
			name: "Ada Lovelace",
			referredBy: "cust-0",
			referrerNote: "Met at conference",
		};

		expect(JSON.stringify(Schema.encodeSync(declaredCodec)(event))).toBe(
			JSON.stringify(Schema.encodeSync(plainCodec)(event)),
		);
		expect(
			Schema.decodeUnknownSync(declaredCodec)(
				Schema.encodeSync(declaredCodec)(event),
			),
		).toEqual(event);
	});

	test("classifies built-in GDPR Art. 9 special categories and non-special categories", () => {
		expect(specialPersonalCategories).toEqual(["health", "biometric"]);
		expect(knownPersonalCategories).toEqual([
			"name",
			"contact",
			"address",
			"identifier",
			"financial",
			"health",
			"biometric",
			"location",
			"free-text",
			"card-number",
		]);

		for (const category of knownPersonalCategories) {
			const expectedSpecial = category === "health" || category === "biometric";

			expect(classifyPersonalCategory(category)).toEqual({
				name: category,
				special: expectedSpecial,
			});
			expect(isSpecialPersonalCategory(category)).toBe(expectedSpecial);

			const field = personal(Schema.String, { category, erased: "" });

			expect(
				Schema.resolveAnnotations(field)?.[personalAnnotationKey]?.category,
			).toBe(category);
		}
	});

	test("classifies custom special and non-special categories", () => {
		const specialCustom = {
			name: "political-opinion",
			special: true,
		} as const;

		const standardCustom = {
			name: "loyalty-tier",
			special: false,
		} as const;

		expect(classifyPersonalCategory(specialCustom)).toEqual({
			name: "political-opinion",
			special: true,
		});
		expect(isSpecialPersonalCategory(specialCustom)).toBe(true);

		expect(classifyPersonalCategory(standardCustom)).toEqual({
			name: "loyalty-tier",
			special: false,
		});
		expect(isSpecialPersonalCategory(standardCustom)).toBe(false);

		const specialField = personal(Schema.String, {
			category: specialCustom,
			erased: "",
		});

		const standardField = personal(Schema.String, {
			category: standardCustom,
			erased: "",
		});

		expect(
			Schema.resolveAnnotations(specialField)?.[personalAnnotationKey],
		).toEqual({
			category: specialCustom,
			erased: "",
		});
		expect(
			Schema.resolveAnnotations(standardField)?.[personalAnnotationKey],
		).toEqual({
			category: standardCustom,
			erased: "",
		});
	});

	test("reserves built-in category names and enforces their classification", () => {
		const healthAsNonSpecial = {
			name: "health" as string,
			special: false,
		};

		const biometricAsNonSpecial = {
			name: "biometric" as string,
			special: false,
		};

		const contactAsSpecial = {
			name: "contact" as string,
			special: true,
		};

		expect(() =>
			personal(Schema.String, {
				category: healthAsNonSpecial,
				erased: "",
			}),
		).toThrow(/health/);

		expect(() =>
			personal(Schema.String, {
				category: biometricAsNonSpecial,
				erased: "",
			}),
		).toThrow(/biometric/);

		expect(() =>
			personal(Schema.String, {
				category: contactAsSpecial,
				erased: "",
			}),
		).toThrow(/contact/);

		expect(classifyPersonalCategory(healthAsNonSpecial)).toEqual({
			name: "health",
			special: true,
		});
		expect(isSpecialPersonalCategory(healthAsNonSpecial)).toBe(true);

		expect(classifyPersonalCategory(biometricAsNonSpecial)).toEqual({
			name: "biometric",
			special: true,
		});
		expect(isSpecialPersonalCategory(biometricAsNonSpecial)).toBe(true);

		expect(classifyPersonalCategory(contactAsSpecial)).toEqual({
			name: "contact",
			special: false,
		});
		expect(isSpecialPersonalCategory(contactAsSpecial)).toBe(false);
	});

	test("represents aggregate-level subject distinctly from any field name", () => {
		expect(isAggregateSubject(aggregateSubject)).toBe(true);
		expect(isAggregateSubject("id")).toBe(false);
		expect(isAggregateSubject("aggregate")).toBe(false);
		expect(isAggregateSubject("Aggregate")).toBe(false);

		const aggregateField = personal(Schema.String, {
			category: "name",
			subject: aggregateSubject,
			erased: "",
		});

		const fieldSubjectField = personal(Schema.String, {
			category: "free-text",
			subject: "referredBy",
			erased: "",
		});

		expect(
			Schema.resolveAnnotations(aggregateField)?.[personalAnnotationKey]
				?.subject,
		).toEqual(aggregateSubject);
		expect(
			Schema.resolveAnnotations(fieldSubjectField)?.[personalAnnotationKey]
				?.subject,
		).toBe("referredBy");
	});

	test("supports optional label defaulting to the field name", () => {
		const labelled = personal(Schema.String, {
			category: "name",
			erased: "",
			label: "holder_name",
		});

		const unlabelled = personal(Schema.String, {
			category: "name",
			erased: "",
		});

		const labelledOptions =
			Schema.resolveAnnotations(labelled)?.[personalAnnotationKey];

		const unlabelledOptions =
			Schema.resolveAnnotations(unlabelled)?.[personalAnnotationKey];

		expect(labelledOptions?.label).toBe("holder_name");
		expect(unlabelledOptions?.label).toBeUndefined();
		expect(resolvePersonalLabel(labelledOptions ?? {}, "name")).toBe(
			"holder_name",
		);
		expect(resolvePersonalLabel(unlabelledOptions ?? {}, "name")).toBe("name");
		expect(resolvePersonalLabel({ label: undefined }, "email")).toBe("email");
	});

	test("captures declaration metadata independently of caller mutations", () => {
		const options: {
			category: "name" | "free-text";
			subject?: string;
			erased: string;
			label?: string;
		} = {
			category: "name",
			subject: "customerId",
			erased: "",
			label: "shipping_name",
		};

		const shipping = personal(Schema.String, options);

		options.category = "free-text";
		options.subject = "referrerId";
		options.erased = "REDACTED";
		options.label = "referrer_name";

		const referrer = personal(Schema.String, options);

		expect(
			Schema.resolveAnnotations(shipping)?.[personalAnnotationKey],
		).toEqual({
			category: "name",
			subject: "customerId",
			erased: "",
			label: "shipping_name",
		});
		expect(
			Schema.resolveAnnotations(referrer)?.[personalAnnotationKey],
		).toEqual({
			category: "free-text",
			subject: "referrerId",
			erased: "REDACTED",
			label: "referrer_name",
		});

		const customCategory = { name: "genetic", special: true };
		const aggregateMarker = { _tag: "Aggregate" as const };
		const geneticField = personal(Schema.String, {
			category: customCategory,
			subject: aggregateMarker,
			erased: "",
		});

		customCategory.name = "loyalty-tier";
		customCategory.special = false;
		(aggregateMarker as { _tag: string })._tag = "Mutated";

		const stored =
			Schema.resolveAnnotations(geneticField)?.[personalAnnotationKey];

		expect(stored).toEqual({
			category: { name: "genetic", special: true },
			subject: aggregateSubject,
			erased: "",
		});
		expect(isSpecialPersonalCategory(stored!.category)).toBe(true);
		expect(isAggregateSubject(stored!.subject!)).toBe(true);
	});
});

// Compile-time checks: invalid categories and mismatched erased types must not compile.
void (() => {
	// @ts-expect-error erased must match the field type (number for string)
	personal(Schema.String, { category: "name", erased: 1 });

	// @ts-expect-error erased must match the field type (string for number)
	personal(Schema.Number, { category: "financial", erased: "0" });

	// @ts-expect-error erased must match the decoded type of a transformation, not the encoded type
	personal(Schema.NumberFromString, { category: "financial", erased: "0" });

	// @ts-expect-error erased must match the array element type
	personal(Schema.Array(Schema.String), { category: "contact", erased: [1] });

	personal(Schema.Struct({ street: Schema.String }), {
		category: "address",
		// @ts-expect-error erased must match the struct field types
		erased: { street: 42 },
	});

	// @ts-expect-error erased must match the optional field type
	personal(Schema.optional(Schema.String), { category: "contact", erased: 42 });

	// @ts-expect-error category must be a known category or an explicitly defined custom category
	personal(Schema.String, { category: 123, erased: "" });

	// @ts-expect-error unknown string category is rejected
	personal(Schema.String, { category: "unknown", erased: "" });

	// @ts-expect-error custom category must specify special: boolean
	personal(Schema.String, { category: { name: "custom" }, erased: "" });

	// @ts-expect-error custom category must specify name: string
	personal(Schema.String, { category: { special: true }, erased: "" });

	personal(Schema.String, {
		// @ts-expect-error custom category special must be boolean
		category: { name: "custom", special: "yes" },
		erased: "",
	});

	personal(Schema.String, {
		// @ts-expect-error built-in special category health cannot be declared as a custom category
		category: { name: "health", special: false },
		erased: "",
	});

	personal(Schema.String, {
		// @ts-expect-error built-in special category biometric cannot be declared as a custom category
		category: { name: "biometric", special: false },
		erased: "",
	});

	personal(Schema.String, {
		// @ts-expect-error built-in special category health is reserved even when special is true
		category: { name: "health", special: true },
		erased: "",
	});

	personal(Schema.String, {
		// @ts-expect-error built-in non-special category contact cannot be declared as a custom category
		category: { name: "contact", special: true },
		erased: "",
	});

	// @ts-expect-error subject must be a field name or aggregateSubject
	personal(Schema.String, { category: "name", subject: 123, erased: "" });

	personal(Schema.String, {
		category: "name",
		// @ts-expect-error subject object must be AggregateSubject
		subject: { _tag: "Other" },
		erased: "",
	});

	// @ts-expect-error label must be a string
	personal(Schema.String, { category: "name", label: 123, erased: "" });
});
