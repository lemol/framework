import { describe, expect, test } from "bun:test";
import { Schema } from "effect";
import {
	aggregateSubject,
	personal,
	personalAnnotationKey,
	PersonalDeclarationError,
	personalFields,
} from "../../src/core";

const CustomerRegistered = Schema.TaggedStruct("CustomerRegistered", {
	id: Schema.String,
	name: personal(Schema.String, { category: "name", erased: "" }),
	email: personal(Schema.String, {
		category: "contact",
		erased: "erased@invalid.example",
	}),
	referredBy: Schema.String,
	referrerNote: personal(Schema.String, {
		category: "free-text",
		subject: "referredBy",
		erased: "",
	}),
});

const CustomerDeactivated = Schema.TaggedStruct("CustomerDeactivated", {
	id: Schema.String,
	reason: Schema.String,
});

const CustomerEvent = Schema.Union([CustomerRegistered, CustomerDeactivated]);

const CustomerEventCodec = Schema.toCodecJson(CustomerEvent);

describe("personalFields", () => {
	test("finds declared fields across a tagged union with source and field subjects", () => {
		const fields = personalFields(CustomerEventCodec, { subject: "id" });

		expect(fields).toEqual([
			{
				event: "CustomerRegistered",
				path: "name",
				category: "name",
				special: false,
				subject: "id",
				erased: "",
				label: "name",
			},
			{
				event: "CustomerRegistered",
				path: "email",
				category: "contact",
				special: false,
				subject: "id",
				erased: "erased@invalid.example",
				label: "email",
			},
			{
				event: "CustomerRegistered",
				path: "referrerNote",
				category: "free-text",
				special: false,
				subject: "referredBy",
				erased: "",
				label: "referrerNote",
			},
		]);
	});

	test("marks special categories and resolves custom labels", () => {
		const HealthRecorded = Schema.TaggedStruct("HealthRecorded", {
			id: Schema.String,
			diagnosis: personal(Schema.String, {
				category: "health",
				erased: "",
				label: "holder_diagnosis",
			}),
		});

		const fields = personalFields(Schema.toCodecJson(HealthRecorded), {
			subject: "id",
		});

		expect(fields).toEqual([
			{
				event: "HealthRecorded",
				path: "diagnosis",
				category: "health",
				special: true,
				subject: "id",
				erased: "",
				label: "holder_diagnosis",
			},
		]);
	});

	test("supports the aggregate itself as the subject", () => {
		const AccountOpened = Schema.TaggedStruct("AccountOpened", {
			id: Schema.String,
			owner: personal(Schema.String, {
				category: "name",
				subject: aggregateSubject,
				erased: "",
			}),
		});

		const fields = personalFields(Schema.toCodecJson(AccountOpened));

		expect(fields).toEqual([
			{
				event: "AccountOpened",
				path: "owner",
				category: "name",
				special: false,
				subject: aggregateSubject,
				erased: "",
				label: "owner",
			},
		]);
	});

	test("walks arrays, optionals, nested structs, suspended schemas, and transformations", () => {
		const ProfileUpdated = Schema.TaggedStruct("ProfileUpdated", {
			id: Schema.String,
			aliases: personal(Schema.Array(Schema.String), {
				category: "contact",
				erased: [],
			}),
			tags: Schema.Array(
				personal(Schema.String, { category: "contact", erased: "" }),
			),
			nickname: personal(Schema.optional(Schema.String), {
				category: "name",
				erased: undefined,
			}),
			address: Schema.Struct({
				city: personal(Schema.String, {
					category: "address",
					erased: "",
				}),
			}),
			friend: Schema.suspend(() =>
				Schema.Struct({
					nickname: personal(Schema.String, {
						category: "name",
						erased: "",
					}),
				}),
			),
			score: personal(Schema.NumberFromString, {
				category: "financial",
				erased: 0,
			}),
		});

		const fields = personalFields(Schema.toCodecJson(ProfileUpdated), {
			subject: "id",
		});

		expect(fields).toEqual([
			{
				event: "ProfileUpdated",
				path: "aliases",
				category: "contact",
				special: false,
				subject: "id",
				erased: [],
				label: "aliases",
			},
			{
				event: "ProfileUpdated",
				path: "tags",
				category: "contact",
				special: false,
				subject: "id",
				erased: "",
				label: "tags",
			},
			{
				event: "ProfileUpdated",
				path: "nickname",
				category: "name",
				special: false,
				subject: "id",
				erased: undefined,
				label: "nickname",
			},
			{
				event: "ProfileUpdated",
				path: "address.city",
				category: "address",
				special: false,
				subject: "id",
				erased: "",
				label: "city",
			},
			{
				event: "ProfileUpdated",
				path: "friend.nickname",
				category: "name",
				special: false,
				subject: "id",
				erased: "",
				label: "nickname",
			},
			{
				event: "ProfileUpdated",
				path: "score",
				category: "financial",
				special: false,
				subject: "id",
				erased: 0,
				label: "score",
			},
		]);
	});

	test("treats declared arrays, records, and structs as whole containers", () => {
		const PreferencesSaved = Schema.TaggedStruct("PreferencesSaved", {
			id: Schema.String,
			aliases: personal(Schema.Array(Schema.String), {
				category: "contact",
				erased: [],
			}),
			meta: personal(Schema.Record(Schema.String, Schema.String), {
				category: "free-text",
				erased: {},
			}),
			addressBook: personal(Schema.Struct({ city: Schema.String }), {
				category: "address",
				erased: { city: "" },
			}),
		});

		const fields = personalFields(Schema.toCodecJson(PreferencesSaved), {
			subject: "id",
		});

		expect(fields.map((field) => field.path)).toEqual([
			"aliases",
			"meta",
			"addressBook",
		]);
	});

	test("reads the annotation wherever effect puts it", () => {
		const annotated = Schema.String.annotate({
			[personalAnnotationKey]: {
				category: "contact",
				erased: "",
			},
		});

		const checked = Schema.String.pipe(
			Schema.check(Schema.isMinLength(1)),
			Schema.annotate({
				[personalAnnotationKey]: { category: "contact", erased: "x" },
			}),
		);

		const keyed = Schema.String.pipe(
			Schema.annotateKey({
				[personalAnnotationKey]: { category: "contact", erased: "k" },
			}),
		);

		const ViaAnnotate = Schema.TaggedStruct("ViaAnnotate", {
			id: Schema.String,
			value: annotated,
		});

		const ViaCheck = Schema.TaggedStruct("ViaCheck", {
			id: Schema.String,
			value: checked,
		});

		const ViaKey = Schema.TaggedStruct("ViaKey", {
			id: Schema.String,
			value: keyed,
		});

		const buried = Schema.String.pipe(
			Schema.check(Schema.isMinLength(1)),
			Schema.annotate({
				[personalAnnotationKey]: { category: "contact", erased: "bb" },
			}),
			Schema.check(Schema.isMinLength(2)),
		);

		const ViaBuriedCheck = Schema.TaggedStruct("ViaBuriedCheck", {
			id: Schema.String,
			value: buried,
		});

		const codec = Schema.toCodecJson(
			Schema.Union([ViaAnnotate, ViaCheck, ViaKey, ViaBuriedCheck]),
		);

		const fields = personalFields(codec, { subject: "id" });

		expect(fields).toEqual([
			{
				event: "ViaAnnotate",
				path: "value",
				category: "contact",
				special: false,
				subject: "id",
				erased: "",
				label: "value",
			},
			{
				event: "ViaCheck",
				path: "value",
				category: "contact",
				special: false,
				subject: "id",
				erased: "x",
				label: "value",
			},
			{
				event: "ViaKey",
				path: "value",
				category: "contact",
				special: false,
				subject: "id",
				erased: "k",
				label: "value",
			},
			{
				event: "ViaBuriedCheck",
				path: "value",
				category: "contact",
				special: false,
				subject: "id",
				erased: "bb",
				label: "value",
			},
		]);
	});

	test("walks recursive suspended schemas once", () => {
		interface Employee {
			readonly _tag: "Employee";
			readonly id: string;
			readonly name: string;
			readonly mentor?: Employee | undefined;
		}

		const Employee: Schema.Schema<Employee> = Schema.TaggedStruct("Employee", {
			id: Schema.String,
			name: personal(Schema.String, {
				category: "name",
				erased: "",
			}),
			mentor: Schema.optional(
				Schema.suspend((): Schema.Schema<Employee> => Employee),
			),
		});

		const fields = personalFields(Schema.toCodecJson(Employee), {
			subject: "id",
		});

		expect(fields.map((field) => field.path)).toEqual(["name", "mentor.name"]);
		expect(fields[0]?.event).toBe("Employee");
		expect(fields[1]?.event).toBe("Employee");
	});

	test("walks snapshot state codecs", () => {
		const AccountState = Schema.Struct({
			id: Schema.String,
			holder: personal(Schema.String, {
				category: "name",
				erased: "",
			}),
			open: Schema.Boolean,
		});

		const fields = personalFields(Schema.toCodecJson(AccountState), {
			subject: "id",
		});

		expect(fields).toEqual([
			{
				event: "",
				path: "holder",
				category: "name",
				special: false,
				subject: "id",
				erased: "",
				label: "holder",
			},
		]);
	});

	test("walks command schemas", () => {
		const RenameAccount = Schema.TaggedStruct("RenameAccount", {
			id: Schema.String,
			holder: personal(Schema.String, {
				category: "name",
				erased: "",
			}),
		});

		const CloseAccount = Schema.TaggedStruct("CloseAccount", {
			id: Schema.String,
			reason: Schema.String,
		});

		const fields = personalFields(Schema.Union([RenameAccount, CloseAccount]), {
			subject: "id",
		});

		expect(fields).toEqual([
			{
				event: "RenameAccount",
				path: "holder",
				category: "name",
				special: false,
				subject: "id",
				erased: "",
				label: "holder",
			},
		]);
	});

	test("walks outbox message schemas", () => {
		const RenameAccount = Schema.TaggedStruct("RenameAccount", {
			id: Schema.String,
			holder: personal(Schema.String, {
				category: "name",
				erased: "",
			}),
		});

		const Envelope = Schema.Struct({
			command: Schema.Union([RenameAccount]),
			actor: Schema.String,
		});

		const fields = personalFields(Envelope, { subject: "id" });

		expect(fields).toEqual([
			{
				event: "RenameAccount",
				path: "command.holder",
				category: "name",
				special: false,
				subject: "id",
				erased: "",
				label: "holder",
			},
		]);
	});

	test("returns no fields when nothing is declared", () => {
		expect(
			personalFields(CustomerEventCodec, { subject: "id" }).filter(
				(field) => field.event === "CustomerDeactivated",
			),
		).toEqual([]);

		const Plain = Schema.TaggedStruct("Plain", { id: Schema.String });

		expect(
			personalFields(Schema.toCodecJson(Plain), { subject: "id" }),
		).toEqual([]);
	});
});

describe("personalFields refusals", () => {
	test("refuses a declared field with no field or source subject", () => {
		const NoSubject = Schema.TaggedStruct("NoSubject", {
			id: Schema.String,
			name: personal(Schema.String, {
				category: "name",
				erased: "",
			}),
		});

		const codec = Schema.toCodecJson(NoSubject);

		expect(() => personalFields(codec)).toThrow(PersonalDeclarationError);
		expect(() => personalFields(codec)).toThrow(/NoSubject/);
		expect(() => personalFields(codec)).toThrow(/"name"/);
	});

	test("refuses a subject that names no field of the event", () => {
		const BadSubject = Schema.TaggedStruct("BadSubject", {
			id: Schema.String,
			name: personal(Schema.String, {
				category: "name",
				subject: "customer",
				erased: "",
			}),
		});

		const codec = Schema.toCodecJson(BadSubject);

		expect(() => personalFields(codec, { subject: "id" })).toThrow(
			PersonalDeclarationError,
		);
		expect(() => personalFields(codec, { subject: "id" })).toThrow(
			/BadSubject/,
		);
		expect(() => personalFields(codec, { subject: "id" })).toThrow(/"name"/);
	});

	test("refuses a declared field nested inside another declared field", () => {
		const Nested = Schema.TaggedStruct("Nested", {
			id: Schema.String,
			address: personal(
				Schema.Struct({
					city: personal(Schema.String, {
						category: "address",
						erased: "",
					}),
				}),
				{ category: "address", erased: { city: "" } },
			),
		});

		const codec = Schema.toCodecJson(Nested);

		expect(() => personalFields(codec, { subject: "id" })).toThrow(
			PersonalDeclarationError,
		);
		expect(() => personalFields(codec, { subject: "id" })).toThrow(/Nested/);
		expect(() => personalFields(codec, { subject: "id" })).toThrow(/address/);
	});

	test("refuses an erased value the field schema rejects", () => {
		const BadErased = Schema.TaggedStruct("BadErased", {
			id: Schema.String,
			name: personal(Schema.String.pipe(Schema.check(Schema.isMinLength(5))), {
				category: "name",
				erased: "",
			}),
		});

		const codec = Schema.toCodecJson(BadErased);

		expect(() => personalFields(codec, { subject: "id" })).toThrow(
			PersonalDeclarationError,
		);
		expect(() => personalFields(codec, { subject: "id" })).toThrow(/BadErased/);
		expect(() => personalFields(codec, { subject: "id" })).toThrow(/"name"/);
	});

	test("refuses a shape it cannot walk", () => {
		const Unwalkable = Schema.TaggedStruct("Unwalkable", {
			id: Schema.String,
			meta: Schema.Record(
				Schema.String,
				personal(Schema.String, {
					category: "free-text",
					erased: "",
				}),
			),
		});

		const codec = Schema.toCodecJson(Unwalkable);

		expect(() => personalFields(codec, { subject: "id" })).toThrow(
			PersonalDeclarationError,
		);
		expect(() => personalFields(codec, { subject: "id" })).toThrow(
			/Unwalkable/,
		);
		expect(() => personalFields(codec, { subject: "id" })).toThrow(/"meta"/);
	});
});
