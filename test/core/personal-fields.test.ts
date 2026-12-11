import { describe, expect, test } from "bun:test";
import { Effect, Schema } from "effect";
import {
	aggregateSubject,
	declaredPersonalFields,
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
	test("walks a codec once for each subject it is asked with", () => {
		const first = declaredPersonalFields(CustomerEventCodec, { subject: "id" });

		expect(declaredPersonalFields(CustomerEventCodec, { subject: "id" })).toBe(
			first,
		);

		const other = declaredPersonalFields(CustomerEventCodec, {
			subject: "referredBy",
		});

		expect(other).not.toBe(first);
		expect(other.find((field) => field.path === "name")?.subject).toBe(
			"referredBy",
		);
		expect(first.find((field) => field.path === "name")?.subject).toBe("id");
	});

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
				path: "tags[]",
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

	test("refuses recursive suspended schemas that hide declarations", () => {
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

		const codec = Schema.toCodecJson(Employee);

		expect(() => personalFields(codec, { subject: "id" })).toThrow(
			PersonalDeclarationError,
		);
		expect(() => personalFields(codec, { subject: "id" })).toThrow(/Employee/);
		expect(() => personalFields(codec, { subject: "id" })).toThrow(
			/"mentor\.mentor"/,
		);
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

	test("walks a single command in an outbox envelope without a union wrapper", () => {
		const RenameAccount = Schema.TaggedStruct("RenameAccount", {
			id: Schema.String,
			holder: personal(Schema.String, {
				category: "name",
				erased: "",
			}),
		});

		const Envelope = Schema.Struct({
			command: RenameAccount,
			actor: Schema.optional(Schema.String),
			correlationId: Schema.optional(Schema.String),
			causationId: Schema.optional(Schema.String),
		});

		const fields = personalFields(Schema.toCodecJson(Envelope), {
			subject: "id",
		});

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

	test("walks a two-command envelope and keeps the outer event at nested tags", () => {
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

		const Envelope = Schema.Struct({
			command: Schema.Union([RenameAccount, CloseAccount]),
			actor: Schema.optional(Schema.String),
		});

		const fields = personalFields(Schema.toCodecJson(Envelope), {
			subject: "id",
		});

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

	test("keeps the outer event at a nested tagged struct", () => {
		const Inner = Schema.TaggedStruct("Inner", {
			id: Schema.String,
			nickname: personal(Schema.String, {
				category: "name",
				erased: "",
			}),
		});

		const Outer = Schema.TaggedStruct("Outer", {
			id: Schema.String,
			inner: Inner,
		});

		const fields = personalFields(Schema.toCodecJson(Outer), {
			subject: "id",
		});

		expect(fields).toEqual([
			{
				event: "Outer",
				path: "inner.nickname",
				category: "name",
				special: false,
				subject: "id",
				erased: "",
				label: "nickname",
			},
		]);
	});

	test("walks a union carrying a display identifier", () => {
		const First = Schema.TaggedStruct("First", {
			id: Schema.String,
			alias: personal(Schema.String, {
				category: "name",
				erased: "",
			}),
		});

		const Second = Schema.TaggedStruct("Second", {
			id: Schema.String,
			other: personal(Schema.String, {
				category: "name",
				erased: "",
			}),
		});

		const codec = Schema.toCodecJson(
			Schema.Union([First, Second]).annotate({ identifier: "Events" }),
		);

		const fields = personalFields(codec, { subject: "id" });

		expect(fields.map((field) => `${field.event}.${field.path}`)).toEqual([
			"First.alias",
			"Second.other",
		]);
	});

	test("reuses a suspension shared by two fields", () => {
		const shared = Schema.suspend(() =>
			Schema.Struct({
				nickname: personal(Schema.String, {
					category: "name",
					erased: "",
				}),
			}),
		);

		const Both = Schema.TaggedStruct("Both", {
			id: Schema.String,
			left: shared,
			right: shared,
		});

		const fields = personalFields(Schema.toCodecJson(Both), {
			subject: "id",
		});

		expect(fields.map((field) => field.path)).toEqual([
			"left.nickname",
			"right.nickname",
		]);
	});

	test("walks a declared root suspension", () => {
		const Rooted = personal(
			Schema.suspend(() =>
				Schema.Struct({
					id: Schema.String,
				}),
			),
			{ category: "free-text", erased: { id: "" } },
		);

		const fields = personalFields(Rooted, { subject: "id" });

		expect(fields).toEqual([
			{
				event: "",
				path: "",
				category: "free-text",
				special: false,
				subject: "id",
				erased: { id: "" },
				label: "",
			},
		]);
	});

	test("keeps dotted keys distinct from nested paths", () => {
		const Dot = Schema.TaggedStruct("Dot", {
			id: Schema.String,
			"a.b": personal(Schema.String, {
				category: "name",
				erased: "",
			}),
			a: Schema.Struct({
				b: personal(Schema.String, {
					category: "name",
					erased: "",
				}),
			}),
		});

		const fields = personalFields(Schema.toCodecJson(Dot), {
			subject: "id",
		});

		expect(fields.map((field) => field.path)).toEqual(["a\\.b", "a.b"]);
		expect(fields.map((field) => field.label)).toEqual(["a.b", "b"]);
	});

	test("walks a declared Undefined union member", () => {
		const Maybe = Schema.TaggedStruct("Maybe", {
			id: Schema.String,
			value: Schema.Union([
				Schema.String,
				personal(Schema.Undefined, {
					category: "name",
					erased: undefined,
				}),
			]),
		});

		const fields = personalFields(Schema.toCodecJson(Maybe), {
			subject: "id",
		});

		expect(fields).toEqual([
			{
				event: "Maybe",
				path: "value",
				category: "name",
				special: false,
				subject: "id",
				erased: undefined,
				label: "value",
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
		expect(() => personalFields(codec, { subject: "id" })).toThrow(
			/invalid personal data declaration for event "Nested" at "address\.city": declared personal field is nested/,
		);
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

	test("refuses a record value that reuses a walked suspension", () => {
		const shared = Schema.suspend(() =>
			Schema.Struct({
				nickname: personal(Schema.String, {
					category: "name",
					erased: "",
				}),
			}),
		);

		const Reused = Schema.TaggedStruct("Reused", {
			id: Schema.String,
			left: shared,
			meta: Schema.Record(Schema.String, shared),
		});

		const codec = Schema.toCodecJson(Reused);

		expect(() => personalFields(codec, { subject: "id" })).toThrow(
			PersonalDeclarationError,
		);
		expect(() => personalFields(codec, { subject: "id" })).toThrow(/Reused/);
		expect(() => personalFields(codec, { subject: "id" })).toThrow(/"meta"/);
	});

	test("refuses a declared record key", () => {
		const Keyed = Schema.TaggedStruct("Keyed", {
			id: Schema.String,
			meta: Schema.Record(
				personal(Schema.String, {
					category: "name",
					erased: "",
				}),
				Schema.String,
			),
		});

		const codec = Schema.toCodecJson(Keyed);

		expect(() => personalFields(codec, { subject: "id" })).toThrow(
			PersonalDeclarationError,
		);
		expect(() => personalFields(codec, { subject: "id" })).toThrow(/Keyed/);
		expect(() => personalFields(codec, { subject: "id" })).toThrow(/"meta"/);
	});

	test("refuses a nested declaration beneath a declared record key", () => {
		const NestedKey = Schema.TaggedStruct("NestedKey", {
			id: Schema.String,
			meta: personal(
				Schema.Record(
					personal(Schema.String, {
						category: "name",
						erased: "",
					}),
					Schema.String,
				),
				{ category: "free-text", erased: {} },
			),
		});

		const codec = Schema.toCodecJson(NestedKey);

		expect(() => personalFields(codec, { subject: "id" })).toThrow(
			PersonalDeclarationError,
		);
		expect(() => personalFields(codec, { subject: "id" })).toThrow(/NestedKey/);
		expect(() => personalFields(codec, { subject: "id" })).toThrow(/"meta"/);
	});

	test("refuses a subject that only matches a symbol key", () => {
		const Symbolic = Schema.Struct({
			[Symbol("id")]: Schema.String,
			id: Schema.String,
			name: personal(Schema.String, {
				category: "name",
				erased: "",
			}),
		}).annotate({ identifier: "Symbolic" });

		expect(() => personalFields(Symbolic, { subject: "Symbol(id)" })).toThrow(
			PersonalDeclarationError,
		);
		expect(() => personalFields(Symbolic, { subject: "Symbol(id)" })).toThrow(
			/Symbolic/,
		);
		expect(() => personalFields(Symbolic, { subject: "Symbol(id)" })).toThrow(
			/"name"/,
		);
		expect(
			personalFields(Symbolic, { subject: "id" }).map((field) => field.path),
		).toEqual(["name"]);
	});

	test("refuses an erased value its schema cannot validate", () => {
		const AsyncName = Schema.declareConstructor<string, string>()(
			[],
			() => () => Effect.promise(async () => ""),
		);

		const AsyncErased = Schema.TaggedStruct("AsyncErased", {
			id: Schema.String,
			name: personal(AsyncName, {
				category: "name",
				erased: "",
			}),
		});

		const codec = Schema.toCodecJson(AsyncErased);

		expect(() => personalFields(codec, { subject: "id" })).toThrow(
			PersonalDeclarationError,
		);
		expect(() => personalFields(codec, { subject: "id" })).toThrow(
			/AsyncErased/,
		);
		expect(() => personalFields(codec, { subject: "id" })).toThrow(/"name"/);
	});
});
