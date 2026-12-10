import { describe, expect, test } from "bun:test";
import { Schema } from "effect";
import {
	aggregateSubject,
	describePersonalData,
	PersonalDeclarationError,
	personal,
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

const customerSource = {
	aggregateType: "Customer",
	events: Schema.toCodecJson(CustomerEvent),
	schemaVersion: 1,
	subject: "id",
} as const;

describe("describePersonalData", () => {
	test("answers the Customer map entry by entry", () => {
		const entries = describePersonalData([customerSource]);

		expect(entries).toHaveLength(3);

		expect(entries[0]).toEqual({
			source: "Customer",
			event: "CustomerRegistered",
			path: "name",
			category: "name",
			special: false,
			subject: "id",
		});

		expect(entries[1]).toEqual({
			source: "Customer",
			event: "CustomerRegistered",
			path: "email",
			category: "contact",
			special: false,
			subject: "id",
		});

		expect(entries[2]).toEqual({
			source: "Customer",
			event: "CustomerRegistered",
			path: "referrerNote",
			category: "free-text",
			special: false,
			subject: "referredBy",
		});
	});

	test("the map survives JSON as the record of processing does", () => {
		const entries = describePersonalData([customerSource]);
		const revived = JSON.parse(JSON.stringify(entries)) as typeof entries;

		expect(revived).toEqual(entries);
		expect(revived[2]?.subject).toBe("referredBy");
	});

	test("keeps the aggregate subject as the aggregate, not a field name", () => {
		const AccountOpened = Schema.TaggedStruct("AccountOpened", {
			id: Schema.String,
			owner: personal(Schema.String, {
				category: "name",
				subject: aggregateSubject,
				erased: "",
			}),
		});

		const entries = describePersonalData([
			{
				aggregateType: "Account",
				events: Schema.toCodecJson(AccountOpened),
				schemaVersion: 1,
			},
		]);

		expect(entries).toEqual([
			{
				source: "Account",
				event: "AccountOpened",
				path: "owner",
				category: "name",
				special: false,
				subject: aggregateSubject,
			},
		]);

		expect(JSON.parse(JSON.stringify(entries))).toEqual([
			{
				source: "Account",
				event: "AccountOpened",
				path: "owner",
				category: "name",
				special: false,
				subject: { _tag: "Aggregate" },
			},
		]);
	});

	test("marks special categories", () => {
		const HealthRecorded = Schema.TaggedStruct("HealthRecorded", {
			id: Schema.String,
			diagnosis: personal(Schema.String, { category: "health", erased: "" }),
		});

		const entries = describePersonalData([
			{
				aggregateType: "Clinic",
				events: Schema.toCodecJson(HealthRecorded),
				schemaVersion: 1,
				subject: "id",
			},
		]);

		expect(entries).toEqual([
			{
				source: "Clinic",
				event: "HealthRecorded",
				path: "diagnosis",
				category: "health",
				special: true,
				subject: "id",
			},
		]);
	});

	test("concatenates sources in order", () => {
		const Ping = Schema.TaggedStruct("Ping", {
			id: Schema.String,
			note: personal(Schema.String, { category: "free-text", erased: "" }),
		});

		const entries = describePersonalData([
			customerSource,
			{
				aggregateType: "Ping",
				events: Schema.toCodecJson(Ping),
				schemaVersion: 1,
				subject: "id",
			},
		]);

		expect(
			entries.map((entry) => `${entry.source}.${entry.event}.${entry.path}`),
		).toEqual([
			"Customer.CustomerRegistered.name",
			"Customer.CustomerRegistered.email",
			"Customer.CustomerRegistered.referrerNote",
			"Ping.Ping.note",
		]);
	});

	test("refuses a source that states no subject for a field with none", () => {
		const NoSubject = Schema.TaggedStruct("NoSubject", {
			id: Schema.String,
			name: personal(Schema.String, { category: "name", erased: "" }),
		});

		expect(() =>
			describePersonalData([
				{
					aggregateType: "Nope",
					events: Schema.toCodecJson(NoSubject),
					schemaVersion: 1,
				},
			]),
		).toThrow(PersonalDeclarationError);

		expect(() =>
			describePersonalData([
				{
					aggregateType: "Nope",
					events: Schema.toCodecJson(NoSubject),
					schemaVersion: 1,
				},
			]),
		).toThrow(/NoSubject/);
	});

	test("refuses a source subject that names no field of the event", () => {
		const BadSource = Schema.TaggedStruct("BadSource", {
			id: Schema.String,
			name: personal(Schema.String, { category: "name", erased: "" }),
		});

		expect(() =>
			describePersonalData([
				{
					aggregateType: "Bad",
					events: Schema.toCodecJson(BadSource),
					schemaVersion: 1,
					subject: "customer",
				},
			]),
		).toThrow(PersonalDeclarationError);

		expect(() =>
			describePersonalData([
				{
					aggregateType: "Bad",
					events: Schema.toCodecJson(BadSource),
					schemaVersion: 1,
					subject: "customer",
				},
			]),
		).toThrow(/BadSource/);
	});

	test("refuses a field subject that names no field of the event", () => {
		const BadField = Schema.TaggedStruct("BadField", {
			id: Schema.String,
			name: personal(Schema.String, {
				category: "name",
				subject: "customer",
				erased: "",
			}),
		});

		expect(() =>
			describePersonalData([
				{
					aggregateType: "Bad",
					events: Schema.toCodecJson(BadField),
					schemaVersion: 1,
					subject: "id",
				},
			]),
		).toThrow(/BadField/);
	});

	test("includes each field's source-level and category-level retention rule and survives JSON", () => {
		const sourceRule = {
			keepAtLeast: "7 years",
			after: "7 years",
			from: { event: "AccountClosed" },
			then: "forget-subject",
		} as const;

		const contactRule = {
			after: "1 year",
			from: "last-event",
			then: "forget-subject",
		} as const;

		const freeTextRule = {
			after: "30 days",
			from: "event",
			then: "archive",
		} as const;

		const entries = describePersonalData(
			[
				{
					...customerSource,
					retention: {
						default: sourceRule,
						byCategory: {
							"free-text": freeTextRule,
						},
					},
				},
			],
			{
				retention: {
					contact: contactRule,
				},
			},
		);

		expect(entries).toEqual([
			{
				source: "Customer",
				event: "CustomerRegistered",
				path: "name",
				category: "name",
				special: false,
				subject: "id",
				retention: sourceRule,
			},
			{
				source: "Customer",
				event: "CustomerRegistered",
				path: "email",
				category: "contact",
				special: false,
				subject: "id",
				retention: contactRule,
			},
			{
				source: "Customer",
				event: "CustomerRegistered",
				path: "referrerNote",
				category: "free-text",
				special: false,
				subject: "referredBy",
				retention: freeTextRule,
			},
		]);

		expect(JSON.parse(JSON.stringify(entries))).toEqual(entries);
	});
});
