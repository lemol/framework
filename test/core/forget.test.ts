import { describe, expect, test } from "bun:test";
import { Effect, Schema } from "effect";
import {
	type StoredEvent,
	applyProjection,
	defineProjection,
	forgottenSource,
	forgottenStream,
	isForgottenMarker,
	isProcessingRestricted,
	isRestrictedMarker,
	isRestrictionLiftedMarker,
	isSubjectMarker,
	on,
	personal,
	processingRestricted,
	projectionInterest,
	refuseReservedAggregateType,
	subjectSource,
} from "../../src/core";

const Registered = Schema.TaggedStruct("Registered", {
	id: Schema.String,
	name: personal(Schema.String, { category: "name", erased: "" }),
});

const Counted = Schema.TaggedStruct("Counted", { id: Schema.String });

const personSource = {
	aggregateType: "Person",
	events: Schema.toCodecJson(Registered),
	schemaVersion: 1,
	subject: "id",
} as const;

const counterSource = {
	aggregateType: "Counter",
	events: Schema.toCodecJson(Counted),
	schemaVersion: 1,
} as const;

const marker = (subject: string): StoredEvent => ({
	globalSeq: 7,
	eventId: "00000000-0000-4000-8000-000000000007",
	aggregateType: forgottenStream,
	aggregateId: subject,
	version: 1,
	eventType: "SubjectForgotten",
	schemaVersion: 1,
	payload: { _tag: "SubjectForgotten", subject, reason: "r", actor: "dpo" },
	metadata: {},
	occurredAt: new Date(0),
});

describe("defineProjection forget", () => {
	test("refuses a projection over declared fields with no forget", () => {
		expect(() =>
			defineProjection({
				name: "people",
				on: [on(personSource, { Registered: () => Effect.void })],
			}),
		).toThrow(/people.*Person.*forget/);
	});

	test('takes an explicit forget: "nothing to do"', () => {
		const projection = defineProjection({
			name: "people",
			on: [on(personSource, { Registered: () => Effect.void })],
			forget: "nothing to do",
		});

		expect(projectionInterest(projection).aggregateTypes).toEqual(["Person"]);
	});

	test("asks nothing of a projection over sources without declared fields", () => {
		expect(() =>
			defineProjection({
				name: "counters",
				on: [on(counterSource, { Counted: () => Effect.void })],
			}),
		).not.toThrow();
	});

	test("reads the marker's stream and runs forget with the subject at the marker", async () => {
		const forgotten: Array<string> = [];

		const projection = defineProjection({
			name: "people",
			on: [on(personSource, { Registered: () => Effect.void })],
			forget: (subject) => Effect.sync(() => forgotten.push(subject)),
		});

		expect(projectionInterest(projection)).toEqual({
			aggregateTypes: ["Person", forgottenStream],
			eventTypes: ["Registered", "SubjectForgotten"],
		});

		const handled = await Effect.runPromise(
			applyProjection(projection, marker("cus-1")),
		);

		expect(handled).toBe(true);
		expect(forgotten).toEqual(["cus-1"]);
	});

	test("the marker's source is a source like any other", () => {
		expect(forgottenSource.aggregateType).toBe("$subject");
		expect(
			Schema.decodeUnknownSync(forgottenSource.events)(marker("cus-1").payload),
		).toEqual({
			_tag: "SubjectForgotten",
			subject: "cus-1",
			reason: "r",
			actor: "dpo",
		});
	});
});

describe("the marker stream is the framework's own", () => {
	test("refuses a writer of an aggregate type that starts with $", () => {
		expect(() =>
			refuseReservedAggregateType({ aggregateType: "$subject" }),
		).toThrow(/\$subject.*framework/);
		expect(() =>
			refuseReservedAggregateType({ aggregateType: "$x" }),
		).toThrow();
		expect(() =>
			refuseReservedAggregateType({ aggregateType: "Customer" }),
		).not.toThrow();
	});

	test("takes a SubjectForgotten of version >= 1 of the same subject as a marker", () => {
		const row = (overrides: Partial<StoredEvent>) => ({
			...marker("cus-1"),
			...overrides,
		});

		expect(isForgottenMarker(row({}), "cus-1")).toBe(true);
		expect(isForgottenMarker(row({ version: 2 }), "cus-1")).toBe(true);
		expect(isForgottenMarker(row({ version: 0 }), "cus-1")).toBe(false);
		expect(isForgottenMarker(row({}), "cus-2")).toBe(false);
		expect(
			isForgottenMarker(row({ eventType: "CustomerRegistered" }), "cus-1"),
		).toBe(false);
		expect(isForgottenMarker(row({ schemaVersion: 2 }), "cus-1")).toBe(false);
		expect(
			isForgottenMarker(
				row({ payload: { _tag: "SubjectForgotten" } }),
				"cus-1",
			),
		).toBe(false);
		expect(isForgottenMarker(row({ aggregateType: "Customer" }), "cus-1")).toBe(
			false,
		);
	});

	test("recognizes restriction and lift markers and runs projection hooks", async () => {
		const restrictedMarker: StoredEvent = {
			...marker("cus-1"),
			version: 1,
			eventType: "SubjectRestricted",
			payload: {
				_tag: "SubjectRestricted",
				subject: "cus-1",
				reason: "accuracy contested",
				actor: "dpo-2",
			},
		};

		const liftedMarker: StoredEvent = {
			...marker("cus-1"),
			version: 2,
			eventType: "SubjectRestrictionLifted",
			payload: {
				_tag: "SubjectRestrictionLifted",
				subject: "cus-1",
				reason: "corrected",
				actor: "dpo-2",
			},
		};

		expect(isRestrictedMarker(restrictedMarker, "cus-1")).toBe(true);
		expect(isRestrictedMarker(restrictedMarker, "cus-2")).toBe(false);
		expect(isRestrictionLiftedMarker(liftedMarker, "cus-1")).toBe(true);
		expect(isSubjectMarker(restrictedMarker, "cus-1")).toBe(true);
		expect(isSubjectMarker(liftedMarker, "cus-1")).toBe(true);
		expect(isSubjectMarker(marker("cus-1"), "cus-1")).toBe(true);

		expect(subjectSource.aggregateType).toBe("$subject");
		expect(
			Schema.decodeUnknownSync(subjectSource.events)(restrictedMarker.payload),
		).toEqual({
			_tag: "SubjectRestricted",
			subject: "cus-1",
			reason: "accuracy contested",
			actor: "dpo-2",
		});

		const err = processingRestricted("cus-1");

		expect(err._tag).toBe("ProcessingRestricted");
		expect(err.subject).toBe("cus-1");
		expect(isProcessingRestricted(err)).toBe(true);
		expect(isProcessingRestricted({ _tag: "Other" })).toBe(false);

		const log: Array<string> = [];

		const projection = defineProjection({
			name: "people",
			on: [on(personSource, { Registered: () => Effect.void })],
			forget: (subject) => Effect.sync(() => log.push(`forget:${subject}`)),
			restrict: (subject, event) =>
				Effect.sync(() => log.push(`restrict:${subject}:${event.reason}`)),
			liftRestriction: (subject, event) =>
				Effect.sync(() => log.push(`lift:${subject}:${event.reason}`)),
		});

		expect(projectionInterest(projection)).toEqual({
			aggregateTypes: ["Person", forgottenStream],
			eventTypes: [
				"Registered",
				"SubjectForgotten",
				"SubjectRestricted",
				"SubjectRestrictionLifted",
			],
		});

		expect(
			await Effect.runPromise(applyProjection(projection, restrictedMarker)),
		).toBe(true);
		expect(
			await Effect.runPromise(applyProjection(projection, liftedMarker)),
		).toBe(true);
		expect(
			await Effect.runPromise(applyProjection(projection, marker("cus-1"))),
		).toBe(true);

		expect(log).toEqual([
			"restrict:cus-1:accuracy contested",
			"lift:cus-1:corrected",
			"forget:cus-1",
		]);
	});
});
