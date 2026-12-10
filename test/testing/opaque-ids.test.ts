import { describe, expect, it } from "bun:test";
import { makeEventMetadata } from "@lemol/framework/core";
import { assertOpaqueIds, storedEvents } from "@lemol/framework/testing";
import { Schema } from "effect";

const Opened = Schema.TaggedStruct("Opened", { id: Schema.String });

const source = {
	aggregateType: "Account",
	events: Schema.toCodecJson(Opened),
	schemaVersion: 1,
} as const;

const withActor = (actor: string) => ({
	metadata: makeEventMetadata({
		correlationId: "c-1",
		causationId: null,
		actor,
	}),
});

describe("assertOpaqueIds", () => {
	it("passes generated ids and actors", () => {
		const events = [
			...storedEvents(
				source,
				"acc-01J9Z8Y7X6",
				[{ _tag: "Opened", id: "a" }],
				withActor("dpo-2"),
			),
			...storedEvents(source, crypto.randomUUID(), [
				{ _tag: "Opened", id: "b" },
			]),
			...storedEvents(source, "2024", [{ _tag: "Opened", id: "c" }]),
		];

		expect(() => assertOpaqueIds(events)).not.toThrow();
	});

	it("names an id shaped like an email address", () => {
		const events = storedEvents(source, "ada@example.org", [
			{ _tag: "Opened", id: "a" },
		]);

		expect(() => assertOpaqueIds(events)).toThrow(
			/Account ada@example\.org: its id looks like an email address/,
		);
	});

	it("names an id or an actor shaped like a phone number", () => {
		const events = [
			...storedEvents(source, "+1 (555) 010-9999", [
				{ _tag: "Opened", id: "a" },
			]),
			...storedEvents(
				source,
				"acc-1",
				[{ _tag: "Opened", id: "b" }],
				withActor("555.010.9999"),
			),
		];

		expect(() => assertOpaqueIds(events)).toThrow(/looks like a phone number/);

		try {
			assertOpaqueIds(events);
		} catch (error) {
			const message = (error as Error).message;

			expect(message).toContain("+1 (555) 010-9999");
			expect(message).toContain("actor 555.010.9999");
		}
	});

	it("reads a long number as a phone number", () => {
		const events = storedEvents(source, "15550109999", [
			{ _tag: "Opened", id: "a" },
		]);

		expect(() => assertOpaqueIds(events)).toThrow(/phone number/);
	});
});
