import { describe, expect, it } from "bun:test";
import { personal } from "@lemol/framework/core";
import {
	declaredLocations,
	protectedValuePrefix,
	splitProtected,
} from "@lemol/framework/privacy";
import { Schema } from "effect";

const Events = Schema.Union([
	Schema.TaggedStruct("Contacted", {
		id: Schema.String,
		name: personal(Schema.String, { category: "name", erased: "" }),
		phones: Schema.Array(
			personal(Schema.String, { category: "contact", erased: "" }),
		),
	}),
]);

const sealed = `${protectedValuePrefix}sealed`;

const split = (payload: Schema.Json) =>
	splitProtected(
		payload,
		declaredLocations({ events: Events }, payload, "c-1"),
	);

describe("splitProtected", () => {
	it("keeps a protected value as it is, and leaves the rest in the clear", () => {
		const { kept, clear, mixed } = split({
			_tag: "Contacted",
			id: "c-1",
			name: sealed,
			phones: ["555-0100"],
		});

		expect(kept.map((location) => [location.at, location.erased])).toEqual([
			[["name"], sealed],
		]);
		expect(clear.map((location) => location.at)).toEqual([["phones", 0]]);
		expect(mixed).toBe(false);
	});

	it("keeps a key whole when it holds a protected value, and says when it held a clear one too", () => {
		const { kept, clear, mixed } = split({
			_tag: "Contacted",
			id: "c-1",
			name: "Ada",
			phones: [sealed, "555-0100"],
		});

		expect(kept.map((location) => [location.at, location.erased])).toEqual([
			[["phones", 0], sealed],
			[["phones", 1], "555-0100"],
		]);
		expect(clear.map((location) => location.at)).toEqual([["name"]]);
		expect(mixed).toBe(true);
	});
});
