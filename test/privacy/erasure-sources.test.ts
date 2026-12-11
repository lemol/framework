import { describe, expect, test } from "bun:test";
import {
	makePrivacySettings,
	personal,
	PrivacySettings,
	type Protection,
	underPrivacy,
} from "@lemol/framework/core";
import { gdpr } from "@lemol/framework/privacy";
import { Effect, Schema } from "effect";
import { erasureSourcesUnderPrivacy } from "../../src/privacy/erasure";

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

const encrypted = named("encrypted");
const keptApart = named("kept-apart");
const declared = {
	aggregateType: "Customer",
	events: Schema.toCodecJson(
		Schema.TaggedStruct("Registered", {
			id: Schema.String,
			email: personal(Schema.String, { category: "contact", erased: "" }),
		}),
	),
	schemaVersion: 1,
	subject: "id",
};

const undeclared = {
	...declared,
	aggregateType: "Counter",
	events: Schema.toCodecJson(
		Schema.TaggedStruct("Counted", { id: Schema.String }),
	),
};

const settings = () =>
	makePrivacySettings(gdpr(), {
		apply: (name) => (name === "encrypted" ? encrypted : undefined),
	});

describe("erasure source protection under a preset", () => {
	test("an explicit erasure protection wins over the registered repository", () => {
		const preset = settings();
		const result = Effect.runSync(
			Effect.gen(function* () {
				yield* underPrivacy(declared, { store: {}, face: "transform" });

				return yield* erasureSourcesUnderPrivacy(
					[{ ...declared, protect: keptApart }],
					"transform",
				);
			}).pipe(Effect.provideService(PrivacySettings, preset)),
		);

		expect(result[0]?.protect).toBe(keptApart);
	});

	test("an omitted protection takes the registered repository's kept-apart protection", () => {
		const preset = settings();
		const result = Effect.runSync(
			Effect.gen(function* () {
				yield* underPrivacy(
					{ ...declared, protect: keptApart },
					{ store: {}, face: "transform" },
				);

				return yield* erasureSourcesUnderPrivacy([declared], "transform");
			}).pipe(Effect.provideService(PrivacySettings, preset)),
		);

		expect(result[0]?.protect).toBe(keptApart);
	});

	test("a source with no personal declarations stays unprotected", () => {
		const result = Effect.runSync(
			erasureSourcesUnderPrivacy([undeclared], "transform").pipe(
				Effect.provideService(PrivacySettings, settings()),
			),
		);

		expect(result[0]?.protect).toBeUndefined();
	});
});
