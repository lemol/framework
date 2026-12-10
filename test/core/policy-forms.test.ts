import { describe, expect, test } from "bun:test";
import { Effect, Schema } from "effect";
import {
	definePolicy,
	notPersonal,
	personal,
	policyFindings,
	type Protection,
} from "../../src/core";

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

const Paid = Schema.TaggedStruct("Paid", {
	id: notPersonal(Schema.String),
	card: personal(Schema.String, { category: "card-number", erased: "" }),
	city: personal(Schema.String, { category: "location", erased: "" }),
});

const sourceWith = (protect?: Protection) => ({
	aggregateType: "Payment",
	events: Paid as unknown as Schema.Codec<any, Schema.Json>,
	schemaVersion: 1,
	subject: "id",
	...(protect === undefined ? {} : { protect }),
});

describe("a protection given as a list of names", () => {
	const policy = definePolicy({
		categories: {
			"card-number": { protection: ["encrypted", "kept-apart", "keyed-hash"] },
			location: { protection: "none" },
		},
	});

	test("is met by any name in it", () => {
		for (const name of ["encrypted", "kept-apart", "keyed-hash"]) {
			expect(
				policyFindings(policy, { sources: [sourceWith(named(name))] }),
			).toEqual([]);
		}
	});

	test("is not met by a name outside it, and the finding names the list", () => {
		const findings = policyFindings(policy, {
			sources: [sourceWith(named("tokenized"))],
		});

		expect(findings.map((f) => [f.rule, f.path])).toEqual([
			["protection", "card"],
		]);
		expect(findings[0]?.message).toContain(
			"encrypted, kept-apart or keyed-hash",
		);
	});

	test("is kept as a frozen copy", () => {
		const names = ["encrypted", "kept-apart"];
		const own = definePolicy({ categories: { name: { protection: names } } });

		names.push("other");

		expect(own.categories.name?.protection).toEqual([
			"encrypted",
			"kept-apart",
		]);
		expect(Object.isFrozen(own.categories.name?.protection)).toBe(true);
	});

	test("refuses an empty list, an empty name and a reserved name", () => {
		expect(() =>
			definePolicy({ categories: { name: { protection: [] } } }),
		).toThrow(/protection/);
		expect(() =>
			definePolicy({ categories: { name: { protection: [""] } } }),
		).toThrow(/protection/);

		for (const reserved of ["none", "either", "unnamed"]) {
			expect(() =>
				definePolicy({ categories: { name: { protection: [reserved] } } }),
			).toThrow(new RegExp(reserved));
		}
	});
});

describe("a policy's declared entry", () => {
	const policy = definePolicy({
		declared: { protection: "either" },
		categories: { location: { protection: "none" } },
	});

	test("holds a category with no entry of its own instead of reporting it unknown", () => {
		const findings = policyFindings(policy, { sources: [sourceWith()] });

		expect(findings.map((f) => [f.rule, f.path, f.category])).toEqual([
			["protection", "card", "card-number"],
		]);
	});

	test("is met by the wiring as a category's entry is", () => {
		expect(
			policyFindings(policy, { sources: [sourceWith(named("encrypted"))] }),
		).toEqual([]);
	});

	test("is validated as a category's entry is", () => {
		expect(() =>
			definePolicy({
				declared: { protection: "either", colour: "red" } as never,
				categories: {},
			}),
		).toThrow(/declared/);
		expect(() =>
			definePolicy({ declared: { forbidden: true }, categories: {} }),
		).toThrow(/declared/);
	});

	test("is absent unless stated", () => {
		expect(definePolicy({ categories: {} }).declared).toBeUndefined();
	});
});
