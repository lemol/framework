import { describe, expect, test } from "bun:test";
import { Schema } from "effect";
import {
	definePolicy,
	describePersonalData,
	aggregateSubject,
	personal,
	policyFindings,
} from "../../src/core";

const events = Schema.TaggedStruct("Changed", {
	value: personal(Schema.String, { category: "name", erased: "" }),
});

const source = {
	aggregateType: "Person",
	events,
	schemaVersion: 1,
	subject: aggregateSubject,
};

const rule = {
	after: "2 years",
	from: "last-event",
	then: "archive",
	keepAtLeast: "1 year",
} as const;

const policy = definePolicy({
	erasure: "deferred",
	categories: {
		name: {
			failureText: "safe",
			reads: "recorded",
			retention: { required: true, minimum: "1 year" },
		},
	},
});

const wired = {
	sources: [source],
	access: { record: { queries: true } },
	erasure: { sources: [source] },
	retention: { name: rule },
};

describe("consumer policy wiring", () => {
	test("requires projection and read model forget hooks", () => {
		const wiring = {
			...wired,
			projections: [{ name: "view", sources: [source] }],
			readModels: [{ name: "manual", sources: [source] }],
		};

		expect(
			policyFindings(policy, wiring).filter((f) => f.rule === "erasure"),
		).toHaveLength(2);
		expect(
			policyFindings(policy, {
				...wired,
				projections: [
					{ name: "view", sources: [source], forget: "nothing to do" },
				],
				readModels: [
					{ name: "manual", sources: [source], forget: "nothing to do" },
				],
			}),
		).toEqual([]);
	});
	test("allowed erasure requires a projection forget hook", () => {
		const allowed = definePolicy({
			erasure: "allowed",
			categories: { name: {} },
		});

		const base = { sources: [source], erasure: { sources: [source] } };

		expect(
			policyFindings(allowed, {
				...base,
				projections: [{ name: "view", sources: [source] }],
			}).some((f) => f.rule === "erasure"),
		).toBe(true);
		expect(
			policyFindings(allowed, {
				...base,
				projections: [
					{ name: "view", sources: [source], forget: "nothing to do" },
				],
			}),
		).toEqual([]);
	});

	test("a required retention rule need not specify a minimum", () => {
		const required = definePolicy({
			categories: { name: { retention: { required: true } } },
		});

		expect(
			policyFindings(required, { sources: [source] }).some(
				(f) => f.rule === "retention",
			),
		).toBe(true);
		expect(
			policyFindings(required, {
				sources: [source],
				retention: {
					name: { after: "1 year", from: "last-event", then: "archive" },
				},
			}),
		).toEqual([]);
	});

	test("requires safe failure text on queues and subscriptions", () => {
		const consumers = [{ name: "jobs", sources: [source] }];

		expect(
			policyFindings(policy, {
				...wired,
				queues: consumers,
				subscriptions: consumers,
			}).filter((f) => f.rule === "failure-text"),
		).toHaveLength(2);
		expect(
			policyFindings(policy, {
				...wired,
				queues: [{ ...consumers[0]!, failureText: "safe" }],
				subscriptions: [{ ...consumers[0]!, failureText: "safe" }],
			}),
		).toEqual([]);
	});
	test("requires recorded reads", () => {
		expect(
			policyFindings(policy, { ...wired, access: undefined }).some(
				(f) => f.rule === "reads",
			),
		).toBe(true);
		expect(policyFindings(policy, wired)).toEqual([]);
	});
	test("requires retention and its minimum and reports it", () => {
		expect(
			policyFindings(policy, { ...wired, retention: undefined }).some(
				(f) => f.rule === "retention",
			),
		).toBe(true);
		expect(
			policyFindings(policy, {
				...wired,
				retention: { name: { ...rule, keepAtLeast: "6 months" } },
			}).some((f) => f.rule === "retention"),
		).toBe(true);
		expect(policyFindings(policy, wired)).toEqual([]);
		expect(
			describePersonalData([source], { policy, retention: wired.retention })[0],
		).toMatchObject({ retention: rule, status: "met" });
		expect(describePersonalData([source], { policy })[0]).toMatchObject({
			status: "unmet",
		});
	});
	test("matches allowed, deferred and never erasure to wiring", () => {
		expect(
			policyFindings(policy, { ...wired, erasure: undefined }).some(
				(f) => f.rule === "erasure",
			),
		).toBe(true);
		const allowed = definePolicy({
			erasure: "allowed",
			categories: { name: {} },
		});

		expect(
			policyFindings(allowed, wired).some((f) => f.rule === "erasure"),
		).toBe(true);
		expect(
			policyFindings(allowed, {
				sources: [source],
				erasure: { sources: [source] },
			}),
		).toEqual([]);
		const deferred = definePolicy({
			erasure: "deferred",
			categories: { name: {} },
		});

		expect(
			policyFindings(deferred, {
				sources: [source],
				erasure: { sources: [source] },
			}).some((f) => f.rule === "erasure"),
		).toBe(true);
		expect(policyFindings(deferred, wired)).toEqual([]);
		const never = definePolicy({ erasure: "never", categories: { name: {} } });

		expect(policyFindings(never, wired).some((f) => f.rule === "erasure")).toBe(
			true,
		);
		expect(policyFindings(never, { sources: [source] })).toEqual([]);
	});
});
