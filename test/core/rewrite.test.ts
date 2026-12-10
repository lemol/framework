import { describe, expect, it } from "bun:test";
import {
	answerOf,
	defineProjection,
	on,
	rewriteBatchSize,
	rewriteRunName,
	staleProjections,
} from "@lemol/framework/core";
import { Effect } from "effect";
import { CounterEventCodec, counterConfig } from "../support/counter";

const source = { ...counterConfig, events: CounterEventCodec };

const totals = defineProjection({
	name: "totals",
	on: [on(source, { Counted: () => Effect.void })],
});

const resets = defineProjection({
	name: "resets",
	version: 3,
	on: [on(source, { Reset: () => Effect.void })],
});

describe("rewrite contract", () => {
	it("names the projections reading a touched type, by the name each keeps its place under", () => {
		expect(
			staleProjections(
				[totals, resets],
				[{ aggregateType: "Counter", eventType: "Reset" }],
			),
		).toEqual(["resets@3"]);
		expect(
			staleProjections(
				[totals, resets],
				[{ aggregateType: "Other", eventType: "Counted" }],
			),
		).toEqual([]);
		expect(
			staleProjections(
				[totals, resets],
				[
					{ aggregateType: "Counter", eventType: "Counted" },
					{ aggregateType: "Counter", eventType: "Reset" },
				],
			),
		).toEqual(["totals", "resets@3"]);
	});

	it("keeps a run's place under its name, or under its selection and reason", () => {
		expect(
			rewriteRunName({
				run: "adopt-1",
				select: { eventIds: ["a"] },
				reason: "r",
			}),
		).toBe("adopt-1");
		expect(
			rewriteRunName({ select: { eventIds: ["b", "a"] }, reason: "r" }),
		).toBe(rewriteRunName({ select: { eventIds: ["a", "b"] }, reason: "r" }));
		expect(
			rewriteRunName({ select: { eventIds: ["a"] }, reason: "r" }),
		).not.toBe(rewriteRunName({ select: { eventIds: ["a"] }, reason: "s" }));
	});

	it("refuses a batch size that is not a positive integer", () => {
		expect(rewriteBatchSize(undefined)).toBe(100);
		expect(() => rewriteBatchSize(0)).toThrow(RangeError);
		expect(() => rewriteBatchSize(1.5)).toThrow(RangeError);
	});

	it("takes a transform's answer plain or as an effect", async () => {
		const event = {
			globalSeq: 1,
			eventId: "e",
			aggregateType: "Counter",
			aggregateId: "c",
			version: 1,
			eventType: "Counted",
			schemaVersion: 1,
			payload: { a: 1 },
			metadata: {},
			occurredAt: new Date(0),
		};

		expect(await Effect.runPromise(answerOf(() => ({ b: 2 }), event))).toEqual({
			b: 2,
		});
		expect(
			await Effect.runPromise(answerOf(() => Effect.succeed(null), event)),
		).toBeNull();
		expect(
			await Effect.runPromise(answerOf(() => undefined, event)),
		).toBeUndefined();
	});
});
