import { describe, expect, it } from "bun:test";
import {
	conditionTags,
	matchesQuery,
	queryAll,
	untaggedConditionItem,
} from "@lemol/framework/core";
import { makeMemoryTaggedStore } from "../support/memory-tagged-store";
import {
	type SpecEvent,
	runTaggedStoreSuite,
} from "../support/tagged-store-suite";

describe("matchesQuery", () => {
	const event = { eventType: "Joined", tags: ["course:c1", "student:s1"] };

	it("takes any of an item's types and all of its tags", () => {
		expect(
			matchesQuery({ items: [{ types: ["Left", "Joined"] }] }, event),
		).toBe(true);
		expect(matchesQuery({ items: [{ types: ["Left"] }] }, event)).toBe(false);
		expect(
			matchesQuery({ items: [{ tags: ["course:c1", "student:s1"] }] }, event),
		).toBe(true);
		expect(
			matchesQuery({ items: [{ tags: ["course:c1", "student:s2"] }] }, event),
		).toBe(false);
		expect(
			matchesQuery(
				{ items: [{ types: ["Left"], tags: ["course:c1"] }] },
				event,
			),
		).toBe(false);
	});

	it("ORs the items, and an item with neither types nor tags takes every event", () => {
		expect(
			matchesQuery(
				{ items: [{ types: ["Left"] }, { tags: ["student:s1"] }] },
				event,
			),
		).toBe(true);
		expect(matchesQuery(queryAll, event)).toBe(true);
		expect(matchesQuery({ items: [{ types: [], tags: [] }] }, event)).toBe(
			true,
		);
		expect(matchesQuery({ items: [] }, event)).toBe(false);
	});
});

describe("a condition's tags", () => {
	it("are every tag of every item, once each and in order", () => {
		expect(
			conditionTags({
				items: [
					{ types: ["Joined"], tags: ["student:s1", "course:c1"] },
					{ tags: ["course:c1"] },
				],
			}),
		).toEqual(["course:c1", "student:s1"]);
	});

	it("refuse an item that names no tag, since it has no row to lock", () => {
		expect(
			untaggedConditionItem({
				items: [{ tags: ["course:c1"] }, { types: ["Joined"] }],
			}),
		).toContain("item 2");
		expect(untaggedConditionItem(queryAll)).toContain("item 1");
		expect(untaggedConditionItem({ items: [] })).toContain("no item");
		expect(
			untaggedConditionItem({ items: [{ types: ["A"], tags: ["t"] }] }),
		).toBeUndefined();
	});
});

runTaggedStoreSuite("in memory", async () => {
	const store = makeMemoryTaggedStore<SpecEvent>();

	return { store };
});
