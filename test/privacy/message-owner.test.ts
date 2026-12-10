import { describe, expect, it } from "bun:test";
import {
	messageOwner,
	parseMessageOwner,
	snapshotOwner,
} from "@lemol/framework/privacy";

describe("a message's owner in the values table", () => {
	it("names the queue and the id, and reads back", () => {
		const owner = messageOwner("welcomes", "w-1");

		expect(owner).toBe("message:welcomes:w-1");
		expect(parseMessageOwner(owner)).toEqual({ queue: "welcomes", id: "w-1" });
	});

	it("reads back a queue and an id that hold colons and percent signs", () => {
		const pairs = [
			["a:b", "c"],
			["a", "b:c"],
			["a:b", "c:d"],
			["100%", "x%3Ay"],
			["%3A", ":"],
			["", ""],
		] as const;

		for (const [queue, id] of pairs) {
			expect(parseMessageOwner(messageOwner(queue, id))).toEqual({
				queue,
				id,
			});
		}

		expect(messageOwner("a:b", "c")).not.toBe(messageOwner("a", "b:c"));
	});

	it("takes neither an event's nor a snapshot's owner for a message's", () => {
		expect(
			parseMessageOwner("0b6f0b7e-8d1c-4a63-9a8c-2f1d6e3c4b5a"),
		).toBeUndefined();
		expect(
			parseMessageOwner(snapshotOwner("message", "orders:1")),
		).toBeUndefined();
		expect(parseMessageOwner("message")).toBeUndefined();
		expect(parseMessageOwner("message:no-id")).toBeUndefined();
	});
});
