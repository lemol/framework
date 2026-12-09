import { describe, expect, it } from "bun:test";
import {
	concurrencyConflict,
	createDefineWorkflow,
	emptyMetadata,
	eventHandler,
	isSubscriptionRemoved,
	subscriptionRemoved,
} from "@lemol/framework/core";

describe("@lemol/framework/core", () => {
	it("exports the domain-free core contract", () => {
		expect(emptyMetadata).toEqual({
			correlationId: "",
			causationId: null,
			actor: null,
		});
		expect(concurrencyConflict("ledger-1", 4, undefined)).toMatchObject({
			_tag: "ConcurrencyConflict",
			aggregateId: "ledger-1",
			expectedVersion: 4,
		});
		expect(isSubscriptionRemoved(subscriptionRemoved("totals"))).toBe(true);
		expect(typeof createDefineWorkflow).toBe("function");
		expect(typeof eventHandler).toBe("function");
	});
});
