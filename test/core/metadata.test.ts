import { describe, expect, it } from "bun:test";
import {
	type DispatchContext,
	type DispatchOptions,
	eventMetadata,
	makeEventMetadata,
} from "@lemol/framework/core";

describe("eventMetadata", () => {
	it("reads a row written before contexts with an empty one", () => {
		// The shape 0.3.0 stored.
		const read = eventMetadata({
			metadata: { correlationId: "c-1", causationId: "Open", actor: "a-1" },
		});

		expect(read).toEqual({
			correlationId: "c-1",
			causationId: "Open",
			actor: "a-1",
			context: {},
		});
	});

	it("reads the context a dispatch stored", () => {
		const read = eventMetadata({
			metadata: {
				correlationId: "c-1",
				causationId: "UpdateAddress",
				actor: "agent-7",
				context: {
					purpose: "support-request",
					lawfulBasis: "contract",
					onBehalfOf: "cus-1",
					ticket: 42,
				},
			},
		});

		expect(read.context).toEqual({
			purpose: "support-request",
			lawfulBasis: "contract",
			onBehalfOf: "cus-1",
			ticket: 42,
		});
	});

	it("reads what it cannot make sense of as absent, not as a failure", () => {
		expect(eventMetadata({ metadata: null })).toEqual({
			correlationId: "",
			causationId: null,
			actor: null,
			context: {},
		});
		expect(
			eventMetadata({
				metadata: {
					correlationId: 7,
					actor: null,
					context: { nested: { no: 1 }, list: [1], kept: true },
				},
			}),
		).toEqual({
			correlationId: "",
			causationId: null,
			actor: null,
			context: { kept: true },
		});
	});
});

describe("makeEventMetadata", () => {
	it("leaves the context out when it holds nothing", () => {
		expect(
			makeEventMetadata({
				correlationId: "c",
				causationId: "Open",
				actor: null,
				context: { purpose: undefined },
			}),
		).toEqual({ correlationId: "c", causationId: "Open", actor: null });
		expect(
			makeEventMetadata({
				correlationId: "c",
				causationId: "Open",
				actor: null,
				context: undefined,
			}),
		).toEqual({ correlationId: "c", causationId: "Open", actor: null });
	});

	it("keeps every key that has a value, and drops the undefined ones", () => {
		expect(
			makeEventMetadata({
				correlationId: "c",
				causationId: "Open",
				actor: "a",
				context: { tenant: "t-1", consent: undefined, urgent: false },
			}),
		).toEqual({
			correlationId: "c",
			causationId: "Open",
			actor: "a",
			context: { tenant: "t-1", urgent: false },
		});
	});

	it("types the well-known keys", () => {
		const context: DispatchContext = {
			purpose: "support-request",
			lawfulBasis: "legitimate-interests",
			consent: "consent-9",
			onBehalfOf: "cus-1",
			tenant: "acme",
			channel: "phone",
		};

		const options: DispatchOptions = { actor: "agent-7", context };

		// @ts-expect-error -- not one of the six lawful bases
		const wrong: DispatchContext = { lawfulBasis: "because" };

		// @ts-expect-error -- values are flat: ids and codes, not documents
		const nested: DispatchContext = { address: { street: "x" } };

		expect(options.context).toBe(context);
		expect([wrong, nested]).toHaveLength(2);
	});
});
