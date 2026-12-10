import { describe, expect, it } from "bun:test";
import { toLiteral, toSpecText } from "@lemol/framework/inspect";
import { specify } from "@lemol/framework/testing";
import {
	accountRepositoryConfig,
	decideAccount,
} from "../../examples/bank/domain";

const opened = { _tag: "AccountOpened", id: "alice", owner: "Alice" } as const;

describe("a path as a spec", () => {
	it("writes values as TypeScript does", () => {
		expect(toLiteral(100n)).toBe("100n");
		expect(toLiteral({ _tag: "Deposited", amount: 5n, "odd key": null })).toBe(
			'{ _tag: "Deposited", amount: 5n, "odd key": null }',
		);
		expect(toLiteral([])).toBe("[]");
		expect(toLiteral(new Date(0))).toBe('new Date("1970-01-01T00:00:00.000Z")');
		expect(toLiteral({ a: undefined })).toBe("{}");
	});

	it("writes each step as given, when and then", () => {
		const text = toSpecText(
			[
				{
					given: [],
					when: { _tag: "OpenAccount", id: "alice", owner: "Alice" },
					then: { events: [opened] },
				},
				{
					given: [opened],
					when: { _tag: "Withdraw", id: "alice", amount: 30n },
					then: { error: { _tag: "InsufficientFunds", balance: 0n } },
				},
			],
			{ subject: "alice" },
		);

		expect(text).toBe(
			[
				"alice",
				"\t.given([])",
				'\t.when({ _tag: "OpenAccount", id: "alice", owner: "Alice" })',
				"\t.thenEmits([",
				'\t\t{ _tag: "AccountOpened", id: "alice", owner: "Alice" },',
				"\t]);",
				"",
				"alice",
				"\t.given([",
				'\t\t{ _tag: "AccountOpened", id: "alice", owner: "Alice" },',
				"\t])",
				'\t.when({ _tag: "Withdraw", id: "alice", amount: 30n })',
				'\t.thenFails({ _tag: "InsufficientFunds", balance: 0n });',
			].join("\n"),
		);
	});

	it("writes a spec that holds when it is run", () => {
		const steps = [
			{
				given: [opened, { _tag: "Deposited", id: "alice", amount: 100n }],
				when: { _tag: "Withdraw", id: "alice", amount: 30n },
				then: { events: [{ _tag: "Withdrawn", id: "alice", amount: 30n }] },
			},
			{
				given: [opened],
				when: { _tag: "Withdraw", id: "alice", amount: 30n },
				then: { error: { _tag: "InsufficientFunds", balance: 0n } },
			},
		] as const;

		const alice = specify(
			{ ...accountRepositoryConfig, decide: decideAccount },
			"alice",
		);

		// The text is code: run as code, against the rules it was taken from.
		const run = new Function("alice", toSpecText(steps, { subject: "alice" }));

		expect(() => run(alice)).not.toThrow();

		const wrong = toSpecText([{ ...steps[0], then: { events: [] } }], {
			subject: "alice",
		});

		expect(() => new Function("alice", wrong)(alice)).toThrow();
	});
});
