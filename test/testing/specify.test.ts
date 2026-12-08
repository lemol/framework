import { describe, expect, it } from "bun:test";
import { SpecificationError, specify } from "@lemol/framework/testing";
import { Result } from "effect";
import {
	decideAccount,
	evolveAccount,
	initialAccount,
} from "../../examples/bank/domain";

const account = specify(
	{ initial: initialAccount, evolve: evolveAccount, decide: decideAccount },
	"acc-1",
);

const opened = { _tag: "AccountOpened", id: "acc-1", owner: "Ana" } as const;

const failure = (run: () => void): SpecificationError => {
	try {
		run();
	} catch (error) {
		if (error instanceof SpecificationError) return error;

		throw error;
	}

	throw new Error("the spec passed; it was meant to fail");
};

describe("specify", () => {
	it("passes when decide produces the expected events", () => {
		account
			.given([opened])
			.when({ _tag: "Deposit", id: "acc-1", amount: 10n })
			.thenEmits([{ _tag: "Deposited", id: "acc-1", amount: 10n }]);
	});

	it("folds every given event before deciding", () => {
		account
			.given([opened, { _tag: "Deposited", id: "acc-1", amount: 5n }])
			.when({ _tag: "Withdraw", id: "acc-1", amount: 8n })
			.thenFails({ _tag: "InsufficientFunds", balance: 5n });
	});

	it("starts from the initial state of the aggregate it names", () => {
		account
			.given([])
			.when({ _tag: "Deposit", id: "acc-1", amount: 10n })
			.thenFails({ _tag: "AccountNotOpen", id: "acc-1" });
	});

	it("shows expected against actual events when they differ", () => {
		const error = failure(() =>
			account
				.given([opened])
				.when({ _tag: "Deposit", id: "acc-1", amount: 10n })
				.thenEmits([{ _tag: "Deposited", id: "acc-1", amount: 20n }]),
		);

		expect(error.message).toBe(
			[
				"Given 1 event, when Deposit, decide produced other events than expected.",
				"  Expected 1 event:",
				'  > 0 {"_tag":"Deposited","id":"acc-1","amount":20n}',
				"  Actual 1 event:",
				'  > 0 {"_tag":"Deposited","id":"acc-1","amount":10n}',
			].join("\n"),
		);
		expect(error.expected).toEqual([
			{ _tag: "Deposited", id: "acc-1", amount: 20n },
		]);
		expect(error.actual).toEqual([
			{ _tag: "Deposited", id: "acc-1", amount: 10n },
		]);
	});

	it("marks only the events that differ, and the ones missing", () => {
		const error = failure(() =>
			account
				.given([opened])
				.when({ _tag: "Deposit", id: "acc-1", amount: 10n })
				.thenEmits([
					{ _tag: "Deposited", id: "acc-1", amount: 10n },
					{ _tag: "Deposited", id: "acc-1", amount: 1n },
				]),
		);

		expect(error.message).toContain(
			[
				"  Expected 2 events:",
				'    0 {"_tag":"Deposited","id":"acc-1","amount":10n}',
				'  > 1 {"_tag":"Deposited","id":"acc-1","amount":1n}',
				"  Actual 1 event:",
				'    0 {"_tag":"Deposited","id":"acc-1","amount":10n}',
			].join("\n"),
		);
	});

	it("says so when events were expected and decide refused", () => {
		const error = failure(() =>
			account
				.given([])
				.when({ _tag: "Deposit", id: "acc-1", amount: 10n })
				.thenEmits([{ _tag: "Deposited", id: "acc-1", amount: 10n }]),
		);

		expect(error.message).toBe(
			[
				"Given no events, when Deposit, decide refused where events were expected.",
				"  Expected 1 event:",
				'    0 {"_tag":"Deposited","id":"acc-1","amount":10n}',
				'  Refused with: {"_tag":"AccountNotOpen","id":"acc-1"}',
			].join("\n"),
		);
	});

	it("says so when a refusal was expected and decide accepted", () => {
		const error = failure(() =>
			account
				.given([opened])
				.when({ _tag: "Deposit", id: "acc-1", amount: 10n })
				.thenFails({ _tag: "AccountNotOpen", id: "acc-1" }),
		);

		expect(error.message).toBe(
			[
				"Given 1 event, when Deposit, decide accepted where a refusal was expected.",
				'  Expected refusal: {"_tag":"AccountNotOpen","id":"acc-1"}',
				"  Actual 1 event:",
				'    0 {"_tag":"Deposited","id":"acc-1","amount":10n}',
			].join("\n"),
		);
	});

	it("says so when decide refused with another error", () => {
		const error = failure(() =>
			account
				.given([opened])
				.when({ _tag: "Withdraw", id: "acc-1", amount: 1n })
				.thenFails({ _tag: "AccountNotOpen", id: "acc-1" }),
		);

		expect(error.message).toBe(
			[
				"Given 1 event, when Withdraw, decide refused with another error than expected.",
				'  Expected refusal: {"_tag":"AccountNotOpen","id":"acc-1"}',
				'  Actual refusal:   {"_tag":"InsufficientFunds","balance":0n}',
			].join("\n"),
		);
	});

	it("needs no aggregate id when the initial state takes none", () => {
		const counter = specify({
			initial: () => 0,
			evolve: (total: number, event: { readonly by: number }) =>
				total + event.by,
			decide: (
				total: number,
				command: { readonly by: number },
			): Result.Result<ReadonlyArray<{ readonly by: number }>, string> =>
				total + command.by > 3
					? Result.fail("too many")
					: Result.succeed([{ by: command.by }]),
		});

		counter
			.given([{ by: 2 }])
			.when({ by: 1 })
			.thenEmits([{ by: 1 }]);
		counter
			.given([{ by: 2 }])
			.when({ by: 2 })
			.thenFails("too many");
	});
});
