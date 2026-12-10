import { describe, expect, it } from "bun:test";
import {
	type AnyRepository,
	type Projection,
	defineProjection,
	on,
	personal,
} from "@lemol/framework/core";
import {
	CONTRACT_VERSION,
	type SystemDefinition,
	decodeDescription,
	describeSystem,
	exploreDecisions,
	specEvidence,
} from "@lemol/framework/inspect";
import { specify } from "@lemol/framework/testing";
import { Context, Effect, Schema } from "effect";
import {
	type Account,
	type AccountEvent,
	accountRepositoryConfig,
	accountSource,
	accountWorkflows,
	decideAccount,
} from "../../examples/bank/domain";

const Repository = Context.Service<
	AnyRepository<string, Account, AccountEvent>
>("test/inspect/Repository");

const accountModel = {
	...accountRepositoryConfig,
	decide: decideAccount,
	phase: (state: Account) =>
		state.closed ? "closed" : state.open ? "open" : "new",
	phases: ["new", "open", "closed"],
};

// Built by hand: `defineProjection` itself refuses a read model over a
// declared source that says nothing of a forgotten subject.
const listed: Projection<never, never> = {
	name: "owners",
	sources: [on(accountSource, { AccountOpened: () => Effect.void })],
};

const bank: SystemDefinition = {
	name: "bank",
	sources: [accountSource],
	workflows: accountWorkflows(Repository),
	projections: [{ projection: listed, runs: "inline" }],
	models: { Account: accountModel },
};

describe("describeSystem", () => {
	it("describes the bank from its definitions alone", () => {
		const description = describeSystem(bank);

		expect(description.version).toBe(CONTRACT_VERSION);
		expect(description.name).toBe("bank");

		expect(description.commands.map((command) => command.type)).toEqual([
			"OpenAccount",
			"Deposit",
			"Withdraw",
			"CloseAccount",
			"Transfer",
		]);

		expect(
			description.commands.every((command) => command.aggregate === "Account"),
		).toBe(true);

		const [account] = description.aggregates;

		expect(account?.type).toBe("Account");
		expect(account?.protection).toBe("none");
		expect(account?.subject).toBe("id");

		expect(account?.events.map((event) => event.type)).toEqual([
			"AccountOpened",
			"Deposited",
			"Withdrawn",
			"AccountClosed",
		]);
	});

	it("writes each field with its type, and marks the declared ones", () => {
		const description = describeSystem(bank);
		const opened = description.aggregates[0]?.events[0];
		const deposit = description.commands[1];

		expect(opened?.fields).toEqual([
			{ path: "id", type: "string", optional: false },
			{
				path: "owner",
				type: "string",
				optional: false,
				personal: { category: "name", special: false, subject: "id" },
			},
		]);

		expect(deposit?.fields).toEqual([
			{ path: "id", type: "string", optional: false },
			{ path: "amount", type: "bigint", optional: false },
		]);
	});

	it("lists the one personal field the bank holds", () => {
		expect(describeSystem(bank).personalData).toEqual([
			{
				schema: "events",
				source: "Account",
				event: "AccountOpened",
				path: "owner",
				category: "name",
				special: false,
				subject: "id",
				protection: "none",
			},
		]);
	});

	it("finds a read model over a declared source that says nothing of a forgotten subject", () => {
		const rules = describeSystem(bank).findings.map((finding) => finding.rule);

		expect(rules).toContain("projection-without-forget");
		expect(rules).toContain("personal-data-without-retention");
		expect(rules).toContain("personal-data-in-the-clear");

		const answered = describeSystem({
			...bank,
			projections: [
				defineProjection({
					name: "owners",
					on: [on(accountSource, { AccountOpened: () => Effect.void })],
					forget: "nothing to do",
				}),
			],
			retention: {
				name: { after: "6 years", from: "last-event", then: "forget-subject" },
			},
		});

		expect(answered.findings.map((finding) => finding.rule)).toEqual([
			"personal-data-in-the-clear",
		]);

		expect(answered.aggregates[0]?.retention).toEqual([
			{
				category: "name",
				keep: "6 years",
				from: "last-event",
				then: "forget-subject",
			},
		]);
	});

	it("says what a read model reads and which hooks it has", () => {
		expect(describeSystem(bank).projections).toEqual([
			{
				name: "owners",
				version: 1,
				runs: "inline",
				reads: [{ aggregate: "Account", events: ["AccountOpened"] }],
				hooks: {
					forget: "missing",
					restrict: false,
					liftRestriction: false,
					correct: false,
					export: false,
					reset: false,
				},
			},
		]);
	});

	it("describes a process manager from its reactions", () => {
		const description = describeSystem({
			...bank,
			processes: [
				{
					name: "welcome",
					reactions: [
						() => ({ aggregateType: "Account", eventTypes: ["AccountOpened"] }),
					],
					issues: ["Deposit"],
				},
			],
		});

		expect(description.processes).toEqual([
			{
				name: "welcome",
				reads: [{ aggregate: "Account", events: ["AccountOpened"] }],
				issues: ["Deposit"],
			},
		]);
	});

	it("survives JSON and decodes again", () => {
		const description = describeSystem(bank);
		const text = JSON.stringify(description);

		expect(decodeDescription(JSON.parse(text))).toEqual(description);
	});

	it("refuses a value of another version", () => {
		expect(() =>
			decodeDescription({ ...describeSystem(bank), version: 2 }),
		).toThrow();
	});

	it("flattens nested fields, arrays and optional keys", () => {
		const Order = Schema.TaggedStruct("OrderPlaced", {
			id: Schema.String,
			note: Schema.optionalKey(Schema.String),
			status: Schema.Literals(["new", "paid"]),
			address: Schema.Struct({
				city: personal(Schema.String, { category: "address", erased: "" }),
			}),
			lines: Schema.Array(
				Schema.Struct({ sku: Schema.String, quantity: Schema.Number }),
			),
			tags: Schema.Array(Schema.String),
		});

		const description = describeSystem({
			name: "orders",
			sources: [
				{
					aggregateType: "Order",
					events: Schema.toCodecJson(Order),
					schemaVersion: 2,
					upcasters: { OrderPlaced: { 1: (payload) => payload } },
					subject: "id",
				},
			],
		});

		const [placed] = description.aggregates[0]?.events ?? [];

		expect(placed?.upcastsFrom).toEqual([1]);

		expect(
			placed?.fields.map((field) => [field.path, field.type, field.optional]),
		).toEqual([
			["id", "string", false],
			["note", "string", true],
			["status", '"new" | "paid"', false],
			["address.city", "string", false],
			["lines[].sku", "string", false],
			["lines[].quantity", "number", false],
			["tags", "string[]", false],
		]);

		expect(placed?.fields[3]?.personal?.category).toBe("address");
	});
});

describe("decisions", () => {
	it("collects what specs state, by phase", () => {
		const evidence = specEvidence("Account", accountModel);

		const account = specify(accountModel, "acc-1", {
			observe: evidence.observe,
		});

		const opened = {
			_tag: "AccountOpened",
			id: "acc-1",
			owner: "Ana",
		} as const;

		account
			.given([])
			.when({ _tag: "OpenAccount", id: "acc-1", owner: "Ana" })
			.thenEmits([opened]);

		account
			.given([opened])
			.when({ _tag: "Withdraw", id: "acc-1", amount: 5n })
			.thenFails({ _tag: "InsufficientFunds", balance: 0n });

		account
			.given([opened])
			.when({ _tag: "Withdraw", id: "acc-1", amount: 7n })
			.thenFails({ _tag: "InsufficientFunds", balance: 0n });

		expect(evidence.decisions()).toEqual([
			{
				aggregate: "Account",
				command: "OpenAccount",
				phase: "new",
				evidence: "spec",
				count: 1,
				outcome: { kind: "events", events: ["AccountOpened"], phase: "open" },
			},
			{
				aggregate: "Account",
				command: "Withdraw",
				phase: "open",
				after: "AccountOpened",
				evidence: "spec",
				count: 2,
				outcome: { kind: "refused", error: "InsufficientFunds" },
			},
		]);

		const description = describeSystem({
			...bank,
			decisions: evidence.decisions(),
		});

		expect(description.decisions).toHaveLength(2);
		expect(description.aggregates[0]?.phases).toEqual([
			"new",
			"open",
			"closed",
		]);
	});

	it("explores decide from the initial state over sample commands", () => {
		const decisions = exploreDecisions("Account", accountModel, {
			id: "acc-1",
			commands: [
				{ _tag: "OpenAccount", id: "acc-1", owner: "Ana" },
				{ _tag: "Deposit", id: "acc-1", amount: 10n },
				{ _tag: "CloseAccount", id: "acc-1" },
			],
		});

		const rows = decisions.map((decision) => [
			decision.phase,
			decision.command,
			decision.outcome.kind === "events"
				? decision.outcome.events.join("+")
				: decision.outcome.error,
		]);

		expect(rows).toContainEqual(["new", "OpenAccount", "AccountOpened"]);
		expect(rows).toContainEqual(["new", "Deposit", "AccountNotOpen"]);
		expect(rows).toContainEqual(["open", "OpenAccount", "AccountAlreadyOpen"]);
		expect(rows).toContainEqual(["open", "CloseAccount", "AccountClosed"]);
		expect(
			decisions.every((decision) => decision.evidence === "explored"),
		).toBe(true);
	});
});
