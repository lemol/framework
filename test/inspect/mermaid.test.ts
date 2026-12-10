import { describe, expect, it } from "bun:test";
import type { AnyRepository } from "@lemol/framework/core";
import {
	type SystemDefinition,
	describeSystem,
	exploreDecisions,
	nodeIds,
	toEventModel,
	toMermaid,
	toSequence,
} from "@lemol/framework/inspect";
import { Context } from "effect";
import {
	type Account,
	type AccountEvent,
	accountRepositoryConfig,
	accountSource,
	accountWorkflows,
	decideAccount,
} from "../../examples/bank/domain";
import { describeBank } from "../../examples/bank/inspect";

const Repository = Context.Service<
	AnyRepository<string, Account, AccountEvent>
>("test/inspect/mermaid/Repository");

const model = {
	...accountRepositoryConfig,
	decide: decideAccount,
	phase: (state: Account) =>
		state.closed ? "closed" : state.open ? "open" : "new",
	phases: ["new", "open", "closed"],
};

const bank: SystemDefinition = {
	name: "bank",
	sources: [accountSource],
	workflows: accountWorkflows(Repository),
	models: { Account: model },
	processes: [
		{
			name: "welcome",
			reactions: [{ aggregateType: "Account", eventTypes: ["AccountOpened"] }],
			issues: ["Deposit"],
		},
	],
};

const explored = exploreDecisions("Account", model, {
	id: "a",
	commands: [
		{ _tag: "OpenAccount", id: "a", owner: "Ana" },
		{ _tag: "Deposit", id: "a", amount: 10n },
		{ _tag: "CloseAccount", id: "a" },
	],
});

describe("toMermaid", () => {
	it("draws a command to its aggregate when nothing was seen of it", () => {
		const text = toMermaid(describeSystem(bank));

		expect(text.startsWith("flowchart LR")).toBe(true);
		expect(text).toContain('c_OpenAccount(["OpenAccount"])');
		expect(text).toContain("c_OpenAccount --> a_Account");
		expect(text).not.toContain("c_OpenAccount -- ");
	});

	it("draws a command to an event only with the evidence it was seen in", () => {
		const text = toMermaid(describeSystem({ ...bank, decisions: explored }));

		expect(text).toContain(
			'c_OpenAccount -- "explored" --> e_Account_AccountOpened',
		);

		// Withdraw was never tried: its edge stays the declared one.
		expect(text).toContain("c_Withdraw --> a_Account");
	});

	it("marks the events that hold personal data, and a process's loop", () => {
		const text = toMermaid(describeSystem(bank));

		expect(text).toContain(
			'e_Account_AccountOpened["AccountOpened<br><i>name</i>"]',
		);
		expect(text).toContain("class e_Account_AccountOpened personal");
		expect(text).toContain("e_Account_AccountOpened --> m_welcome");
		expect(text).toContain("m_welcome -. issues .-> c_Deposit");
	});

	it("draws an aggregate's phases from its decisions", () => {
		const text = toMermaid(describeSystem({ ...bank, decisions: explored }), {
			view: "aggregate",
			aggregate: "Account",
		});

		expect(text.split("\n")).toEqual([
			"stateDiagram-v2",
			'  state "new" as s_new',
			'  state "open" as s_open',
			'  state "closed" as s_closed',
			"  [*] --> s_new",
			"  s_new --> s_open: OpenAccount / AccountOpened (explored)",
			"  s_open --> s_open: Deposit / Deposited (explored)",
			"  s_open --> s_closed: CloseAccount / AccountClosed (explored)",
		]);
	});

	it("draws each of the framework's lifecycles", () => {
		const description = describeSystem(bank);

		for (const lifecycle of description.lifecycles) {
			const text = toMermaid(description, {
				view: "lifecycle",
				lifecycle: lifecycle.id,
			});

			expect(text.startsWith("stateDiagram-v2")).toBe(true);

			for (const transition of lifecycle.transitions) {
				expect(text).toContain(
					`${nodeIds.phase(transition.from)} --> ${nodeIds.phase(transition.to)}: ${transition.operation}`,
				);
			}
		}

		expect(() =>
			toMermaid(description, { view: "lifecycle", lifecycle: "nope" }),
		).toThrow(RangeError);
	});

	it("draws each declared field to its protection and its retention", () => {
		const text = toMermaid(describeSystem(bank), { view: "privacy" });

		expect(text).toContain("AccountOpened.owner<br><i>name</i>");
		expect(text).toContain('{{"stored in the clear"}}');
		expect(text).toContain('(["kept with no rule"])');
	});
});

describe("toEventModel", () => {
	it("states every relation and gives each aggregate's events a lane", () => {
		const text = toEventModel(describeSystem({ ...bank, decisions: explored }));
		const lines = text.split("\n");

		expect(lines[0]).toBe("eventmodeling");
		expect(lines).toContain("rf 01 cmd OpenAccount");
		expect(lines).toContain("rf 02 evt Account.AccountOpened ->> 01");

		// The process reads the event and issues the command.
		const welcome = lines.find((line) => line.includes("pcr welcome"));
		const frame = welcome?.split(" ")[1];

		expect(welcome).toBe(`rf ${frame} pcr welcome ->> 02`);
		expect(lines).toContain(`rf 03 cmd Deposit ->> ${frame}`);

		// Every frame is a reset frame: nothing is left to be inferred.
		expect(lines.slice(2).every((line) => line.startsWith("rf "))).toBe(true);
	});
});

describe("toSequence", () => {
	const event = (
		position: number,
		aggregateId: string,
		type: string,
		causationId: string,
	) => ({
		kind: "event" as const,
		position,
		id: `e${position}`,
		aggregateType: "Account",
		aggregateId,
		version: position,
		type,
		schemaVersion: 1,
		at: "2026-01-01T09:00:00.000Z",
		payload: {},
		correlationId: "c1",
		causationId,
		actor: null,
		context: {},
	});

	it("draws a cascade from the stream that started it, and a refusal on the caller", () => {
		const text = toSequence(
			{
				version: 1,
				system: "bank",
				recordedAt: "2026-01-01T09:00:01.000Z",
				values: "masked",
				entries: [
					event(4, "ana", "Withdrawn", "Transfer"),
					event(5, "rui", "Deposited", "Deposit"),
					event(6, "rui", "Welcomed", "e5"),
					{
						kind: "dispatch",
						id: "d1",
						at: "2026-01-01T09:00:00.500Z",
						command: "Withdraw",
						correlationId: "c1",
						outcome: { status: "refused", error: "InsufficientFunds" },
					},
				],
			},
			"c1",
		);

		expect(text.split("\n")).toEqual([
			"sequenceDiagram",
			"  participant caller as Caller",
			"  participant s1 as Account/ana",
			"  participant s2 as Account/rui",
			"  caller->>s1: Transfer",
			"  Note over s1: Withdrawn v4 #35;4",
			"  s1->>s2: Deposit",
			"  Note over s2: Deposited v5 #35;5",
			"  s2->>s2: after Deposited",
			"  Note over s2: Welcomed v6 #35;6",
			"  Note over caller: Withdraw refused, InsufficientFunds",
		]);
	});
});

describe("the README", () => {
	it("shows the bank's model as the code now describes it", async () => {
		const readme = await Bun.file(
			new URL("../../README.md", import.meta.url),
		).text();

		const shown =
			/<!-- bank-model:start -->\n```mermaid\n([\s\S]*?)\n```\n<!-- bank-model:end -->/.exec(
				readme,
			)?.[1];

		// Stale: print `toMermaid(describeBank({ name: "bank" }))` and paste it
		// between the markers.
		expect(shown).toBe(toMermaid(describeBank({ name: "bank" })));
	});
});
