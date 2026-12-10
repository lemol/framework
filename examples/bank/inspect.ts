/**
 * The bank as the inspector sees it: where an account stands, and what the
 * rules decide from there.
 */
import type { AnyRepository } from "@lemol/framework/core";
import {
	type DescribedProjection,
	type Decision,
	type SystemDescription,
	describeSystem,
	exploreDecisions,
} from "@lemol/framework/inspect";
import { Context } from "effect";
import {
	type Account,
	type AccountEvent,
	AccountSnapshot,
	accountRepositoryConfig,
	accountSource,
	accountWorkflows,
	decideAccount,
} from "./domain";

/** An account's phase: the rules ask nothing else of its state. */
export const accountPhase = (state: Account): string =>
	state.closed
		? "closed"
		: !state.open
			? "new"
			: state.balance === 0n
				? "open, empty"
				: "open, funded";

export const accountModel = {
	...accountRepositoryConfig,
	decide: decideAccount,
	phase: accountPhase,
	phases: ["new", "open, empty", "open, funded", "closed"],
	// The snapshot's codec: what a recording may hold of a folded state.
	state: AccountSnapshot,
};

const Described = Context.Service<AnyRepository<string, Account, AccountEvent>>(
	"examples/bank/inspect/Repository",
);

/** What the rules decide from every phase a few commands reach. */
export const exploredAccount = (): ReadonlyArray<Decision> =>
	exploreDecisions("Account", accountModel, {
		id: "a",
		commands: [
			{ _tag: "OpenAccount", id: "a", owner: "A" },
			{ _tag: "Deposit", id: "a", amount: 10n },
			{ _tag: "Withdraw", id: "a", amount: 10n },
			{ _tag: "Withdraw", id: "a", amount: 500n },
			{ _tag: "CloseAccount", id: "a" },
		],
	});

/** The bank's description, with whatever read models and evidence a setup adds. */
export const describeBank = (options: {
	readonly name: string;
	readonly projections?: ReadonlyArray<DescribedProjection> | undefined;
	readonly decisions?: ReadonlyArray<Decision> | undefined;
	/** What a setup stores beside the accounts. */
	readonly sources?:
		| Parameters<typeof describeSystem>[0]["sources"]
		| undefined;
}): SystemDescription =>
	describeSystem({
		name: options.name,
		sources: [
			{ ...accountSource, snapshots: { codec: AccountSnapshot } },
			...(options.sources ?? []),
		],
		workflows: accountWorkflows(Described),
		models: { Account: accountModel },
		projections: options.projections,
		decisions: [...exploredAccount(), ...(options.decisions ?? [])],
	});
