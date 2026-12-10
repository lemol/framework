/**
 * A small bank, and nothing about where it is stored. Every example imports
 * this file unchanged: SQLite, Postgres and D1 differ only in their wiring.
 */
import {
	type AggregateModel,
	type AnyRepository,
	type WorkflowRegistry,
	checkPolicy,
	definePolicy,
	decideWorkflow,
	personal,
} from "@lemol/framework/core";
import { type Context, Effect, Result, Schema } from "effect";

// Commands: what someone asks for.
export const OpenAccount = Schema.TaggedStruct("OpenAccount", {
	id: Schema.String,
	owner: Schema.String,
});
export const Deposit = Schema.TaggedStruct("Deposit", {
	id: Schema.String,
	amount: Schema.BigInt,
});
export const Withdraw = Schema.TaggedStruct("Withdraw", {
	id: Schema.String,
	amount: Schema.BigInt,
});
export const Transfer = Schema.TaggedStruct("Transfer", {
	from: Schema.String,
	to: Schema.String,
	amount: Schema.BigInt,
});

export const CloseAccount = Schema.TaggedStruct("CloseAccount", {
	id: Schema.String,
});

export const AccountCommand = Schema.Union([
	OpenAccount,
	Deposit,
	Withdraw,
	Transfer,
	CloseAccount,
]);
export type AccountCommand = Schema.Schema.Type<typeof AccountCommand>;

// Events: what happened. These are what is stored.
export const AccountOpened = Schema.TaggedStruct("AccountOpened", {
	id: Schema.String,
	owner: personal(Schema.String, { category: "name", erased: "" }),
});
export const Deposited = Schema.TaggedStruct("Deposited", {
	id: Schema.String,
	amount: Schema.BigInt,
});
export const Withdrawn = Schema.TaggedStruct("Withdrawn", {
	id: Schema.String,
	amount: Schema.BigInt,
});

/** The account's goodbye: what a consumer hears before it is archived or gone. */
export const AccountClosed = Schema.TaggedStruct("AccountClosed", {
	id: Schema.String,
});

export const AccountEvent = Schema.Union([
	AccountOpened,
	Deposited,
	Withdrawn,
	AccountClosed,
]);
export type AccountEvent = Schema.Schema.Type<typeof AccountEvent>;

export const AccountEventCodec: Schema.Codec<AccountEvent, Schema.Json> =
	Schema.toCodecJson(AccountEvent);

// State: what the events add up to.
export interface Account {
	readonly id: string;
	readonly open: boolean;
	readonly closed: boolean;
	readonly balance: bigint;
}

export const AccountSnapshot: Schema.Codec<Account, Schema.Json> =
	Schema.toCodecJson(
		Schema.Struct({
			id: Schema.String,
			open: Schema.Boolean,
			closed: Schema.Boolean,
			balance: Schema.BigInt,
		}),
	);

export const initialAccount = (id: string): Account => ({
	id,
	open: false,
	closed: false,
	balance: 0n,
});

export const evolveAccount = (state: Account, event: AccountEvent): Account => {
	switch (event._tag) {
		case "AccountOpened":
			return { ...state, open: true };
		case "Deposited":
			return { ...state, balance: state.balance + event.amount };
		case "Withdrawn":
			return { ...state, balance: state.balance - event.amount };
		case "AccountClosed":
			return { ...state, open: false, closed: true };
	}
};

// Rules: a decision is a pure function of the state and the command.
export type AccountError =
	| { readonly _tag: "AccountAlreadyOpen" }
	| { readonly _tag: "AccountAlreadyClosed"; readonly id: string }
	| { readonly _tag: "AccountNotEmpty"; readonly balance: bigint }
	| { readonly _tag: "AccountNotOpen"; readonly id: string }
	| { readonly _tag: "InsufficientFunds"; readonly balance: bigint };

export const decideAccount = (
	state: Account,
	command: AccountCommand,
): Result.Result<ReadonlyArray<AccountEvent>, AccountError> => {
	if (command._tag === "OpenAccount") {
		if (state.closed) {
			return Result.fail({ _tag: "AccountAlreadyClosed", id: state.id });
		}

		return state.open
			? Result.fail({ _tag: "AccountAlreadyOpen" })
			: Result.succeed([
					{ _tag: "AccountOpened", id: command.id, owner: command.owner },
				]);
	}

	if (!state.open) return Result.fail({ _tag: "AccountNotOpen", id: state.id });

	if (command._tag === "CloseAccount") {
		return state.balance === 0n
			? Result.succeed([{ _tag: "AccountClosed", id: state.id }])
			: Result.fail({ _tag: "AccountNotEmpty", balance: state.balance });
	}

	if (command._tag === "Deposit") {
		return Result.succeed([
			{ _tag: "Deposited", id: state.id, amount: command.amount },
		]);
	}

	return state.balance < command.amount
		? Result.fail({ _tag: "InsufficientFunds", balance: state.balance })
		: Result.succeed([
				{ _tag: "Withdrawn", id: state.id, amount: command.amount },
			]);
};

/** How to read these events back out of any log. */
export const accountSource = {
	aggregateType: "Account",
	events: AccountEventCodec,
	schemaVersion: 1,
	// Whose a declared field is, unless the field says otherwise.
	subject: "id",
} as const;

// This shared, unprotected teaching model deliberately asks for no protection.
const bankPolicy = definePolicy({
	categories: { name: { protection: "none" } },
});

Effect.runSync(checkPolicy(bankPolicy, { sources: [accountSource] }));

/** What a repository needs to know, whichever store it is on. */
export const accountRepositoryConfig = {
	...accountSource,
	evolve: evolveAccount,
	initial: initialAccount,
} as const;

/**
 * The workflows a command bus runs, for whichever repository the store gives:
 * a synchronous one on SQLite, an Effect one on Postgres and D1.
 */
export const accountWorkflows = <
	Repo extends AnyRepository<string, Account, AccountEvent>,
>(
	repositoryService: Context.Service<Repo, Repo>,
): WorkflowRegistry<AccountCommand, AccountError, Repo> => {
	const model: AggregateModel<
		string,
		Account,
		AccountEvent,
		AccountError,
		AccountCommand,
		Repo
	> = {
		commands: AccountCommand,
		events: AccountEventCodec,
		evolve: evolveAccount,
		decide: decideAccount,
		repositoryService,
	};

	return {
		OpenAccount: decideWorkflow(model, OpenAccount, (command) => command.id),
		Deposit: decideWorkflow(model, Deposit, (command) => command.id),
		Withdraw: decideWorkflow(model, Withdraw, (command) => command.id),
		CloseAccount: decideWorkflow(model, CloseAccount, (command) => command.id),
		// Two aggregates in one dispatch: the withdrawal cascades into the
		// deposit, and both commit together or not at all.
		Transfer: {
			model: { ...model, commands: Transfer },
			runner: Effect.fnUntraced(function* (command) {
				const repository = yield* Effect.service(repositoryService);
				const loaded = repository.load(command.from);

				const aggregate = yield* Result.isResult(loaded)
					? Effect.fromResult(loaded)
					: loaded;

				const events = yield* Effect.fromResult(
					decideAccount(aggregate.state, {
						_tag: "Withdraw",
						id: command.from,
						amount: command.amount,
					}),
				);

				return {
					aggregate,
					events,
					nextCommands: [
						{
							_tag: "Deposit",
							id: command.to,
							amount: command.amount,
						} as const,
					],
				};
			}),
		},
	};
};

/** Shared by the examples' output. */
export const say = (line: string) => Effect.sync(() => console.log(line));
