import {
	type AggregateModel,
	type WorkflowRegistry,
	decideWorkflow,
	defineProjection,
	on,
} from "@lemol/framework/core";
import {
	type PgRepository,
	makePgRepository,
} from "@lemol/framework/eventstore-pg";
import { Context, Effect, Layer, Result, Schema } from "effect";
import { SqlClient } from "effect/sql/SqlClient";

/** A small bank: enough behaviour to need rollbacks, cascades and read models. */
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

export const AccountCommand = Schema.Union([
	OpenAccount,
	Deposit,
	Withdraw,
	Transfer,
]);
export type AccountCommand = Schema.Schema.Type<typeof AccountCommand>;

export const AccountOpened = Schema.TaggedStruct("AccountOpened", {
	id: Schema.String,
	owner: Schema.String,
});
export const Deposited = Schema.TaggedStruct("Deposited", {
	id: Schema.String,
	amount: Schema.BigInt,
});
export const Withdrawn = Schema.TaggedStruct("Withdrawn", {
	id: Schema.String,
	amount: Schema.BigInt,
});

export const AccountEvent = Schema.Union([AccountOpened, Deposited, Withdrawn]);
export type AccountEvent = Schema.Schema.Type<typeof AccountEvent>;

export const AccountEventCodec: Schema.Codec<AccountEvent, Schema.Json> =
	Schema.toCodecJson(AccountEvent);

export interface Account {
	readonly id: string;
	readonly open: boolean;
	readonly balance: bigint;
}

export type AccountError =
	| { readonly _tag: "AccountAlreadyOpen" }
	| { readonly _tag: "AccountNotOpen"; readonly id: string }
	| { readonly _tag: "InsufficientFunds"; readonly balance: bigint };

export const evolveAccount = (state: Account, event: AccountEvent): Account => {
	switch (event._tag) {
		case "AccountOpened":
			return { ...state, open: true };
		case "Deposited":
			return { ...state, balance: state.balance + event.amount };
		case "Withdrawn":
			return { ...state, balance: state.balance - event.amount };
	}
};

export const decideAccount = (
	state: Account,
	command: AccountCommand,
): Result.Result<ReadonlyArray<AccountEvent>, AccountError> => {
	if (command._tag === "OpenAccount") {
		return state.open
			? Result.fail({ _tag: "AccountAlreadyOpen" })
			: Result.succeed([
					{ _tag: "AccountOpened", id: command.id, owner: command.owner },
				]);
	}

	if (!state.open) return Result.fail({ _tag: "AccountNotOpen", id: state.id });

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

export const accountSource = {
	aggregateType: "Account",
	events: AccountEventCodec,
	schemaVersion: 1,
} as const;

export type AccountRepository = PgRepository<string, Account, AccountEvent>;

export const AccountRepository =
	Context.Service<AccountRepository>("AccountRepository");

export const AccountRepositoryLive = Layer.effect(
	AccountRepository,
	makePgRepository<string, Account, AccountEvent>({
		...accountSource,
		evolve: evolveAccount,
		initial: (id) => ({ id, open: false, balance: 0n }),
	}),
);

export const accountModel: AggregateModel<
	string,
	Account,
	AccountEvent,
	AccountError,
	AccountCommand,
	AccountRepository
> = {
	commands: AccountCommand,
	events: AccountEventCodec,
	evolve: evolveAccount,
	decide: decideAccount,
	repositoryService: AccountRepository,
};

export const accountWorkflows: WorkflowRegistry<
	AccountCommand,
	AccountError,
	AccountRepository
> = {
	OpenAccount: decideWorkflow(accountModel, OpenAccount, (c) => c.id),
	Deposit: decideWorkflow(accountModel, Deposit, (c) => c.id),
	Withdraw: decideWorkflow(accountModel, Withdraw, (c) => c.id),
	// Two aggregates in one dispatch: the withdrawal cascades into the deposit.
	Transfer: {
		model: { ...accountModel, commands: Transfer },
		runner: Effect.fnUntraced(function* (command) {
			const repository = yield* Effect.service(AccountRepository);
			const aggregate = yield* repository.load(command.from);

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
					{ _tag: "Deposit", id: command.to, amount: command.amount } as const,
				],
			};
		}),
	},
};

/** The balances model's table, under `table`. */
export const balancesTableSql = (
	table: string,
) => `CREATE TABLE IF NOT EXISTS ${table} (
  id TEXT PRIMARY KEY,
  owner TEXT NOT NULL,
  balance BIGINT NOT NULL CHECK (balance >= 0),
  events INTEGER NOT NULL DEFAULT 1
)`;

export const BALANCES_TABLE_SQL = balancesTableSql("account_balances");

/**
 * A version of the balances model that writes to `table`: the shape is the
 * same, which is what lets two versions be compared row for row.
 */
export const balancesProjectionOf = (table: string, version?: number) =>
	defineProjection({
		name: "account_balances",
		version,
		on: [
			on(accountSource, {
				AccountOpened: (event) =>
					Effect.flatMap(
						Effect.service(SqlClient),
						(sql) =>
							sql`INSERT INTO ${sql(table)} (id, owner, balance) VALUES (${event.id}, ${event.owner}, 0)`,
					),
				Deposited: (event) =>
					Effect.flatMap(
						Effect.service(SqlClient),
						(sql) =>
							sql`UPDATE ${sql(table)} SET balance = balance + ${event.amount}, events = events + 1 WHERE id = ${event.id}`,
					),
				Withdrawn: (event) =>
					Effect.flatMap(
						Effect.service(SqlClient),
						(sql) =>
							sql`UPDATE ${sql(table)} SET balance = balance - ${event.amount}, events = events + 1 WHERE id = ${event.id}`,
					),
			}),
		],
		forget: (subject) =>
			Effect.flatMap(
				Effect.service(SqlClient),
				(sql) => sql`DELETE FROM ${sql(table)} WHERE id = ${subject}`,
			),
		reset: Effect.flatMap(
			Effect.service(SqlClient),
			(sql) => sql`TRUNCATE ${sql(table)}`,
		),
	});

/** A read model of balances; the same definition runs inline or behind a checkpoint. */
export const balancesProjection = balancesProjectionOf("account_balances");

export interface BalanceRow {
	readonly id: string;
	readonly owner: string;
	readonly balance: bigint;
	readonly events: number;
}

export const readBalances = (
	ids: ReadonlyArray<string>,
	table = "account_balances",
) =>
	Effect.flatMap(
		Effect.service(SqlClient),
		(sql) =>
			sql<BalanceRow>`SELECT id, owner, balance, events FROM ${sql(table)} WHERE ${sql.in("id", ids)} ORDER BY id`,
	);

/** Every row of a balances table, in order. */
export const readAllBalances = (table: string) =>
	Effect.flatMap(
		Effect.service(SqlClient),
		(sql) =>
			sql<BalanceRow>`SELECT id, owner, balance, events FROM ${sql(table)} ORDER BY id`,
	);
