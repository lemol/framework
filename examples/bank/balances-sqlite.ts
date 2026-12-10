/**
 * A read model of balances for SQLite and D1.
 *
 * Its handlers only write, and never need what is already there, so the same
 * definition runs inside a SQLite transaction and in a D1 batch.
 */
import { defineProjection, on } from "@lemol/framework/core";
import { execute } from "@lemol/framework/utils-sqlite";
import { accountSource } from "./domain";

export const BALANCES_TABLE_SQL = `CREATE TABLE IF NOT EXISTS account_balances (
  id TEXT PRIMARY KEY,
  owner TEXT NOT NULL,
  balance INTEGER NOT NULL,
  movements INTEGER NOT NULL DEFAULT 0
)`;

/**
 * The balances, over the bank's events as `source` reads them: the bank's
 * own `accountSource`, or one that seals the holder's name, whose handlers
 * then read it opened.
 */
export const balancesOver = <const S extends typeof accountSource>(source: S) =>
	defineProjection({
		name: "account_balances",
		on: [
			on(source, {
				AccountOpened: (event) =>
					execute(
						"INSERT INTO account_balances (id, owner, balance) VALUES (?, ?, 0)",
						event.id,
						event.owner,
					),
				Deposited: (event) =>
					execute(
						"UPDATE account_balances SET balance = balance + ?, movements = movements + 1 WHERE id = ?",
						event.amount,
						event.id,
					),
				Withdrawn: (event) =>
					execute(
						"UPDATE account_balances SET balance = balance - ?, movements = movements + 1 WHERE id = ?",
						event.amount,
						event.id,
					),
			}),
		],
		// The row names the owner: it goes at the account's `SubjectForgotten`.
		forget: (subject) =>
			execute("DELETE FROM account_balances WHERE id = ?", subject),
		// What `rebuild` runs before replaying the log.
		reset: execute("DELETE FROM account_balances"),
	});

export const balances = balancesOver(accountSource);

export interface BalanceRow {
	readonly id: string;
	readonly owner: string;
	readonly balance: number | bigint;
	readonly movements: number | bigint;
}

export const formatBalances = (rows: ReadonlyArray<BalanceRow>) =>
	rows.map((row) => `${row.owner} (${row.id}): ${row.balance}`).join(", ");
