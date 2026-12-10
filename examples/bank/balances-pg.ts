/** A read model of balances for Postgres, written through Effect's SQL client. */
import { defineProjection, on } from "@lemol/framework/core";
import { Effect } from "effect";
import { SqlClient } from "effect/sql/SqlClient";
import { accountSource } from "./domain";

export const BALANCES_TABLE_SQL = `CREATE TABLE IF NOT EXISTS account_balances (
  id TEXT PRIMARY KEY,
  owner TEXT NOT NULL,
  balance BIGINT NOT NULL,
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
					Effect.flatMap(
						Effect.service(SqlClient),
						(sql) =>
							sql`INSERT INTO account_balances (id, owner, balance) VALUES (${event.id}, ${event.owner}, 0)`,
					),
				Deposited: (event) =>
					Effect.flatMap(
						Effect.service(SqlClient),
						(sql) =>
							sql`UPDATE account_balances SET balance = balance + ${event.amount}, movements = movements + 1 WHERE id = ${event.id}`,
					),
				Withdrawn: (event) =>
					Effect.flatMap(
						Effect.service(SqlClient),
						(sql) =>
							sql`UPDATE account_balances SET balance = balance - ${event.amount}, movements = movements + 1 WHERE id = ${event.id}`,
					),
			}),
		],
		// The row names the owner: it goes at the account's `SubjectForgotten`.
		forget: (subject) =>
			Effect.flatMap(
				Effect.service(SqlClient),
				(sql) => sql`DELETE FROM account_balances WHERE id = ${subject}`,
			),
		// What `rebuild` runs before replaying the log.
		reset: Effect.flatMap(
			Effect.service(SqlClient),
			(sql) => sql`TRUNCATE account_balances`,
		),
	});

export const balances = balancesOver(accountSource);

export interface BalanceRow {
	readonly id: string;
	readonly owner: string;
	readonly balance: bigint;
	readonly movements: number;
}

export const readBalances = Effect.flatMap(
	Effect.service(SqlClient),
	(sql) =>
		sql<BalanceRow>`SELECT id, owner, balance, movements FROM account_balances ORDER BY id`,
);

export const formatBalances = (rows: ReadonlyArray<BalanceRow>) =>
	rows.map((row) => `${row.owner} (${row.id}): ${row.balance}`).join(", ");
