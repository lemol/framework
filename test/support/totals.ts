import { defineProjection, on } from "@lemol/framework/core";
import { execute } from "@lemol/framework/utils-sqlite";
import { CounterEventCodec } from "./counter";

const counterSource = {
	aggregateType: "Counter",
	events: CounterEventCodec,
	schemaVersion: 1,
} as const;

/** Version 1, live and read, and later versions, the same shape in tables of their own. */
export const LIVE = "totals";
export const NEXT = "totals_v2";
export const THIRD = "totals_v3";

/** A version of the counters' totals that writes to `table`. */
export const totalsOf = (table: string, version?: number) =>
	defineProjection({
		name: "totals",
		version,
		on: [
			on(counterSource, {
				Counted: (event) =>
					execute(
						`INSERT INTO ${table} (id, total, events) VALUES (?, ?, 1) ON CONFLICT (id) DO UPDATE SET total = total + excluded.total, events = events + 1`,
						event.id,
						Number(event.amount),
					),
			}),
		],
		reset: execute(`DELETE FROM ${table}`),
	});

export const live = totalsOf(LIVE);
export const next = totalsOf(NEXT, 2);
export const third = totalsOf(THIRD, 3);

export const totalsTablesSql = [LIVE, NEXT, THIRD].map(
	(table) =>
		`CREATE TABLE IF NOT EXISTS ${table} (id TEXT PRIMARY KEY, total INTEGER NOT NULL, events INTEGER NOT NULL)`,
);

export interface TotalRow {
	readonly id: string;
	readonly total: number;
	readonly events: number;
}

export const toTotalRow = (row: {
	readonly id: string;
	readonly total: unknown;
	readonly events: unknown;
}): TotalRow => ({
	id: row.id,
	total: Number(row.total),
	events: Number(row.events),
});
