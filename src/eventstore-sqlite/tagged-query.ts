import type { EventQuery } from "@lemol/framework/core";

/** The two tables a tagged log reads: the events, and one row per event tag. */
export interface SqliteTaggedTables {
	readonly events: string;
	readonly tags: string;
}

/** A statement with its parameters separate, for either SQLite database. */
export interface SqliteTaggedStatement {
	readonly sql: string;
	readonly params: ReadonlyArray<unknown>;
}

/**
 * Every `global_seq` after `after` that the query matches, possibly more than
 * once: an event two items take is listed twice. Callers read through it
 * with `IN`, which takes each once.
 */
export function matchingGlobalSeqsSql(
	tables: SqliteTaggedTables,
	query: EventQuery,
	after: number,
): SqliteTaggedStatement {
	const params: Array<unknown> = [];

	const branches = query.items.map((item) => {
		const clauses: Array<string> = ["e.global_seq > ?"];

		params.push(after);

		const types = item.types ?? [];

		if (types.length > 0) {
			clauses.push(`e.event_type IN (${types.map(() => "?").join(", ")})`);
			params.push(...types);
		}

		for (const tag of item.tags ?? []) {
			clauses.push(
				`EXISTS (SELECT 1 FROM ${tables.tags} AS t WHERE t.global_seq = e.global_seq AND t.tag = ?)`,
			);
			params.push(tag);
		}

		return `SELECT e.global_seq AS global_seq FROM ${tables.events} AS e WHERE ${clauses.join(" AND ")}`;
	});

	if (branches.length === 0) {
		return { sql: "SELECT NULL AS global_seq WHERE 0", params: [] };
	}

	return { sql: branches.join(" UNION ALL "), params };
}

/** Whether any event after `after` matches the query. */
export function taggedConditionSql(
	tables: SqliteTaggedTables,
	query: EventQuery,
	after: number,
): SqliteTaggedStatement {
	const matching = matchingGlobalSeqsSql(tables, query, after);

	return {
		sql: `SELECT EXISTS (${matching.sql}) AS found`,
		params: matching.params,
	};
}
