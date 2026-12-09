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
 * Every `global_seq` after `after` (and at or below `upTo`, when given) that
 * the query matches, possibly more than once: an event two items take is
 * listed twice. Callers read through it with `IN`, which takes each once.
 *
 * An item with a tag starts from the tags table, through its `(tag,
 * global_seq)` index, and joins the one event row; an item with types alone
 * scans the log from `after`, the way a condition never may.
 */
export function matchingGlobalSeqsSql(
	tables: SqliteTaggedTables,
	query: EventQuery,
	after: number,
	upTo?: number | undefined,
): SqliteTaggedStatement {
	const params: Array<unknown> = [];

	const branches = query.items.map((item) => {
		const types = [...new Set(item.types ?? [])];
		const distinct = [...new Set(item.tags ?? [])];

		if (distinct.length === 0) {
			const clauses: Array<string> = ["e.global_seq > ?"];

			params.push(after);

			if (upTo !== undefined) {
				clauses.push("e.global_seq <= ?");

				params.push(upTo);
			}

			if (types.length > 0) {
				clauses.push(`e.event_type IN (${types.map(() => "?").join(", ")})`);

				params.push(...types);
			}

			return `SELECT e.global_seq AS global_seq FROM ${tables.events} AS e WHERE ${clauses.join(" AND ")}`;
		}

		const [first, ...rest] = distinct as [string, ...Array<string>];
		const clauses: Array<string> = ["t.tag = ?", "t.global_seq > ?"];

		params.push(first, after);

		if (upTo !== undefined) {
			clauses.push("t.global_seq <= ?");

			params.push(upTo);
		}

		if (types.length > 0) {
			clauses.push(`e.event_type IN (${types.map(() => "?").join(", ")})`);

			params.push(...types);
		}

		// One flat count over the remaining tags: a left-deep chain of one
		// `AND EXISTS (...)` per tag nests the expression past SQLite's
		// depth limit on a long conjunction. `(global_seq, tag)` is the
		// primary key, so the count is exact.
		if (rest.length > 0) {
			clauses.push(
				`(SELECT COUNT(*) FROM ${tables.tags} AS t2 WHERE t2.global_seq = t.global_seq AND t2.tag IN (${rest.map(() => "?").join(", ")})) = ${rest.length}`,
			);

			params.push(...rest);
		}

		return `SELECT t.global_seq AS global_seq FROM ${tables.tags} AS t JOIN ${tables.events} AS e ON e.global_seq = t.global_seq WHERE ${clauses.join(" AND ")}`;
	});

	if (branches.length === 0) {
		return { sql: "SELECT NULL AS global_seq WHERE 0", params: [] };
	}

	return { sql: branches.join(" UNION ALL "), params };
}

/** Whether any event after `after` (and at or below `upTo`) matches the query. */
export function taggedConditionSql(
	tables: SqliteTaggedTables,
	query: EventQuery,
	after: number,
	upTo?: number | undefined,
): SqliteTaggedStatement {
	const matching = matchingGlobalSeqsSql(tables, query, after, upTo);

	return {
		sql: `SELECT EXISTS (${matching.sql}) AS found`,
		params: matching.params,
	};
}
