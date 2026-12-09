import type { EventQuery } from "@lemol/framework/core";
import type { SqlClient } from "effect/sql/SqlClient";
import type { Fragment } from "effect/sql/Statement";
import type { EventPosition, PgStoredEvent } from "./position";

/** An event as a query reads it: with its tags, sorted. */
export interface PgTaggedEvent extends PgStoredEvent {
	readonly tags: ReadonlyArray<string>;
}

/**
 * Where a query read up to. Without a snapshot it is a place in the log, and
 * an event lies after it if it lies later in the log.
 *
 * A query's own result carries the snapshot it read under, as text. Then an
 * event lies after it if it also was not visible to that read: it was not
 * committed yet. A transaction that took its id before the read and commits
 * after it files its events earlier in the log than some the read saw, so the
 * place alone would step over them; the snapshot does not, nor does it count
 * an event the read already saw.
 */
export interface QueryPosition extends EventPosition {
	readonly snapshot?: string | undefined;
}

export interface PgQueryResult {
	readonly events: ReadonlyArray<PgTaggedEvent>;
	/** Past everything the read saw, and only that: see `QueryPosition`. */
	readonly position: QueryPosition;
}

export interface TaggedTables {
	readonly events: string;
	readonly tags: string;
}

/**
 * A statement selecting the `global_seq` of every event after `after` that
 * the query matches, possibly more than once. An item with tags starts from
 * the tags table, by its first tag and the position; an item with types
 * alone has no index to start from and scans the log from `after`.
 */
export const matchingSequences = (
	sql: SqlClient,
	tables: TaggedTables,
	query: EventQuery,
	after: QueryPosition,
): Fragment => {
	const events = sql(tables.events);
	const tags = sql(tables.tags);
	const transactionId = after.transactionId.toString();

	// Everything a snapshot did not see was written by a transaction at or past
	// its xmin, which bounds the scan from below.
	const afterClauses = (alias: string): Fragment[] => {
		const name = sql.literal(alias);

		const clauses: Fragment[] = [
			sql`(${name}.transaction_id, ${name}.global_seq) > (${transactionId}::text::xid8, ${after.globalSeq}::bigint)`,
		];

		if (after.snapshot !== undefined) {
			clauses.push(
				sql`${name}.transaction_id >= pg_snapshot_xmin(${after.snapshot}::text::pg_snapshot)`,
				sql`NOT pg_visible_in_snapshot(${name}.transaction_id, ${after.snapshot}::text::pg_snapshot)`,
			);
		}

		return clauses;
	};

	const branches = query.items.map((item) => {
		const types = item.types ?? [];
		const [first, ...rest] = [...new Set(item.tags ?? [])];

		if (first === undefined) {
			const clauses = afterClauses("e0");

			if (types.length > 0) clauses.push(sql.in("e0.event_type", types));

			return sql`SELECT e0.global_seq FROM ${events} AS e0 WHERE ${sql.and(clauses)}`;
		}

		const clauses: Fragment[] = [
			sql`t0.tag = ${first}`,
			...afterClauses("t0"),
			...rest.map(
				(tag) =>
					sql`EXISTS (SELECT 1 FROM ${tags} AS t1 WHERE t1.global_seq = t0.global_seq AND t1.tag = ${tag})`,
			),
		];

		if (types.length > 0) {
			clauses.push(
				sql`EXISTS (SELECT 1 FROM ${events} AS e0 WHERE e0.global_seq = t0.global_seq AND ${sql.in("e0.event_type", types)})`,
			);
		}

		return sql`SELECT t0.global_seq FROM ${tags} AS t0 WHERE ${sql.and(clauses)}`;
	});

	const [head, ...tail] = branches;

	if (head === undefined) {
		return sql`SELECT NULL::bigint AS global_seq WHERE false`;
	}

	return tail.reduce(
		(union, branch) => sql`${union} UNION ALL ${branch}`,
		head,
	);
};
