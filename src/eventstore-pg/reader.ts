import type { DataError } from "@lemol/framework/core";
import { Effect } from "effect";
import { SqlClient } from "effect/sql/SqlClient";
import type { Fragment } from "effect/sql/Statement";
import { toDataError } from "./errors";
import {
	type EventPosition,
	type PgStoredEvent,
	horizonPosition,
	maxPosition,
	positionOf,
} from "./position";
import {
	EVENT_COLUMNS,
	type EventRow,
	decodeRows,
	toPgStoredEvent,
} from "./rows";
import { DEFAULT_EVENTS_TABLE } from "./schema";

/** One slice of the log's aggregates, so several consumers can share a load. */
export interface EventPartition {
	readonly count: number;
	readonly index: number;
}

export interface EventFilter {
	readonly aggregateTypes?: ReadonlyArray<string> | undefined;
	readonly eventTypes?: ReadonlyArray<string> | undefined;
	/**
	 * Every event of one aggregate falls in the same partition, so per-aggregate
	 * order survives. The hash is MD5 rather than Postgres's own `hashtext`,
	 * whose output may change between major versions and would silently move
	 * aggregates between partitions with different checkpoints.
	 */
	readonly partition?: EventPartition | undefined;
}

export interface ReadOptions {
	readonly limit?: number | undefined;
	readonly filter?: EventFilter | undefined;
}

export interface EventBatch {
	readonly events: ReadonlyArray<PgStoredEvent>;
	/**
	 * Where to resume. When the batch came back short this is the horizon
	 * rather than the last event, so rows the filter rejected are not scanned
	 * again on the next read.
	 */
	readonly next: EventPosition;
	/** Whether the read reached everything that is final so far. */
	readonly caughtUp: boolean;
	/**
	 * Whether nothing was in flight when the read was made. When false, some
	 * transaction was still open and events committed behind it are being held
	 * back: they become readable when it ends, and no notification says so.
	 */
	readonly settled: boolean;
}

export interface PgEventStoreReader {
	/**
	 * Events after `after`, in log order, restricted to those that are final:
	 * written by transactions that had finished before every transaction still
	 * running. An event committed by a fast transaction therefore waits for a
	 * slower, older one — the price of never skipping the slower one's events.
	 */
	readonly readAll: (
		after: EventPosition,
		options?: ReadOptions,
	) => Effect.Effect<EventBatch, DataError>;
	/** One aggregate's raw events, in version order. */
	readonly readStream: (
		aggregateType: string,
		aggregateId: string,
		fromVersion?: number,
	) => Effect.Effect<ReadonlyArray<PgStoredEvent>, DataError>;
	/** The position past everything final right now: where "from now on" starts. */
	readonly horizon: Effect.Effect<EventPosition, DataError>;
	/**
	 * The position a consumer has to reach to have seen everything committed
	 * before this was asked. It lies at or beyond the horizon: the difference is
	 * the transactions still running, whose outcome nobody knows yet.
	 */
	readonly tip: Effect.Effect<EventPosition, DataError>;
}

interface BatchRow extends Partial<EventRow> {
	readonly xmin: string;
	readonly xmax: string;
}

const DEFAULT_LIMIT = 1000;

export const makePgEventStoreReader = Effect.fnUntraced(function* (
	tableName: string = DEFAULT_EVENTS_TABLE,
): Effect.fn.Return<PgEventStoreReader, never, SqlClient> {
	const sql = (yield* SqlClient).withoutTransforms();
	const table = sql(tableName);
	const columns = sql.literal(EVENT_COLUMNS);

	const readAll = Effect.fn("PgEventStoreReader.readAll")(function* (
		after: EventPosition,
		options?: ReadOptions,
	): Effect.fn.Return<EventBatch, DataError> {
		const limit = options?.limit ?? DEFAULT_LIMIT;
		const filter = options?.filter;

		const clauses: Fragment[] = [
			sql`(transaction_id, global_seq) > (${after.transactionId.toString()}::text::xid8, ${after.globalSeq}::bigint)`,
			sql`transaction_id < snap.xmin`,
		];

		if (filter?.aggregateTypes) {
			clauses.push(sql.in("aggregate_type", filter.aggregateTypes));
		}

		if (filter?.eventTypes) {
			clauses.push(sql.in("event_type", filter.eventTypes));
		}

		if (filter?.partition) {
			clauses.push(
				sql`mod(('x' || substr(md5(aggregate_id), 1, 8))::bit(32)::bigint, ${filter.partition.count}::bigint) = ${filter.partition.index}::bigint`,
			);
		}

		// The horizon and the rows have to come from one snapshot, hence one
		// statement: under READ COMMITTED each statement sees a newer one.
		const rows = yield* sql<BatchRow>`
			WITH snap AS (
				SELECT pg_snapshot_xmin(s) AS xmin, pg_snapshot_xmax(s) AS xmax
				FROM pg_current_snapshot() AS s
			)
			SELECT snap.xmin::text AS xmin, snap.xmax::text AS xmax, e.*
			FROM snap
			LEFT JOIN LATERAL (
				SELECT ${columns} FROM ${table} AS ev
				WHERE ${sql.and(clauses)}
				ORDER BY ev.transaction_id ASC, ev.global_seq ASC
				LIMIT ${limit}
			) e ON true
		`.pipe(Effect.mapError(toDataError("Failed to read the event log")));

		const events = yield* decodeRows(
			rows.filter((row): row is BatchRow & EventRow => row.event_id != null),
			toPgStoredEvent,
			"Failed to read the event log",
		);

		const last = events.at(-1);
		const caughtUp = events.length < limit;
		const xmin = BigInt(rows[0]?.xmin ?? "0");

		return {
			events,
			caughtUp,
			settled: (rows[0]?.xmax ?? "0") === (rows[0]?.xmin ?? "0"),
			next: caughtUp
				? maxPosition(after, horizonPosition(xmin))
				: last
					? positionOf(last)
					: after,
		};
	});

	const readStream = Effect.fn("PgEventStoreReader.readStream")(function* (
		aggregateType: string,
		aggregateId: string,
		fromVersion = 0,
	): Effect.fn.Return<ReadonlyArray<PgStoredEvent>, DataError> {
		const rows = yield* sql<EventRow>`
			SELECT ${columns} FROM ${table}
			WHERE aggregate_type = ${aggregateType}
				AND aggregate_id = ${aggregateId}
				AND version > ${fromVersion}
			ORDER BY version ASC
		`.pipe(
			Effect.mapError(
				toDataError(`Failed to read events for aggregate ${aggregateId}`),
			),
		);

		return yield* decodeRows(
			rows,
			toPgStoredEvent,
			`Failed to read events for aggregate ${aggregateId}`,
		);
	});

	const horizon = sql<{ readonly xmin: string }>`
		SELECT pg_snapshot_xmin(pg_current_snapshot())::text AS xmin
	`.pipe(
		Effect.mapError(toDataError("Failed to read the log horizon")),
		Effect.map((rows) => horizonPosition(BigInt(rows[0]?.xmin ?? "0"))),
	);

	const tip = sql<{ readonly xmax: string }>`
		SELECT pg_snapshot_xmax(pg_current_snapshot())::text AS xmax
	`.pipe(
		Effect.mapError(toDataError("Failed to read the log tip")),
		Effect.map((rows) => horizonPosition(BigInt(rows[0]?.xmax ?? "0"))),
	);

	return { readAll, readStream, horizon, tip };
});
