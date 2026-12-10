import {
	type DataError,
	type EventQuery,
	Metrics,
	SpanAttributes,
	Spans,
	correctedStream,
	forgottenStream,
	setSeconds,
} from "@lemol/framework/core";
import { Clock, Duration, Effect } from "effect";
import { SqlClient } from "effect/sql/SqlClient";
import type { Fragment } from "effect/sql/Statement";
import { toDataError } from "./errors";
import {
	type EventPosition,
	type PgStoredEvent,
	horizonPosition,
	maxPosition,
	positionOf,
	startPosition,
} from "./position";
import {
	type PgQueryResult,
	type PgTaggedEvent,
	type QueryPosition,
	matchingSequences,
} from "./query";
import {
	EVENT_COLUMNS,
	type EventRow,
	decodeRows,
	toPgStoredEvent,
} from "./rows";
import { DEFAULT_EVENTS_TABLE, tagsTableName } from "./schema";

/** One slice of the log's aggregates, so several consumers can share a load. */
export interface EventPartition {
	readonly count: number;
	readonly index: number;
}

export interface EventFilter {
	readonly aggregateTypes?: ReadonlyArray<string> | undefined;
	readonly eventTypes?: ReadonlyArray<string> | undefined;
	/**
	 * Replay archived events too, instead of skipping them. Applies to
	 * `readAll` and to everything read through it: subscriptions, `lag`,
	 * `backlog` and projectors. `load` and `readStream` always read them.
	 */
	readonly includeArchived?: boolean | undefined;
	/**
	 * Every event of one aggregate falls in the same partition, so per-aggregate
	 * order survives. The hash is MD5 rather than Postgres's own `hashtext`,
	 * whose output may change between major versions and would silently move
	 * aggregates between partitions with different checkpoints.
	 *
	 * A `SubjectForgotten` marker falls in the partition of its subject's id,
	 * like any event, unless `markersInEveryPartition` asks otherwise.
	 */
	readonly partition?: EventPartition | undefined;
	/**
	 * With a `partition`, takes every `SubjectForgotten` marker into each
	 * one, whatever its hash: the subject's data may sit in aggregates of
	 * any partition, and each reaches the marker after its own events that
	 * came before it. A projector asks for it; a process manager does not,
	 * so it answers a marker once, in one lane.
	 */
	readonly markersInEveryPartition?: boolean | undefined;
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
	/**
	 * The events after `after` that the query matches, in log order, with their
	 * tags: all of them, unpaged, and every one committed, final or not. Unlike
	 * `readAll` it does not wait for a transaction still open: its position
	 * carries the snapshot it read under instead, so reading again from it, or
	 * appending on a condition after it, counts exactly the events it did not
	 * see. See `QueryPosition`.
	 */
	readonly query: (
		query: EventQuery,
		after?: QueryPosition,
	) => Effect.Effect<PgQueryResult, DataError>;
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
	/**
	 * How far a consumer at `after` is behind `tip`: the age of the first
	 * committed event past it that its filter takes, whether that event is
	 * final yet or still held back by an open transaction.
	 */
	readonly lag: (
		after: EventPosition,
		filter?: EventFilter,
	) => Effect.Effect<Lag, DataError>;
	/**
	 * Measures a consumer's lag and what holds the horizon back from the same
	 * snapshot, so the blocker cannot come from a newer transaction that started
	 * after the consumer's next unhandled event was already free. Sets the
	 * `framework_horizon_age_seconds` gauge to the blocker's age, or to 0.
	 */
	readonly sampleLag: (
		after: EventPosition,
		filter?: EventFilter,
	) => Effect.Effect<LagSample, DataError>;
	/**
	 * How many committed events past `after` the filter takes, final or not:
	 * what a consumer there has yet to handle. It counts them, so it costs a
	 * scan of everything past `after`; it is for looking, not for every batch.
	 */
	readonly backlog: (
		after: EventPosition,
		filter?: EventFilter,
	) => Effect.Effect<number, DataError>;
	/**
	 * What holds the horizon back: the oldest open transaction that has
	 * written, anywhere in the cluster, or nothing when none is open. Every
	 * event committed after it waits, for every consumer of the log, until it
	 * ends. Sets the `framework_horizon_age_seconds` gauge to its age, or to 0.
	 */
	readonly horizonBlocker: Effect.Effect<HorizonBlocker | undefined, DataError>;
}

export interface Lag {
	/** Zero when the consumer has handled everything committed. */
	readonly behind: Duration.Duration;
	/**
	 * Whether the consumer's next unhandled event is final rather than held back
	 * by an open transaction. Always true when nothing is unhandled.
	 */
	readonly settled: boolean;
}

export interface LagSample {
	readonly lag: Lag;
	readonly blocker: HorizonBlocker | undefined;
}

/**
 * An open transaction the log waits for, and what `pg_stat_activity` says of
 * it, as far as the role may see. Without `pg_read_all_stats` the sessions of
 * other roles are hidden: then only the horizon is known, and only once an
 * event has committed behind it.
 */
export interface HorizonBlocker {
	readonly transactionId: bigint;
	/**
	 * How long the transaction has been open, or, when its session cannot be
	 * seen, how long this reader has seen the horizon held at it.
	 */
	readonly age: Duration.Duration;
	readonly pid: number | undefined;
	/** `active`, `idle in transaction` and so on. */
	readonly state: string | undefined;
	readonly application: string | undefined;
	readonly database: string | undefined;
	readonly user: string | undefined;
}

/** `transaction 812 (pid 4242, idle in transaction, application psql, database fw), open for 42s` */
export const describeBlocker = (blocker: HorizonBlocker): string => {
	const known = [
		blocker.pid === undefined ? undefined : `pid ${blocker.pid}`,
		blocker.state,
		blocker.application === undefined
			? undefined
			: `application ${blocker.application}`,
		blocker.database === undefined ? undefined : `database ${blocker.database}`,
		blocker.user === undefined ? undefined : `user ${blocker.user}`,
	].filter((part) => part !== undefined);

	const session =
		known.length === 0
			? " (its session is not visible to this role)"
			: ` (${known.join(", ")})`;

	return `transaction ${blocker.transactionId}${session}, open for ${Duration.format(blocker.age)}`;
};

interface BatchRow extends Partial<EventRow> {
	readonly xmin: string;
	readonly xmax: string;
}

interface QueryRow extends Partial<EventRow> {
	readonly snapshot: string;
	readonly xmin: string;
	readonly tags: string | null;
}

interface LagRow {
	readonly xmin: string;
	readonly first_tx: string | null;
	readonly behind: string | null;
}

interface BlockerRow {
	readonly xmin: string;
	readonly xmax: string;
	readonly xid: string | null;
	readonly pid: number | string | null;
	readonly state: string | null;
	readonly application_name: string | null;
	readonly datname: string | null;
	readonly usename: string | null;
	readonly age: string | null;
}

interface SampleLagRow extends LagRow, BlockerRow {}

const toLag = (row: LagRow | undefined): Lag => {
	const seconds = row?.behind == null ? 0 : Number(row.behind);

	return {
		behind: Duration.millis(Math.max(0, Math.round(seconds * 1000))),
		settled: row?.first_tx == null || BigInt(row.first_tx) < BigInt(row.xmin),
	};
};

const optional = (value: string | null): string | undefined =>
	value === null || value === "" ? undefined : value;

const EPOCH = 1n << 32n;

/**
 * A session's `backend_xid` is 32 bits; the log's ids carry the epoch too.
 * A running transaction lies within half a wraparound of the snapshot's
 * `xmax`, on either side, so the epoch is the one that puts it nearest.
 */
const widenXid = (xid: bigint, near: bigint): bigint => {
	const base = (near / EPOCH) * EPOCH + xid;

	const distance = (id: bigint) => (id > near ? id - near : near - id);

	return [base - EPOCH, base, base + EPOCH]
		.filter((id) => id >= 0n)
		.reduce((best, id) => (distance(id) < distance(best) ? id : best));
};

const SNAPSHOT_CTE = `
	WITH snap AS (
		SELECT pg_snapshot_xmin(s) AS xmin, pg_snapshot_xmax(s) AS xmax
		FROM pg_current_snapshot() AS s
	)`;

const BLOCKER_LATERAL = `
	LEFT JOIN LATERAL (
		SELECT backend_xid::text AS xid, pid, state, application_name,
			datname::text AS datname, usename::text AS usename, xact_start
		FROM pg_stat_activity
		WHERE backend_xid IS NOT NULL AND pid <> pg_backend_pid()
		ORDER BY age(backend_xid) DESC
		LIMIT 1
	) a ON true`;

const DEFAULT_LIMIT = 1000;

export const makePgEventStoreReader = Effect.fnUntraced(function* (
	tableName: string = DEFAULT_EVENTS_TABLE,
): Effect.fn.Return<PgEventStoreReader, never, SqlClient> {
	const sql = (yield* SqlClient).withoutTransforms();
	const table = sql(tableName);
	const columns = sql.literal(EVENT_COLUMNS);

	const snapshot = sql.literal(SNAPSHOT_CTE);
	const blockerLateral = sql.literal(BLOCKER_LATERAL);

	/** Past `after`, taken by the filter, and live unless asked for. */
	const clausesOf = (
		after: EventPosition,
		filter: EventFilter | undefined,
	): Fragment[] => {
		const clauses: Fragment[] = [
			sql`(transaction_id, global_seq) > (${after.transactionId.toString()}::text::xid8, ${after.globalSeq}::bigint)`,
		];

		if (filter?.includeArchived !== true) {
			clauses.push(sql`archived = false`);
		}

		if (filter?.aggregateTypes) {
			clauses.push(sql.in("aggregate_type", filter.aggregateTypes));
		}

		if (filter?.eventTypes) {
			clauses.push(sql.in("event_type", filter.eventTypes));
		}

		if (filter?.partition) {
			const lane = sql`mod(('x' || substr(md5(aggregate_id), 1, 8))::bit(32)::bigint, ${filter.partition.count}::bigint) = ${filter.partition.index}::bigint`;

			clauses.push(
				filter.markersInEveryPartition === true
					? sql`(aggregate_type = ${forgottenStream} OR aggregate_type = ${correctedStream} OR ${lane})`
					: lane,
			);
		}

		return clauses;
	};

	const readAll = Effect.fn(Spans.readAll)(function* (
		after: EventPosition,
		options?: ReadOptions,
	): Effect.fn.Return<EventBatch, DataError> {
		const limit = options?.limit ?? DEFAULT_LIMIT;
		const clauses = clausesOf(after, options?.filter);

		clauses.push(sql`transaction_id < snap.xmin`);

		// The horizon and the rows have to come from one snapshot, hence one
		// statement: under READ COMMITTED each statement sees a newer one.
		const rows = yield* sql<BatchRow>`
			${snapshot}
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

		yield* Effect.annotateCurrentSpan(SpanAttributes.eventCount, events.length);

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

	const tagged = { events: tableName, tags: tagsTableName(tableName) };
	const tags = sql(tagged.tags);

	const query = Effect.fn("EventStoreReader.query")(function* (
		eventQuery: EventQuery,
		after: QueryPosition = startPosition,
	): Effect.fn.Return<PgQueryResult, DataError> {
		const matching = matchingSequences(sql, tagged, eventQuery, after);

		// One statement, so the snapshot is the one the rows were read under.
		const rows = yield* sql<QueryRow>`
			WITH snap AS (SELECT pg_current_snapshot() AS s)
			SELECT snap.s::text AS snapshot, pg_snapshot_xmin(snap.s)::text AS xmin, e.*
			FROM snap
			LEFT JOIN LATERAL (
				SELECT ${columns},
					coalesce((
						SELECT json_agg(tg.tag ORDER BY tg.tag) FROM ${tags} AS tg
						WHERE tg.global_seq = ev.global_seq
					), '[]')::text AS tags
				FROM ${table} AS ev
				WHERE ev.global_seq IN (${matching})
				ORDER BY ev.transaction_id ASC, ev.global_seq ASC
			) e ON true
		`.pipe(Effect.mapError(toDataError("Failed to query the event log")));

		const events = yield* decodeRows(
			rows.filter((row): row is QueryRow & EventRow => row.event_id != null),
			(row): PgTaggedEvent => ({
				...toPgStoredEvent(row),
				tags: JSON.parse(row.tags ?? "[]") as ReadonlyArray<string>,
			}),
			"Failed to query the event log",
		);

		yield* Effect.annotateCurrentSpan(SpanAttributes.eventCount, events.length);

		const row = rows[0];

		if (row === undefined) return { events, position: after };

		// What this read did not see lies past its xmin, so the place can move
		// up to it; `after` still bounds it for a position that had no snapshot.
		return {
			events,
			position: {
				...maxPosition(after, horizonPosition(BigInt(row.xmin))),
				snapshot: row.snapshot,
			},
		};
	});

	const readStream = Effect.fn(Spans.readStream)(function* (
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

	const lag = Effect.fn("EventStoreReader.lag")(function* (
		after: EventPosition,
		filter?: EventFilter,
	): Effect.fn.Return<Lag, DataError> {
		// The first event past `after`, final or not: a plain read sees every
		// committed row, including those the horizon still holds back. It is
		// held back only when that event lies at or past the snapshot's horizon.
		const rows = yield* sql<LagRow>`
			${snapshot}
			SELECT snap.xmin::text AS xmin,
				e.transaction_id::text AS first_tx,
				e.behind
			FROM snap
			LEFT JOIN LATERAL (
				SELECT ev.transaction_id,
					EXTRACT(EPOCH FROM clock_timestamp() - ev.recorded_at)::text AS behind
				FROM ${table} AS ev
				WHERE ${sql.and(clausesOf(after, filter))}
				ORDER BY ev.transaction_id ASC, ev.global_seq ASC
				LIMIT 1
			) e ON true
		`.pipe(Effect.mapError(toDataError("Failed to read a consumer's lag")));

		return toLag(rows[0]);
	});

	const backlog = Effect.fn("EventStoreReader.backlog")(function* (
		after: EventPosition,
		filter?: EventFilter,
	): Effect.fn.Return<number, DataError> {
		const rows = yield* sql<{ readonly backlog: number | string | bigint }>`
			SELECT count(*) AS backlog FROM ${table} AS ev
			WHERE ${sql.and(clausesOf(after, filter))}
		`.pipe(
			Effect.mapError(toDataError("Failed to count a consumer's backlog")),
		);

		return Number(rows[0]?.backlog ?? 0);
	});

	/** When this reader first saw the horizon held by a transaction it cannot see. */
	let heldSince: { readonly xmin: string; readonly at: number } | undefined;

	const decodeBlocker = Effect.fnUntraced(function* (
		row: BlockerRow | undefined,
	): Effect.fn.Return<HorizonBlocker | undefined> {
		const now = yield* Clock.currentTimeMillis;

		const none = Effect.gen(function* () {
			heldSince = undefined;
			yield* setSeconds(Metrics.horizonAge, Duration.zero);

			return undefined;
		});

		if (row === undefined) return yield* none;

		const xmin = BigInt(row.xmin);
		const held = row.xmin !== row.xmax;

		const visible =
			row.xid === null
				? undefined
				: widenXid(BigInt(row.xid), BigInt(row.xmax));

		// Events held behind a transaction older than any session in sight: the
		// one holding them is hidden from this role, and the horizon is all
		// that is known of it.
		if (visible === undefined || (held && visible > xmin)) {
			if (!held) return yield* none;

			if (heldSince?.xmin !== row.xmin) heldSince = { xmin: row.xmin, at: now };

			const age = Duration.millis(now - heldSince.at);

			yield* setSeconds(Metrics.horizonAge, age);

			return {
				transactionId: xmin,
				age,
				pid: undefined,
				state: undefined,
				application: undefined,
				database: undefined,
				user: undefined,
			} satisfies HorizonBlocker;
		}

		heldSince = undefined;

		const age = Duration.millis(
			Math.max(0, Math.round(Number(row.age ?? 0) * 1000)),
		);

		yield* setSeconds(Metrics.horizonAge, age);

		return {
			transactionId: visible,
			age,
			pid: row.pid === null ? undefined : Number(row.pid),
			state: optional(row.state),
			application: optional(row.application_name),
			database: optional(row.datname),
			user: optional(row.usename),
		} satisfies HorizonBlocker;
	});

	const sampleLag = Effect.fn("EventStoreReader.sampleLag")(function* (
		after: EventPosition,
		filter?: EventFilter,
	): Effect.fn.Return<LagSample, DataError> {
		// Lag and blocker come from one snapshot so a transaction that started
		// after the first unhandled event committed cannot be named as its blocker.
		const rows = yield* sql<SampleLagRow>`
			${snapshot}
			SELECT snap.xmin::text AS xmin, snap.xmax::text AS xmax,
				e.transaction_id::text AS first_tx, e.behind,
				a.xid, a.pid, a.state, a.application_name, a.datname, a.usename,
				EXTRACT(EPOCH FROM clock_timestamp() - a.xact_start)::text AS age
			FROM snap
			LEFT JOIN LATERAL (
				SELECT ev.transaction_id,
					EXTRACT(EPOCH FROM clock_timestamp() - ev.recorded_at)::text AS behind
				FROM ${table} AS ev
				WHERE ${sql.and(clausesOf(after, filter))}
				ORDER BY ev.transaction_id ASC, ev.global_seq ASC
				LIMIT 1
			) e ON true
			${blockerLateral}
		`.pipe(Effect.mapError(toDataError("Failed to read a consumer's lag")));

		const row = rows[0];
		const blocker = yield* decodeBlocker(row);

		return { lag: toLag(row), blocker };
	});

	const horizonBlocker = Effect.gen(function* () {
		// A transaction gets an id when it first writes, and the oldest id still
		// running is the horizon. The snapshot cannot be asked for it: until
		// something commits after it, its xmin equals its xmax and the open
		// transaction does not show — though it already holds back whatever
		// commits next. The sessions can, as far as the role sees them.
		const rows = yield* sql<BlockerRow>`
			${snapshot}
			SELECT snap.xmin::text AS xmin, snap.xmax::text AS xmax, a.xid, a.pid,
				a.state, a.application_name, a.datname, a.usename,
				EXTRACT(EPOCH FROM clock_timestamp() - a.xact_start)::text AS age
			FROM snap
			${blockerLateral}
		`.pipe(
			Effect.mapError(toDataError("Failed to read what holds the log back")),
		);

		return yield* decodeBlocker(rows[0]);
	}).pipe(Effect.withSpan("EventStoreReader.horizonBlocker"));

	return {
		readAll,
		query,
		readStream,
		horizon,
		tip,
		lag,
		sampleLag,
		backlog,
		horizonBlocker,
	};
});
