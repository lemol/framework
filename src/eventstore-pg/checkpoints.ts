import type { DataError } from "@lemol/framework/core";
import { Effect } from "effect";
import { SqlClient } from "effect/sql/SqlClient";
import { toDataError } from "./errors";
import { type EventPosition, startPosition } from "./position";
import type { EventFilter } from "./reader";
import { decodeRows } from "./rows";
import { DEFAULT_CHECKPOINTS_TABLE } from "./schema";

/** A checkpoint's row, as every instance sees it. */
export interface CheckpointState {
	readonly name: string;
	readonly position: EventPosition;
	/** Whether consumers are to leave it alone until it is resumed. */
	readonly paused: boolean;
	/**
	 * Whether a consumer last found its subscription's gate shut: something
	 * else feeds what it would, such as a projection version gone live inline.
	 * Cleared when the checkpoint moves again.
	 */
	readonly closed: boolean;
	/** Batches that failed since a consumer last got through. */
	readonly failures: number;
	/** What the last of those failures said. */
	readonly lastError: string | undefined;
	/** When the position was last written. */
	readonly updatedAt: Date;
	/**
	 * Which events its subscription takes, as the subscription last said:
	 * `undefined` for every event, or when none has said since 0.3.0.
	 */
	readonly filter: EventFilter | undefined;
}

export interface PgCheckpoints {
	/** The saved position, or the start of the log when there is none. */
	readonly read: (name: string) => Effect.Effect<EventPosition, DataError>;
	/** The whole row, or `undefined` when there is none. */
	readonly inspect: (
		name: string,
	) => Effect.Effect<CheckpointState | undefined, DataError>;
	/** Every row in the table, by name. */
	readonly list: Effect.Effect<ReadonlyArray<CheckpointState>, DataError>;
	/** Moves the checkpoint, which also clears its failures and its `closed`. */
	readonly write: (
		name: string,
		position: EventPosition,
	) => Effect.Effect<void, DataError>;
	/** Creates the row at `start` unless one exists; never moves an existing one. */
	readonly ensure: (
		name: string,
		start?: EventPosition,
	) => Effect.Effect<void, DataError>;
	/**
	 * Takes the checkpoint's row lock for the rest of the current transaction
	 * and returns its position, or `undefined` when another session holds it
	 * or it is paused. That lock is the whole ownership protocol between
	 * competing consumers: the database releases it when the holder commits,
	 * fails or dies.
	 */
	readonly claim: (
		name: string,
	) => Effect.Effect<EventPosition | undefined, DataError>;
	/**
	 * Like `claim`, but queues behind the current holder instead of yielding,
	 * and takes a paused checkpoint too.
	 */
	readonly claimWaiting: (
		name: string,
	) => Effect.Effect<EventPosition | undefined, DataError>;
	/**
	 * Pauses or resumes the checkpoint; resolves to false when there is none,
	 * which it never creates. It takes the row lock, so it waits for a batch in
	 * flight: once a pause returns, no consumer handles anything more.
	 */
	readonly setPaused: (
		name: string,
		paused: boolean,
	) => Effect.Effect<boolean, DataError>;
	/** Notes that the subscription's gate is shut; writes only the first time. */
	readonly markClosed: (name: string) => Effect.Effect<void, DataError>;
	/**
	 * Keeps which events the checkpoint's subscription takes, so that others
	 * can tell how far behind it is. Writes, and waits for the row's lock, only
	 * when that has changed.
	 */
	readonly recordFilter: (
		name: string,
		filter: EventFilter | undefined,
	) => Effect.Effect<void, DataError>;
	/** Counts one more failure, and keeps what it said. */
	readonly recordFailure: (
		name: string,
		error: string,
	) => Effect.Effect<void, DataError>;
	/**
	 * Forgets the failures once a consumer gets through without moving the
	 * checkpoint, as when nothing is left to handle. Writes only if there are
	 * any.
	 */
	readonly clearFailures: (name: string) => Effect.Effect<void, DataError>;
	readonly remove: (name: string) => Effect.Effect<void, DataError>;
}

interface CheckpointRow {
	readonly transaction_text: string;
	readonly global_seq: number | bigint | string;
}

interface StateRow extends CheckpointRow {
	readonly name: string;
	readonly paused: boolean;
	readonly closed: boolean;
	readonly failures: number | string;
	readonly last_error: string | null;
	readonly updated_at: Date | string;
	readonly filter: string | null;
}

const toPosition = (row: CheckpointRow): EventPosition => ({
	transactionId: BigInt(row.transaction_text),
	globalSeq: Number(row.global_seq),
});

const toState = (row: StateRow): CheckpointState => ({
	name: row.name,
	position: toPosition(row),
	paused: row.paused,
	closed: row.closed,
	failures: Number(row.failures),
	lastError: row.last_error ?? undefined,
	updatedAt: new Date(row.updated_at),
	filter:
		row.filter === null ? undefined : (JSON.parse(row.filter) as EventFilter),
});

/** Only what narrows: `null` for a filter that takes everything. */
const filterJson = (filter: EventFilter | undefined): string | null => {
	const narrowing = {
		aggregateTypes: filter?.aggregateTypes,
		eventTypes: filter?.eventTypes,
		partition: filter?.partition,
		includeArchived: filter?.includeArchived === true ? true : undefined,
		markersInEveryPartition:
			filter?.partition !== undefined && filter.markersInEveryPartition === true
				? true
				: undefined,
	};

	return Object.values(narrowing).some((value) => value !== undefined)
		? JSON.stringify(narrowing)
		: null;
};

/** Long enough to tell what went wrong, short enough for every row to carry. */
const MAX_ERROR_LENGTH = 4000;

export const makePgCheckpoints = Effect.fnUntraced(function* (
	tableName: string = DEFAULT_CHECKPOINTS_TABLE,
): Effect.fn.Return<PgCheckpoints, never, SqlClient> {
	const sql = (yield* SqlClient).withoutTransforms();
	const table = sql(tableName);

	const stateColumns = sql.literal(
		"name, transaction_id::text AS transaction_text, global_seq, paused, closed, failures, last_error, updated_at, filter::text AS filter",
	);

	const select = (name: string, lock: string) =>
		sql<CheckpointRow>`
			SELECT transaction_id::text AS transaction_text, global_seq
			FROM ${table} WHERE name = ${name} ${sql.literal(lock)}
		`.pipe(
			Effect.mapError(toDataError(`Failed to read checkpoint ${name}`)),
			Effect.map((rows) => (rows[0] ? toPosition(rows[0]) : undefined)),
		);

	return {
		read: (name) =>
			Effect.map(select(name, ""), (position) => position ?? startPosition),
		inspect: (name) =>
			sql<StateRow>`SELECT ${stateColumns} FROM ${table} WHERE name = ${name}`.pipe(
				Effect.mapError(toDataError(`Failed to read checkpoint ${name}`)),
				Effect.flatMap((rows) =>
					decodeRows(rows, toState, `Failed to read checkpoint ${name}`),
				),
				Effect.map((states) => states[0]),
			),
		list: sql<StateRow>`SELECT ${stateColumns} FROM ${table} ORDER BY name`.pipe(
			Effect.mapError(toDataError("Failed to list the checkpoints")),
			Effect.flatMap((rows) =>
				decodeRows(rows, toState, "Failed to list the checkpoints"),
			),
		),
		claim: (name) => select(name, "AND NOT paused FOR UPDATE SKIP LOCKED"),
		claimWaiting: (name) => select(name, "FOR UPDATE"),
		write: (name, position) =>
			sql`
				INSERT INTO ${table} (name, transaction_id, global_seq, updated_at)
				VALUES (${name}, ${position.transactionId.toString()}::text::xid8, ${position.globalSeq}, now())
				ON CONFLICT (name) DO UPDATE
				SET transaction_id = excluded.transaction_id,
					global_seq = excluded.global_seq,
					updated_at = excluded.updated_at,
					failures = 0,
					last_error = NULL,
					closed = false
			`.pipe(
				Effect.mapError(toDataError(`Failed to write checkpoint ${name}`)),
				Effect.asVoid,
			),
		ensure: (name, start = startPosition) =>
			sql`
				INSERT INTO ${table} (name, transaction_id, global_seq, updated_at)
				VALUES (${name}, ${start.transactionId.toString()}::text::xid8, ${start.globalSeq}, now())
				ON CONFLICT (name) DO NOTHING
			`.pipe(
				Effect.mapError(toDataError(`Failed to create checkpoint ${name}`)),
				Effect.asVoid,
			),
		setPaused: (name, paused) =>
			sql<{ readonly name: string }>`
				UPDATE ${table} SET paused = ${paused} WHERE name = ${name} RETURNING name
			`.pipe(
				Effect.mapError(
					toDataError(
						`Failed to ${paused ? "pause" : "resume"} checkpoint ${name}`,
					),
				),
				Effect.map((rows) => rows.length > 0),
			),
		markClosed: (name) =>
			sql`UPDATE ${table} SET closed = true WHERE name = ${name} AND NOT closed`.pipe(
				Effect.mapError(
					toDataError(`Failed to mark checkpoint ${name} closed`),
				),
				Effect.asVoid,
			),
		recordFilter: (name, filter) => {
			const json = filterJson(filter);

			return sql`
				UPDATE ${table} SET filter = ${json}::text::jsonb
				WHERE name = ${name} AND filter IS DISTINCT FROM ${json}::text::jsonb
			`.pipe(
				Effect.mapError(
					toDataError(`Failed to record the filter of checkpoint ${name}`),
				),
				Effect.asVoid,
			);
		},
		recordFailure: (name, error) =>
			sql`
				UPDATE ${table}
				SET failures = failures + 1, last_error = ${error.slice(0, MAX_ERROR_LENGTH)}
				WHERE name = ${name}
			`.pipe(
				Effect.mapError(
					toDataError(`Failed to record a failure of checkpoint ${name}`),
				),
				Effect.asVoid,
			),
		clearFailures: (name) =>
			sql`
				UPDATE ${table} SET failures = 0, last_error = NULL
				WHERE name = ${name} AND failures > 0
			`.pipe(
				Effect.mapError(
					toDataError(`Failed to clear the failures of checkpoint ${name}`),
				),
				Effect.asVoid,
			),
		remove: (name) =>
			sql`DELETE FROM ${table} WHERE name = ${name}`.pipe(
				Effect.mapError(toDataError(`Failed to remove checkpoint ${name}`)),
				Effect.asVoid,
			),
	};
});
