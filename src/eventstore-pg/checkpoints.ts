import type { DataError } from "@lemol/framework/core";
import { Effect } from "effect";
import { SqlClient } from "effect/sql/SqlClient";
import { toDataError } from "./errors";
import { type EventPosition, startPosition } from "./position";
import { DEFAULT_CHECKPOINTS_TABLE } from "./schema";

export interface PgCheckpoints {
	/** The saved position, or the start of the log when there is none. */
	readonly read: (name: string) => Effect.Effect<EventPosition, DataError>;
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
	 * and returns its position, or `undefined` when another session holds it.
	 * That lock is the whole ownership protocol between competing consumers:
	 * the database releases it when the holder commits, fails or dies.
	 */
	readonly claim: (
		name: string,
	) => Effect.Effect<EventPosition | undefined, DataError>;
	/** Like `claim`, but queues behind the current holder instead of yielding. */
	readonly claimWaiting: (
		name: string,
	) => Effect.Effect<EventPosition | undefined, DataError>;
	readonly remove: (name: string) => Effect.Effect<void, DataError>;
}

interface CheckpointRow {
	readonly transaction_text: string;
	readonly global_seq: number | bigint | string;
}

const toPosition = (row: CheckpointRow): EventPosition => ({
	transactionId: BigInt(row.transaction_text),
	globalSeq: Number(row.global_seq),
});

export const makePgCheckpoints = Effect.fnUntraced(function* (
	tableName: string = DEFAULT_CHECKPOINTS_TABLE,
): Effect.fn.Return<PgCheckpoints, never, SqlClient> {
	const sql = (yield* SqlClient).withoutTransforms();
	const table = sql(tableName);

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
		claim: (name) => select(name, "FOR UPDATE SKIP LOCKED"),
		claimWaiting: (name) => select(name, "FOR UPDATE"),
		write: (name, position) =>
			sql`
				INSERT INTO ${table} (name, transaction_id, global_seq, updated_at)
				VALUES (${name}, ${position.transactionId.toString()}::text::xid8, ${position.globalSeq}, now())
				ON CONFLICT (name) DO UPDATE
				SET transaction_id = excluded.transaction_id,
					global_seq = excluded.global_seq,
					updated_at = excluded.updated_at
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
		remove: (name) =>
			sql`DELETE FROM ${table} WHERE name = ${name}`.pipe(
				Effect.mapError(toDataError(`Failed to remove checkpoint ${name}`)),
				Effect.asVoid,
			),
	};
});
