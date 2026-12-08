import type { StoredEvent } from "@lemol/framework/core";

/**
 * A place in the log. Events are ordered by the transaction that wrote them
 * and then by sequence, so a cursor needs both: see `makePgEventsTableSql`.
 */
export interface EventPosition {
	readonly transactionId: bigint;
	readonly globalSeq: number;
}

/** Before the first event. */
export const startPosition: EventPosition = { transactionId: 0n, globalSeq: 0 };

/** The largest sequence a position can carry: "everything in this transaction". */
export const MAX_GLOBAL_SEQ = Number.MAX_SAFE_INTEGER;

export interface PgStoredEvent extends StoredEvent {
	readonly transactionId: bigint;
	readonly recordedAt: Date;
}

export const positionOf = (event: PgStoredEvent): EventPosition => ({
	transactionId: event.transactionId,
	globalSeq: event.globalSeq,
});

export function comparePositions(a: EventPosition, b: EventPosition): number {
	if (a.transactionId !== b.transactionId) {
		return a.transactionId < b.transactionId ? -1 : 1;
	}

	return a.globalSeq - b.globalSeq;
}

export const maxPosition = (
	a: EventPosition,
	b: EventPosition,
): EventPosition => (comparePositions(a, b) >= 0 ? a : b);

/**
 * The position that covers every event a snapshot with this `xmin` can see as
 * final: all transactions below `xmin` have finished, so nothing will ever be
 * added at or before it.
 */
export const horizonPosition = (xmin: bigint): EventPosition => ({
	transactionId: xmin > 0n ? xmin - 1n : 0n,
	globalSeq: xmin > 0n ? MAX_GLOBAL_SEQ : 0,
});
