import {
	type DataError,
	storageError,
	toSafeInteger,
} from "@lemol/framework/core";
import { Effect, type Schema } from "effect";
import type { PgStoredEvent } from "./position";

/**
 * The columns every read selects. `transaction_id` and the JSON columns are
 * read as text: a driver need not know `xid8`, and parsing JSON here keeps the
 * result independent of whether a driver decodes `jsonb` itself.
 *
 * The text goes out under a name of its own. `ORDER BY transaction_id` picks
 * an output column of that name before the table's, and as text 1000 sorts
 * before 999: a reader ordered that way skips events.
 */
export const EVENT_COLUMNS =
	"global_seq, transaction_id::text AS transaction_text, event_id::text AS event_id, aggregate_type, aggregate_id, version, event_type, schema_version, payload::text AS payload, metadata::text AS metadata, occurred_at, recorded_at";

export interface EventRow {
	readonly global_seq: number | bigint | string;
	readonly transaction_text: string;
	readonly event_id: string;
	readonly aggregate_type: string;
	readonly aggregate_id: string;
	readonly version: number | bigint | string;
	readonly event_type: string;
	readonly schema_version: number | bigint | string;
	readonly payload: string;
	readonly metadata: string;
	readonly occurred_at: Date | string;
	readonly recorded_at: Date | string;
}

export const toPgStoredEvent = (row: EventRow): PgStoredEvent => ({
	globalSeq: toSafeInteger(row.global_seq, "global_seq"),
	transactionId: BigInt(row.transaction_text),
	eventId: row.event_id,
	aggregateType: row.aggregate_type,
	aggregateId: row.aggregate_id,
	version: toSafeInteger(row.version, "version"),
	eventType: row.event_type,
	schemaVersion: toSafeInteger(row.schema_version, "schema_version"),
	payload: JSON.parse(row.payload) as Schema.Json,
	metadata: JSON.parse(row.metadata) as Schema.Json,
	occurredAt: new Date(row.occurred_at),
	recordedAt: new Date(row.recorded_at),
});

/** A row that does not parse is a storage fault, not a defect. */
export const decodeRows = <Row, A>(
	rows: ReadonlyArray<Row>,
	decode: (row: Row) => A,
	message: string,
): Effect.Effect<ReadonlyArray<A>, DataError> =>
	Effect.try({
		try: () => rows.map(decode),
		catch: (error) => storageError(message, error),
	});
