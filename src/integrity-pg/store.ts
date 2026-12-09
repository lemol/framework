import {
	type DataError,
	storageError,
	toSafeInteger,
} from "@lemol/framework/core";
import {
	type EventPosition,
	quoteIdentifier,
	toDataError,
	tombstonesTableName,
} from "@lemol/framework/eventstore-pg";
import type {
	EventHashInput,
	RecordedRewrite,
	Seal,
	SealEntry,
	SealPosition,
	SealSignature,
	SealedRewriteEntry,
	SealedTombstoneEntry,
} from "@lemol/framework/integrity";
import { Effect, type Schema } from "effect";
import type { SqlClient } from "effect/sql/SqlClient";
import {
	eventHashesTableName,
	sealEntriesTableName,
	sealsTableName,
} from "./schema";

export const toSealPosition = (position: EventPosition): SealPosition => ({
	globalSeq: position.globalSeq,
	transactionId: position.transactionId.toString(),
});

export const toEventPosition = (position: SealPosition): EventPosition => ({
	transactionId: BigInt(position.transactionId ?? "0"),
	globalSeq: position.globalSeq,
});

export const startSealPosition: SealPosition = {
	globalSeq: 0,
	transactionId: "0",
};

/** An event as stored, with its place in the log. */
export interface PositionedEvent extends EventHashInput {
	readonly position: SealPosition;
}

/** A row of the sealer's hashes table. */
export interface StoredEventHash {
	readonly position: SealPosition;
	readonly eventId: string;
	readonly aggregateType: string;
	readonly aggregateId: string;
	readonly envelopeHash: string;
	readonly payloadHash: string;
	readonly eventHash: string;
	readonly sealSeq: number;
}

interface EventRow {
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
}

interface HashRow {
	readonly global_seq: number | bigint | string;
	readonly transaction_text: string;
	readonly event_id: string;
	readonly aggregate_type: string;
	readonly aggregate_id: string;
	readonly envelope_hash: string;
	readonly payload_hash: string;
	readonly event_hash: string;
	readonly seal_seq: number | string;
}

interface SealRow {
	readonly seal_seq: number | string;
	readonly previous_hash: string;
	readonly seal_hash: string;
	readonly event_count: number | string;
	readonly transaction_text: string;
	readonly global_seq: number | bigint | string;
	readonly sealed_at: string;
	readonly signature: string | null;
}

interface EntryRow {
	readonly seal_seq: number | string;
	readonly entry: string;
}

interface TombstoneRow {
	readonly aggregate_type: string;
	readonly aggregate_id: string;
	readonly tombstoned_at: string;
}

interface RewriteRow {
	readonly event_id: string;
	readonly rewritten_at: string;
	readonly reason: string;
	readonly actor: string;
	readonly payload_hash_before: string;
	readonly payload_hash_after: string;
}

/**
 * The columns an event is hashed over, `xid8` and JSON read as text so no
 * driver has to decode them.
 */
const EVENT_COLUMNS =
	"ev.global_seq, ev.transaction_id::text AS transaction_text, ev.event_id::text AS event_id, ev.aggregate_type, ev.aggregate_id, ev.version, ev.event_type, ev.schema_version, ev.payload::text AS payload, ev.metadata::text AS metadata, ev.occurred_at";

/** An instant as ISO-8601 UTC to the millisecond, the way `Date` holds one. */
const isoText = (column: string): string =>
	`to_char(${column} AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.MS"Z"')`;

const toEvent = (row: EventRow): PositionedEvent => ({
	position: {
		globalSeq: toSafeInteger(row.global_seq, "global_seq"),
		transactionId: row.transaction_text,
	},
	eventId: row.event_id,
	aggregateType: row.aggregate_type,
	aggregateId: row.aggregate_id,
	version: toSafeInteger(row.version, "version"),
	eventType: row.event_type,
	schemaVersion: toSafeInteger(row.schema_version, "schema_version"),
	payload: JSON.parse(row.payload) as Schema.Json,
	metadata: JSON.parse(row.metadata) as Schema.Json,
	occurredAt: new Date(row.occurred_at),
});

const toHash = (row: HashRow): StoredEventHash => ({
	position: {
		globalSeq: toSafeInteger(row.global_seq, "global_seq"),
		transactionId: row.transaction_text,
	},
	eventId: row.event_id,
	aggregateType: row.aggregate_type,
	aggregateId: row.aggregate_id,
	envelopeHash: row.envelope_hash,
	payloadHash: row.payload_hash,
	eventHash: row.event_hash,
	sealSeq: Number(row.seal_seq),
});

const toSeal = (row: SealRow): Seal => ({
	sealSeq: Number(row.seal_seq),
	previousHash: row.previous_hash,
	sealHash: row.seal_hash,
	eventCount: Number(row.event_count),
	position: {
		globalSeq: toSafeInteger(row.global_seq, "global_seq"),
		transactionId: row.transaction_text,
	},
	sealedAt: new Date(row.sealed_at),
	...(row.signature === null
		? {}
		: { signature: JSON.parse(row.signature) as SealSignature }),
});

const toRewrite = (row: RewriteRow): RecordedRewrite => ({
	eventId: row.event_id,
	rewrittenAt: new Date(row.rewritten_at),
	reason: row.reason,
	actor: row.actor,
	payloadHashBefore: row.payload_hash_before,
	payloadHashAfter: row.payload_hash_after,
});

export const tombstoneEntryOf = (row: TombstoneRow): SealedTombstoneEntry => ({
	kind: "tombstone",
	aggregateType: row.aggregate_type,
	aggregateId: row.aggregate_id,
	tombstonedAt: row.tombstoned_at,
});

export const rewriteEntryOf = (
	rewrite: RecordedRewrite,
): SealedRewriteEntry => ({
	kind: "rewrite",
	eventId: rewrite.eventId,
	rewrittenAt: rewrite.rewrittenAt.toISOString(),
	payloadHashBefore: rewrite.payloadHashBefore,
	payloadHashAfter: rewrite.payloadHashAfter,
	reason: rewrite.reason,
	actor: rewrite.actor,
});

export const rewriteOfEntry = (entry: SealedRewriteEntry): RecordedRewrite => ({
	eventId: entry.eventId,
	rewrittenAt: new Date(entry.rewrittenAt),
	reason: entry.reason,
	actor: entry.actor,
	payloadHashBefore: entry.payloadHashBefore,
	payloadHashAfter: entry.payloadHashAfter,
});

/** A position as the row-comparison operands of a statement. */
const positionSql = (sql: SqlClient, position: SealPosition) =>
	sql`(${position.transactionId ?? "0"}::text::xid8, ${position.globalSeq}::bigint)`;

/** The tables one log's integrity lives in, and the reads on them. */
export const makeIntegrityStore = (
	sql: SqlClient,
	eventsTable: string,
	rewritesTable: string,
) => {
	const events = sql(eventsTable);
	const hashes = sql(eventHashesTableName(eventsTable));
	const seals = sql(sealsTableName(eventsTable));
	const entries = sql(sealEntriesTableName(eventsTable));
	const tombstones = sql(tombstonesTableName(eventsTable));
	const rewrites = sql(rewritesTable);
	const eventColumns = sql.literal(EVENT_COLUMNS);
	const sealedAt = sql.literal(isoText("sealed_at"));
	const tombstonedAt = sql.literal(isoText("tombstoned_at"));
	const rewrittenAt = sql.literal(isoText("rewritten_at"));

	const decode = <Row, A>(
		rows: ReadonlyArray<Row>,
		f: (row: Row) => A,
		message: string,
	): Effect.Effect<ReadonlyArray<A>, DataError> =>
		Effect.try({
			try: () => rows.map(f),
			catch: (error) => storageError(message, error),
		});

	const hasRewrites = sql<{ readonly present: boolean }>`
		SELECT to_regclass(${quoteIdentifier(rewritesTable)}) IS NOT NULL AS present
	`.pipe(
		Effect.mapError(toDataError("Failed to look for the recorded rewrites")),
		Effect.map((rows) => rows[0]?.present === true),
	);

	const allRewriteRows = sql<RewriteRow>`
		SELECT event_id::text AS event_id, ${rewrittenAt} AS rewritten_at, reason,
			actor, payload_hash_before, payload_hash_after
		FROM ${rewrites}
		ORDER BY rewritten_at, event_id
	`.pipe(Effect.mapError(toDataError("Failed to read the recorded rewrites")));

	/** Every recorded rewrite in the rewrites table, oldest first. */
	const recordedRewrites: Effect.Effect<
		ReadonlyArray<RecordedRewrite>,
		DataError
	> = Effect.flatMap(hasRewrites, (present) =>
		present
			? Effect.flatMap(allRewriteRows, (rows) =>
					decode(rows, toRewrite, "Failed to read the recorded rewrites"),
				)
			: Effect.succeed([]),
	);

	/** Every tombstone the events table's marker table holds. */
	const tombstoneRows = sql<TombstoneRow>`
		SELECT aggregate_type, aggregate_id, ${tombstonedAt} AS tombstoned_at
		FROM ${tombstones}
		ORDER BY tombstoned_at, aggregate_type, aggregate_id
	`.pipe(Effect.mapError(toDataError("Failed to read the tombstones")));

	/** Every tombstone and rewrite some seal committed to, in chain order. */
	const sealedEntries = sql<EntryRow>`
		SELECT seal_seq, entry::text AS entry FROM ${entries}
		ORDER BY seal_seq, ordinal
	`.pipe(
		Effect.mapError(toDataError("Failed to read the seal entries")),
		Effect.flatMap((rows) =>
			decode(
				rows,
				(row) => ({
					sealSeq: Number(row.seal_seq),
					entry: JSON.parse(row.entry) as
						| SealedTombstoneEntry
						| SealedRewriteEntry,
				}),
				"Failed to read the seal entries",
			),
		),
	);

	/** The tombstones and rewrites no seal has committed to yet, oldest first. */
	const pendingEntries = Effect.gen(function* () {
		const sealed = yield* sealedEntries;
		const tombstoned = new Set<string>();
		const rewritten = new Set<string>();

		for (const { entry } of sealed) {
			if (entry.kind === "tombstone") {
				tombstoned.add(aggregateKey(entry.aggregateType, entry.aggregateId));
			} else {
				rewritten.add(rewriteKey(rewriteOfEntry(entry)));
			}
		}

		const pending: Array<SealEntry> = [];

		for (const row of yield* tombstoneRows) {
			if (!tombstoned.has(aggregateKey(row.aggregate_type, row.aggregate_id))) {
				pending.push(tombstoneEntryOf(row));
			}
		}

		for (const rewrite of yield* recordedRewrites) {
			if (!rewritten.has(rewriteKey(rewrite))) {
				pending.push(rewriteEntryOf(rewrite));
			}
		}

		return pending;
	});

	const allSeals = sql<SealRow>`
		SELECT seal_seq, previous_hash, seal_hash, event_count,
			transaction_id::text AS transaction_text, global_seq,
			${sealedAt} AS sealed_at, signature::text AS signature
		FROM ${seals}
		ORDER BY seal_seq
	`.pipe(
		Effect.mapError(toDataError("Failed to read the seals")),
		Effect.flatMap((rows) => decode(rows, toSeal, "Failed to read the seals")),
	);

	const latestSeal = sql<SealRow>`
		SELECT seal_seq, previous_hash, seal_hash, event_count,
			transaction_id::text AS transaction_text, global_seq,
			${sealedAt} AS sealed_at, signature::text AS signature
		FROM ${seals}
		ORDER BY seal_seq DESC
		LIMIT 1
	`.pipe(
		Effect.mapError(toDataError("Failed to read the last seal")),
		Effect.flatMap((rows) =>
			decode(rows, toSeal, "Failed to read the last seal"),
		),
		Effect.map((rows) => rows[0]),
	);

	const hashesOf = (sealSeq: number) =>
		sql<HashRow>`
			SELECT global_seq, transaction_id::text AS transaction_text,
				event_id::text AS event_id, aggregate_type, aggregate_id,
				envelope_hash, payload_hash, event_hash, seal_seq
			FROM ${hashes}
			WHERE seal_seq = ${sealSeq}
			ORDER BY transaction_id, global_seq
		`.pipe(
			Effect.mapError(
				toDataError(`Failed to read the hashes of seal ${sealSeq}`),
			),
			Effect.flatMap((rows) =>
				decode(rows, toHash, `Failed to read the hashes of seal ${sealSeq}`),
			),
		);

	const eventsById = (ids: ReadonlyArray<string>) =>
		ids.length === 0
			? Effect.succeed(new Map<string, PositionedEvent>())
			: sql<EventRow>`
					SELECT ${eventColumns} FROM ${events} AS ev
					WHERE ev.event_id IN (
						SELECT (jsonb_array_elements_text(${JSON.stringify(ids)}::text::jsonb))::uuid
					)
				`.pipe(
					Effect.mapError(toDataError("Failed to read the events to verify")),
					Effect.flatMap((rows) =>
						decode(rows, toEvent, "Failed to read the events to verify"),
					),
					Effect.map(
						(read) => new Map(read.map((event) => [event.eventId, event])),
					),
				);

	/**
	 * The first event in `(after, upTo]` that seal `sealSeq` does not cover,
	 * and whether any seal has a hash of it.
	 */
	const firstUncovered = (
		after: SealPosition,
		upTo: SealPosition,
		sealSeq: number,
	) =>
		sql<{
			readonly event_id: string;
			readonly global_seq: number | bigint | string;
			readonly transaction_text: string;
			readonly hashed: boolean;
		}>`
			SELECT ev.event_id::text AS event_id, ev.global_seq,
				ev.transaction_id::text AS transaction_text,
				EXISTS (SELECT 1 FROM ${hashes} AS h WHERE h.event_id = ev.event_id) AS hashed
			FROM ${events} AS ev
			WHERE (ev.transaction_id, ev.global_seq) > ${positionSql(sql, after)}
				AND (ev.transaction_id, ev.global_seq) <= ${positionSql(sql, upTo)}
				AND NOT EXISTS (
					SELECT 1 FROM ${hashes} AS h
					WHERE h.event_id = ev.event_id AND h.seal_seq = ${sealSeq}
				)
			ORDER BY ev.transaction_id, ev.global_seq
			LIMIT 1
		`.pipe(
			Effect.mapError(
				toDataError(`Failed to read the events of seal ${sealSeq}`),
			),
			Effect.map((rows) => {
				const row = rows[0];

				if (row === undefined) return undefined;

				return {
					eventId: row.event_id,
					position: {
						globalSeq: Number(row.global_seq),
						transactionId: row.transaction_text,
					},
					hashed: row.hashed,
				};
			}),
		);

	/** How many events lie past `after`, and no further than `upTo`. */
	const countAfter = (after: SealPosition, upTo: SealPosition | undefined) =>
		sql<{ readonly n: number | string | bigint }>`
			SELECT count(*) AS n FROM ${events} AS ev
			WHERE (ev.transaction_id, ev.global_seq) > ${positionSql(sql, after)}
				${upTo === undefined ? sql.literal("") : sql`AND (ev.transaction_id, ev.global_seq) <= ${positionSql(sql, upTo)}`}
		`.pipe(
			Effect.mapError(toDataError("Failed to count the unsealed events")),
			Effect.map((rows) => Number(rows[0]?.n ?? 0)),
		);

	const eventById = (eventId: string) =>
		Effect.map(eventsById([eventId]), (found) => found.get(eventId));

	return {
		events,
		hashes,
		seals,
		entries,
		allSeals,
		latestSeal,
		sealedEntries,
		pendingEntries,
		tombstoneRows,
		recordedRewrites,
		hashesOf,
		eventsById,
		eventById,
		firstUncovered,
		countAfter,
	};
};

export type IntegrityStore = ReturnType<typeof makeIntegrityStore>;

export const aggregateKey = (aggregateType: string, aggregateId: string) =>
	`${aggregateType}\u0000${aggregateId}`;

export const rewriteKey = (rewrite: RecordedRewrite) =>
	`${rewrite.eventId}\u0000${rewrite.rewrittenAt.toISOString()}\u0000${rewrite.payloadHashAfter}`;
