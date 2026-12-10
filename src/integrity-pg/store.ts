import {
	type DataError,
	storageError,
	toSafeInteger,
} from "@lemol/framework/core";
import {
	type EventPosition,
	horizonPosition,
	quoteIdentifier,
	toDataError,
	tombstonesTableName,
} from "@lemol/framework/eventstore-pg";
import {
	type AccessPosition,
	type LogIntegrityReads,
	type PositionedAccessRecord,
	type PositionedEvent,
	type RecordedRewrite,
	type Seal,
	type SealPosition,
	type SealSignature,
	type SealedRecord,
	type SealedRewriteEntry,
	type SealedTombstoneEntry,
	type StoredAccessHash,
	type StoredEventHash,
	type StoredTombstone,
	type UncoveredAccessRecord,
	type UncoveredEvent,
	compareAccessPositions,
} from "@lemol/framework/integrity";
import { Effect, type Schema } from "effect";
import type { SqlClient } from "effect/sql/SqlClient";
import {
	accessHashesTableName,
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

interface AccessRow {
	readonly seq: number | bigint | string;
	readonly transaction_text: string;
	readonly id: string;
	readonly subject: string;
	readonly actor: string | null;
	readonly purpose: string | null;
	readonly emergency: boolean;
	readonly what: string;
	readonly at: string;
	readonly instance: string;
	readonly kind: string;
}

interface AccessBatchRow extends Partial<AccessRow> {
	readonly xmin: string;
}

interface AccessHashRow {
	readonly seq: number | bigint | string;
	readonly transaction_text: string;
	readonly access_id: string;
	readonly access_hash: string;
	readonly seal_seq: number | string;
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

/**
 * An instant as ISO-8601 UTC preserving Postgres's full microsecond precision:
 * millisecond timestamps format identically to `Date.toISOString()`, while
 * sub-millisecond values keep all six fractional digits so a 1 µs edit changes
 * the hash.
 */
const exactIsoText = (column: string): string =>
	`regexp_replace(to_char(${column} AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"'), '000Z$', 'Z')`;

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

const toAccess = (row: AccessRow): PositionedAccessRecord => ({
	seq: toSafeInteger(row.seq, "seq"),
	transactionId: row.transaction_text,
	id: row.id,
	subject: row.subject,
	actor: row.actor,
	purpose: row.purpose,
	emergency: row.emergency,
	what: JSON.parse(row.what) as Schema.Json,
	at: row.at,
	instance: row.instance,
	kind: row.kind,
});

const toAccessHash = (row: AccessHashRow): StoredAccessHash => ({
	seq: toSafeInteger(row.seq, "seq"),
	transactionId: row.transaction_text,
	accessId: row.access_id,
	accessHash: row.access_hash,
	sealSeq: Number(row.seal_seq),
});

/** A position as the row-comparison operands of a statement. */
const positionSql = (sql: SqlClient, position: SealPosition) =>
	sql`(${position.transactionId ?? "0"}::text::xid8, ${position.globalSeq}::bigint)`;

const accessPositionSql = (sql: SqlClient, position: AccessPosition) =>
	sql`(${position.transactionId ?? "0"}::text::xid8, ${position.seq}::bigint)`;

const horizonAccessPosition = (xmin: bigint): AccessPosition => {
	const horizon = horizonPosition(xmin);

	return {
		seq: horizon.globalSeq,
		transactionId: horizon.transactionId.toString(),
	};
};

const maxAccessPosition = (
	a: AccessPosition | undefined,
	b: AccessPosition,
): AccessPosition =>
	a === undefined || compareAccessPositions(b, a) >= 0 ? b : a;

/** The tables one log's integrity lives in, and the reads on them. */
export const makeIntegrityStore = (
	sql: SqlClient,
	eventsTable: string,
	rewritesTable: string,
	accessTable: string,
) => {
	const events = sql(eventsTable);
	const hashes = sql(eventHashesTableName(eventsTable));
	const accessHashes = sql(accessHashesTableName(eventsTable));
	const seals = sql(sealsTableName(eventsTable));
	const entries = sql(sealEntriesTableName(eventsTable));
	const tombstones = sql(tombstonesTableName(eventsTable));
	const rewrites = sql(rewritesTable);
	const accesses = sql(accessTable);
	const eventColumns = sql.literal(EVENT_COLUMNS);
	const sealedAt = sql.literal(isoText("sealed_at"));
	const tombstonedAt = sql.literal(isoText("tombstoned_at"));
	const rewrittenAt = sql.literal(isoText("rewritten_at"));
	const accessAt = sql.literal(exactIsoText("sa.at"));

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
	const tombstoneRows: Effect.Effect<
		ReadonlyArray<StoredTombstone>,
		DataError
	> = sql<TombstoneRow>`
		SELECT aggregate_type, aggregate_id, ${tombstonedAt} AS tombstoned_at
		FROM ${tombstones}
		ORDER BY tombstoned_at, aggregate_type, aggregate_id
	`.pipe(
		Effect.mapError(toDataError("Failed to read the tombstones")),
		Effect.map((rows) =>
			rows.map((row) => ({
				aggregateType: row.aggregate_type,
				aggregateId: row.aggregate_id,
				tombstonedAt: row.tombstoned_at,
			})),
		),
	);

	/** Every tombstone and rewrite some seal committed to, in chain order. */
	const sealedEntries: Effect.Effect<
		ReadonlyArray<SealedRecord>,
		DataError
	> = sql<EntryRow>`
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
			Effect.map((rows): UncoveredEvent | undefined => {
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

	const hasAccess = sql<{ readonly present: boolean }>`
		SELECT to_regclass(${quoteIdentifier(accessTable)}) IS NOT NULL AS present
	`.pipe(
		Effect.mapError(toDataError("Failed to look for the access log")),
		Effect.map((rows) => rows[0]?.present === true),
	);

	const eventTip = sql<{
		readonly global_seq: string;
		readonly transaction_text: string;
	}>`
		SELECT ev.global_seq::text AS global_seq, ev.transaction_id::text AS transaction_text
		FROM ${events} AS ev
		ORDER BY ev.transaction_id DESC, ev.global_seq DESC
		LIMIT 1
	`.pipe(
		Effect.mapError(toDataError("Failed to read the event log tip")),
		Effect.map((rows): EventPosition | undefined =>
			rows[0] === undefined
				? undefined
				: {
						transactionId: BigInt(rows[0].transaction_text),
						globalSeq: toSafeInteger(rows[0].global_seq, "global_seq"),
					},
		),
	);

	const latestAccessPosition = sql<{
		readonly seq: string;
		readonly transaction_text: string;
	}>`
		SELECT ah.seq::text AS seq, ah.transaction_id::text AS transaction_text
		FROM ${accessHashes} AS ah
		ORDER BY ah.transaction_id DESC, ah.seq DESC
		LIMIT 1
	`.pipe(
		Effect.mapError(
			toDataError("Failed to read the last sealed access position"),
		),
		Effect.map((rows): AccessPosition | undefined =>
			rows[0] === undefined
				? undefined
				: {
						seq: toSafeInteger(rows[0].seq, "seq"),
						transactionId: rows[0].transaction_text,
					},
		),
	);

	const accessTip = Effect.flatMap(hasAccess, (present) =>
		present
			? sql<{
					readonly seq: string;
					readonly transaction_text: string;
				}>`
					SELECT sa.seq::text AS seq, sa.transaction_id::text AS transaction_text
					FROM ${accesses} AS sa
					ORDER BY sa.transaction_id DESC, sa.seq DESC
					LIMIT 1
				`.pipe(
					Effect.mapError(toDataError("Failed to read the access log tip")),
					Effect.map((rows): AccessPosition | undefined =>
						rows[0] === undefined
							? undefined
							: {
									seq: toSafeInteger(rows[0].seq, "seq"),
									transactionId: rows[0].transaction_text,
								},
					),
				)
			: Effect.succeed(undefined),
	);

	// The same snapshot-horizon rule as `PgEventStoreReader.readAll`: every
	// row with `transaction_id < pg_snapshot_xmin(s)` belongs to a transaction
	// older than every running or prepared transaction, so `(transaction_id, seq)`
	// is a total order with no late arrivals and no lock waits on writers.
	const readFinalAccesses = (
		after: AccessPosition | undefined,
		limit: number,
	) =>
		Effect.gen(function* () {
			if (!(yield* hasAccess)) {
				return {
					records: [] as ReadonlyArray<PositionedAccessRecord>,
					next: after,
				};
			}

			const rows = yield* sql<AccessBatchRow>`
				WITH snap AS (
					SELECT pg_snapshot_xmin(pg_current_snapshot()) AS xmin
				)
				SELECT snap.xmin::text AS xmin, a.*
				FROM snap
				LEFT JOIN LATERAL (
					SELECT sa.seq, sa.transaction_id::text AS transaction_text,
						sa.id, sa.subject, sa.actor, sa.purpose, sa.emergency,
						sa.what::text AS what, ${accessAt} AS at, sa.instance, sa.kind
					FROM ${accesses} AS sa
					WHERE ${after === undefined ? sql.literal("TRUE") : sql`(sa.transaction_id, sa.seq) > ${accessPositionSql(sql, after)}`}
						AND sa.transaction_id < snap.xmin
					ORDER BY sa.transaction_id ASC, sa.seq ASC
					LIMIT ${limit}
				) a ON true
			`.pipe(Effect.mapError(toDataError("Failed to read the access log")));

			const records = yield* decode(
				rows.filter((row): row is AccessBatchRow & AccessRow => row.id != null),
				toAccess,
				"Failed to read the access log",
			);

			const last = records.at(-1);
			const caughtUp = records.length < limit;
			const xmin = BigInt(rows[0]?.xmin ?? "0");

			const next: AccessPosition | undefined = caughtUp
				? maxAccessPosition(after, horizonAccessPosition(xmin))
				: last === undefined
					? after
					: { seq: last.seq, transactionId: last.transactionId };

			return { records, next };
		});

	const accessHashesOf = (sealSeq: number) =>
		sql<AccessHashRow>`
			SELECT ah.seq, ah.transaction_id::text AS transaction_text,
				ah.access_id, ah.access_hash, ah.seal_seq
			FROM ${accessHashes} AS ah
			WHERE ah.seal_seq = ${sealSeq}
			ORDER BY ah.transaction_id, ah.seq
		`.pipe(
			Effect.mapError(
				toDataError(`Failed to read the access hashes of seal ${sealSeq}`),
			),
			Effect.flatMap((rows) =>
				decode(
					rows,
					toAccessHash,
					`Failed to read the access hashes of seal ${sealSeq}`,
				),
			),
		);

	const accessPositionUpTo = (sealSeq: number) =>
		sql<{ readonly seq: string; readonly transaction_text: string }>`
			SELECT ah.seq::text AS seq, ah.transaction_id::text AS transaction_text
			FROM ${accessHashes} AS ah
			WHERE ah.seal_seq <= ${sealSeq}
			ORDER BY ah.seal_seq DESC, ah.transaction_id DESC, ah.seq DESC
			LIMIT 1
		`.pipe(
			Effect.mapError(
				toDataError(
					`Failed to read the sealed access position up to ${sealSeq}`,
				),
			),
			Effect.map((rows): AccessPosition | undefined =>
				rows[0] === undefined
					? undefined
					: {
							seq: toSafeInteger(rows[0].seq, "seq"),
							transactionId: rows[0].transaction_text,
						},
			),
		);

	const accessesById = (ids: ReadonlyArray<string>) =>
		ids.length === 0
			? Effect.succeed(new Map<string, PositionedAccessRecord>())
			: Effect.flatMap(hasAccess, (present) =>
					present
						? sql<AccessRow>`
								SELECT sa.seq, sa.transaction_id::text AS transaction_text,
									sa.id, sa.subject, sa.actor, sa.purpose, sa.emergency,
									sa.what::text AS what, ${accessAt} AS at, sa.instance, sa.kind
								FROM ${accesses} AS sa
								WHERE sa.id IN (
									SELECT jsonb_array_elements_text(${JSON.stringify(ids)}::text::jsonb)
								)
							`.pipe(
								Effect.mapError(
									toDataError("Failed to read the access records to verify"),
								),
								Effect.flatMap((rows) =>
									decode(
										rows,
										toAccess,
										"Failed to read the access records to verify",
									),
								),
								Effect.map(
									(read) => new Map(read.map((record) => [record.id, record])),
								),
							)
						: Effect.succeed(new Map<string, PositionedAccessRecord>()),
				);

	const firstUncoveredAccess = (
		after: AccessPosition | undefined,
		upTo: AccessPosition,
		sealSeq: number,
	) =>
		Effect.flatMap(hasAccess, (present) =>
			present
				? sql<{
						readonly id: string;
						readonly seq: number | bigint | string;
						readonly transaction_text: string;
						readonly hashed: boolean;
					}>`
						SELECT sa.id, sa.seq, sa.transaction_id::text AS transaction_text,
							EXISTS (SELECT 1 FROM ${accessHashes} AS ah WHERE ah.access_id = sa.id) AS hashed
						FROM ${accesses} AS sa
						WHERE ${after === undefined ? sql.literal("TRUE") : sql`(sa.transaction_id, sa.seq) > ${accessPositionSql(sql, after)}`}
							AND (sa.transaction_id, sa.seq) <= ${accessPositionSql(sql, upTo)}
							AND NOT EXISTS (
								SELECT 1 FROM ${accessHashes} AS ah
								WHERE ah.access_id = sa.id AND ah.seal_seq = ${sealSeq}
							)
						ORDER BY sa.transaction_id, sa.seq
						LIMIT 1
					`.pipe(
						Effect.mapError(
							toDataError(
								`Failed to read the access records of seal ${sealSeq}`,
							),
						),
						Effect.map((rows): UncoveredAccessRecord | undefined => {
							const row = rows[0];

							if (row === undefined) return undefined;

							return {
								accessId: row.id,
								seq: toSafeInteger(row.seq, "seq"),
								transactionId: row.transaction_text,
								hashed: row.hashed,
							};
						}),
					)
				: Effect.succeed(undefined),
		);

	const countAccessesAfter = (after: AccessPosition | undefined) =>
		Effect.flatMap(hasAccess, (present) =>
			present
				? sql<{ readonly n: number | string | bigint }>`
						SELECT count(*) AS n FROM ${accesses} AS sa
						${after === undefined ? sql.literal("") : sql`WHERE (sa.transaction_id, sa.seq) > ${accessPositionSql(sql, after)}`}
					`.pipe(
						Effect.mapError(
							toDataError("Failed to count the unsealed access records"),
						),
						Effect.map((rows) => Number(rows[0]?.n ?? 0)),
					)
				: Effect.succeed(0),
		);

	const reads: LogIntegrityReads<DataError> = {
		start: startSealPosition,
		allSeals,
		latestSeal,
		sealedEntries,
		tombstones: tombstoneRows,
		recordedRewrites,
		hashesOf,
		eventsById,
		firstUncovered,
		countAfter,
		accessHashesOf,
		accessPositionUpTo,
		accessesById,
		firstUncoveredAccess,
		countAccessesAfter,
	};

	return {
		...reads,
		events,
		hashes,
		accessHashes,
		seals,
		entries,
		eventById,
		eventTip,
		latestAccessPosition,
		accessTip,
		readFinalAccesses,
	};
};

export type IntegrityStore = ReturnType<typeof makeIntegrityStore>;
