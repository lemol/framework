import {
	type BatchStatement,
	type DataError,
	storageError,
	toSafeInteger,
} from "@lemol/framework/core";
import {
	type SqliteAsyncDatabase,
	type SqliteDatabase,
	tombstonesTableName,
} from "@lemol/framework/eventstore-sqlite";
import {
	type LogIntegrityReads,
	type PositionedAccessRecord,
	type PositionedEvent,
	type PreparedSeal,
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
	parseCanonicalJson,
} from "@lemol/framework/integrity";
import { Effect, type Schema } from "effect";
import {
	accessHashesTableName,
	eventHashesTableName,
	sealEntriesTableName,
	sealsTableName,
} from "./schema";

/**
 * One read, the same whether the database answers at once or later. Every
 * statement the sealer and the verifier read with goes through it, so the
 * synchronous and the asynchronous store share every query.
 */
export type SqliteQuery = <T>(
	message: string,
	sql: string,
	...params: ReadonlyArray<unknown>
) => Effect.Effect<ReadonlyArray<T>, DataError>;

export const syncQuery =
	(db: SqliteDatabase): SqliteQuery =>
	<T>(message: string, sql: string, ...params: ReadonlyArray<unknown>) =>
		Effect.try({
			try: () => db.all(sql, ...params) as ReadonlyArray<T>,
			catch: (error) => storageError(message, error),
		});

export const asyncQuery =
	(db: SqliteAsyncDatabase): SqliteQuery =>
	<T>(message: string, sql: string, ...params: ReadonlyArray<unknown>) =>
		Effect.tryPromise({
			try: () => db.all<T>(sql, ...params),
			catch: (error) => storageError(message, error),
		});

export const startSealPosition: SealPosition = { globalSeq: 0 };

type Integer = number | bigint | string;

interface EventRow {
	readonly global_seq: Integer;
	readonly event_id: string;
	readonly aggregate_type: string;
	readonly aggregate_id: string;
	readonly version: Integer;
	readonly event_type: string;
	readonly schema_version: Integer;
	readonly payload: string;
	readonly metadata: string;
	readonly occurred_at: string;
}

interface HashRow {
	readonly global_seq: Integer;
	readonly event_id: string;
	readonly aggregate_type: string;
	readonly aggregate_id: string;
	readonly envelope_hash: string;
	readonly payload_hash: string;
	readonly event_hash: string;
	readonly seal_seq: Integer;
}

interface SealRow {
	readonly seal_seq: Integer;
	readonly previous_hash: string;
	readonly seal_hash: string;
	readonly event_count: Integer;
	readonly global_seq: Integer;
	readonly sealed_at: string;
	readonly signature: string | null;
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
	readonly seq: Integer;
	readonly id: string;
	readonly subject: string;
	readonly actor: string | null;
	readonly purpose: string | null;
	readonly emergency_type: string;
	readonly emergency: string;
	readonly what: string;
	readonly at_type: string;
	readonly at: string;
	readonly instance: string;
	readonly kind: string;
}

interface AccessHashRow {
	readonly seq: Integer;
	readonly access_id: string;
	readonly access_hash: string;
	readonly seal_seq: Integer;
}

const ACCESS_COLUMNS =
	"CAST(sa.seq AS TEXT) AS seq, sa.id, sa.subject, sa.actor, sa.purpose, typeof(sa.emergency) AS emergency_type, CAST(sa.emergency AS TEXT) AS emergency, sa.what, typeof(sa.at) AS at_type, CAST(sa.at AS TEXT) AS at, sa.instance, sa.kind";

const quoteSqliteIdentifier = (name: string): string =>
	`"${name.replaceAll('"', '""')}"`;

/** The columns an event is hashed over, integers read as text so none is rounded. */
const EVENT_COLUMNS =
	"CAST(ev.global_seq AS TEXT) AS global_seq, ev.event_id, ev.aggregate_type, ev.aggregate_id, CAST(ev.version AS TEXT) AS version, ev.event_type, CAST(ev.schema_version AS TEXT) AS schema_version, ev.payload, ev.metadata, ev.occurred_at";

/** Integers read as text: an `ORDER BY` names its table's column, not these. */
const SEAL_COLUMNS =
	"CAST(seal_seq AS TEXT) AS seal_seq, previous_hash, seal_hash, CAST(event_count AS TEXT) AS event_count, CAST(global_seq AS TEXT) AS global_seq, sealed_at, signature";

const toEvent = (row: EventRow): PositionedEvent => ({
	position: { globalSeq: toSafeInteger(row.global_seq, "global_seq") },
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
	position: { globalSeq: toSafeInteger(row.global_seq, "global_seq") },
	eventId: row.event_id,
	aggregateType: row.aggregate_type,
	aggregateId: row.aggregate_id,
	envelopeHash: row.envelope_hash,
	payloadHash: row.payload_hash,
	eventHash: row.event_hash,
	sealSeq: toSafeInteger(row.seal_seq, "seal_seq"),
});

const toSeal = (row: SealRow): Seal => ({
	sealSeq: toSafeInteger(row.seal_seq, "seal_seq"),
	previousHash: row.previous_hash,
	sealHash: row.seal_hash,
	eventCount: toSafeInteger(row.event_count, "event_count"),
	position: { globalSeq: toSafeInteger(row.global_seq, "global_seq") },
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

const decodeEmergency = (row: AccessRow): boolean => {
	if (
		row.emergency_type !== "integer" ||
		(row.emergency !== "0" && row.emergency !== "1")
	) {
		throw new RangeError(
			`Invalid stored emergency value: ${row.emergency_type}(${row.emergency})`,
		);
	}

	return row.emergency === "1";
};

const decodeAccessAt = (row: AccessRow): string => {
	if (row.at_type !== "integer") {
		throw new RangeError(`Invalid stored at type: ${row.at_type}`);
	}

	return new Date(toSafeInteger(row.at, "at")).toISOString();
};

const toAccess = (row: AccessRow): PositionedAccessRecord => ({
	seq: toSafeInteger(row.seq, "seq"),
	id: row.id,
	subject: row.subject,
	actor: row.actor,
	purpose: row.purpose,
	emergency: decodeEmergency(row),
	what: parseCanonicalJson(row.what),
	at: decodeAccessAt(row),
	instance: row.instance,
	kind: row.kind,
});

const toAccessForVerify = (row: AccessRow): PositionedAccessRecord => {
	const seq = toSafeInteger(row.seq, "seq");

	try {
		return {
			seq,
			id: row.id,
			subject: row.subject,
			actor: row.actor,
			purpose: row.purpose,
			emergency: decodeEmergency(row),
			what: parseCanonicalJson(row.what),
			at: decodeAccessAt(row),
			instance: row.instance,
			kind: row.kind,
		};
	} catch (error) {
		return {
			seq,
			id: row.id,
			subject: row.subject,
			actor: row.actor,
			purpose: row.purpose,
			emergency: false,
			what: null,
			at: "",
			instance: row.instance,
			kind: row.kind,
			malformed: error instanceof Error ? error.message : String(error),
		};
	}
};

const toAccessHash = (row: AccessHashRow): StoredAccessHash => ({
	seq: toSafeInteger(row.seq, "seq"),
	accessId: row.access_id,
	accessHash: row.access_hash,
	sealSeq: toSafeInteger(row.seal_seq, "seal_seq"),
});

/** An instant as ISO-8601 UTC to the millisecond, the way `Date` holds one. */
const isoOf = (text: string): string => new Date(text).toISOString();

/** The tables one log's integrity lives in, the reads on them and its writes. */
export const makeIntegrityStore = (
	query: SqliteQuery,
	eventsTable: string,
	rewritesTable: string,
	accessTable: string,
) => {
	const hashes = eventHashesTableName(eventsTable);
	const accessHashes = accessHashesTableName(eventsTable);
	const seals = sealsTableName(eventsTable);
	const entries = sealEntriesTableName(eventsTable);
	const tombstoneTable = tombstonesTableName(eventsTable);
	const quotedRewrites = quoteSqliteIdentifier(rewritesTable);
	const quotedAccess = quoteSqliteIdentifier(accessTable);

	const read = <Row, A>(
		message: string,
		f: (row: Row) => A,
		sql: string,
		...params: ReadonlyArray<unknown>
	): Effect.Effect<ReadonlyArray<A>, DataError> =>
		Effect.flatMap(query<Row>(message, sql, ...params), (rows) =>
			Effect.try({
				try: () => rows.map(f),
				catch: (error) => storageError(message, error),
			}),
		);

	const allSeals = read(
		"Failed to read the seals",
		toSeal,
		`SELECT ${SEAL_COLUMNS} FROM ${seals} ORDER BY ${seals}.seal_seq`,
	);

	const latestSeal = Effect.map(
		read(
			"Failed to read the last seal",
			toSeal,
			`SELECT ${SEAL_COLUMNS} FROM ${seals} ORDER BY ${seals}.seal_seq DESC LIMIT 1`,
		),
		(rows) => rows[0],
	);

	/** The seals `onSeal` has not taken yet, in the order of the chain. */
	const unofferedSeals = read(
		"Failed to read the seals not offered yet",
		toSeal,
		`SELECT ${SEAL_COLUMNS} FROM ${seals} WHERE offered = 0 ORDER BY ${seals}.seal_seq`,
	);

	const sealedEntries: Effect.Effect<
		ReadonlyArray<SealedRecord>,
		DataError
	> = read(
		"Failed to read the seal entries",
		(row: { readonly seal_seq: Integer; readonly entry: string }) => ({
			sealSeq: toSafeInteger(row.seal_seq, "seal_seq"),
			entry: JSON.parse(row.entry) as SealedTombstoneEntry | SealedRewriteEntry,
		}),
		`SELECT CAST(seal_seq AS TEXT) AS seal_seq, entry FROM ${entries} ORDER BY ${entries}.seal_seq, ${entries}.ordinal`,
	);

	const tombstones: Effect.Effect<
		ReadonlyArray<StoredTombstone>,
		DataError
	> = read(
		"Failed to read the tombstones",
		(row: {
			readonly aggregate_type: string;
			readonly aggregate_id: string;
			readonly tombstoned_at: string;
		}) => ({
			aggregateType: row.aggregate_type,
			aggregateId: row.aggregate_id,
			tombstonedAt: isoOf(row.tombstoned_at),
		}),
		`SELECT aggregate_type, aggregate_id, tombstoned_at FROM ${tombstoneTable} ORDER BY tombstoned_at, aggregate_type, aggregate_id`,
	);

	const hasRewrites = Effect.map(
		query<unknown>(
			"Failed to look for the recorded rewrites",
			"SELECT 1 AS present FROM sqlite_master WHERE type = 'table' AND name = ? COLLATE NOCASE",
			rewritesTable,
		),
		(rows) => rows.length > 0,
	);

	const recordedRewrites: Effect.Effect<
		ReadonlyArray<RecordedRewrite>,
		DataError
	> = Effect.flatMap(hasRewrites, (present) =>
		present
			? read(
					"Failed to read the recorded rewrites",
					toRewrite,
					`SELECT event_id, rewritten_at, reason, actor, payload_hash_before, payload_hash_after FROM ${quotedRewrites} ORDER BY rewritten_at, event_id`,
				)
			: Effect.succeed([]),
	);

	const hashesOf = (sealSeq: number) =>
		read(
			`Failed to read the hashes of seal ${sealSeq}`,
			toHash,
			`SELECT CAST(global_seq AS TEXT) AS global_seq, event_id, aggregate_type, aggregate_id, envelope_hash, payload_hash, event_hash, CAST(seal_seq AS TEXT) AS seal_seq FROM ${hashes} WHERE ${hashes}.seal_seq = ? ORDER BY ${hashes}.global_seq`,
			sealSeq,
		);

	/** Events past `after` (and at most `upTo` when given), archived ones included, in log order. */
	const eventsAfter = (after: SealPosition, limit: number, upTo?: number) =>
		upTo === undefined
			? read(
					`Failed to read events after global_seq ${after.globalSeq}`,
					toEvent,
					`SELECT ${EVENT_COLUMNS} FROM ${eventsTable} AS ev WHERE ev.global_seq > ? ORDER BY ev.global_seq LIMIT ?`,
					after.globalSeq,
					limit,
				)
			: read(
					`Failed to read events after global_seq ${after.globalSeq}`,
					toEvent,
					`SELECT ${EVENT_COLUMNS} FROM ${eventsTable} AS ev WHERE ev.global_seq > ? AND ev.global_seq <= ? ORDER BY ev.global_seq LIMIT ?`,
					after.globalSeq,
					upTo,
					limit,
				);

	// One parameter holds every id, so no statement meets a driver's limit on
	// how many it binds.
	const eventsById = (ids: ReadonlyArray<string>) =>
		ids.length === 0
			? Effect.succeed(new Map<string, PositionedEvent>())
			: Effect.map(
					read(
						"Failed to read the events to verify",
						toEvent,
						`SELECT ${EVENT_COLUMNS} FROM ${eventsTable} AS ev WHERE ev.event_id IN (SELECT value FROM json_each(?))`,
						JSON.stringify(ids),
					),
					(found) => new Map(found.map((event) => [event.eventId, event])),
				);

	const firstUncovered = (
		after: SealPosition,
		upTo: SealPosition,
		sealSeq: number,
	): Effect.Effect<UncoveredEvent | undefined, DataError> =>
		Effect.map(
			read(
				`Failed to read the events of seal ${sealSeq}`,
				(row: {
					readonly event_id: string;
					readonly global_seq: Integer;
					readonly hashed: Integer;
				}): UncoveredEvent => ({
					eventId: row.event_id,
					position: { globalSeq: toSafeInteger(row.global_seq, "global_seq") },
					hashed: Number(row.hashed) === 1,
				}),
				`SELECT ev.event_id, CAST(ev.global_seq AS TEXT) AS global_seq,
					EXISTS (SELECT 1 FROM ${hashes} AS h WHERE h.event_id = ev.event_id) AS hashed
				FROM ${eventsTable} AS ev
				WHERE ev.global_seq > ? AND ev.global_seq <= ?
					AND NOT EXISTS (SELECT 1 FROM ${hashes} AS h WHERE h.event_id = ev.event_id AND h.seal_seq = ?)
				ORDER BY ev.global_seq
				LIMIT 1`,
				after.globalSeq,
				upTo.globalSeq,
				sealSeq,
			),
			(rows) => rows[0],
		);

	const countAfter = (after: SealPosition, upTo: SealPosition | undefined) =>
		Effect.map(
			query<{ readonly n: Integer }>(
				"Failed to count the unsealed events",
				`SELECT CAST(count(*) AS TEXT) AS n FROM ${eventsTable} WHERE global_seq > ?${upTo === undefined ? "" : " AND global_seq <= ?"}`,
				after.globalSeq,
				...(upTo === undefined ? [] : [upTo.globalSeq]),
			),
			(rows) => Number(rows[0]?.n ?? 0),
		);

	const hasAccess = Effect.map(
		query<unknown>(
			"Failed to look for the access log",
			"SELECT 1 AS present FROM sqlite_master WHERE type = 'table' AND name = ? COLLATE NOCASE",
			accessTable,
		),
		(rows) => rows.length > 0,
	);

	const latestAccessSeq = Effect.map(
		query<{ readonly seq: Integer }>(
			"Failed to read the last sealed access seq",
			`SELECT CAST(seq AS TEXT) AS seq FROM ${accessHashes} ORDER BY ${accessHashes}.seq DESC LIMIT 1`,
		),
		(rows) =>
			rows[0] === undefined ? undefined : toSafeInteger(rows[0].seq, "seq"),
	);

	const accessTip = Effect.flatMap(hasAccess, (present) =>
		present
			? Effect.map(
					query<{ readonly seq: Integer }>(
						"Failed to read the access log tip",
						`SELECT CAST(seq AS TEXT) AS seq FROM ${quotedAccess} ORDER BY ${quotedAccess}.seq DESC LIMIT 1`,
					),
					(rows) =>
						rows[0] === undefined
							? undefined
							: toSafeInteger(rows[0].seq, "seq"),
				)
			: Effect.succeed(undefined),
	);

	const accessesAfter = (
		afterSeq: number | undefined,
		limit: number,
		upToSeq?: number,
	) =>
		Effect.flatMap(hasAccess, (present) => {
			if (!present) {
				return Effect.succeed([] as ReadonlyArray<PositionedAccessRecord>);
			}

			const conditions: Array<string> = [];
			const params: Array<unknown> = [];

			if (afterSeq !== undefined) {
				conditions.push("sa.seq > ?");
				params.push(afterSeq);
			}

			if (upToSeq !== undefined) {
				conditions.push("sa.seq <= ?");
				params.push(upToSeq);
			}

			const where =
				conditions.length === 0 ? "" : ` WHERE ${conditions.join(" AND ")}`;

			return read(
				afterSeq === undefined
					? "Failed to read access records"
					: `Failed to read access records after seq ${afterSeq}`,
				toAccess,
				`SELECT ${ACCESS_COLUMNS} FROM ${quotedAccess} AS sa${where} ORDER BY sa.seq LIMIT ?`,
				...params,
				limit,
			);
		});

	const accessHashesOf = (sealSeq: number) =>
		read(
			`Failed to read the access hashes of seal ${sealSeq}`,
			toAccessHash,
			`SELECT CAST(seq AS TEXT) AS seq, access_id, access_hash, CAST(seal_seq AS TEXT) AS seal_seq FROM ${accessHashes} WHERE ${accessHashes}.seal_seq = ? ORDER BY ${accessHashes}.seq`,
			sealSeq,
		);

	const accessSeqUpTo = (sealSeq: number) =>
		Effect.map(
			query<{ readonly seq: Integer }>(
				`Failed to read the sealed access seq up to ${sealSeq}`,
				`SELECT CAST(seq AS TEXT) AS seq FROM ${accessHashes} WHERE ${accessHashes}.seal_seq <= ? ORDER BY ${accessHashes}.seal_seq DESC, ${accessHashes}.seq DESC LIMIT 1`,
				sealSeq,
			),
			(rows): number | undefined =>
				rows[0] === undefined ? undefined : toSafeInteger(rows[0].seq, "seq"),
		);

	const accessesById = (ids: ReadonlyArray<string>) =>
		ids.length === 0
			? Effect.succeed(new Map<string, PositionedAccessRecord>())
			: Effect.flatMap(hasAccess, (present) =>
					present
						? Effect.map(
								read(
									"Failed to read the access records to verify",
									toAccessForVerify,
									`SELECT ${ACCESS_COLUMNS} FROM ${quotedAccess} AS sa WHERE sa.id IN (SELECT value FROM json_each(?))`,
									JSON.stringify(ids),
								),
								(found) => new Map(found.map((record) => [record.id, record])),
							)
						: Effect.succeed(new Map<string, PositionedAccessRecord>()),
				);

	const firstUncoveredAccess = (
		afterSeq: number | undefined,
		upToSeq: number,
		sealSeq: number,
	): Effect.Effect<UncoveredAccessRecord | undefined, DataError> =>
		Effect.flatMap(hasAccess, (present) =>
			present
				? Effect.map(
						read(
							`Failed to read the access records of seal ${sealSeq}`,
							(row: {
								readonly id: string;
								readonly seq: Integer;
								readonly hashed: Integer;
							}): UncoveredAccessRecord => ({
								accessId: row.id,
								seq: toSafeInteger(row.seq, "seq"),
								hashed: Number(row.hashed) === 1,
							}),
							afterSeq === undefined
								? `SELECT sa.id, CAST(sa.seq AS TEXT) AS seq,
									EXISTS (SELECT 1 FROM ${accessHashes} AS ah WHERE ah.access_id = sa.id) AS hashed
								FROM ${quotedAccess} AS sa
								WHERE sa.seq <= ?
									AND NOT EXISTS (SELECT 1 FROM ${accessHashes} AS ah WHERE ah.access_id = sa.id AND ah.seal_seq = ?)
								ORDER BY sa.seq
								LIMIT 1`
								: `SELECT sa.id, CAST(sa.seq AS TEXT) AS seq,
									EXISTS (SELECT 1 FROM ${accessHashes} AS ah WHERE ah.access_id = sa.id) AS hashed
								FROM ${quotedAccess} AS sa
								WHERE sa.seq > ? AND sa.seq <= ?
									AND NOT EXISTS (SELECT 1 FROM ${accessHashes} AS ah WHERE ah.access_id = sa.id AND ah.seal_seq = ?)
								ORDER BY sa.seq
								LIMIT 1`,
							...(afterSeq === undefined
								? [upToSeq, sealSeq]
								: [afterSeq, upToSeq, sealSeq]),
						),
						(rows) => rows[0],
					)
				: Effect.succeed(undefined),
		);

	const countAccessesAfter = (afterSeq: number | undefined) =>
		Effect.flatMap(hasAccess, (present) =>
			present
				? Effect.map(
						afterSeq === undefined
							? query<{ readonly n: Integer }>(
									"Failed to count the unsealed access records",
									`SELECT CAST(count(*) AS TEXT) AS n FROM ${quotedAccess}`,
								)
							: query<{ readonly n: Integer }>(
									"Failed to count the unsealed access records",
									`SELECT CAST(count(*) AS TEXT) AS n FROM ${quotedAccess} WHERE seq > ?`,
									afterSeq,
								),
						(rows) => Number(rows[0]?.n ?? 0),
					)
				: Effect.succeed(0),
		);

	/**
	 * What commits a seal: the seal, the hashes of its events and access
	 * records, and its records, each in one statement however many there are.
	 * A seal number taken, an event or access record hashed or a tombstone
	 * sealed already refuses them all.
	 */
	const writeStatements = ({
		seal,
		hashes: sealed,
		accessHashes: sealedAccesses,
		records,
	}: PreparedSeal): ReadonlyArray<BatchStatement> => [
		{
			sql: `INSERT INTO ${seals} (seal_seq, previous_hash, seal_hash, event_count, global_seq, sealed_at, signature) VALUES (?, ?, ?, ?, ?, ?, ?)`,
			params: [
				seal.sealSeq,
				seal.previousHash,
				seal.sealHash,
				seal.eventCount,
				seal.position.globalSeq,
				seal.sealedAt.toISOString(),
				seal.signature === undefined ? null : JSON.stringify(seal.signature),
			],
		},
		...(sealed.length === 0
			? []
			: [
					{
						sql: `INSERT INTO ${hashes} (global_seq, event_id, aggregate_type, aggregate_id, envelope_hash, payload_hash, event_hash, seal_seq)
							SELECT json_extract(value, '$.g'), json_extract(value, '$.e'), json_extract(value, '$.at'), json_extract(value, '$.ai'),
								json_extract(value, '$.eh'), json_extract(value, '$.ph'), json_extract(value, '$.h'), ?
							FROM json_each(?)`,
						params: [
							seal.sealSeq,
							JSON.stringify(
								sealed.map((each) => ({
									g: each.position.globalSeq,
									e: each.eventId,
									at: each.aggregateType,
									ai: each.aggregateId,
									eh: each.envelopeHash,
									ph: each.payloadHash,
									h: each.eventHash,
								})),
							),
						],
					},
				]),
		...(sealedAccesses.length === 0
			? []
			: [
					{
						sql: `INSERT INTO ${accessHashes} (seq, access_id, access_hash, seal_seq)
							SELECT json_extract(value, '$.s'), json_extract(value, '$.id'), json_extract(value, '$.h'), ?
							FROM json_each(?)`,
						params: [
							seal.sealSeq,
							JSON.stringify(
								sealedAccesses.map((each) => ({
									s: each.seq,
									id: each.accessId,
									h: each.accessHash,
								})),
							),
						],
					},
				]),
		...(records.length === 0
			? []
			: [
					{
						sql: `INSERT INTO ${entries} (seal_seq, ordinal, kind, aggregate_type, aggregate_id, event_id, entry)
							SELECT ?, key, json_extract(value, '$.kind'),
								CASE json_extract(value, '$.kind') WHEN 'tombstone' THEN json_extract(value, '$.aggregateType') END,
								CASE json_extract(value, '$.kind') WHEN 'tombstone' THEN json_extract(value, '$.aggregateId') END,
								CASE json_extract(value, '$.kind') WHEN 'rewrite' THEN json_extract(value, '$.eventId') END,
								value
							FROM json_each(?)`,
						params: [seal.sealSeq, JSON.stringify(records)],
					},
				]),
	];

	const offeredStatement = (sealSeq: number): BatchStatement => ({
		sql: `UPDATE ${seals} SET offered = 1 WHERE seal_seq = ?`,
		params: [sealSeq],
	});

	const reads: LogIntegrityReads<DataError> = {
		start: startSealPosition,
		allSeals,
		latestSeal,
		sealedEntries,
		tombstones,
		recordedRewrites,
		hashesOf,
		eventsById,
		firstUncovered,
		countAfter,
		accessHashesOf,
		accessSeqUpTo,
		accessesById,
		firstUncoveredAccess,
		countAccessesAfter,
	};

	return {
		...reads,
		unofferedSeals,
		eventsAfter,
		latestAccessSeq,
		accessTip,
		accessesAfter,
		writeStatements,
		offeredStatement,
	};
};

export type IntegrityStore = ReturnType<typeof makeIntegrityStore>;
