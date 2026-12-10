import {
	type DataError,
	type DecodedPayload,
	type EventPayloadContext,
	type EventSource,
	type PayloadDecoder,
	type Projection,
	type StoredEvent,
	type SyncPayloadDecoder,
	type UpcasterRegistry,
	decodePayloads,
	decodeStoredEvent,
	effectPayloadDecoder,
	eventMetadata,
	eventPayloadContext,
	readablePayload,
	storageError,
	toSafeInteger,
} from "@lemol/framework/core";
import {
	SqliteAsyncDatabase,
	SqliteDatabase,
	eventSubjectsTableName,
} from "@lemol/framework/eventstore-sqlite";
import {
	type SubjectKeys,
	type SyncSubjectKeys,
	exportEventsOf,
	notCoveredProjections,
	type ProjectionExportServices,
	type SubjectEventRecord,
	type SubjectIndex,
	type SubjectQueryOptions,
	type SubjectsInRange,
	type SubjectReport,
} from "@lemol/framework/privacy";
import { Clock, Effect, Result, Schema } from "effect";

/**
 * What the log holds about one subject on SQLite — and on D1, Durable
 * Objects and libSQL, which all answer as `SqliteAsyncDatabase`. One row
 * per event and subject is written with each event; these read it back.
 *
 * @module privacy-sqlite/subjects
 */

export interface SqliteSubjectIndexOptions {
	/** The events table the index was derived from; `events` by default. */
	readonly eventsTable?: string | undefined;
	/** The index table; `<events>_subjects` by default. */
	readonly subjectsTable?: string | undefined;
	/** Every source that writes to the log, so its events decode. */
	readonly sources: ReadonlyArray<EventSource<any, "sync">>;
	/** Read models with an `export`: what they hold of the subject. */
	readonly projections?: ReadonlyArray<Projection<any, any, any>> | undefined;
}

interface EventRow {
	readonly global_seq: number | bigint | string;
	readonly event_id: string;
	readonly aggregate_type: string;
	readonly aggregate_id: string;
	readonly version: number | bigint | string;
	readonly event_type: string;
	readonly schema_version: number | bigint | string;
	readonly payload: string;
	readonly metadata: string;
	readonly occurred_at: string;
}

const EVENT_COLUMNS =
	"global_seq, event_id, aggregate_type, aggregate_id, version, event_type, schema_version, payload, metadata, occurred_at";

const INDEXED_COLUMNS =
	"e.global_seq, e.event_id, e.aggregate_type, e.aggregate_id, e.version, e.event_type, e.schema_version, e.payload, e.metadata, e.occurred_at, s.paths AS paths";

interface IndexedRow extends EventRow {
	readonly paths: string;
}

const toStoredEvent = (row: EventRow): StoredEvent => ({
	globalSeq: toSafeInteger(row.global_seq, "global_seq"),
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

const missingTable = (subjectsTable: string): DataError =>
	storageError(
		`The subject index ${subjectsTable} is missing: create it with makeEventSubjectsTableSql()`,
		undefined,
	);

interface SyncSourceReader {
	readonly aggregateType: string;
	readonly events: Schema.Codec<any, Schema.Json>;
	readonly schemaVersion: number;
	readonly upcasters: UpcasterRegistry;
	readonly decode: (
		payload: Schema.Json,
		context: EventPayloadContext,
	) => DecodedPayload;
}

const syncReadersOf = (
	sources: ReadonlyArray<EventSource<any, "sync">>,
): Effect.Effect<
	ReadonlyMap<string, SyncSourceReader>,
	never,
	SyncSubjectKeys
> =>
	Effect.forEach(
		sources,
		(source): Effect.Effect<SyncSourceReader, never, SyncSubjectKeys> => {
			if (source.protect === undefined) {
				const decoder: SyncPayloadDecoder | undefined = source.payload;

				return Effect.succeed({
					aggregateType: source.aggregateType,
					events: source.events,
					schemaVersion: source.schemaVersion,
					upcasters: source.upcasters ?? {},
					decode:
						decoder === undefined
							? (payload: Schema.Json) => payload
							: (payload: Schema.Json, context: EventPayloadContext) =>
									decoder.decode(payload, context),
				} satisfies SyncSourceReader);
			}

			const bound = source.protect.bind({
				aggregateType: source.aggregateType,
				events: source.events,
				subject: source.subject,
			});

			const face = (
				bound as {
					readonly syncTransform?:
						| Effect.Effect<SyncPayloadDecoder, never, SyncSubjectKeys>
						| undefined;
				}
			).syncTransform;

			if (face === undefined) {
				throw new Error(
					`${source.aggregateType} states a protection without a synchronous face: read its subjects through the asynchronous index`,
				);
			}

			return Effect.map(
				face,
				(decoder) =>
					({
						aggregateType: source.aggregateType,
						events: source.events,
						schemaVersion: source.schemaVersion,
						upcasters: source.upcasters ?? {},
						decode: (payload: Schema.Json, context: EventPayloadContext) =>
							decoder.decode(payload, context),
					}) satisfies SyncSourceReader,
			);
		},
	).pipe(
		Effect.map(
			(readers) =>
				new Map(readers.map((reader) => [reader.aggregateType, reader])),
		),
	);

const decodeSyncRow = (
	reader: SyncSourceReader,
	row: EventRow,
	paths: ReadonlyArray<string>,
): Effect.Effect<SubjectEventRecord | undefined, DataError> =>
	Effect.try({
		try: () => toStoredEvent(row),
		catch: (error) =>
			storageError(`Failed to read event ${row.event_id}`, error),
	}).pipe(
		Effect.flatMap((stored) => {
			const readable = readablePayload(
				reader.decode(stored.payload, eventPayloadContext(stored)),
			);

			if (readable === undefined) return Effect.succeed(undefined);

			const decoded = decodeStoredEvent(
				reader.events,
				reader.schemaVersion,
				reader.upcasters,
				{
					...stored,
					payload: readable.payload,
				},
			);

			if (Result.isFailure(decoded)) return Effect.fail(decoded.failure);

			return Effect.succeed({
				eventId: stored.eventId,
				globalSeq: stored.globalSeq,
				type: stored.eventType,
				at: stored.occurredAt.toISOString(),
				aggregate: [stored.aggregateType, stored.aggregateId] as const,
				metadata: eventMetadata(stored),
				paths,
				event: decoded.success as Schema.Json,
				erased: readable.erased,
			} satisfies SubjectEventRecord);
		}),
	);

const recordOf = (
	reader: SyncSourceReader | undefined,
	aggregateType: string,
	row: EventRow,
	paths: ReadonlyArray<string>,
): Effect.Effect<SubjectEventRecord | undefined, DataError> => {
	if (reader === undefined) {
		return Effect.fail(
			storageError(
				`No source registered for aggregate type ${aggregateType}: the subject index cannot decode its events`,
				undefined,
			),
		);
	}

	return decodeSyncRow(reader, row, paths);
};

/**
 * The subject index over a synchronous SQLite log. Reads the index the
 * repositories wrote, decodes through each source's synchronous face, and
 * answers what one subject's events, aggregates and export hold.
 */
export const makeSqliteSubjectIndex = <
	P extends Projection<any, any, any> = never,
>(
	options: Omit<SqliteSubjectIndexOptions, "projections"> & {
		readonly projections?: ReadonlyArray<P> | undefined;
	},
): Effect.Effect<
	SubjectIndex<ProjectionExportServices<P>>,
	never,
	SqliteDatabase | SyncSubjectKeys
> =>
	Effect.gen(function* () {
		const db = yield* SqliteDatabase;
		const eventsTable = options.eventsTable ?? "events";
		const subjectsTable =
			options.subjectsTable ?? eventSubjectsTableName(eventsTable);

		const readers = yield* syncReadersOf(options.sources);
		const projections = options.projections ?? [];

		const requireTable = (): DataError | undefined => {
			try {
				const found = db.get(
					"SELECT name FROM sqlite_master WHERE type = 'table' AND name = ?",
					subjectsTable,
				) as unknown;

				return found == null ? missingTable(subjectsTable) : undefined;
			} catch (error) {
				return storageError("Failed to read the subject index", error);
			}
		};

		const indexedRows = (
			subject: string,
		): Effect.Effect<ReadonlyArray<IndexedRow>, DataError> =>
			Effect.try({
				try: () =>
					db.all(
						`SELECT ${INDEXED_COLUMNS} FROM ${eventsTable} AS e JOIN ${subjectsTable} AS s ON s.event_id = e.event_id WHERE s.subject = ? ORDER BY e.global_seq ASC`,
						subject,
					) as ReadonlyArray<IndexedRow>,
				catch: (error): DataError =>
					storageError("Failed to read the subject index", error),
			});

		const actorRows = (
			subject: string,
		): Effect.Effect<ReadonlyArray<EventRow>, DataError> =>
			Effect.try({
				try: () =>
					db.all(
						`SELECT ${EVENT_COLUMNS} FROM ${eventsTable} WHERE json_extract(metadata, '$.actor') = ? ORDER BY global_seq ASC`,
						subject,
					) as ReadonlyArray<EventRow>,
				catch: (error): DataError =>
					storageError("Failed to read the subject's events", error),
			});

		const actorsIn = (
			from: number,
			to: number,
		): Effect.Effect<ReadonlyArray<string>, DataError> =>
			Effect.try({
				try: () =>
					(
						db.all(
							`SELECT DISTINCT json_extract(metadata, '$.actor') AS actor FROM ${eventsTable} WHERE global_seq >= ? AND global_seq <= ?`,
							from,
							to,
						) as ReadonlyArray<{ readonly actor: string | null }>
					)
						.map((row) => row.actor)
						.filter((actor): actor is string => actor !== null),
				catch: (error): DataError =>
					storageError("Failed to read the subject index", error),
			});

		const subjectEvents = (
			subject: string,
			query: SubjectQueryOptions = {},
		): Effect.Effect<ReadonlyArray<SubjectEventRecord>, DataError> =>
			Effect.gen(function* () {
				const missing = requireTable();

				if (missing !== undefined) return yield* Effect.fail(missing);

				const rows = yield* indexedRows(subject);

				const records: Array<SubjectEventRecord> = [];
				const seen = new Set<string>();

				for (const row of rows) {
					const record = yield* recordOf(
						readers.get(row.aggregate_type),
						row.aggregate_type,
						row,
						JSON.parse(row.paths) as ReadonlyArray<string>,
					);

					if (record !== undefined) {
						seen.add(row.event_id);
						records.push(record);
					}
				}

				if (query.actedAs === true) {
					const acted = yield* actorRows(subject);

					for (const row of acted) {
						if (seen.has(row.event_id)) continue;

						const record = yield* recordOf(
							readers.get(row.aggregate_type),
							row.aggregate_type,
							row,
							[],
						);

						if (record !== undefined) records.push(record);
					}

					records.sort((a, b) => a.globalSeq - b.globalSeq);
				}

				return records;
			});

		const aggregatesOf = (
			subject: string,
			query: SubjectQueryOptions = {},
		): Effect.Effect<ReadonlyArray<readonly [string, string]>, DataError> =>
			Effect.map(subjectEvents(subject, query), (records) => {
				const seen = new Set<string>();
				const aggregates: Array<readonly [string, string]> = [];

				for (const record of records) {
					const key = `${record.aggregate[0]}:${record.aggregate[1]}`;

					if (seen.has(key)) continue;

					seen.add(key);
					aggregates.push(record.aggregate);
				}

				return aggregates;
			});

		const subjectsIn = (
			range: SubjectsInRange,
		): Effect.Effect<ReadonlyArray<string>, DataError> =>
			Effect.gen(function* () {
				const missing = requireTable();

				if (missing !== undefined) return yield* Effect.fail(missing);

				const rows = yield* Effect.try({
					try: () =>
						db.all(
							`SELECT DISTINCT s.subject AS subject FROM ${subjectsTable} AS s JOIN ${eventsTable} AS e ON e.event_id = s.event_id WHERE e.global_seq >= ? AND e.global_seq <= ? ORDER BY subject ASC`,
							range.from,
							range.to,
						) as ReadonlyArray<{ readonly subject: string }>,
					catch: (error): DataError =>
						storageError("Failed to read the subject index", error),
				});

				const subjects = new Set(rows.map((row) => row.subject));

				if (range.actedAs === true) {
					for (const actor of yield* actorsIn(range.from, range.to)) {
						subjects.add(actor);
					}
				}

				return [...subjects].toSorted();
			});

		const exportSubject: SubjectIndex<
			ProjectionExportServices<P>
		>["exportSubject"] = (subject, query = {}) =>
			Effect.gen(function* () {
				const records = yield* subjectEvents(subject, query);
				const readModels: Record<string, unknown> = {};

				for (const projection of projections) {
					if (projection.export === undefined) continue;

					readModels[projection.name] = yield* projection.export(subject);
				}

				return {
					subject,
					exportedAt: new Date(yield* Clock.currentTimeMillis).toISOString(),
					events: exportEventsOf(records, query.full ?? false),
					readModels,
					notCovered: notCoveredProjections({
						projections,
						sources: options.sources,
					}),
				} satisfies SubjectReport;
			});

		return { subjectEvents, aggregatesOf, subjectsIn, exportSubject };
	});

interface AsyncSourceReader {
	readonly aggregateType: string;
	readonly events: Schema.Codec<any, Schema.Json>;
	readonly schemaVersion: number;
	readonly upcasters: UpcasterRegistry;
	readonly decoder: PayloadDecoder | undefined;
}

const asyncReadersOf = (
	sources: ReadonlyArray<EventSource<any>>,
): Effect.Effect<ReadonlyMap<string, AsyncSourceReader>, never, SubjectKeys> =>
	Effect.forEach(
		sources,
		(source): Effect.Effect<AsyncSourceReader, never, SubjectKeys> => {
			if (source.protect === undefined) {
				const decoder =
					source.payload === undefined
						? undefined
						: effectPayloadDecoder(source.payload);

				return Effect.succeed({
					aggregateType: source.aggregateType,
					events: source.events,
					schemaVersion: source.schemaVersion,
					upcasters: source.upcasters ?? {},
					decoder,
				} satisfies AsyncSourceReader);
			}

			const bound = source.protect.bind({
				aggregateType: source.aggregateType,
				events: source.events,
				subject: source.subject,
			});

			return Effect.map(
				bound.transform,
				(decoder) =>
					({
						aggregateType: source.aggregateType,
						events: source.events,
						schemaVersion: source.schemaVersion,
						upcasters: source.upcasters ?? {},
						decoder,
					}) satisfies AsyncSourceReader,
			);
		},
	).pipe(
		Effect.map(
			(readers) =>
				new Map(readers.map((reader) => [reader.aggregateType, reader])),
		),
	);

export interface SqliteAsyncSubjectIndexOptions {
	/** The events table the index was derived from; `events` by default. */
	readonly eventsTable?: string | undefined;
	/** The index table; `<events>_subjects` by default. */
	readonly subjectsTable?: string | undefined;
	/** Every source that writes to the log, so its events decode. */
	readonly sources: ReadonlyArray<EventSource<any>>;
	/** Read models with an `export`: what they hold of the subject. */
	readonly projections?: ReadonlyArray<Projection<any, any, any>> | undefined;
}

/**
 * The subject index over a log reached asynchronously — D1, Durable Objects
 * and libSQL among them. Reads the index the batches wrote, decodes through
 * each source's effectful face, and answers what one subject holds.
 */
export const makeSqliteAsyncSubjectIndex = <
	P extends Projection<any, any, any> = never,
>(
	options: Omit<SqliteAsyncSubjectIndexOptions, "projections"> & {
		readonly projections?: ReadonlyArray<P> | undefined;
	},
): Effect.Effect<
	SubjectIndex<ProjectionExportServices<P>>,
	never,
	SqliteAsyncDatabase | SubjectKeys
> =>
	Effect.gen(function* () {
		const db = yield* SqliteAsyncDatabase;
		const eventsTable = options.eventsTable ?? "events";
		const subjectsTable =
			options.subjectsTable ?? eventSubjectsTableName(eventsTable);

		const readers = yield* asyncReadersOf(options.sources);
		const projections = options.projections ?? [];

		const attempt = <A>(message: string, run: () => Promise<A>) =>
			Effect.tryPromise({
				try: run,
				catch: (error): DataError => storageError(message, error),
			});

		const requireTable = (): Effect.Effect<void, DataError> =>
			attempt("Failed to read the subject index", () =>
				db.get<{ readonly name: string } | undefined>(
					"SELECT name FROM sqlite_master WHERE type = 'table' AND name = ?",
					subjectsTable,
				),
			).pipe(
				Effect.flatMap((found) =>
					found == null
						? Effect.fail(missingTable(subjectsTable))
						: Effect.void,
				),
			);

		const decodeRows = (
			rows: ReadonlyArray<EventRow>,
			pathsById: ReadonlyMap<string, ReadonlyArray<string>>,
		): Effect.Effect<ReadonlyArray<SubjectEventRecord>, DataError> =>
			Effect.gen(function* () {
				const byType = new Map<string, Array<StoredEvent>>();

				for (const row of rows) {
					const stored = toStoredEvent(row);
					const group = byType.get(stored.aggregateType);

					if (group === undefined) {
						byType.set(stored.aggregateType, [stored]);
					} else {
						group.push(stored);
					}
				}

				const records: Array<SubjectEventRecord> = [];

				for (const [aggregateType, storedEvents] of byType) {
					const reader = readers.get(aggregateType);

					if (reader === undefined) {
						return yield* Effect.fail(
							storageError(
								`No source registered for aggregate type ${aggregateType}: the subject index cannot decode its events`,
								undefined,
							),
						);
					}

					const decoded = yield* decodePayloads(reader.decoder, storedEvents);

					for (const [index, stored] of storedEvents.entries()) {
						const readable = decoded[index];

						if (readable === undefined) continue;

						const event = decodeStoredEvent(
							reader.events,
							reader.schemaVersion,
							reader.upcasters,
							readable,
						);

						if (Result.isFailure(event)) {
							return yield* Effect.fail(event.failure);
						}

						records.push({
							eventId: stored.eventId,
							globalSeq: stored.globalSeq,
							type: stored.eventType,
							at: stored.occurredAt.toISOString(),
							aggregate: [stored.aggregateType, stored.aggregateId] as const,
							metadata: eventMetadata(stored),
							paths: pathsById.get(stored.eventId) ?? [],
							event: event.success as Schema.Json,
							erased: readable.erased ?? [],
						} satisfies SubjectEventRecord);
					}
				}

				return records.toSorted((a, b) => a.globalSeq - b.globalSeq);
			});

		const indexedRows = (
			subject: string,
		): Effect.Effect<ReadonlyArray<IndexedRow>, DataError> =>
			attempt("Failed to read the subject index", () =>
				db.all<IndexedRow>(
					`SELECT ${INDEXED_COLUMNS} FROM ${eventsTable} AS e JOIN ${subjectsTable} AS s ON s.event_id = e.event_id WHERE s.subject = ? ORDER BY e.global_seq ASC`,
					subject,
				),
			);

		const actorRows = (
			subject: string,
		): Effect.Effect<ReadonlyArray<EventRow>, DataError> =>
			attempt("Failed to read the subject's events", () =>
				db.all<EventRow>(
					`SELECT ${EVENT_COLUMNS} FROM ${eventsTable} WHERE json_extract(metadata, '$.actor') = ? ORDER BY global_seq ASC`,
					subject,
				),
			);

		const subjectEvents = (
			subject: string,
			query: SubjectQueryOptions = {},
		): Effect.Effect<ReadonlyArray<SubjectEventRecord>, DataError> =>
			Effect.gen(function* () {
				yield* requireTable();

				const rows = yield* indexedRows(subject);

				const pathsById = new Map(
					rows.map((row) => [
						row.event_id,
						JSON.parse(row.paths) as ReadonlyArray<string>,
					]),
				);

				const records = yield* decodeRows(rows, pathsById);

				if (query.actedAs !== true) return records;

				const seen = new Set(records.map((record) => record.eventId));
				const extra = yield* decodeRows(
					(yield* actorRows(subject)).filter((row) => !seen.has(row.event_id)),
					new Map(),
				);

				return [...records, ...extra].toSorted(
					(a, b) => a.globalSeq - b.globalSeq,
				);
			});

		const aggregatesOf = (
			subject: string,
			query: SubjectQueryOptions = {},
		): Effect.Effect<ReadonlyArray<readonly [string, string]>, DataError> =>
			Effect.map(subjectEvents(subject, query), (records) => {
				const seen = new Set<string>();
				const aggregates: Array<readonly [string, string]> = [];

				for (const record of records) {
					const key = `${record.aggregate[0]}:${record.aggregate[1]}`;

					if (seen.has(key)) continue;

					seen.add(key);
					aggregates.push(record.aggregate);
				}

				return aggregates;
			});

		const subjectsIn = (
			range: SubjectsInRange,
		): Effect.Effect<ReadonlyArray<string>, DataError> =>
			Effect.gen(function* () {
				yield* requireTable();

				const rows = yield* attempt("Failed to read the subject index", () =>
					db.all<{ readonly subject: string }>(
						`SELECT DISTINCT s.subject AS subject FROM ${subjectsTable} AS s JOIN ${eventsTable} AS e ON e.event_id = s.event_id WHERE e.global_seq >= ? AND e.global_seq <= ? ORDER BY subject ASC`,
						range.from,
						range.to,
					),
				);

				const subjects = new Set(rows.map((row) => row.subject));

				if (range.actedAs === true) {
					const acted = yield* attempt(
						"Failed to read the subject's events",
						() =>
							db.all<{ readonly actor: string | null }>(
								`SELECT DISTINCT json_extract(metadata, '$.actor') AS actor FROM ${eventsTable} WHERE global_seq >= ? AND global_seq <= ?`,
								range.from,
								range.to,
							),
					);

					for (const row of acted) {
						if (row.actor !== null) subjects.add(row.actor);
					}
				}

				return [...subjects].toSorted();
			});

		const exportSubject: SubjectIndex<
			ProjectionExportServices<P>
		>["exportSubject"] = (subject, query = {}) =>
			Effect.gen(function* () {
				const records = yield* subjectEvents(subject, query);
				const readModels: Record<string, unknown> = {};

				for (const projection of projections) {
					if (projection.export === undefined) continue;

					readModels[projection.name] = yield* projection.export(subject);
				}

				return {
					subject,
					exportedAt: new Date(yield* Clock.currentTimeMillis).toISOString(),
					events: exportEventsOf(records, query.full ?? false),
					readModels,
					notCovered: notCoveredProjections({
						projections,
						sources: options.sources,
					}),
				} satisfies SubjectReport;
			});

		return { subjectEvents, aggregatesOf, subjectsIn, exportSubject };
	});
