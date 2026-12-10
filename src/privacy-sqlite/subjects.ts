import {
	type DataError,
	type DecodedPayload,
	type EventPayloadContext,
	type EventSource,
	type PayloadDecoder,
	type PersonalSubject,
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
	oneAccessCall,
	readingFor,
	storageError,
	subjectPaths,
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
	encodeExportEvent,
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
	readonly subject: PersonalSubject | undefined;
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
					subject: source.subject,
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
						subject: source.subject,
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
	target: string,
): Effect.Effect<SubjectEventRecord | undefined, DataError> =>
	Effect.try({
		try: () => toStoredEvent(row),
		catch: (error) =>
			storageError(`Failed to read event ${row.event_id}`, error),
	}).pipe(
		// Lifted, so a failure the decoder throws — a field that does not
		// authenticate, a read that needs a reader — fails typed.
		Effect.flatMap((stored) =>
			Effect.map(
				effectPayloadDecoder({
					decode: (payload, context) =>
						reader.decode(payload, context as EventPayloadContext),
				}).decode(stored.payload, eventPayloadContext(stored)),
				(
					decoded,
				): {
					readonly stored: StoredEvent;
					readonly decoded: DecodedPayload;
				} => ({
					stored,
					decoded,
				}),
			),
		),
		Effect.flatMap(({ stored, decoded: decodedPayload }) => {
			const readable = readablePayload(decodedPayload);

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

			// The paths come from the current declarations over the decoded,
			// upcast event — never from what the index stored at write time,
			// which names the fields as an older declaration did.
			const paths = subjectPaths({
				events: reader.events,
				subject: reader.subject,
				eventType: stored.eventType,
				payload: decoded.success,
				aggregateId: stored.aggregateId,
				target,
			});

			return Effect.map(
				encodeExportEvent(reader.events, decoded.success, stored.eventId),
				(event) =>
					({
						eventId: stored.eventId,
						globalSeq: stored.globalSeq,
						type: stored.eventType,
						at: stored.occurredAt.toISOString(),
						aggregate: [stored.aggregateType, stored.aggregateId] as const,
						metadata: eventMetadata(stored),
						paths,
						event,
						erased: readable.erased,
					}) satisfies SubjectEventRecord,
			);
		}),
	);

const recordOf = (
	reader: SyncSourceReader | undefined,
	aggregateType: string,
	row: EventRow,
	target: string,
): Effect.Effect<SubjectEventRecord | undefined, DataError> => {
	if (reader === undefined) {
		return Effect.fail(
			storageError(
				`No source registered for aggregate type ${aggregateType}: the subject index cannot decode its events`,
				undefined,
			),
		);
	}

	return decodeSyncRow(reader, row, target);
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

		// A positive probe is cached: every read would otherwise pay a round
		// trip to `sqlite_master`. An absence is probed again, so a table
		// created later starts serving reads without a new index.
		let tablePresent = false;

		const requireTable = (): DataError | undefined => {
			if (tablePresent) return undefined;

			try {
				const found = db.get(
					"SELECT name FROM sqlite_master WHERE type = 'table' AND name = ?",
					subjectsTable,
				) as unknown;

				if (found == null) return missingTable(subjectsTable);

				tablePresent = true;

				return undefined;
			} catch (error) {
				return storageError("Failed to read the subject index", error);
			}
		};

		// The subject's events in log order, in one query: the index finds
		// them, and `actedAs` unions what the subject did, without a second
		// read and a re-sort.
		const eventRows = (
			subject: string,
			actedAs: boolean,
		): Effect.Effect<ReadonlyArray<EventRow>, DataError> =>
			Effect.try({
				try: () =>
					db.all(
						`SELECT ${EVENT_COLUMNS} FROM ${eventsTable} WHERE event_id IN (SELECT event_id FROM ${subjectsTable} WHERE subject = ?)${actedAs ? " OR json_extract(metadata, '$.actor') = ?" : ""} ORDER BY global_seq ASC`,
						...(actedAs ? [subject, subject] : [subject]),
					) as ReadonlyArray<EventRow>,
				catch: (error): DataError =>
					storageError("Failed to read the subject index", error),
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

				const rows = yield* eventRows(subject, query.actedAs === true);
				const records: Array<SubjectEventRecord> = [];

				for (const row of rows) {
					const record = yield* recordOf(
						readers.get(row.aggregate_type),
						row.aggregate_type,
						row,
						subject,
					);

					if (record !== undefined) records.push(record);
				}

				return records;
			}).pipe(readingFor({ export: subject }), oneAccessCall);

		// No decoding: an aggregate counts whether or not its events still
		// decode — a forgotten event reads as erased, but it still names the
		// aggregate the erasure has to sweep. `MIN(global_seq)` keeps log
		// order without reading the events.
		const aggregatesOf = (
			subject: string,
			query: SubjectQueryOptions = {},
		): Effect.Effect<ReadonlyArray<readonly [string, string]>, DataError> =>
			Effect.gen(function* () {
				const missing = requireTable();

				if (missing !== undefined) return yield* Effect.fail(missing);

				const actedAs = query.actedAs === true;

				const rows = yield* Effect.try({
					try: () =>
						db.all(
							`SELECT aggregate_type, aggregate_id FROM ${eventsTable} WHERE event_id IN (SELECT event_id FROM ${subjectsTable} WHERE subject = ?)${actedAs ? " OR json_extract(metadata, '$.actor') = ?" : ""} GROUP BY aggregate_type, aggregate_id ORDER BY MIN(global_seq) ASC`,
							...(actedAs ? [subject, subject] : [subject]),
						) as ReadonlyArray<{
							readonly aggregate_type: string;
							readonly aggregate_id: string;
						}>,
					catch: (error): DataError =>
						storageError("Failed to read the subject index", error),
				});

				return rows.map(
					(row) =>
						[row.aggregate_type, row.aggregate_id] as unknown as readonly [
							string,
							string,
						],
				);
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
			}).pipe(readingFor({ export: subject }), oneAccessCall);

		return { subjectEvents, aggregatesOf, subjectsIn, exportSubject };
	});

interface AsyncSourceReader {
	readonly aggregateType: string;
	readonly events: Schema.Codec<any, Schema.Json>;
	readonly schemaVersion: number;
	readonly subject: PersonalSubject | undefined;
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
					subject: source.subject,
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
						subject: source.subject,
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

		// A positive probe is cached: every read would otherwise pay a round
		// trip to `sqlite_master`. An absence is probed again, so a table
		// created later starts serving reads without a new index.
		let tablePresent = false;

		const requireTable = (): Effect.Effect<void, DataError> => {
			if (tablePresent) return Effect.void;

			return attempt("Failed to read the subject index", () =>
				db.get<{ readonly name: string } | undefined>(
					"SELECT name FROM sqlite_master WHERE type = 'table' AND name = ?",
					subjectsTable,
				),
			).pipe(
				Effect.flatMap((found) => {
					if (found == null) {
						return Effect.fail(missingTable(subjectsTable));
					}

					tablePresent = true;

					return Effect.void;
				}),
			);
		};

		const decodeRows = (
			rows: ReadonlyArray<EventRow>,
			target: string,
		): Effect.Effect<ReadonlyArray<SubjectEventRecord>, DataError> =>
			Effect.gen(function* () {
				const byType = new Map<
					string,
					Array<{ readonly stored: StoredEvent; readonly position: number }>
				>();

				for (const [position, row] of rows.entries()) {
					const stored = toStoredEvent(row);
					const group = byType.get(stored.aggregateType);

					if (group === undefined) {
						byType.set(stored.aggregateType, [{ stored, position }]);
					} else {
						group.push({ stored, position });
					}
				}

				const placed: Array<SubjectEventRecord | undefined> = Array.from({
					length: rows.length,
				});

				for (const [aggregateType, group] of byType) {
					const reader = readers.get(aggregateType);

					if (reader === undefined) {
						return yield* Effect.fail(
							storageError(
								`No source registered for aggregate type ${aggregateType}: the subject index cannot decode its events`,
								undefined,
							),
						);
					}

					const decoded = yield* decodePayloads(
						reader.decoder,
						group.map((entry) => entry.stored),
					);

					for (const [index, entry] of group.entries()) {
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

						// The paths come from the current declarations over the
						// decoded, upcast event — never from what the index
						// stored at write time.
						const paths = subjectPaths({
							events: reader.events,
							subject: reader.subject,
							eventType: entry.stored.eventType,
							payload: event.success,
							aggregateId: entry.stored.aggregateId,
							target,
						});

						placed[entry.position] = {
							eventId: entry.stored.eventId,
							globalSeq: entry.stored.globalSeq,
							type: entry.stored.eventType,
							at: entry.stored.occurredAt.toISOString(),
							aggregate: [
								entry.stored.aggregateType,
								entry.stored.aggregateId,
							] as const,
							metadata: eventMetadata(entry.stored),
							paths,
							event: yield* encodeExportEvent(
								reader.events,
								event.success,
								entry.stored.eventId,
							),
							erased: readable.erased ?? [],
						} satisfies SubjectEventRecord;
					}
				}

				// The rows arrived in log order and each record kept its
				// position, so no re-sort can disturb it.
				return placed.filter(
					(record): record is SubjectEventRecord => record !== undefined,
				);
			});

		// The subject's events in log order, in one query: the index finds
		// them, and `actedAs` unions what the subject did, without a second
		// read and a re-sort.
		const eventRows = (
			subject: string,
			actedAs: boolean,
		): Effect.Effect<ReadonlyArray<EventRow>, DataError> =>
			attempt("Failed to read the subject index", () =>
				db.all<EventRow>(
					`SELECT ${EVENT_COLUMNS} FROM ${eventsTable} WHERE event_id IN (SELECT event_id FROM ${subjectsTable} WHERE subject = ?)${actedAs ? " OR json_extract(metadata, '$.actor') = ?" : ""} ORDER BY global_seq ASC`,
					...(actedAs ? [subject, subject] : [subject]),
				),
			);

		const subjectEvents = (
			subject: string,
			query: SubjectQueryOptions = {},
		): Effect.Effect<ReadonlyArray<SubjectEventRecord>, DataError> =>
			Effect.gen(function* () {
				yield* requireTable();

				const rows = yield* eventRows(subject, query.actedAs === true);

				return yield* decodeRows(rows, subject);
			}).pipe(readingFor({ export: subject }), oneAccessCall);

		// No decoding: an aggregate counts whether or not its events still
		// decode — a forgotten event reads as erased, but it still names the
		// aggregate the erasure has to sweep. `MIN(global_seq)` keeps log
		// order without reading the events.
		const aggregatesOf = (
			subject: string,
			query: SubjectQueryOptions = {},
		): Effect.Effect<ReadonlyArray<readonly [string, string]>, DataError> =>
			Effect.gen(function* () {
				yield* requireTable();

				const actedAs = query.actedAs === true;

				const rows = yield* attempt("Failed to read the subject index", () =>
					db.all<{
						readonly aggregate_type: string;
						readonly aggregate_id: string;
					}>(
						`SELECT aggregate_type, aggregate_id FROM ${eventsTable} WHERE event_id IN (SELECT event_id FROM ${subjectsTable} WHERE subject = ?)${actedAs ? " OR json_extract(metadata, '$.actor') = ?" : ""} GROUP BY aggregate_type, aggregate_id ORDER BY MIN(global_seq) ASC`,
						...(actedAs ? [subject, subject] : [subject]),
					),
				);

				return rows.map(
					(row) =>
						[row.aggregate_type, row.aggregate_id] as unknown as readonly [
							string,
							string,
						],
				);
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
			}).pipe(readingFor({ export: subject }), oneAccessCall);

		return { subjectEvents, aggregatesOf, subjectsIn, exportSubject };
	});
