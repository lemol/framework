import {
	type DataError,
	type EventSource,
	type PayloadDecoder,
	type Projection,
	type StoredEvent,
	type UpcasterRegistry,
	decodePayloads,
	decodeStoredEvent,
	effectPayloadDecoder,
	eventMetadata,
	storageError,
	toSafeInteger,
} from "@lemol/framework/core";
import { subjectsTableName } from "@lemol/framework/eventstore-pg";
import {
	type SubjectKeys,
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
import { SqlClient } from "effect/sql/SqlClient";

/**
 * What the log holds about one subject on Postgres. One row per event and
 * subject is written with each event, in its transaction; these read it back
 * through the `SqlClient` in context.
 *
 * @module privacy-pg/subjects
 */

export interface PgSubjectIndexOptions {
	/** The events table the index was derived from; `events` by default. */
	readonly eventsTable?: string | undefined;
	/** The index table; `<events>_subjects` by default. */
	readonly subjectsTable?: string | undefined;
	/** Every source that writes to the log, so its events decode. */
	readonly sources: ReadonlyArray<EventSource<any>>;
	/** Read models with an `export`: what they hold of the subject. */
	readonly projections?: ReadonlyArray<Projection<any, any, any>> | undefined;
}

const missingTable = (subjectsTable: string): DataError =>
	storageError(
		`The subject index ${subjectsTable} is missing: create it with makePgEventSubjectsTableSql()`,
		undefined,
	);

interface SubjectEventRow {
	readonly global_seq: string;
	readonly event_id: string;
	readonly aggregate_type: string;
	readonly aggregate_id: string;
	readonly version: string;
	readonly event_type: string;
	readonly schema_version: string;
	/** JSONB parsed or as text: one driver parses, the other does not. */
	readonly payload: unknown;
	readonly metadata: unknown;
	readonly occurred_at: string;
	readonly paths: unknown;
}

const INDEXED_COLUMNS =
	"e.global_seq::text AS global_seq, e.event_id::text AS event_id, e.aggregate_type, e.aggregate_id, e.version::text AS version, e.event_type, e.schema_version::text AS schema_version, e.payload, e.metadata, e.occurred_at::text AS occurred_at, s.paths AS paths";

const EVENT_COLUMNS =
	"global_seq::text AS global_seq, event_id::text AS event_id, aggregate_type, aggregate_id, version::text AS version, event_type, schema_version::text AS schema_version, payload, metadata, occurred_at::text AS occurred_at";

interface SourceReader {
	readonly aggregateType: string;
	readonly events: Schema.Codec<any, Schema.Json>;
	readonly schemaVersion: number;
	readonly upcasters: UpcasterRegistry;
	readonly decoder: PayloadDecoder | undefined;
}

const readersOf = (
	sources: ReadonlyArray<EventSource<any>>,
): Effect.Effect<ReadonlyMap<string, SourceReader>, never, SubjectKeys> =>
	Effect.forEach(
		sources,
		(source): Effect.Effect<SourceReader, never, SubjectKeys> => {
			if (source.protect === undefined) {
				return Effect.succeed({
					aggregateType: source.aggregateType,
					events: source.events,
					schemaVersion: source.schemaVersion,
					upcasters: source.upcasters ?? {},
					decoder:
						source.payload === undefined
							? undefined
							: effectPayloadDecoder(source.payload),
				} satisfies SourceReader);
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
					}) satisfies SourceReader,
			);
		},
	).pipe(
		Effect.map(
			(readers) =>
				new Map(readers.map((reader) => [reader.aggregateType, reader])),
		),
	);

/**
 * The subject index over the Postgres log. Reads the index the repositories
 * wrote, decodes through each source's effectful face, and answers what one
 * subject's events, aggregates and export hold.
 */
export const makePgSubjectIndex = <P extends Projection<any, any, any> = never>(
	options: Omit<PgSubjectIndexOptions, "projections"> & {
		readonly projections?: ReadonlyArray<P> | undefined;
	},
): Effect.Effect<
	SubjectIndex<ProjectionExportServices<P>>,
	never,
	SqlClient | SubjectKeys
> =>
	Effect.gen(function* () {
		const sql = (yield* SqlClient).withoutTransforms();
		const eventsTableName = options.eventsTable ?? "events";
		const subjectsTable =
			options.subjectsTable ?? subjectsTableName(eventsTableName);

		const events = sql(eventsTableName);
		const index = sql(subjectsTable);
		const subjectsLiteral = sql.literal(
			`'${subjectsTable.replaceAll("'", "''")}'`,
		);

		const readers = yield* readersOf(options.sources);
		const projections = options.projections ?? [];

		const asDataError =
			(message: string) =>
			(error: unknown): DataError =>
				storageError(message, error);

		const requireTable = (): Effect.Effect<void, DataError> =>
			sql<{ readonly present: boolean }>`
				SELECT to_regclass(${subjectsLiteral}) IS NOT NULL AS present
			`.pipe(
				Effect.mapError(asDataError("Failed to read the subject index")),
				Effect.flatMap((rows) =>
					rows[0]?.present === true
						? Effect.void
						: Effect.fail(missingTable(subjectsTable)),
				),
			);

		const jsonOf = (value: unknown): Schema.Json =>
			typeof value === "string"
				? (JSON.parse(value) as Schema.Json)
				: (value as Schema.Json);

		const storedOf = (
			row: SubjectEventRow,
		): Effect.Effect<StoredEvent, DataError> =>
			Effect.try({
				try: (): StoredEvent => ({
					globalSeq: toSafeInteger(row.global_seq, "global_seq"),
					eventId: row.event_id,
					aggregateType: row.aggregate_type,
					aggregateId: row.aggregate_id,
					version: toSafeInteger(row.version, "version"),
					eventType: row.event_type,
					schemaVersion: toSafeInteger(row.schema_version, "schema_version"),
					payload: jsonOf(row.payload),
					metadata: jsonOf(row.metadata),
					occurredAt: new Date(row.occurred_at),
				}),
				catch: (error) =>
					storageError(`Failed to read event ${row.event_id}`, error),
			});

		const pathsOf = (row: SubjectEventRow): ReadonlyArray<string> =>
			jsonOf(row.paths) as ReadonlyArray<string>;

		const decodePage = (
			rows: ReadonlyArray<SubjectEventRow>,
			withPaths: (row: SubjectEventRow) => ReadonlyArray<string>,
		): Effect.Effect<ReadonlyArray<SubjectEventRecord>, DataError> =>
			Effect.gen(function* () {
				const byType = new Map<
					string,
					Array<{ readonly stored: StoredEvent; readonly row: SubjectEventRow }>
				>();

				for (const row of rows) {
					const stored = yield* storedOf(row);
					const group = byType.get(stored.aggregateType);

					if (group === undefined) {
						byType.set(stored.aggregateType, [{ stored, row }]);
					} else {
						group.push({ stored, row });
					}
				}

				const records: Array<SubjectEventRecord> = [];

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

					for (const [position, entry] of group.entries()) {
						const readable = decoded[position];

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
							eventId: entry.stored.eventId,
							globalSeq: entry.stored.globalSeq,
							type: entry.stored.eventType,
							at: entry.stored.occurredAt.toISOString(),
							aggregate: [
								entry.stored.aggregateType,
								entry.stored.aggregateId,
							] as const,
							metadata: eventMetadata(entry.stored),
							paths: withPaths(entry.row),
							event: event.success as Schema.Json,
							erased: readable.erased ?? [],
						} satisfies SubjectEventRecord);
					}
				}

				return records.toSorted((a, b) => a.globalSeq - b.globalSeq);
			});

		const subjectEvents = (
			subject: string,
			query: SubjectQueryOptions = {},
		): Effect.Effect<ReadonlyArray<SubjectEventRecord>, DataError> =>
			Effect.gen(function* () {
				yield* requireTable();

				const rows = yield* sql<SubjectEventRow>`
					SELECT ${sql.literal(INDEXED_COLUMNS)} FROM ${events} AS e JOIN ${index} AS s ON s.event_id = e.event_id WHERE s.subject = ${subject} ORDER BY e.transaction_id, e.global_seq ASC
				`.pipe(
					Effect.mapError(asDataError("Failed to read the subject index")),
				);

				const records = yield* decodePage(rows, pathsOf);

				if (query.actedAs !== true) return records;

				const acted = yield* sql<SubjectEventRow>`
					SELECT ${sql.literal(EVENT_COLUMNS)}, '' AS paths FROM ${events} WHERE metadata->>'actor' = ${subject} ORDER BY transaction_id, global_seq ASC
				`.pipe(
					Effect.mapError(asDataError("Failed to read the subject's events")),
				);

				const seen = new Set(records.map((record) => record.eventId));
				const extra = yield* decodePage(
					acted.filter((row) => !seen.has(row.event_id)),
					() => [],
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

				const rows = yield* sql<{ readonly subject: string }>`
					SELECT DISTINCT s.subject AS subject FROM ${index} AS s JOIN ${events} AS e ON e.event_id = s.event_id WHERE e.global_seq >= ${range.from} AND e.global_seq <= ${range.to} ORDER BY subject ASC
				`.pipe(
					Effect.mapError(asDataError("Failed to read the subject index")),
				);

				const subjects = new Set(rows.map((row) => row.subject));

				if (range.actedAs === true) {
					const acted = yield* sql<{ readonly actor: string | null }>`
						SELECT DISTINCT metadata->>'actor' AS actor FROM ${events} WHERE global_seq >= ${range.from} AND global_seq <= ${range.to}
					`.pipe(
						Effect.mapError(asDataError("Failed to read the subject index")),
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
