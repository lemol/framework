import {
	type DataError,
	type EventSource,
	type PayloadDecoder,
	type PersonalSubject,
	type Projection,
	type StoredEvent,
	type UpcasterRegistry,
	decodePayloads,
	decodeStoredEvent,
	effectPayloadDecoder,
	eventMetadata,
	oneAccessCall,
	readingFor,
	storageError,
	subjectPaths,
} from "@lemol/framework/core";
import { subjectsTableName } from "@lemol/framework/eventstore-pg";
import {
	EVENT_COLUMNS,
	decodeRows,
	toPgStoredEvent,
	type EventRow,
} from "@lemol/framework/eventstore-pg";
import {
	type SubjectKeys,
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

interface SourceReader {
	readonly aggregateType: string;
	readonly events: Schema.Codec<any, Schema.Json>;
	readonly schemaVersion: number;
	readonly subject: PersonalSubject | undefined;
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
					subject: source.subject,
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
						subject: source.subject,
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
		const columns = sql.literal(EVENT_COLUMNS);

		const asDataError =
			(message: string) =>
			(error: unknown): DataError =>
				storageError(message, error);

		// A positive probe is cached: every read would otherwise pay a round
		// trip to `to_regclass`. An absence is probed again, so a table
		// created later starts serving reads without a new index.
		let tablePresent = false;

		const requireTable = (): Effect.Effect<void, DataError> => {
			if (tablePresent) return Effect.void;

			return sql<{ readonly present: boolean }>`
				SELECT to_regclass(${subjectsLiteral}) IS NOT NULL AS present
			`.pipe(
				Effect.mapError(asDataError("Failed to read the subject index")),
				Effect.flatMap((rows) => {
					if (rows[0]?.present !== true) {
						return Effect.fail(missingTable(subjectsTable));
					}

					tablePresent = true;

					return Effect.void;
				}),
			);
		};

		const decodePage = (
			rows: ReadonlyArray<EventRow>,
			target: string,
		): Effect.Effect<ReadonlyArray<SubjectEventRecord>, DataError> =>
			Effect.gen(function* () {
				const stored = yield* decodeRows(
					rows,
					toPgStoredEvent,
					"Failed to read the subject index",
				);

				const byType = new Map<
					string,
					Array<{ readonly stored: StoredEvent; readonly position: number }>
				>();

				for (const [position, event] of stored.entries()) {
					const group = byType.get(event.aggregateType);

					if (group === undefined) {
						byType.set(event.aggregateType, [{ stored: event, position }]);
					} else {
						group.push({ stored: event, position });
					}
				}

				const placed: Array<SubjectEventRecord | undefined> = Array.from({
					length: stored.length,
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

						// The paths come from the current declarations over the
						// decoded, upcast event — never from what the index
						// stored at write time.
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
							paths: subjectPaths({
								events: reader.events,
								subject: reader.subject,
								eventType: entry.stored.eventType,
								payload: event.success,
								aggregateId: entry.stored.aggregateId,
								target,
							}),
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

		// The subject's events in the log's own order — `transaction_id`,
		// then `global_seq` — in one query: the index finds them, and
		// `actedAs` unions what the subject did.
		const indexedEvents = (
			subject: string,
			actedAs: boolean,
		): Effect.Effect<ReadonlyArray<EventRow>, DataError> =>
			(actedAs
				? sql<EventRow>`
					SELECT ${columns} FROM ${events} WHERE event_id IN (SELECT event_id FROM ${index} WHERE subject = ${subject}) OR metadata->>'actor' = ${subject} ORDER BY transaction_id, global_seq ASC
				`
				: sql<EventRow>`
					SELECT ${columns} FROM ${events} WHERE event_id IN (SELECT event_id FROM ${index} WHERE subject = ${subject}) ORDER BY transaction_id, global_seq ASC
				`
			).pipe(Effect.mapError(asDataError("Failed to read the subject index")));

		// Every field it opens is recorded as read for this subject's export,
		// once per subject for the whole call.
		const subjectEvents = (
			subject: string,
			query: SubjectQueryOptions = {},
		): Effect.Effect<ReadonlyArray<SubjectEventRecord>, DataError> =>
			Effect.gen(function* () {
				yield* requireTable();

				const rows = yield* indexedEvents(subject, query.actedAs === true);

				return yield* decodePage(rows, subject);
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

				const rows = yield* (
					actedAs
						? sql<{
								readonly aggregate_type: string;
								readonly aggregate_id: string;
							}>`
							SELECT aggregate_type, aggregate_id FROM ${events} WHERE event_id IN (SELECT event_id FROM ${index} WHERE subject = ${subject}) OR metadata->>'actor' = ${subject} GROUP BY aggregate_type, aggregate_id ORDER BY MIN(global_seq) ASC
						`
						: sql<{
								readonly aggregate_type: string;
								readonly aggregate_id: string;
							}>`
							SELECT aggregate_type, aggregate_id FROM ${events} WHERE event_id IN (SELECT event_id FROM ${index} WHERE subject = ${subject}) GROUP BY aggregate_type, aggregate_id ORDER BY MIN(global_seq) ASC
						`
				).pipe(
					Effect.mapError(asDataError("Failed to read the subject index")),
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
			}).pipe(readingFor({ export: subject }), oneAccessCall);

		return { subjectEvents, aggregatesOf, subjectsIn, exportSubject };
	});
