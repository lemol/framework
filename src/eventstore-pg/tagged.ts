import {
	type AppendCondition,
	type AppendConditionFailed,
	type ConditionTooLarge,
	type DataError,
	type EventMetadata,
	type EventQuery,
	type SequencedEvent,
	type TaggedEvent,
	type TaggedEventStore,
	type TaggedSequencedEvent,
	type PayloadTransform,
	type Protection,
	type PersonalSubject,
	refuseProtectWithPayload,
	refuseReservedAggregateType,
	type UpcasterRegistry,
	appendConditionFailed,
	conditionTags,
	decodePayloads,
	decodeStoredEvent,
	emptyMetadata,
	encodePayload,
	eventTypeOf,
	forgottenStream,
	personalTagsOf,
	serializationError,
	storageError,
	subjectForgotten,
	subjectsOfEvent,
	tagValue,
	toSafeInteger,
	untaggedConditionItem,
	underPrivacy,
} from "@lemol/framework/core";
import { Clock, Effect, Result, Schema } from "effect";
import { SqlClient } from "effect/sql/SqlClient";
import type { SqlError } from "effect/sql/SqlError";
import { isWriteConflict, toDataError } from "./errors";
import { positionOf, startPosition } from "./position";
import { type QueryPosition, matchingSequences } from "./query";
import { makePgEventStoreReader } from "./reader";
import {
	DEFAULT_EVENTS_TABLE,
	personalTagsTableName,
	quoteIdentifier,
	subjectsTableName,
	tagLocksTableName,
	tagsTableName,
} from "./schema";
import { transactional } from "./transaction";

export interface PgTaggedEventStoreConfig<Event, R = never> {
	readonly protect?: Protection<R> | undefined;
	readonly subject?: PersonalSubject | undefined;
	readonly tableName?: string | undefined;
	/**
	 * What the events are filed under in the log, each as a stream of its own:
	 * a projection reads them by it, as it reads an aggregate type's.
	 */
	readonly aggregateType: string;
	readonly events: Schema.Codec<Event, Schema.Json>;
	/** Stamped onto every event written from now on. */
	readonly schemaVersion: number;
	readonly upcasters?: UpcasterRegistry | undefined;
	/**
	 * Rewrites each payload after the codec and before the upcasters: see
	 * `PayloadTransform`. Its `encode` runs in the append's transaction, after
	 * the condition, so what it writes through the client commits with the
	 * events or not at all. A tagged event is a stream of its own: the
	 * context's aggregate id is the event's id.
	 */
	readonly payload?: PayloadTransform | undefined;
	/** Which instant the event happened at; the clock's now when omitted. */
	readonly occurredAt?: ((event: Event) => Date) | undefined;
}

/**
 * Tagged events in the Postgres log, read by query and appended on condition.
 * A query reads every committed event, and its position is exact: see
 * `QueryPosition`.
 *
 * `appendIf` is atomic with whatever else the caller's transaction does, and,
 * when it fails, a savepoint of it. It relies on READ COMMITTED, Postgres's
 * default: its check is a statement of its own after the locks, which sees
 * what the writers it waited for committed only if each statement takes a
 * new snapshot.
 */
export type PgTaggedEventStore<Event> = TaggedEventStore<Event, QueryPosition>;

interface PendingEvent {
	readonly ordinal: number;
	readonly event_id: string;
	readonly event_type: string;
	readonly payload: Schema.Json;
	readonly occurred_at: string;
	readonly tags: ReadonlyArray<string>;
	readonly personal: ReadonlyArray<{
		readonly tag: string;
		readonly subject: string;
	}>;
}

interface AppendedRow {
	readonly global_seq: number | bigint | string;
	readonly transaction_text: string;
	readonly event_id: string;
}

const uniqueSorted = (values: Iterable<string>): ReadonlyArray<string> =>
	[...new Set(values)].toSorted();

export const makePgTaggedEventStore = <Event, R = never>(
	config: PgTaggedEventStoreConfig<Event, R>,
): Effect.Effect<PgTaggedEventStore<Event>, DataError, SqlClient | R> =>
	Effect.suspend(() => {
		refuseProtectWithPayload(config);
		refuseReservedAggregateType(config);

		return Effect.flatMap(Effect.service(SqlClient), (client) =>
			Effect.flatMap(
				underPrivacy(config, { store: client, face: "transform" }),
				(placed) => {
					const protect: Protection<any> | undefined = placed.config.protect;

					if (protect === undefined) {
						return makePgTaggedStore({
							...placed.config,
							protect: undefined,
							...(placed.payload === undefined
								? {}
								: { payload: placed.payload as PayloadTransform }),
						});
					}

					const bound = protect.bind({
						aggregateType: config.aggregateType,
						events: config.events,
						subject: config.subject,
					});

					return Effect.flatMap(bound.transform, (payload) =>
						makePgTaggedStore({
							...placed.config,
							protect: undefined,
							payload,
						}),
					);
				},
			),
		);
	});

const makePgTaggedStore = Effect.fnUntraced(function* <Event>(
	config: PgTaggedEventStoreConfig<Event>,
): Effect.fn.Return<PgTaggedEventStore<Event>, DataError, SqlClient> {
	const client = yield* SqlClient;
	const sql = client.withoutTransforms();
	const tableName = config.tableName ?? DEFAULT_EVENTS_TABLE;

	// A log made before tags lacks their tables: say how to add them, rather
	// than fail on the first append.
	const [present] = yield* sql<{ readonly found: boolean }>`
		SELECT to_regclass(${quoteIdentifier(tagsTableName(tableName))}) IS NOT NULL
			AND to_regclass(${quoteIdentifier(tagLocksTableName(tableName))}) IS NOT NULL AS found
	`.pipe(Effect.mapError(toDataError("Failed to find the tags tables")));

	if (present?.found !== true) {
		return yield* Effect.fail(
			storageError(
				`Tagged events need the tables ${tagsTableName(tableName)} and ${tagLocksTableName(tableName)}: run installPgEventStore, or add a migration from makePgEventTagsTableSql`,
				undefined,
			),
		);
	}

	const reader = yield* makePgEventStoreReader(tableName);
	const tables = { events: tableName, tags: tagsTableName(tableName) };

	// A positive probe is cached: every append would otherwise pay a round
	// trip to `to_regclass`. An absence is probed again, so a table created
	// later is indexed from then on without rebuilding the store.
	let subjectIndexPresent = false;
	let personalTagsPresent = false;
	const table = sql(tableName);
	const tags = sql(tables.tags);
	const locks = sql(tagLocksTableName(tableName));
	const personalTags = sql(personalTagsTableName(tableName));
	const upcasters = config.upcasters ?? {};
	const aggregateType = config.aggregateType;
	const transform = config.payload;

	const query = Effect.fn("TaggedEventStore.query")(function* (
		eventQuery: EventQuery,
		after?: QueryPosition,
	) {
		const result = yield* reader.query(eventQuery, after);
		const events: Array<SequencedEvent<Event, QueryPosition>> = [];

		// The whole read at once, before the upcasters. An event whose
		// subject is forgotten is left out of what the decision folds.
		const readable = yield* decodePayloads(transform, result.events);

		for (const stored of readable) {
			if (stored === undefined) continue;

			const decoded = decodeStoredEvent(
				config.events,
				config.schemaVersion,
				upcasters,
				stored,
			);

			if (Result.isFailure(decoded)) return yield* Effect.fail(decoded.failure);

			events.push({
				event: decoded.success,
				stored,
				tags: stored.tags,
				position: positionOf(stored),
			});
		}

		return { events, position: result.position };
	});

	/** Creates the rows of these tags that are missing, in tag order. */
	const createTags = (keys: ReadonlyArray<string>) => sql`
		INSERT INTO ${locks} (tag)
		SELECT k.tag FROM jsonb_array_elements_text(${JSON.stringify(keys)}::text::jsonb) AS k(tag)
		ORDER BY k.tag
		ON CONFLICT (tag) DO NOTHING
	`;

	/**
	 * The rows of these tags, locked in tag order. `forget` deletes the row of
	 * a tag it left no event under; one deleted between the insert and the
	 * lock is made again and locked, so no append goes on without its rows.
	 */
	const lockTags = (
		keys: ReadonlyArray<string>,
		mode: "UPDATE" | "SHARE",
	): Effect.Effect<void, SqlError> =>
		Effect.gen(function* () {
			const locked = yield* sql<{ readonly tag: string }>`
				SELECT tag FROM ${locks}
				WHERE tag IN (SELECT jsonb_array_elements_text(${JSON.stringify(keys)}::text::jsonb))
				ORDER BY tag
				FOR ${sql.literal(mode)}
			`;

			if (locked.length === keys.length) return;

			const found = new Set(locked.map((row) => row.tag));
			const missing = keys.filter((key) => !found.has(key));

			yield* createTags(missing);
			yield* lockTags(missing, mode);
		});

	const appendIf = Effect.fn("TaggedEventStore.appendIf")(function* (
		events: ReadonlyArray<TaggedEvent<Event>>,
		condition?: AppendCondition<QueryPosition>,
		metadata: EventMetadata = emptyMetadata,
	): Effect.fn.Return<
		ReadonlyArray<TaggedSequencedEvent<Event, QueryPosition>>,
		DataError | AppendConditionFailed | ConditionTooLarge
	> {
		if (condition) {
			const untagged = untaggedConditionItem(condition.failIfEventsMatch);

			if (untagged !== undefined) return yield* Effect.die(new Error(untagged));
		}

		if (events.length === 0) return [];

		const now = new Date(yield* Clock.currentTimeMillis);
		const pending: PendingEvent[] = [];

		for (const [ordinal, { event, tags }] of events.entries()) {
			const encoded = Schema.encodeResult(config.events)(event);

			if (Result.isFailure(encoded)) {
				return yield* Effect.fail(
					serializationError(
						`Failed to encode ${eventTypeOf(event)}: ${encoded.failure.message}`,
						encoded.failure,
					),
				);
			}

			pending.push({
				ordinal,
				event_id: crypto.randomUUID(),
				event_type: eventTypeOf(event),
				payload: encoded.success,
				occurred_at: (config.occurredAt?.(event) ?? now).toISOString(),
				tags: uniqueSorted(tags.map(tagValue)),
				personal: personalTagsOf(tags),
			});
		}

		const personalSubjects = uniqueSorted(
			pending.flatMap((event) => event.personal.map((each) => each.subject)),
		);

		if (personalSubjects.length > 0 && !personalTagsPresent) {
			const [found] = yield* sql<{ readonly present: boolean }>`
				SELECT to_regclass(${quoteIdentifier(personalTagsTableName(tableName))}) IS NOT NULL AS present
			`.pipe(
				Effect.mapError(toDataError("Failed to find the personal tags table")),
			);

			if (found?.present !== true) {
				return yield* Effect.fail(
					storageError(
						`A personal tag needs the table ${personalTagsTableName(tableName)}: run installPgEventStore, or add a migration from makePgEventTagsTableSql`,
						undefined,
					),
				);
			}

			personalTagsPresent = true;
		}

		const exclusive = condition
			? conditionTags(condition.failIfEventsMatch)
			: [];

		const shared = uniqueSorted(pending.flatMap((event) => event.tags)).filter(
			(tag) => !exclusive.includes(tag),
		);

		const every = uniqueSorted([...exclusive, ...shared]);

		// Two appends that both had to wait lose the race to each other as a
		// deadlock; Postgres picks one to fail, and that one decides again.
		const failed = (cause: unknown) =>
			condition
				? appendConditionFailed(condition.failIfEventsMatch, cause)
				: storageError("Failed to append tagged events", cause);

		const mapError =
			(message: string) =>
			(error: SqlError): DataError | AppendConditionFailed =>
				isWriteConflict(error) ? failed(error) : toDataError(message)(error);

		const body = Effect.gen(function* () {
			// Before any tag is locked: `forget` holds a subject's lock while it
			// deletes their tags, so a personal tag either commits before it
			// or waits and reads the marker. `forget` never waits on a writer
			// holding this lock with one of its tags, so the order cannot
			// deadlock.
			if (personalSubjects.length > 0) {
				for (const subject of personalSubjects) {
					yield* sql`SELECT pg_advisory_xact_lock_shared(hashtext(${`${forgottenStream}/${subject}`}))`.pipe(
						Effect.mapError(mapError("Failed to lock the tag's subject")),
					);
				}

				const [gone] = yield* sql<{ readonly subject: string }>`
					SELECT aggregate_id AS subject FROM ${table}
					WHERE aggregate_type = ${forgottenStream}
						AND event_type = 'SubjectForgotten'
						AND aggregate_id IN (SELECT jsonb_array_elements_text(${JSON.stringify(personalSubjects)}::text::jsonb))
					LIMIT 1
				`.pipe(Effect.mapError(mapError("Failed to read the tag's subject")));

				if (gone !== undefined) {
					const event = pending.find((each) =>
						each.personal.some((tag) => tag.subject === gone.subject),
					)!;

					return yield* Effect.fail(
						subjectForgotten(aggregateType, event.event_id, event.event_id),
					);
				}
			}

			if (every.length > 0) {
				yield* createTags(every).pipe(
					Effect.mapError(mapError("Failed to lock the tags")),
				);

				// Writers of a tag share its row; a condition on it waits for them
				// all, and they for it.
				if (exclusive.length > 0) {
					yield* lockTags(exclusive, "UPDATE").pipe(
						Effect.mapError(mapError("Failed to lock the tags")),
					);
				}

				if (shared.length > 0) {
					yield* lockTags(shared, "SHARE").pipe(
						Effect.mapError(mapError("Failed to lock the tags")),
					);
				}
			}

			// A statement after the locks: under READ COMMITTED it sees what
			// every writer it waited for committed.
			if (condition) {
				const found = yield* sql<{ readonly found: boolean }>`
					SELECT EXISTS (${matchingSequences(
						sql,
						tables,
						condition.failIfEventsMatch,
						condition.after ?? startPosition,
					)}) AS found
				`.pipe(Effect.mapError(mapError("Failed to check the condition")));

				if (found[0]?.found === true) {
					return yield* Effect.fail(
						appendConditionFailed(condition.failIfEventsMatch, undefined),
					);
				}
			}

			// After the condition, in the same transaction: what the transform
			// writes beside the events commits with them, or not at all.
			const written: ReadonlyArray<PendingEvent> =
				transform === undefined
					? pending
					: yield* Effect.forEach(pending, (each) =>
							Effect.map(
								encodePayload(transform, each.payload, {
									kind: "event",
									aggregateType,
									aggregateId: each.event_id,
									eventType: each.event_type,
									schemaVersion: config.schemaVersion,
									eventId: each.event_id,
								}),
								(payload) => ({ ...each, payload }),
							),
						);

			const rows = yield* sql<AppendedRow>`
				WITH pending AS (
					SELECT * FROM jsonb_to_recordset(${JSON.stringify(written)}::text::jsonb)
						AS p(ordinal integer, event_id uuid, event_type text, payload jsonb, occurred_at timestamptz, tags jsonb, personal jsonb)
				), inserted AS (
					INSERT INTO ${table}
						(event_id, aggregate_type, aggregate_id, version, event_type, schema_version, payload, metadata, occurred_at)
					SELECT p.event_id, ${aggregateType}::text, p.event_id::text, 1, p.event_type,
						${config.schemaVersion}::integer, coalesce(p.payload, 'null'::jsonb), ${JSON.stringify(metadata)}::text::jsonb, p.occurred_at
					FROM pending AS p
					ORDER BY p.ordinal
					RETURNING global_seq, transaction_id, event_id
				), tagged AS (
					INSERT INTO ${tags} (global_seq, tag, transaction_id)
					SELECT i.global_seq, t.tag, i.transaction_id
					FROM inserted AS i
					JOIN pending AS p ON p.event_id = i.event_id
					CROSS JOIN LATERAL jsonb_array_elements_text(p.tags) AS t(tag)
				)${
					personalSubjects.length === 0
						? sql``
						: sql`, personal AS (
					INSERT INTO ${personalTags} (global_seq, tag, subject)
					SELECT i.global_seq, t.tag, t.subject
					FROM inserted AS i
					JOIN pending AS p ON p.event_id = i.event_id
					CROSS JOIN LATERAL jsonb_to_recordset(p.personal) AS t(tag text, subject text)
				)`
				}
				SELECT i.global_seq, i.transaction_id::text AS transaction_text, i.event_id::text AS event_id
				FROM inserted AS i
			`.pipe(Effect.mapError(mapError("Failed to append tagged events")));

			const subjects = sql(subjectsTableName(tableName));
			const subjectsNameLiteral = sql.literal(
				`'${subjectsTableName(tableName).replaceAll("'", "''")}'`,
			);

			// The index commits with the events, in the same transaction, or
			// not at all: a failed append leaves none. An old store without
			// the table still appends its events.
			if (!subjectIndexPresent) {
				const indexCheck = yield* sql<{ readonly present: boolean }>`
					SELECT to_regclass(${subjectsNameLiteral}) IS NOT NULL AS present
				`.pipe(Effect.mapError(mapError("Failed to read the subject index")));

				subjectIndexPresent = indexCheck[0]?.present === true;
			}

			if (subjectIndexPresent) {
				// One statement for the whole append: N events with K subjects
				// cost one round trip, not N times K.
				const indexed: Array<{
					readonly event_id: string;
					readonly subject: string;
					readonly paths: ReadonlyArray<string>;
				}> = [];

				for (const event of pending) {
					for (const entry of subjectsOfEvent({
						events: config.events,
						subject: config.subject,
						eventType: event.event_type,
						payload: event.payload,
						aggregateId: event.event_id,
					})) {
						indexed.push({
							event_id: event.event_id,
							subject: entry.subject,
							paths: entry.paths,
						});
					}
				}

				if (indexed.length > 0) {
					yield* sql`
						INSERT INTO ${subjects} (event_id, subject, paths)
						SELECT r.event_id, r.subject, r.paths
						FROM jsonb_to_recordset(${JSON.stringify(indexed)}::text::jsonb)
							AS r(event_id uuid, subject text, paths jsonb)
						ON CONFLICT DO NOTHING
					`.pipe(Effect.mapError(mapError("Failed to index the subjects")));
				}
			}

			return [rows, written] as const;
		});

		const [inserted, written] = yield* transactional(
			sql,
			"Failed to append tagged events",
		)(body);

		const byEventId = new Map(inserted.map((row) => [row.event_id, row]));

		return yield* Effect.try({
			try: () =>
				written.map((each): TaggedSequencedEvent<Event, QueryPosition> => {
					const row = byEventId.get(each.event_id);

					if (!row) {
						throw new Error(`Event ${each.event_id} was not returned`);
					}

					return {
						event: events[each.ordinal]?.event as Event,
						stored: {
							globalSeq: toSafeInteger(row.global_seq, "global_seq"),
							eventId: each.event_id,
							aggregateType,
							aggregateId: each.event_id,
							version: 1,
							eventType: each.event_type,
							schemaVersion: config.schemaVersion,
							payload: each.payload,
							metadata: JSON.parse(JSON.stringify(metadata)) as Schema.Json,
							occurredAt: new Date(each.occurred_at),
						},
						tags: each.tags,
						position: {
							transactionId: BigInt(row.transaction_text),
							globalSeq: toSafeInteger(row.global_seq, "global_seq"),
						},
					};
				}),
			catch: (error) =>
				storageError("Failed to read back the appended events", error),
		});
	});

	return { aggregateType, transactionBinding: client, query, appendIf };
});
