import {
	type Aggregate,
	type DataError,
	type EffectRepository,
	type EventMetadata,
	SpanAttributes,
	Spans,
	type PayloadTransform,
	type PersonalSubject,
	type Protection,
	type UpcasterRegistry,
	type AggregateIdFormatter,
	aggregateIdFormatterOf,
	aggregateSpanAttributes,
	bindAggregateIdFormatter,
	concurrencyConflict,
	decodePayloads,
	decodeStoredEvent,
	encodePayload,
	oneAccessCall,
	eventTypeOf,
	readablePayload,
	refuseProtectWithPayload,
	refuseReservedAggregateType,
	forgottenStream,
	serializationError,
	storageError,
	streamDeleted,
	subjectForgotten,
	subjectsOfEvent,
	onHold,
	toSafeInteger,
	underPrivacy,
} from "@lemol/framework/core";
import { Clock, Effect, Result, Schema } from "effect";
import { SqlClient } from "effect/sql/SqlClient";
import { toDataError, toStreamError } from "./errors";
import type { PgStoredEvent } from "./position";
import {
	EVENT_COLUMNS,
	type EventRow,
	decodeRows,
	toPgStoredEvent,
} from "./rows";
import {
	DEFAULT_EVENTS_TABLE,
	DEFAULT_SNAPSHOTS_TABLE,
	quoteIdentifier,
	subjectsTableName,
	tombstonesTableName,
} from "./schema";
import { transactional } from "./transaction";

/** A snapshot that lost to a newer one: rolls back what its transform wrote. */
const superseded = { _tag: "SnapshotSuperseded" } as const;

type Superseded = typeof superseded;

export interface PgSnapshotConfig<State> {
	readonly tableName?: string | undefined;
	readonly codec: Schema.Codec<State, Schema.Json>;
	readonly schemaVersion: number;
	/** Write a snapshot once a load has replayed at least this many events. */
	readonly every: number;
}

export interface PgRepositoryConfig<
	Id extends string,
	State,
	Event,
	R = never,
> {
	readonly tableName?: string | undefined;
	readonly aggregateType: string;
	readonly events: Schema.Codec<Event, Schema.Json>;
	/** Stamped onto every event written from now on. */
	readonly schemaVersion: number;
	readonly upcasters?: UpcasterRegistry | undefined;
	/**
	 * Rewrites each payload after the codec and before the upcasters, and
	 * each snapshot with it: see `PayloadTransform`. Its `encode` runs in the
	 * append's transaction, so what it writes through the client commits with
	 * the events or not at all.
	 */
	readonly payload?: PayloadTransform | undefined;
	/**
	 * Protects the declared fields of the events, and of the snapshot codec,
	 * at rest: `encrypted()` in `privacy`. Built over the declarations when
	 * the repository is made, and needs what it needs, `SubjectKeys` for
	 * `encrypted()`. Not beside `payload`.
	 */
	readonly protect?: Protection<R> | undefined;
	/** The subject the source states once, as `personalFields` reads it. */
	readonly subject?: PersonalSubject | undefined;
	readonly evolve: (state: State, event: Event) => State;
	readonly initial: (id: Id) => State;
	/** Which instant the event happened at; the clock's now when omitted. */
	readonly occurredAt?: ((event: Event) => Date) | undefined;
	readonly snapshots?: PgSnapshotConfig<State> | undefined;
	/**
	 * The retention holds table `tombstone` consults; `retention_holds` by
	 * default, as `installPgErasure` creates it. While a hold stands over
	 * the id — its own subject hold, or an aggregate hold over this
	 * aggregate — `tombstone` changes nothing and fails with `OnHold`.
	 */
	readonly holdsTable?: string | undefined;
}

export interface PgRepository<
	Id extends string,
	State,
	Event,
> extends EffectRepository<Id, State, Event> {
	/**
	 * `save`, returning what was written. Everything a statement of the caller's
	 * transaction does is atomic with it, so a bus appends here and hands the
	 * stored events straight to projections in the same transaction. Their
	 * payloads are as stored: after the payload transform, when there is one.
	 *
	 * Losing a race fails with `ConcurrencyConflict`. As with any failed
	 * statement in Postgres, an enclosing transaction can then only roll back;
	 * wrap the call in the client's `withTransaction` to confine the failure to a
	 * savepoint instead.
	 */
	readonly append: (
		id: Id,
		expectedVersion: number,
		events: ReadonlyArray<Event>,
		metadata: EventMetadata,
	) => Effect.Effect<ReadonlyArray<PgStoredEvent>, DataError>;
	/**
	 * Marks an aggregate's events archived: readers and subscriptions skip
	 * them unless asked, while `load` still reads them. The flag is per
	 * event, so events appended afterwards stay live. Fails with
	 * `StreamDeleted` on a tombstoned id; archiving an unknown id is a
	 * no-op. An update, not an insert, so the log's order, horizon and every
	 * checkpoint survive it.
	 */
	readonly archive: (id: Id) => Effect.Effect<void, DataError>;
	/**
	 * Deletes an aggregate's events and its snapshot row, and leaves a
	 * marker row so the id cannot be used again: `load`, `save` and
	 * `archive` fail with `StreamDeleted` from then on. Say goodbye with
	 * an event of the consumer's own first — a tombstoned consumer that is
	 * still behind never sees what it missed, and the store does not check
	 * for that farewell. Idempotent. While a hold stands over the id, it
	 * changes nothing and fails with `OnHold` instead.
	 */
	readonly tombstone: (id: Id) => Effect.Effect<void, DataError>;
}

interface AppendedRow {
	readonly global_seq: number | bigint | string;
	readonly transaction_text: string;
	readonly event_id: string;
	readonly version: number | bigint | string;
	readonly recorded_at: Date | string;
}

interface SnapshotRow {
	readonly version: number | bigint | string;
	readonly schema_version: number | bigint | string;
	readonly payload: string;
}

interface PendingEvent {
	readonly event_id: string;
	readonly version: number;
	readonly event_type: string;
	readonly payload: Schema.Json;
	readonly occurred_at: string;
}

/**
 * A repository over the events table. With `protect`, its transform is made
 * here, over the source's declarations and the snapshot codec's, and the
 * repository needs what the protection needs.
 */
export const makePgRepository = <Id extends string, State, Event, R = never>(
	config: PgRepositoryConfig<Id, State, Event, R>,
): Effect.Effect<PgRepository<Id, State, Event>, never, SqlClient | R> =>
	Effect.suspend(() => {
		refuseProtectWithPayload(config);
		refuseReservedAggregateType(config);

		// The preset in force, if any: its protection where the config states
		// none, its retention, and the check that holds the repository to it.
		return Effect.flatMap(Effect.service(SqlClient), (client) =>
			Effect.flatMap(
				underPrivacy(config, { store: client, face: "transform" }),
				(placed) => {
					const protect: Protection<any> | undefined = placed.config.protect;

					if (protect === undefined) {
						return makeRepository(
							{
								...placed.config,
								...(placed.payload === undefined
									? {}
									: { payload: placed.payload as PayloadTransform }),
							},
							placed.aggregateIds,
						);
					}

					const bound = protect.bind({
						aggregateType: config.aggregateType,
						events: config.events,
						subject: config.subject,
						snapshots: config.snapshots?.codec,
					});

					return Effect.flatMap(bound.transform, (payload) =>
						makeRepository(
							{ ...placed.config, protect: undefined, payload },
							placed.aggregateIds,
						),
					);
				},
			),
		);
	});

const makeRepository = Effect.fnUntraced(function* <
	Id extends string,
	State,
	Event,
>(
	config: PgRepositoryConfig<Id, State, Event, any>,
	aggregateIds?: AggregateIdFormatter | undefined,
): Effect.fn.Return<PgRepository<Id, State, Event>, never, SqlClient> {
	const client = yield* SqlClient;
	// The store's policy, read once: what is in context when a load runs
	// does not change it. Under a preset, the one it holds the source to.
	const formatId = aggregateIds ?? aggregateIdFormatterOf(client);
	const sql = client.withoutTransforms();
	const eventsTableName = config.tableName ?? DEFAULT_EVENTS_TABLE;
	const table = sql(eventsTableName);
	const columns = sql.literal(EVENT_COLUMNS);
	const upcasters = config.upcasters ?? {};
	const aggregateType = config.aggregateType;
	const snapshots = config.snapshots;
	const transform = config.payload;

	const snapshotTable = sql(snapshots?.tableName ?? DEFAULT_SNAPSHOTS_TABLE);
	const tombstones = sql(tombstonesTableName(eventsTableName));
	const subjects = sql(subjectsTableName(eventsTableName));
	const subjectsNameLiteral = sql.literal(
		`'${subjectsTableName(eventsTableName).replaceAll("'", "''")}'`,
	);

	// The privacy layer's holds table, by default where it installs it: the
	// probe is silent while it is missing, so a store without erasure keeps
	// working.
	const holdsTableName = config.holdsTable ?? "retention_holds";
	const holdsTable = sql(holdsTableName);
	const holdsNameLiteral = sql.literal(
		`'${quoteIdentifier(holdsTableName).replaceAll("'", "''")}'`,
	);

	// A positive probe is cached: every save would otherwise pay a round trip
	// to `to_regclass`. An absence is probed again, so a table created later
	// is indexed from then on without rebuilding the repository.
	let subjectIndexPresent = false;

	/**
	 * One aggregate's turn: an exclusive lock for `tombstone`, a shared one
	 * for writers. The lock is taken in the transaction, before the statement,
	 * so the statement reads committed rows after every holder finished: a
	 * save racing a tombstone either lands first and is deleted with the rest,
	 * or waits and is refused. A lock in the statement itself would not do:
	 * Postgres takes the statement's snapshot before waiting on it.
	 *
	 * The relation half of the key is the resolved relation's OID, not its
	 * name: `to_regclass(...)::text` spells the same table `events` through
	 * one `search_path` and `myschema.events` through another, but the OID
	 * is one number either way. When the table is gone there is nothing to
	 * race on, and the key falls back to the spelling.
	 *
	 * The same statement reads the transaction's isolation level, so the hot
	 * path pays no second round trip for it.
	 */
	const acquireAggregateLock = Effect.fnUntraced(function* (
		id: Id,
		exclusive: boolean,
	): Effect.fn.Return<string, DataError> {
		const key = `${aggregateType}:${id}`;
		const relation = sql.literal(
			`'${quoteIdentifier(eventsTableName).replaceAll("'", "''")}'`,
		);

		const rows = yield* (
			exclusive
				? sql<{ readonly transaction_isolation: string }>`
					SELECT current_setting('transaction_isolation') AS transaction_isolation,
						pg_advisory_xact_lock(hashtext(coalesce(to_regclass(${relation}::text)::oid::text, ${eventsTableName})), hashtext(${key})) AS locked
				`
				: sql<{ readonly transaction_isolation: string }>`
					SELECT current_setting('transaction_isolation') AS transaction_isolation,
						pg_advisory_xact_lock_shared(hashtext(coalesce(to_regclass(${relation}::text)::oid::text, ${eventsTableName})), hashtext(${key})) AS locked
				`
		).pipe(Effect.mapError(toDataError(`Failed to lock aggregate ${id}`)));

		return rows[0]?.transaction_isolation ?? "read committed";
	});

	/**
	 * Lifecycle writes need the calling transaction to see what just
	 * committed: under `REPEATABLE READ` or `SERIALIZABLE` its snapshot is
	 * fixed when the transaction starts, so a tombstone that commits after
	 * that stays invisible and a version-zero save lands on a reserved id.
	 * Refused, while the check still runs in the caller's own transaction:
	 * on the lock paths the level comes back with the lock statement, and
	 * `archive` — which takes no lock — reads it on its own.
	 */
	const refuseUnlessReadCommitted = (
		id: Id,
		isolation: string | undefined,
	): Effect.Effect<void, DataError> =>
		isolation !== undefined && isolation !== "read committed"
			? Effect.fail(
					storageError(
						`Cannot write aggregate ${id} from a ${isolation} transaction: lifecycle writes need READ COMMITTED, so a tombstone that commits first stays visible`,
						undefined,
					),
				)
			: Effect.void;

	const refuseFixedSnapshot = Effect.fnUntraced(function* (
		id: Id,
	): Effect.fn.Return<void, DataError> {
		const rows = yield* sql<{ readonly transaction_isolation: string }>`
			SHOW transaction_isolation
		`.pipe(
			Effect.mapError(toDataError(`Failed to save events for aggregate ${id}`)),
		);

		yield* refuseUnlessReadCommitted(id, rows[0]?.transaction_isolation);
	});

	/** Whether the id is reserved by a tombstone. */
	const isTombstoned = Effect.fnUntraced(function* (
		id: Id,
	): Effect.fn.Return<boolean, DataError> {
		const rows = yield* sql<{ readonly tombstoned: number | string | bigint }>`
			SELECT 1 AS tombstoned FROM ${tombstones}
			WHERE aggregate_type = ${aggregateType} AND aggregate_id = ${id}
		`.pipe(
			Effect.mapError(
				toDataError(`Failed to read tombstones for aggregate ${id}`),
			),
		);

		return rows.length > 0;
	});

	const fresh = (id: Id) => ({ state: config.initial(id), version: 0 });

	const readSnapshot = Effect.fnUntraced(function* (
		id: Id,
	): Effect.fn.Return<{ state: State; version: number }, DataError> {
		if (!snapshots) return fresh(id);

		const rows = yield* sql<SnapshotRow>`
			SELECT version, schema_version, payload::text AS payload
			FROM ${snapshotTable}
			WHERE aggregate_type = ${aggregateType} AND aggregate_id = ${id}
		`.pipe(
			Effect.mapError(
				toDataError(`Failed to read snapshot for aggregate ${id}`),
			),
		);

		const row = rows[0];

		// A snapshot is a cache, so a stale schema version is discarded rather
		// than upcast — the log is always sufficient to rebuild it.
		if (
			!row ||
			toSafeInteger(row.schema_version, "schema_version") !==
				snapshots.schemaVersion
		) {
			return fresh(id);
		}

		const version = toSafeInteger(row.version, "version");
		const stored = JSON.parse(row.payload) as Schema.Json;

		// The snapshot holds decoded state, so it went through the transform
		// as the events did: a forgotten subject's is no more readable.
		const readable = readablePayload(
			transform === undefined
				? stored
				: yield* transform.decode(stored, {
						kind: "snapshot",
						aggregateType,
						aggregateId: id,
						schemaVersion: snapshots.schemaVersion,
						version,
					}),
		);

		if (readable === undefined) {
			return yield* Effect.fail(subjectForgotten(aggregateType, id));
		}

		const decoded = Schema.decodeUnknownResult(snapshots.codec)(
			readable.payload,
		);

		if (Result.isFailure(decoded)) {
			return yield* Effect.fail(
				serializationError(
					`Failed to decode snapshot for aggregate ${id}: ${decoded.failure.message}`,
					decoded.failure,
				),
			);
		}

		return { state: decoded.success, version };
	});

	const writeSnapshot = Effect.fnUntraced(function* (
		snapshots: PgSnapshotConfig<State>,
		id: Id,
		version: number,
		state: State,
	): Effect.fn.Return<void, DataError> {
		const encoded = Schema.encodeResult(snapshots.codec)(state);

		if (Result.isFailure(encoded)) {
			return yield* Effect.fail(
				serializationError(
					`Failed to encode snapshot for aggregate ${id}: ${encoded.failure.message}`,
					encoded.failure,
				),
			);
		}

		// Two loads can race here; whichever saw more of the stream wins.
		//
		// The guard refuses a tombstoned id in the same statement, and the
		// shared lock holds a racing tombstone off until the write is done, so
		// a load that started before a tombstone never resurrects its snapshot
		// row. When the tombstone won, the load fails with `StreamDeleted`
		// rather than returning events that are gone.
		//
		// A snapshot is a cache: under a fixed snapshot the write is skipped
		// rather than refused, so a plain `load` keeps working there — it
		// simply rebuilds from the log again next time.
		//
		// The transform encodes before the statement decides whether this
		// snapshot wins, so a snapshot that loses rolls back what it wrote: a
		// superseded snapshot leaves nothing behind. One whose subject was
		// forgotten meanwhile is not written, and the load fails.
		yield* transactional(
			sql,
			`Failed to write snapshot for aggregate ${id}`,
		)(
			Effect.gen(function* () {
				const isolation = yield* acquireAggregateLock(id, false);

				if (isolation !== "read committed") {
					return;
				}

				const payload =
					transform === undefined
						? encoded.success
						: yield* encodePayload(transform, encoded.success, {
								kind: "snapshot",
								aggregateType,
								aggregateId: id,
								schemaVersion: snapshots.schemaVersion,
								version,
							});

				const rows = yield* sql<{ readonly version: number }>`
					INSERT INTO ${snapshotTable} (aggregate_type, aggregate_id, version, schema_version, payload, created_at)
					SELECT ${aggregateType}, ${id}, ${version}, ${snapshots.schemaVersion}, ${JSON.stringify(payload)}::text::jsonb, now()
					WHERE NOT EXISTS (
						SELECT 1 FROM ${tombstones}
						WHERE aggregate_type = ${aggregateType}::text
							AND aggregate_id = ${id}::text
					)
					ON CONFLICT (aggregate_type, aggregate_id) DO UPDATE
					SET version = excluded.version,
						schema_version = excluded.schema_version,
						payload = excluded.payload,
						created_at = excluded.created_at
					WHERE ${snapshotTable}.version < excluded.version
						OR ${snapshotTable}.schema_version <> excluded.schema_version
					RETURNING version
				`.pipe(
					Effect.mapError(
						toDataError(`Failed to write snapshot for aggregate ${id}`),
					),
				);

				if (yield* isTombstoned(id)) {
					return yield* Effect.fail(streamDeleted(id));
				}

				// Superseded: without a transform nothing else was written, and
				// the transaction commits as before.
				if (rows.length === 0 && transform !== undefined) {
					return yield* Effect.fail(superseded);
				}
			}),
		).pipe(
			Effect.catchIf(
				(error): error is Superseded => error === superseded,
				() => Effect.void,
			),
		);
	});

	const load = Effect.fn(Spans.load)(function* (
		id: Id,
	): Effect.fn.Return<Aggregate<Id, State>, DataError> {
		yield* Effect.annotateCurrentSpan(
			aggregateSpanAttributes(formatId, id, {
				[SpanAttributes.aggregateType]: aggregateType,
			}),
		);

		const seed = yield* readSnapshot(id);

		const rows = yield* sql<EventRow>`
			SELECT ${columns} FROM ${table}
			WHERE aggregate_type = ${aggregateType}
				AND aggregate_id = ${id}
				AND version > ${seed.version}
			ORDER BY version ASC
		`.pipe(
			Effect.mapError(toDataError(`Failed to read events for aggregate ${id}`)),
		);

		const stored = yield* decodeRows(
			rows,
			toPgStoredEvent,
			`Failed to read events for aggregate ${id}`,
		);

		// Every event of the load at once, before the upcasters.
		const readable = yield* decodePayloads(transform, stored);

		let state = seed.state;
		let version = seed.version;

		for (const [index, event] of readable.entries()) {
			if (event === undefined) {
				return yield* Effect.fail(
					subjectForgotten(aggregateType, id, stored[index]?.eventId),
				);
			}

			const decoded = decodeStoredEvent(
				config.events,
				config.schemaVersion,
				upcasters,
				event,
			);

			if (Result.isFailure(decoded)) {
				return yield* Effect.fail(decoded.failure);
			}

			state = config.evolve(state, decoded.success);
			version = event.version;
		}

		if (snapshots && stored.length >= snapshots.every) {
			yield* writeSnapshot(snapshots, id, version, state);
		}

		// A tombstone that committed while the stream was read leaves no
		// events behind, and without this look the load would return the
		// initial state for an aggregate that had events. Read the marker
		// after the stream — and after every snapshot write — before
		// reporting.
		if (yield* isTombstoned(id)) {
			return yield* Effect.fail(streamDeleted(id));
		}

		return { id, version, state };
		// The snapshot and the tail are one read: a subject opened in both is
		// recorded once.
	}, oneAccessCall);

	const append = Effect.fn(Spans.append)(function* (
		id: Id,
		expectedVersion: number,
		events: ReadonlyArray<Event>,
		metadata: EventMetadata,
	): Effect.fn.Return<ReadonlyArray<PgStoredEvent>, DataError> {
		yield* Effect.annotateCurrentSpan(
			aggregateSpanAttributes(formatId, id, {
				[SpanAttributes.aggregateType]: aggregateType,
				[SpanAttributes.aggregateVersion]: expectedVersion,
				[SpanAttributes.eventCount]: events.length,
			}),
		);

		const now = new Date(yield* Clock.currentTimeMillis);
		const pending: PendingEvent[] = [];

		for (const [index, event] of events.entries()) {
			const encoded = Schema.encodeResult(config.events)(event);

			if (Result.isFailure(encoded)) {
				return yield* Effect.fail(
					serializationError(
						`Failed to encode ${eventTypeOf(event)} for aggregate ${id}: ${encoded.failure.message}`,
						encoded.failure,
					),
				);
			}

			pending.push({
				event_id: crypto.randomUUID(),
				version: expectedVersion + index + 1,
				event_type: eventTypeOf(event),
				payload: encoded.success,
				occurred_at: (config.occurredAt?.(event) ?? now).toISOString(),
			});
		}

		// One statement, so it is all of the events or none. The guard refuses
		// to write past a version that is not there, which a unique index alone
		// would allow; the index still settles a race between two writers.
		//
		// It also refuses to build on a version written by a newer transaction.
		// A transaction that got its id early — it wrote something else first —
		// can still load what a later one committed, and the log is ordered by
		// transaction: writing here would file this version ahead of the one it
		// follows. As a conflict, the retry runs in a transaction that is newer.
		//
		// And it refuses a tombstoned id in the same statement, so no event
		// lands after the marker that reserves the id commits, however the
		// two race. The shared lock takes the aggregate's turn first: a racing
		// tombstone either commits first and the guard refuses, or waits until
		// the rows are committed and deletes them with the rest.
		//
		// The transform encodes in the same transaction, after the lock: what
		// it writes beside the events commits with them, and a conflict or a
		// tombstone, refused below before the transaction ends, takes it back.
		const [inserted, written] = yield* transactional(
			sql,
			`Failed to save events for aggregate ${id}`,
		)(
			Effect.gen(function* () {
				const isolation = yield* acquireAggregateLock(id, false);

				yield* refuseUnlessReadCommitted(id, isolation);

				// An empty batch writes nothing, but it still writes to the
				// id: the tombstone guard below has to refuse it, or a
				// reserved id reports success.
				if (events.length === 0) {
					if (yield* isTombstoned(id)) {
						return yield* Effect.fail(streamDeleted(id));
					}

					return [[], pending] as const;
				}

				const written: ReadonlyArray<PendingEvent> =
					transform === undefined
						? pending
						: yield* Effect.forEach(pending, (event) =>
								Effect.map(
									encodePayload(transform, event.payload, {
										kind: "event",
										aggregateType,
										aggregateId: id,
										eventType: event.event_type,
										schemaVersion: config.schemaVersion,
										eventId: event.event_id,
									}),
									(payload) => ({ ...event, payload }),
								),
							);

				const rows = yield* sql<AppendedRow>`
					INSERT INTO ${table}
						(event_id, aggregate_type, aggregate_id, version, event_type, schema_version, payload, metadata, occurred_at)
					SELECT e.event_id, ${aggregateType}::text, ${id}::text, e.version, e.event_type,
						${config.schemaVersion}::integer, coalesce(e.payload, 'null'::jsonb), ${JSON.stringify(metadata)}::text::jsonb, e.occurred_at
					FROM jsonb_to_recordset(${JSON.stringify(written)}::text::jsonb)
						AS e(event_id uuid, version integer, event_type text, payload jsonb, occurred_at timestamptz)
					WHERE (
						${expectedVersion}::integer = 0
						OR EXISTS (
							SELECT 1 FROM ${table}
							WHERE aggregate_type = ${aggregateType}::text
								AND aggregate_id = ${id}::text
								AND version = ${expectedVersion}::integer
								AND transaction_id <= pg_current_xact_id()
						)
					)
					AND NOT EXISTS (
						SELECT 1 FROM ${tombstones}
						WHERE aggregate_type = ${aggregateType}::text
							AND aggregate_id = ${id}::text
					)
					ORDER BY e.version
					RETURNING global_seq, transaction_id::text AS transaction_text, event_id::text AS event_id, version, recorded_at
				`.pipe(
					Effect.mapError(
						toStreamError(
							id,
							expectedVersion,
							`Failed to save events for aggregate ${id}`,
						),
					),
				);

				if (rows.length !== written.length) {
					if (yield* isTombstoned(id)) {
						return yield* Effect.fail(streamDeleted(id));
					}

					return yield* Effect.fail(
						concurrencyConflict(
							id,
							expectedVersion,
							new Error("The stream is not at the expected version"),
						),
					);
				}

				// The index commits with the events, in the same transaction,
				// or not at all. Read off the codec-encoded payload, the way
				// the protection reads its declarations, so an event is
				// indexed whether or not its fields are sealed. An old store
				// without the table still writes its events.
				if (!subjectIndexPresent) {
					const indexCheck = yield* sql<{ readonly present: boolean }>`
						SELECT to_regclass(${subjectsNameLiteral}) IS NOT NULL AS present
					`.pipe(
						Effect.mapError(toDataError(`Failed to read the subject index`)),
					);

					subjectIndexPresent = indexCheck[0]?.present === true;
				}

				if (subjectIndexPresent) {
					// One statement for the whole append, the way the events
					// themselves go in: N events with K subjects cost one
					// round trip, not N times K.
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
							aggregateId: id,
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
						`.pipe(
							Effect.mapError(
								toDataError(`Failed to index the subjects of ${id}`),
							),
						);
					}
				}

				return [rows, written] as const;
			}),
		);

		const byEventId = new Map(inserted.map((row) => [row.event_id, row]));

		return yield* Effect.try({
			try: () =>
				written.map((event): PgStoredEvent => {
					const row = byEventId.get(event.event_id);

					if (!row) throw new Error(`Event ${event.event_id} was not returned`);

					return {
						globalSeq: toSafeInteger(row.global_seq, "global_seq"),
						transactionId: BigInt(row.transaction_text),
						eventId: event.event_id,
						aggregateType,
						aggregateId: id,
						version: event.version,
						eventType: event.event_type,
						schemaVersion: config.schemaVersion,
						payload: event.payload,
						metadata: metadata as unknown as Schema.Json,
						occurredAt: new Date(event.occurred_at),
						recordedAt: new Date(row.recorded_at),
					};
				}),
			catch: (error) =>
				storageError(`Failed to read back events for aggregate ${id}`, error),
		});
	});

	const archive = Effect.fnUntraced(function* (
		id: Id,
	): Effect.fn.Return<void, DataError> {
		yield* transactional(
			sql,
			`Failed to archive aggregate ${id}`,
		)(
			Effect.gen(function* () {
				yield* refuseFixedSnapshot(id);

				if (yield* isTombstoned(id)) {
					return yield* Effect.fail(streamDeleted(id));
				}

				yield* sql`
					UPDATE ${table} SET archived = true
					WHERE aggregate_type = ${aggregateType}
						AND aggregate_id = ${id}
						AND archived = false
				`.pipe(
					Effect.mapError(toDataError(`Failed to archive aggregate ${id}`)),
				);

				// A tombstone that committed between the check and the update
				// deletes the rows the update just flagged, so look again before
				// reporting success on an id that is now reserved.
				if (yield* isTombstoned(id)) {
					return yield* Effect.fail(streamDeleted(id));
				}
			}),
		);
	});

	/**
	 * Fails with `OnHold` while a hold stands over the id: its subject hold,
	 * this aggregate's hold, or a subject hold over anyone the subject index
	 * names in its events. It takes the id's lifecycle lock first, the one
	 * `placeHold` takes, so a hold placed concurrently either committed
	 * before this read and is seen, or waits for this transaction.
	 */
	const refuseHeld = Effect.fnUntraced(function* (
		id: Id,
	): Effect.fn.Return<void, DataError> {
		const [present] = yield* sql<{ readonly present: boolean }>`
			SELECT to_regclass(${holdsNameLiteral}) IS NOT NULL AS present
		`.pipe(Effect.mapError(toDataError(`Failed to read the holds of ${id}`)));

		if (present?.present !== true) return;

		yield* sql`SELECT pg_advisory_xact_lock(hashtext(${`${forgottenStream}/${id}`}))`.pipe(
			Effect.mapError(toDataError(`Failed to lock lifecycle of ${id}`)),
		);

		if (!subjectIndexPresent) {
			const [indexPresent] = yield* sql<{ readonly present: boolean }>`
				SELECT to_regclass(${subjectsNameLiteral}) IS NOT NULL AS present
			`.pipe(Effect.mapError(toDataError(`Failed to read the holds of ${id}`)));

			subjectIndexPresent = indexPresent?.present === true;
		}

		const indexed = subjectIndexPresent
			? sql`
				OR h.subject IN (
					SELECT x.subject FROM ${subjects} AS x
					JOIN ${table} AS e ON e.event_id = x.event_id
					WHERE e.aggregate_type = ${aggregateType} AND e.aggregate_id = ${id}
				)
			`
			: sql``;

		const [hold] = yield* sql<{ readonly reason: string }>`
			SELECT h.reason FROM ${holdsTable} AS h
			WHERE h.subject = ${id}
				OR (h.aggregate_type = ${aggregateType} AND h.aggregate_id = ${id})
				${indexed}
			LIMIT 1
		`.pipe(Effect.mapError(toDataError(`Failed to read the holds of ${id}`)));

		if (hold !== undefined) {
			return yield* Effect.fail(
				onHold({ aggregate: [aggregateType, id], reason: hold.reason }),
			);
		}
	});

	const tombstone = Effect.fnUntraced(function* (
		id: Id,
	): Effect.fn.Return<void, DataError> {
		// One transaction, so the marker, the deleted events and the deleted
		// snapshot commit together: no save slips between the marker and the
		// deletion, and no load sees the marker without it. The exclusive lock
		// takes the aggregate's turn first, so a racing save either commits
		// first and is deleted with the rest, or waits and is refused.
		yield* transactional(
			sql,
			`Failed to tombstone aggregate ${id}`,
		)(
			Effect.gen(function* () {
				const isolation = yield* acquireAggregateLock(id, true);

				yield* refuseUnlessReadCommitted(id, isolation);

				yield* refuseHeld(id);

				yield* sql`
					INSERT INTO ${tombstones} (aggregate_type, aggregate_id)
					VALUES (${aggregateType}, ${id})
					ON CONFLICT DO NOTHING
				`.pipe(
					Effect.mapError(toDataError(`Failed to tombstone aggregate ${id}`)),
				);

				if (!subjectIndexPresent) {
					const [indexPresent] = yield* sql<{ readonly present: boolean }>`
						SELECT to_regclass(${subjectsNameLiteral}) IS NOT NULL AS present
					`.pipe(
						Effect.mapError(toDataError(`Failed to tombstone aggregate ${id}`)),
					);

					subjectIndexPresent = indexPresent?.present === true;
				}

				if (subjectIndexPresent) {
					yield* sql`
						DELETE FROM ${subjects}
						WHERE event_id IN (
							SELECT event_id FROM ${table}
							WHERE aggregate_type = ${aggregateType} AND aggregate_id = ${id}
						)
					`.pipe(
						Effect.mapError(toDataError(`Failed to tombstone aggregate ${id}`)),
					);
				}

				yield* sql`
					DELETE FROM ${table}
					WHERE aggregate_type = ${aggregateType} AND aggregate_id = ${id}
				`.pipe(
					Effect.mapError(toDataError(`Failed to tombstone aggregate ${id}`)),
				);

				yield* sql`
					DELETE FROM ${snapshotTable}
					WHERE aggregate_type = ${aggregateType} AND aggregate_id = ${id}
				`.pipe(
					Effect.mapError(toDataError(`Failed to tombstone aggregate ${id}`)),
				);
			}),
		);
	});

	return bindAggregateIdFormatter(
		{
			aggregateType,
			load,
			append,
			save: (
				id: Id,
				expectedVersion: number,
				events: ReadonlyArray<Event>,
				metadata: EventMetadata,
			) => Effect.asVoid(append(id, expectedVersion, events, metadata)),
			archive,
			tombstone,
		} satisfies PgRepository<Id, State, Event>,
		formatId,
	);
});
