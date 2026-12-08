import {
	type Aggregate,
	type DataError,
	type EffectRepository,
	type EventMetadata,
	SpanAttributes,
	Spans,
	type UpcasterRegistry,
	concurrencyConflict,
	decodeStoredEvent,
	eventTypeOf,
	serializationError,
	storageError,
	toSafeInteger,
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
import { DEFAULT_EVENTS_TABLE, DEFAULT_SNAPSHOTS_TABLE } from "./schema";

export interface PgSnapshotConfig<State> {
	readonly tableName?: string | undefined;
	readonly codec: Schema.Codec<State, Schema.Json>;
	readonly schemaVersion: number;
	/** Write a snapshot once a load has replayed at least this many events. */
	readonly every: number;
}

export interface PgRepositoryConfig<Id extends string, State, Event> {
	readonly tableName?: string | undefined;
	readonly aggregateType: string;
	readonly events: Schema.Codec<Event, Schema.Json>;
	/** Stamped onto every event written from now on. */
	readonly schemaVersion: number;
	readonly upcasters?: UpcasterRegistry | undefined;
	readonly evolve: (state: State, event: Event) => State;
	readonly initial: (id: Id) => State;
	/** Which instant the event happened at; the clock's now when omitted. */
	readonly occurredAt?: ((event: Event) => Date) | undefined;
	readonly snapshots?: PgSnapshotConfig<State> | undefined;
}

export interface PgRepository<
	Id extends string,
	State,
	Event,
> extends EffectRepository<Id, State, Event> {
	/**
	 * `save`, returning what was written. Everything a statement of the caller's
	 * transaction does is atomic with it, so a bus appends here and hands the
	 * stored events straight to projections in the same transaction.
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

export const makePgRepository = Effect.fnUntraced(function* <
	Id extends string,
	State,
	Event,
>(
	config: PgRepositoryConfig<Id, State, Event>,
): Effect.fn.Return<PgRepository<Id, State, Event>, never, SqlClient> {
	const sql = (yield* SqlClient).withoutTransforms();
	const table = sql(config.tableName ?? DEFAULT_EVENTS_TABLE);
	const columns = sql.literal(EVENT_COLUMNS);
	const upcasters = config.upcasters ?? {};
	const aggregateType = config.aggregateType;
	const snapshots = config.snapshots;

	const snapshotTable = sql(snapshots?.tableName ?? DEFAULT_SNAPSHOTS_TABLE);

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

		const decoded = Schema.decodeUnknownResult(snapshots.codec)(
			JSON.parse(row.payload),
		);

		if (Result.isFailure(decoded)) {
			return yield* Effect.fail(
				serializationError(
					`Failed to decode snapshot for aggregate ${id}: ${decoded.failure.message}`,
					decoded.failure,
				),
			);
		}

		return {
			state: decoded.success,
			version: toSafeInteger(row.version, "version"),
		};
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
		yield* sql`
			INSERT INTO ${snapshotTable} (aggregate_type, aggregate_id, version, schema_version, payload, created_at)
			VALUES (${aggregateType}, ${id}, ${version}, ${snapshots.schemaVersion}, ${JSON.stringify(encoded.success)}::text::jsonb, now())
			ON CONFLICT (aggregate_type, aggregate_id) DO UPDATE
			SET version = excluded.version,
				schema_version = excluded.schema_version,
				payload = excluded.payload,
				created_at = excluded.created_at
			WHERE ${snapshotTable}.version < excluded.version
				OR ${snapshotTable}.schema_version <> excluded.schema_version
		`.pipe(
			Effect.mapError(
				toDataError(`Failed to write snapshot for aggregate ${id}`),
			),
		);
	});

	const load = Effect.fn(Spans.load)(function* (
		id: Id,
	): Effect.fn.Return<Aggregate<Id, State>, DataError> {
		yield* Effect.annotateCurrentSpan({
			[SpanAttributes.aggregateType]: aggregateType,
			[SpanAttributes.aggregateId]: id,
		});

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

		let state = seed.state;
		let version = seed.version;

		for (const event of stored) {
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

		return { id, version, state };
	});

	const append = Effect.fn(Spans.append)(function* (
		id: Id,
		expectedVersion: number,
		events: ReadonlyArray<Event>,
		metadata: EventMetadata,
	): Effect.fn.Return<ReadonlyArray<PgStoredEvent>, DataError> {
		yield* Effect.annotateCurrentSpan({
			[SpanAttributes.aggregateType]: aggregateType,
			[SpanAttributes.aggregateId]: id,
			[SpanAttributes.aggregateVersion]: expectedVersion,
			[SpanAttributes.eventCount]: events.length,
		});

		if (events.length === 0) return [];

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
		const inserted = yield* sql<AppendedRow>`
			INSERT INTO ${table}
				(event_id, aggregate_type, aggregate_id, version, event_type, schema_version, payload, metadata, occurred_at)
			SELECT e.event_id, ${aggregateType}::text, ${id}::text, e.version, e.event_type,
				${config.schemaVersion}::integer, e.payload, ${JSON.stringify(metadata)}::text::jsonb, e.occurred_at
			FROM jsonb_to_recordset(${JSON.stringify(pending)}::text::jsonb)
				AS e(event_id uuid, version integer, event_type text, payload jsonb, occurred_at timestamptz)
			WHERE ${expectedVersion}::integer = 0
				OR EXISTS (
					SELECT 1 FROM ${table}
					WHERE aggregate_type = ${aggregateType}::text
						AND aggregate_id = ${id}::text
						AND version = ${expectedVersion}::integer
						AND transaction_id <= pg_current_xact_id()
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

		if (inserted.length !== pending.length) {
			return yield* Effect.fail(
				concurrencyConflict(
					id,
					expectedVersion,
					new Error("The stream is not at the expected version"),
				),
			);
		}

		const byEventId = new Map(inserted.map((row) => [row.event_id, row]));

		return yield* Effect.try({
			try: () =>
				pending.map((event): PgStoredEvent => {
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

	return {
		aggregateType,
		load,
		append,
		save: (id, expectedVersion, events, metadata) =>
			Effect.asVoid(append(id, expectedVersion, events, metadata)),
	};
});
