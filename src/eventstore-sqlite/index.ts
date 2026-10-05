import {
	type Aggregate,
	type DataError,
	type EventMetadata,
	type Repository,
	type RepositoryResult,
	type UpcasterRegistry,
	concurrencyConflict,
	constraintViolation,
	serializationError,
	storageError,
} from "@lemol/framework/core";
import { Context, Effect, Result, Schema } from "effect";

export interface SqliteDatabase {
	readonly all: (
		sql: string,
		...params: ReadonlyArray<unknown>
	) => ReadonlyArray<unknown>;
	readonly get: (sql: string, ...params: ReadonlyArray<unknown>) => unknown;
	readonly run: (sql: string, ...params: ReadonlyArray<unknown>) => void;
	readonly transaction: <A>(fn: () => A) => () => A;
	readonly exec: (sql: string) => void;
}

export const SqliteDatabase = Context.Service<SqliteDatabase>("SqliteDatabase");

export interface BatchStatement {
	readonly sql: string;
	readonly params?: ReadonlyArray<unknown>;
}

export interface BatchStatementResult {
	readonly affectedRows: number;
}

export interface SqliteAsyncDatabase {
	readonly all: <T = unknown>(
		sql: string,
		...params: ReadonlyArray<unknown>
	) => Promise<ReadonlyArray<T>>;
	readonly get: <T = unknown>(
		sql: string,
		...params: ReadonlyArray<unknown>
	) => Promise<T | undefined>;
	readonly batch: (
		statements: ReadonlyArray<BatchStatement>,
	) => Promise<ReadonlyArray<BatchStatementResult>>;
	readonly exec: (sql: string) => Promise<void>;
}

export const SqliteAsyncDatabase = Context.Service<SqliteAsyncDatabase>(
	"SqliteAsyncDatabase",
);

/**
 * Raw row as persisted. `payload` is still in its encoded (JSON) form — an
 * upcaster chain runs over it before the schema decodes it.
 */
export interface StoredEvent {
	readonly globalSeq: number;
	readonly eventId: string;
	readonly aggregateType: string;
	readonly aggregateId: string;
	readonly version: number;
	readonly eventType: string;
	readonly schemaVersion: number;
	readonly payload: Schema.Json;
	readonly metadata: Schema.Json;
	readonly occurredAt: Date;
}

export interface SnapshotConfig<State> {
	readonly tableName: string;
	readonly codec: Schema.Codec<State, Schema.Json>;
	readonly schemaVersion: number;
	/** Write a snapshot once a load has replayed at least this many events. */
	readonly every: number;
}

export interface SQLiteRepositoryConfig<Id extends string, State, Event> {
	readonly tableName: string;
	readonly aggregateType: string;
	readonly events: Schema.Codec<Event, Schema.Json>;
	/** Stamped onto every event written from now on. */
	readonly schemaVersion: number;
	readonly upcasters?: UpcasterRegistry;
	readonly evolve: (state: State, event: Event) => State;
	readonly initial: (id: Id) => State;
	/**
	 * Which instant the event happened at, for the `occurred_at` column. Without
	 * one, the store falls back to scanning for a date field by name — a list of
	 * money's own field names, which no other domain has reason to share.
	 */
	readonly occurredAt?: (event: Event) => Date;
	readonly snapshots?: SnapshotConfig<State>;
}

export function makeSQLiteRepository<Id extends string, State, Event>(
	config: SQLiteRepositoryConfig<Id, State, Event>,
): Effect.Effect<SQLiteRepository<Id, State, Event>, never, SqliteDatabase> {
	return Effect.map(
		Effect.service(SqliteDatabase),
		(db) => new SQLiteRepository(db, config),
	);
}

const ROLLBACK = Symbol("transaction.rollback");

/** Exported because every writer of a projection table needs the same reading of
 * a unique violation, and two detectors that can drift is a bug this repo has
 * already shipped once. */
export function uniqueConstraintOf(err: unknown): string | undefined {
	if (typeof err !== "object" || err === null) return undefined;

	const code = (err as { code?: unknown }).code;

	if (code !== "SQLITE_CONSTRAINT_UNIQUE") return undefined;

	const message = (err as { message?: unknown }).message;

	if (typeof message !== "string") return undefined;

	const match = message.match(/UNIQUE constraint failed:\s*(.+)$/);

	return match?.[1]?.trim();
}

const eventTypeOf = (event: unknown): string => {
	const tag = (event as { readonly _tag?: unknown })._tag;

	return typeof tag === "string" ? tag : "Event";
};

const occurredAtOf = (event: unknown): Date => {
	const rec = event as Record<string, unknown>;

	for (const key of [
		"occurredAt",
		"revisedAt",
		"voidedAt",
		"openedAt",
		"closedAt",
		"importedAt",
		"registeredAt",
	]) {
		const value = rec[key];

		if (value instanceof Date) return value;
	}

	return new Date();
};

/**
 * Walks the upcaster chain from the stored version up to the current one.
 * Fails loudly on a gap rather than handing a stale shape to the decoder.
 */
export function upcast(
	upcasters: UpcasterRegistry,
	eventType: string,
	fromVersion: number,
	toVersion: number,
	payload: Schema.Json,
): Result.Result<Schema.Json, DataError> {
	if (fromVersion > toVersion) {
		return Result.fail(
			serializationError(
				`Event ${eventType} was written with schema version ${fromVersion}, newer than the supported ${toVersion}`,
				undefined,
			),
		);
	}

	let current = payload;

	for (let v = fromVersion; v < toVersion; v++) {
		const step = upcasters[eventType]?.[v];

		if (!step) {
			return Result.fail(
				serializationError(
					`No upcaster registered for ${eventType} from schema version ${v} to ${v + 1}`,
					undefined,
				),
			);
		}

		current = step(current);
	}

	return Result.succeed(current);
}

export function decodeStoredEvent<Event>(
	codec: Schema.Codec<Event, Schema.Json>,
	schemaVersion: number,
	upcasters: UpcasterRegistry,
	stored: StoredEvent,
): Result.Result<Event, DataError> {
	return Result.flatMap(
		upcast(
			upcasters,
			stored.eventType,
			stored.schemaVersion,
			schemaVersion,
			stored.payload,
		),
		(payload) =>
			Result.mapError(
				Schema.decodeUnknownResult(codec)(payload),
				(issue): DataError =>
					serializationError(
						`Failed to decode ${stored.eventType} (event ${stored.eventId}): ${issue.message}`,
						issue,
					),
			),
	);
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

export function toSafeInteger(
	value: number | bigint | string,
	field: string,
): number {
	const b = typeof value === "bigint" ? value : BigInt(value);

	if (
		b > BigInt(Number.MAX_SAFE_INTEGER) ||
		b < BigInt(Number.MIN_SAFE_INTEGER)
	) {
		throw new Error(
			`Integer overflow on ${field}: ${value} exceeds safe integer range`,
		);
	}

	return Number(b);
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

const EVENT_COLUMNS =
	"CAST(global_seq AS TEXT) AS global_seq, event_id, aggregate_type, aggregate_id, CAST(version AS TEXT) AS version, event_type, CAST(schema_version AS TEXT) AS schema_version, payload, metadata, occurred_at";

export class SQLiteRepository<
	Id extends string,
	State,
	Event,
> implements Repository<Id, State, Event> {
	private readonly upcasters: UpcasterRegistry;

	constructor(
		private readonly db: SqliteDatabase,
		private readonly config: SQLiteRepositoryConfig<Id, State, Event>,
	) {
		this.upcasters = config.upcasters ?? {};
	}

	load(id: Id): RepositoryResult<Aggregate<Id, State>> {
		const seed = this.readSnapshot(id);

		if (Result.isFailure(seed)) return Result.fail(seed.failure);

		const { state: baseState, version: baseVersion } = seed.success;

		const rows = Result.try({
			try: () =>
				this.db.all(
					`SELECT ${EVENT_COLUMNS} FROM ${this.config.tableName}
           WHERE aggregate_type = ? AND aggregate_id = ? AND version > ?
           ORDER BY ${this.config.tableName}.version ASC`,
					this.config.aggregateType,
					id,
					baseVersion,
				) as ReadonlyArray<EventRow>,
			catch: (err): DataError =>
				storageError(`Failed to read events for aggregate ${id}`, err),
		});

		if (Result.isFailure(rows)) return Result.fail(rows.failure);

		let state = baseState;
		let version = baseVersion;

		for (const row of rows.success) {
			const stored = toStoredEvent(row);
			const decoded = decodeStoredEvent(
				this.config.events,
				this.config.schemaVersion,
				this.upcasters,
				stored,
			);

			if (Result.isFailure(decoded)) return Result.fail(decoded.failure);

			state = this.config.evolve(state, decoded.success);
			version = stored.version;
		}

		const snapshots = this.config.snapshots;

		if (snapshots && rows.success.length >= snapshots.every) {
			const written = this.writeSnapshot(snapshots, id, version, state);

			if (Result.isFailure(written)) return Result.fail(written.failure);
		}

		return Result.succeed({ id, version, state });
	}

	save(
		id: Id,
		expectedVersion: number,
		events: ReadonlyArray<Event>,
		metadata: EventMetadata,
	): RepositoryResult<void> {
		const metadataJson = JSON.stringify(metadata);

		let version = expectedVersion;

		for (const event of events) {
			version += 1;
			const encoded = Schema.encodeResult(this.config.events)(event);

			if (Result.isFailure(encoded)) {
				return Result.fail(
					serializationError(
						`Failed to encode ${eventTypeOf(event)} for aggregate ${id}: ${encoded.failure.message}`,
						encoded.failure,
					),
				);
			}

			const written = Result.try({
				try: () =>
					this.db.run(
						`INSERT INTO ${this.config.tableName}
               (event_id, aggregate_type, aggregate_id, version, event_type, schema_version, payload, metadata, occurred_at)
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
						crypto.randomUUID(),
						this.config.aggregateType,
						id,
						version,
						eventTypeOf(event),
						this.config.schemaVersion,
						JSON.stringify(encoded.success),
						metadataJson,
						(
							this.config.occurredAt?.(event) ?? occurredAtOf(event)
						).toISOString(),
					),
				catch: (err): DataError =>
					uniqueConstraintOf(err) !== undefined
						? concurrencyConflict(id, expectedVersion, err)
						: storageError(`Failed to save events for aggregate ${id}`, err),
			});

			if (Result.isFailure(written)) return written;
		}

		return Result.succeed(undefined);
	}

	transaction<A, E>(
		body: () => Result.Result<A, E>,
	): Result.Result<A, E | DataError> {
		let inner: Result.Result<A, E> | undefined;

		try {
			this.db.transaction(() => {
				const result = body();

				inner = result;

				if (Result.isFailure(result)) throw ROLLBACK;
			})();
		} catch (err) {
			if (err !== ROLLBACK) {
				const constraint = uniqueConstraintOf(err);

				return Result.fail(
					constraint === undefined
						? storageError("Transaction failed and rolled back", err)
						: constraintViolation(constraint, err),
				);
			}
		}

		return (
			inner ??
			Result.fail(
				storageError("Transaction body did not produce a result", undefined),
			)
		);
	}

	private readSnapshot(
		id: Id,
	): Result.Result<{ state: State; version: number }, DataError> {
		const snapshots = this.config.snapshots;

		if (!snapshots) {
			return Result.succeed({ state: this.config.initial(id), version: 0 });
		}

		const row = Result.try({
			try: () =>
				this.db.get(
					`SELECT CAST(version AS TEXT) AS version, CAST(schema_version AS TEXT) AS schema_version, payload FROM ${snapshots.tableName}
           WHERE aggregate_id = ? ORDER BY ${snapshots.tableName}.version DESC LIMIT 1`,
					id,
				) as
					| {
							version: number | bigint | string;
							schema_version: number | bigint | string;
							payload: string;
					  }
					| undefined,
			catch: (err): DataError =>
				storageError(`Failed to read snapshot for aggregate ${id}`, err),
		});

		if (Result.isFailure(row)) return Result.fail(row.failure);

		if (!row.success) {
			return Result.succeed({ state: this.config.initial(id), version: 0 });
		}

		// A snapshot is a cache, so a stale schema version is discarded rather than
		// upcast — the log is always sufficient to rebuild it.
		if (
			toSafeInteger(row.success.schema_version, "schema_version") !==
			snapshots.schemaVersion
		) {
			return Result.succeed({ state: this.config.initial(id), version: 0 });
		}

		const decoded = Schema.decodeUnknownResult(snapshots.codec)(
			JSON.parse(row.success.payload),
		);

		if (Result.isFailure(decoded)) {
			return Result.fail(
				serializationError(
					`Failed to decode snapshot for aggregate ${id}: ${decoded.failure.message}`,
					decoded.failure,
				),
			);
		}

		return Result.succeed({
			state: decoded.success,
			version: toSafeInteger(row.success.version, "version"),
		});
	}

	private writeSnapshot(
		snapshots: SnapshotConfig<State>,
		id: Id,
		version: number,
		state: State,
	): Result.Result<void, DataError> {
		const encoded = Schema.encodeResult(snapshots.codec)(state);

		if (Result.isFailure(encoded)) {
			return Result.fail(
				serializationError(
					`Failed to encode snapshot for aggregate ${id}: ${encoded.failure.message}`,
					encoded.failure,
				),
			);
		}

		return Result.try({
			try: () =>
				this.db.run(
					`INSERT OR REPLACE INTO ${snapshots.tableName}
             (aggregate_id, version, schema_version, payload, created_at)
           VALUES (?, ?, ?, ?, ?)`,
					id,
					version,
					snapshots.schemaVersion,
					JSON.stringify(encoded.success),
					new Date().toISOString(),
				),
			catch: (err): DataError =>
				storageError(`Failed to write snapshot for aggregate ${id}`, err),
		});
	}
}

export function makeCheckpointStatement(
	name: string,
	eventsTable = "events",
	checkpointsTable = "projection_checkpoints",
): BatchStatement {
	return {
		sql: `INSERT INTO ${checkpointsTable} (name, global_seq) SELECT ?, COALESCE(MAX(global_seq), 0) FROM ${eventsTable} WHERE true ON CONFLICT (name) DO UPDATE SET global_seq = excluded.global_seq`,
		params: [name],
	};
}

export interface AsyncSQLiteRepositoryConfig<
	Id extends string,
	State,
	Event,
> extends SQLiteRepositoryConfig<Id, State, Event> {}

export class AsyncSQLiteRepository<Id extends string, State, Event> {
	private readonly upcasters: UpcasterRegistry;

	constructor(
		private readonly db: SqliteAsyncDatabase,
		private readonly config: AsyncSQLiteRepositoryConfig<Id, State, Event>,
	) {
		this.upcasters = config.upcasters ?? {};
	}

	load(id: Id): Effect.Effect<Aggregate<Id, State>, DataError> {
		const db = this.db;
		const config = this.config;
		const upcasters = this.upcasters;
		const readSnapshot = this.readSnapshot.bind(this);
		const writeSnapshot = this.writeSnapshot.bind(this);

		return Effect.gen(function* () {
			const seed = yield* readSnapshot(id);
			const { state: baseState, version: baseVersion } = seed;

			const rows = yield* Effect.tryPromise({
				try: () =>
					db.all<EventRow>(
						`SELECT ${EVENT_COLUMNS} FROM ${config.tableName}
             WHERE aggregate_type = ? AND aggregate_id = ? AND version > ?
             ORDER BY ${config.tableName}.version ASC`,
						config.aggregateType,
						id,
						baseVersion,
					),
				catch: (err): DataError =>
					storageError(`Failed to read events for aggregate ${id}`, err),
			});

			let state = baseState;
			let version = baseVersion;

			for (const row of rows) {
				const stored = toStoredEvent(row);
				const decoded = decodeStoredEvent(
					config.events,
					config.schemaVersion,
					upcasters,
					stored,
				);

				if (Result.isFailure(decoded)) {
					return yield* Effect.fail(decoded.failure);
				}

				state = config.evolve(state, decoded.success);
				version = stored.version;
			}

			const snapshots = config.snapshots;

			if (snapshots && rows.length >= snapshots.every) {
				yield* writeSnapshot(snapshots, id, version, state);
			}

			return { id, version, state };
		});
	}

	saveStatements(
		id: Id,
		expectedVersion: number,
		events: ReadonlyArray<Event>,
		metadata: EventMetadata,
	): Result.Result<ReadonlyArray<BatchStatement>, DataError> {
		const statements: BatchStatement[] = [];
		let version = expectedVersion;

		for (const event of events) {
			version += 1;
			const encoded = Schema.encodeResult(this.config.events)(event);

			if (Result.isFailure(encoded)) {
				return Result.fail(
					serializationError(
						`Failed to encode ${eventTypeOf(event)} for aggregate ${id}: ${encoded.failure.message}`,
						encoded.failure,
					),
				);
			}

			statements.push({
				sql: `INSERT INTO ${this.config.tableName}
          (event_id, aggregate_type, aggregate_id, version, event_type, schema_version, payload, metadata, occurred_at)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
				params: [
					crypto.randomUUID(),
					this.config.aggregateType,
					id,
					version,
					eventTypeOf(event),
					this.config.schemaVersion,
					JSON.stringify(encoded.success),
					JSON.stringify(metadata),
					(
						this.config.occurredAt?.(event) ?? occurredAtOf(event)
					).toISOString(),
				],
			});
		}

		return Result.succeed(statements);
	}

	save(
		id: Id,
		expectedVersion: number,
		events: ReadonlyArray<Event>,
		metadata: EventMetadata,
	): Effect.Effect<void, DataError> {
		const db = this.db;
		const saveStatements = this.saveStatements.bind(this);

		return Effect.gen(function* () {
			if (events.length === 0) return;

			const statements = saveStatements(id, expectedVersion, events, metadata);

			if (Result.isFailure(statements)) {
				return yield* Effect.fail(statements.failure);
			}

			const results = yield* Effect.tryPromise({
				try: () => db.batch(statements.success),
				catch: (err): DataError =>
					uniqueConstraintOf(err) !== undefined
						? concurrencyConflict(id, expectedVersion, err)
						: storageError(`Failed to save events for aggregate ${id}`, err),
			});

			for (const res of results) {
				if (res.affectedRows === 0) {
					return yield* Effect.fail(
						concurrencyConflict(
							id,
							expectedVersion,
							new Error("Expected version guard affected 0 rows"),
						),
					);
				}
			}
		});
	}

	private readSnapshot(
		id: Id,
	): Effect.Effect<{ state: State; version: number }, DataError> {
		const snapshots = this.config.snapshots;

		if (!snapshots) {
			return Effect.succeed({ state: this.config.initial(id), version: 0 });
		}

		const db = this.db;
		const config = this.config;

		return Effect.gen(function* () {
			const row = yield* Effect.tryPromise({
				try: () =>
					db.get<{
						version: string | number | bigint;
						schema_version: string | number | bigint;
						payload: string;
					}>(
						`SELECT CAST(version AS TEXT) AS version, CAST(schema_version AS TEXT) AS schema_version, payload FROM ${snapshots.tableName}
             WHERE aggregate_id = ? ORDER BY ${snapshots.tableName}.version DESC LIMIT 1`,
						id,
					),
				catch: (err): DataError =>
					storageError(`Failed to read snapshot for aggregate ${id}`, err),
			});

			if (!row) {
				return { state: config.initial(id), version: 0 };
			}

			const schemaVersion = toSafeInteger(row.schema_version, "schema_version");

			if (schemaVersion !== snapshots.schemaVersion) {
				return { state: config.initial(id), version: 0 };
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
	}

	private writeSnapshot(
		snapshots: SnapshotConfig<State>,
		id: Id,
		version: number,
		state: State,
	): Effect.Effect<void, DataError> {
		const db = this.db;

		return Effect.gen(function* () {
			const encoded = Schema.encodeResult(snapshots.codec)(state);

			if (Result.isFailure(encoded)) {
				return yield* Effect.fail(
					serializationError(
						`Failed to encode snapshot for aggregate ${id}: ${encoded.failure.message}`,
						encoded.failure,
					),
				);
			}

			yield* Effect.tryPromise({
				try: () =>
					db.batch([
						{
							sql: `INSERT OR REPLACE INTO ${snapshots.tableName}
                     (aggregate_id, version, schema_version, payload, created_at)
                   VALUES (?, ?, ?, ?, ?)`,
							params: [
								id,
								version,
								snapshots.schemaVersion,
								JSON.stringify(encoded.success),
								new Date().toISOString(),
							],
						},
					]),
				catch: (err): DataError =>
					storageError(`Failed to write snapshot for aggregate ${id}`, err),
			});
		});
	}
}

export function makeAsyncSQLiteRepository<Id extends string, State, Event>(
	config: AsyncSQLiteRepositoryConfig<Id, State, Event>,
): Effect.Effect<
	AsyncSQLiteRepository<Id, State, Event>,
	never,
	SqliteAsyncDatabase
> {
	return Effect.map(
		Effect.service(SqliteAsyncDatabase),
		(db) => new AsyncSQLiteRepository(db, config),
	);
}

/**
 * Total order over every aggregate type — the cursor projection rebuilds and
 * catch-up subscriptions read from.
 */
export class SQLiteEventStoreReader {
	constructor(
		private readonly db: SqliteDatabase,
		private readonly tableName = "events",
	) {}

	readAll(
		fromGlobalSeq: number,
		limit = 1000,
	): RepositoryResult<ReadonlyArray<StoredEvent>> {
		return Result.try({
			try: () =>
				(
					this.db.all(
						`SELECT ${EVENT_COLUMNS} FROM ${this.tableName}
             WHERE global_seq > ? ORDER BY ${this.tableName}.global_seq ASC LIMIT ?`,
						fromGlobalSeq,
						limit,
					) as ReadonlyArray<EventRow>
				).map(toStoredEvent),
			catch: (err): DataError =>
				storageError(
					`Failed to read events after global_seq ${fromGlobalSeq}`,
					err,
				),
		});
	}

	latestGlobalSeq(): RepositoryResult<number> {
		return Result.try({
			try: () => {
				const row = this.db.get(
					`SELECT CAST(MAX(global_seq) AS TEXT) AS seq FROM ${this.tableName}`,
				) as { seq: number | bigint | string | null } | undefined;

				return row?.seq == null ? 0 : toSafeInteger(row.seq, "global_seq");
			},
			catch: (err): DataError =>
				storageError("Failed to read the latest global sequence", err),
		});
	}
}

export class SQLiteProjectionCheckpoints {
	constructor(
		private readonly db: SqliteDatabase,
		private readonly tableName = "projection_checkpoints",
	) {}

	read(name: string): RepositoryResult<number> {
		return Result.try({
			try: () => {
				const row = this.db.get(
					`SELECT CAST(global_seq AS TEXT) AS global_seq FROM ${this.tableName} WHERE name = ?`,
					name,
				) as { global_seq: number | bigint | string } | undefined;

				return row ? toSafeInteger(row.global_seq, "global_seq") : 0;
			},
			catch: (err): DataError =>
				storageError(`Failed to read checkpoint ${name}`, err),
		});
	}

	write(name: string, globalSeq: number): RepositoryResult<void> {
		return Result.try({
			try: () =>
				this.db.run(
					`INSERT INTO ${this.tableName} (name, global_seq) VALUES (?, ?)
           ON CONFLICT (name) DO UPDATE SET global_seq = excluded.global_seq`,
					name,
					globalSeq,
				),
			catch: (err): DataError =>
				storageError(`Failed to write checkpoint ${name}`, err),
		});
	}
}

/**
 * One table for every aggregate type: `global_seq` gives a total order, and the
 * `(aggregate_type, aggregate_id, version)` unique index is what turns a stale
 * writer into a constraint violation instead of a lost update.
 */
export function makeEventsTableSql(tableName = "events"): string {
	return `CREATE TABLE IF NOT EXISTS ${tableName} (
    global_seq INTEGER PRIMARY KEY AUTOINCREMENT,
    event_id TEXT NOT NULL UNIQUE,
    aggregate_type TEXT NOT NULL,
    aggregate_id TEXT NOT NULL,
    version INTEGER NOT NULL,
    event_type TEXT NOT NULL,
    schema_version INTEGER NOT NULL,
    payload TEXT NOT NULL,
    metadata TEXT NOT NULL,
    occurred_at TEXT NOT NULL,
    UNIQUE (aggregate_type, aggregate_id, version)
  );`;
}

export function makeSnapshotsTableSql(tableName: string): string {
	return `CREATE TABLE IF NOT EXISTS ${tableName} (
    aggregate_id TEXT NOT NULL,
    version INTEGER NOT NULL,
    schema_version INTEGER NOT NULL,
    payload TEXT NOT NULL,
    created_at TEXT NOT NULL,
    PRIMARY KEY (aggregate_id, version)
  );`;
}

export function makeProjectionCheckpointsTableSql(
	tableName = "projection_checkpoints",
): string {
	return `CREATE TABLE IF NOT EXISTS ${tableName} (
    name TEXT PRIMARY KEY,
    global_seq INTEGER NOT NULL
  );`;
}
