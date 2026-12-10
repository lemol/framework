import {
	type Aggregate,
	type AggregateIdFormatter,
	type AppendCondition,
	type AppendConditionFailed,
	type BatchEncodedPayload,
	type BatchPayloadTransform,
	type BatchProtection,
	type BatchStatement,
	type BatchStatementResult,
	type ConditionTooLarge,
	type DataError,
	type EventMetadata,
	type EventQuery,
	type ObservabilityOptions,
	type QueryResult,
	type Repository,
	SpanAttributes,
	Spans,
	type RepositoryResult,
	type SequencedEvent,
	type StoredEvent,
	type SyncPayloadTransform,
	type SyncProtection,
	type PersonalSubject,
	refuseProtectWithPayload,
	refuseReservedAggregateType,
	isUnprotected,
	underPrivacy,
	refuseOutsidePrivacy,
	type PolicySource,
	type EventSubject,
	type PayloadContext,
	isForgotten,
	readablePayload,
	subjectForgotten,
	subjectsOfEvent,
	eventPayloadContext,
	decodePayloads,
	type TaggedEvent,
	type TaggedEventStore,
	type TaggedSequencedEvent,
	type DecodedPayload,
	type LoadEntry,
	type PayloadEntry,
	type SyncLoadEntry,
	type UpcasterRegistry,
	aggregateIdFormatterOf,
	aggregateSpanAttributes,
	bindAggregateIdFormatter,
	appendConditionFailed,
	concurrencyConflict,
	conditionTooLarge,
	constraintViolation,
	decodeStoredEvent,
	emptyMetadata,
	eventTypeOf,
	forgottenStream,
	lifecycleMigrationRequired,
	personalTagsOf,
	serializationError,
	onHold,
	storageError,
	streamDeleted,
	tagValue,
	toSafeInteger,
	untaggedConditionItem,
} from "@lemol/framework/core";
import { Clock, Context, Effect, Result, Schema } from "effect";
import { rememberSqliteError } from "../core/diagnostics";
import {
	type SqliteTaggedTables,
	matchingGlobalSeqsSql,
	taggedConditionSql,
} from "./tagged-query";

// These live in core so every store shares them; they stay exported from here
// because this is where their first consumers found them.
export {
	type BatchStatement,
	type BatchStatementResult,
	type StoredEvent,
	decodeStoredEvent,
	toSafeInteger,
	upcast,
} from "@lemol/framework/core";

export interface SqliteDatabase {
	readonly all: (
		sql: string,
		...params: ReadonlyArray<unknown>
	) => ReadonlyArray<unknown>;
	readonly get: (sql: string, ...params: ReadonlyArray<unknown>) => unknown;
	readonly run: (sql: string, ...params: ReadonlyArray<unknown>) => void;
	readonly transaction: <A>(
		fn: () => A,
		mode?: "deferred" | "immediate",
	) => () => A;
	/**
	 * Reports whether a transaction is currently open on this connection.
	 * Drivers that forbid raw `BEGIN`/`COMMIT` SQL (such as Cloudflare Durable
	 * Objects, which manage transactions through `transactionSync`) provide this
	 * so `runSqliteImmediateTransaction` can refuse nesting and delegate to
	 * `transaction`.
	 */
	readonly isTransaction?: () => boolean;
	readonly exec: (sql: string) => void;
}

export const SqliteDatabase = Context.Service<SqliteDatabase>("SqliteDatabase");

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
	/**
	 * Tables the platform keeps for itself in the database and refuses to
	 * show, which a scan of every table leaves out: D1 sets `_cf_KV` and
	 * `_cf_METADATA`. None by default.
	 */
	readonly reservedTables?: ReadonlyArray<string> | undefined;
}

export const SqliteAsyncDatabase = Context.Service<SqliteAsyncDatabase>(
	"SqliteAsyncDatabase",
);

export interface SnapshotConfig<State> {
	readonly tableName: string;
	readonly codec: Schema.Codec<State, Schema.Json>;
	readonly schemaVersion: number;
	/** Write a snapshot once a load has replayed at least this many events. */
	readonly every: number;
}

/** Synchronous callbacks run while the SQLite transaction is open. */
export type SqlitePayloadTransform = SyncPayloadTransform;

export type { BatchEncodedPayload };

/**
 * `PayloadTransform` for a SQLite reached asynchronously, D1 among them.
 * There is no transaction for `encode` to write in: it reads what it needs
 * and answers the payload with the statements to add to the append's batch.
 * Decoding is the same as everywhere else, so the repository's config still
 * serves as a projection's source.
 */
export type SqliteBatchPayloadTransform = BatchPayloadTransform;

/**
 * The statements of an append, in batch order: each event's insert, then the
 * transform's statements for it. `inserts` holds where each event's insert
 * is, whose row count says whether it went in. `rechecks` holds what each
 * event's transform answers to explain a refused batch, in event order.
 */
export interface AppendStatements {
	readonly statements: ReadonlyArray<BatchStatement>;
	readonly inserts: ReadonlyArray<number>;
	readonly rechecks: ReadonlyArray<() => Effect.Effect<void, DataError>>;
}

/**
 * Runs a batch transform's `encode`, and fails with `SubjectForgotten` where
 * it answers `forgotten`.
 */
const encodeForBatch = (
	transform: SqliteBatchPayloadTransform,
	payload: Schema.Json,
	context: PayloadContext,
): Effect.Effect<
	{
		readonly payload: Schema.Json;
		readonly statements: ReadonlyArray<BatchStatement>;
		readonly recheck: (() => Effect.Effect<void, DataError>) | undefined;
	},
	DataError
> =>
	Effect.flatMap(transform.encode(payload, context), (encoded) =>
		isForgotten(encoded)
			? Effect.fail(
					subjectForgotten(
						context.aggregateType,
						context.aggregateId,
						context.kind === "event" ? context.eventId : undefined,
					),
				)
			: Effect.succeed({
					payload: encoded.payload,
					statements: encoded.statements ?? [],
					recheck: encoded.recheck,
				}),
	);

export interface SQLiteRepositoryConfig<
	Id extends string,
	State,
	Event,
	R = never,
> {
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
	readonly payload?: SqlitePayloadTransform | undefined;
	readonly protect?: SyncProtection<any, R> | undefined;
	readonly subject?: PersonalSubject | undefined;
	/**
	 * The retention holds table `tombstone` consults; `retention_holds` by
	 * default, as the SQLite erasure installs it. While a hold stands over
	 * the id — its own subject hold, this aggregate's hold, or a subject
	 * hold over anyone its events name — `tombstone` changes nothing and
	 * fails with `OnHold`.
	 */
	readonly holdsTable?: string | undefined;
}

/**
 * The configs the makers built under `underPrivacy`: a repository
 * constructed with one has been held to the preset in force, if any. One
 * constructed directly is held to the database it is built on.
 */
const placedConfigs = new WeakMap<object, AggregateIdFormatter>();

/** A config built under `underPrivacy`, with the span ids it settled on. */
const placedConfig = <C extends object>(
	config: C,
	aggregateIds: AggregateIdFormatter,
): C => {
	placedConfigs.set(config, aggregateIds);

	return config;
};

export function makeSQLiteRepository<
	Id extends string,
	State,
	Event,
	R = never,
>(
	config: SQLiteRepositoryConfig<Id, State, Event, R>,
): Effect.Effect<
	SQLiteRepository<Id, State, Event>,
	never,
	SqliteDatabase | R
> {
	refuseProtectWithPayload(config);
	refuseReservedAggregateType(config);
	const target = {
		aggregateType: config.aggregateType,
		events: config.events,
		subject: config.subject,
		snapshots: config.snapshots?.codec,
	};

	const bound = isUnprotected(config.protect)
		? undefined
		: config.protect?.bind(target);

	if (bound !== undefined && !("syncTransform" in bound)) {
		throw new Error(
			`${config.aggregateType} states a protection without a synchronous face: a synchronous SQLite repository cannot wait for its effectful one`,
		);
	}

	return Effect.gen(function* () {
		const db = yield* SqliteDatabase;
		const placed = yield* underPrivacy(config, {
			store: db,
			face: "syncTransform",
		});

		const payload =
			bound === undefined
				? ((placed.payload as SyncPayloadTransform | undefined) ??
					config.payload)
				: yield* (
						bound as {
							readonly syncTransform: Effect.Effect<
								SyncPayloadTransform,
								never,
								R
							>;
						}
					).syncTransform;

		return new SQLiteRepository(
			db,
			placedConfig(
				{ ...placed.config, protect: undefined, payload },
				placed.aggregateIds,
			),
		);
	});
}

const ROLLBACK = Symbol("transaction.rollback");

/**
 * Runs `body` in one transaction and rolls it back when the result is a
 * failure, so a typed failure undoes the work without becoming a defect.
 * Inside a transaction that is already open it nests as a savepoint.
 */
export function runSqliteTransaction<A, E>(
	db: SqliteDatabase,
	body: () => Result.Result<A, E>,
	mode: "deferred" | "immediate" = "deferred",
): Result.Result<A, E | DataError> {
	let inner: Result.Result<A, E> | undefined;

	try {
		db.transaction(() => {
			const result = body();

			inner = result;

			if (Result.isFailure(result)) throw ROLLBACK;
		}, mode)();
	} catch (err) {
		if (err !== ROLLBACK) {
			if (
				typeof err === "object" &&
				err !== null &&
				"_tag" in err &&
				(err._tag === "SerializationError" ||
					err._tag === "StorageError" ||
					err._tag === "AccessNotDeclared" ||
					err._tag === "ProcessingRestricted")
			) {
				return Result.fail(err as DataError);
			}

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

/**
 * `runSqliteTransaction`, holding the write lock from the start. A transaction
 * that reads before it writes otherwise asks for the lock only at its first
 * write, and if another connection has written since its read, it fails with
 * `SQLITE_BUSY` instead of waiting. This one waits for the lock as long as the
 * busy timeout allows. It cannot nest: inside a transaction that is already
 * open it is refused, since the lock is the outer one's to take.
 */
export function runSqliteImmediateTransaction<A, E>(
	db: SqliteDatabase,
	body: () => Result.Result<A, E>,
): Result.Result<A, E | DataError> {
	if (db.isTransaction !== undefined) {
		if (db.isTransaction()) {
			return Result.fail(
				storageError(
					"A transaction that holds the write lock from the start cannot begin inside another",
					undefined,
				),
			);
		}

		return runSqliteTransaction(db, body, "immediate");
	}

	try {
		db.exec("BEGIN IMMEDIATE");
	} catch (err) {
		const nested =
			err instanceof Error && err.message.includes("within a transaction");

		return Result.fail(
			storageError(
				nested
					? "A transaction that holds the write lock from the start cannot begin inside another"
					: "Failed to take the write lock",
				err,
			),
		);
	}

	// Inside the transaction just begun, the body's own is a savepoint.
	const result = runSqliteTransaction(db, body);

	try {
		db.exec(Result.isSuccess(result) ? "COMMIT" : "ROLLBACK");
	} catch (err) {
		// SQLite ends the transaction by itself after some failures.
		try {
			db.exec("ROLLBACK");
		} catch {}

		return Result.isFailure(result)
			? result
			: Result.fail(storageError("Transaction failed and rolled back", err));
	}

	return result;
}

/** Exported because every writer of a projection table needs the same reading of
 * a unique violation, and two detectors that can drift is a bug this repo has
 * already shipped once. */
export function uniqueConstraintOf(err: unknown): string | undefined {
	if (typeof err !== "object" || err === null) return undefined;

	// `bun:sqlite` names the extended result code, `node:sqlite` gives its
	// number, and sql.js does both. A driver that does neither raises
	// `sqliteUniqueViolation`.
	const { code, errcode } = err as { code?: unknown; errcode?: unknown };

	if (
		code !== "SQLITE_CONSTRAINT_UNIQUE" &&
		errcode !== SQLITE_CONSTRAINT_UNIQUE
	) {
		return undefined;
	}

	const message = (err as { message?: unknown }).message;

	if (typeof message !== "string") return undefined;

	const match = message.match(/UNIQUE constraint failed: (.+)$/);

	return match?.[1];
}

const SQLITE_CONSTRAINT_UNIQUE = 2067;

/**
 * What a driver throws for a broken unique constraint when its own error does
 * not say so in a way `uniqueConstraintOf` reads. `columns` is SQLite's own
 * wording, `table.column, table.column`.
 */
export function sqliteUniqueViolation(columns: string, cause: unknown): Error {
	return rememberSqliteError(
		Object.assign(
			new Error(`UNIQUE constraint failed: ${columns}`, { cause }),
			{ code: "SQLITE_CONSTRAINT_UNIQUE" },
		),
	) as Error;
}

/** What every driver's `layerSqlite` takes, so that they are interchangeable. */
export interface SqliteConnectOptions extends ObservabilityOptions {
	/** A file, or `:memory:`. */
	readonly dbPath: string;
	/** Run on the connection once it is open, each in order. */
	readonly schemaStatements?: ReadonlyArray<string> | undefined;
	/** How long a statement waits on a lock. Defaults to ten seconds. */
	readonly busyTimeoutMs?: number | undefined;
}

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
	// A positive subject-table probe is cached: every save would otherwise
	// pay a round trip to `sqlite_master`. An absence is probed again, so a
	// table created later is indexed from then on.
	private subjectsTablePresent = false;

	constructor(
		private readonly db: SqliteDatabase,
		private readonly config: SQLiteRepositoryConfig<Id, State, Event>,
	) {
		refuseProtectWithPayload(config);
		refuseReservedAggregateType(config);

		if (config.protect !== undefined) {
			throw new Error(
				`${config.aggregateType} states protect: bind it with makeSQLiteRepository before constructing a repository, so declared fields are never stored in the clear`,
			);
		}

		// Built directly, it is held to the database it is built on: one a
		// preset is in force for refuses a source with a declared field.
		if (!placedConfigs.has(config)) {
			refuseOutsidePrivacy(db, config as unknown as PolicySource);
		}

		this.upcasters = config.upcasters ?? {};
		// The store's policy, read once: what is in context when a load runs
		// does not change it. Under a preset, the one it holds the source to.
		bindAggregateIdFormatter(
			this,
			placedConfigs.get(config) ?? aggregateIdFormatterOf(db),
		);
	}

	get aggregateType(): string {
		return this.config.aggregateType;
	}

	load(id: Id): RepositoryResult<Aggregate<Id, State>> {
		return this.config.payload === undefined
			? this.loadInTransaction(id)
			: runSqliteTransaction(this.db, () => this.loadInTransaction(id));
	}

	private loadInTransaction(id: Id): RepositoryResult<Aggregate<Id, State>> {
		const tombstoned = this.isTombstoned(id);

		if (Result.isFailure(tombstoned)) return Result.fail(tombstoned.failure);

		if (tombstoned.success) return Result.fail(streamDeleted(id));

		const seed = this.readSnapshotRow(id);

		if (Result.isFailure(seed)) return Result.fail(seed.failure);

		const snapshotRow = seed.success;

		const rows = Result.try({
			try: () =>
				this.db.all(
					`SELECT ${EVENT_COLUMNS} FROM ${this.config.tableName}
           WHERE aggregate_type = ? AND aggregate_id = ? AND version > ?
           ORDER BY ${this.config.tableName}.version ASC`,
					this.config.aggregateType,
					id,
					snapshotRow?.version ?? 0,
				) as ReadonlyArray<EventRow>,
			catch: (err): DataError =>
				storageError(`Failed to read events for aggregate ${id}`, err),
		});

		if (Result.isFailure(rows)) return Result.fail(rows.failure);

		let state: State;
		let version: number;

		const payloads = this.config.payload;

		let storedEvents: ReadonlyArray<StoredEvent> | undefined;
		let decodedPayloads: ReadonlyArray<DecodedPayload> | undefined;

		if (
			payloads !== undefined &&
			(snapshotRow !== undefined || rows.success.length > 0)
		) {
			const seedAndTail = this.decodeSeedAndTail(id, snapshotRow, rows.success);

			if (Result.isFailure(seedAndTail)) {
				return Result.fail(seedAndTail.failure);
			}

			state = seedAndTail.success.state;
			version = seedAndTail.success.version;
			storedEvents = seedAndTail.success.storedEvents;
			decodedPayloads = seedAndTail.success.decodedTail;
		} else {
			const seedAlone = this.decodeSeedAlone(id, snapshotRow);

			if (Result.isFailure(seedAlone)) return Result.fail(seedAlone.failure);

			state = seedAlone.success.state;
			version = seedAlone.success.version;
			storedEvents = undefined;
			decodedPayloads = undefined;
		}

		for (const [index, row] of rows.success.entries()) {
			const stored = storedEvents?.[index] ?? toStoredEvent(row);
			const readable = readablePayload(
				payloads === undefined
					? stored.payload
					: decodedPayloads === undefined
						? payloads.decode(stored.payload, eventPayloadContext(stored))
						: decodedPayloads[index]!,
			);

			if (readable === undefined) {
				return Result.fail(
					subjectForgotten(
						stored.aggregateType,
						stored.aggregateId,
						stored.eventId,
					),
				);
			}

			const decoded = decodeStoredEvent(
				this.config.events,
				this.config.schemaVersion,
				this.upcasters,
				{ ...stored, payload: readable.payload },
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
		if (events.length === 0) return Result.succeed(undefined);

		return this.transaction(() => {
			const tombstoned = this.isTombstoned(id);

			if (Result.isFailure(tombstoned)) return Result.fail(tombstoned.failure);

			if (tombstoned.success) return Result.fail(streamDeleted(id));

			return this.saveEvents(id, expectedVersion, events, metadata);
		});
	}

	/**
	 * Marks an aggregate's events archived: readers and subscriptions skip
	 * them unless asked, while `load` still reads them. The flag is per
	 * event, so events appended afterwards stay live. Fails with
	 * `StreamDeleted` on a tombstoned id; archiving an unknown id is a
	 * no-op.
	 */
	archive(id: Id): RepositoryResult<void> {
		const ensured = this.ensureLifecycleSchema();

		if (Result.isFailure(ensured)) return Result.fail(ensured.failure);

		return this.transaction(() => {
			const tombstoned = this.isTombstoned(id);

			if (Result.isFailure(tombstoned)) return Result.fail(tombstoned.failure);

			if (tombstoned.success) return Result.fail(streamDeleted(id));

			return Result.try({
				try: () =>
					this.db.run(
						`UPDATE ${this.config.tableName} SET archived = 1
             WHERE aggregate_type = ? AND aggregate_id = ? AND archived = 0`,
						this.config.aggregateType,
						id,
					),
				catch: (err): DataError =>
					storageError(`Failed to archive aggregate ${id}`, err),
			});
		});
	}

	/**
	 * Deletes an aggregate's events and its snapshot row, and leaves a
	 * marker row so the id cannot be used again: `load`, `save` and
	 * `archive` fail with `StreamDeleted` from then on. Say goodbye with
	 * an event of the consumer's own first — a tombstoned consumer that is
	 * still behind never sees what it missed, and the store does not check
	 * for that farewell. Idempotent. While a hold stands over the id, it
	 * changes nothing and fails with `OnHold` instead.
	 */
	tombstone(id: Id): RepositoryResult<void> {
		const ensured = this.ensureLifecycleSchema();

		if (Result.isFailure(ensured)) return Result.fail(ensured.failure);

		return this.transaction(() => {
			// The transaction is already serialised, so the hold check joins
			// it: a hold placed after it waits for this commit.
			const held = this.heldReason(id);

			if (Result.isFailure(held)) return Result.fail(held.failure);

			if (held.success !== undefined) {
				return Result.fail(
					onHold({
						aggregate: [this.config.aggregateType, id],
						reason: held.success,
					}),
				);
			}

			const tombstones = tombstonesTableName(this.config.tableName);

			const marked = Result.try({
				try: () =>
					this.db.run(
						`INSERT OR IGNORE INTO ${tombstones} (aggregate_type, aggregate_id, tombstoned_at)
             VALUES (?, ?, ?)`,
						this.config.aggregateType,
						id,
						new Date().toISOString(),
					),
				catch: (err): DataError =>
					storageError(`Failed to tombstone aggregate ${id}`, err),
			});

			if (Result.isFailure(marked)) return Result.fail(marked.failure);

			const indexed = Result.try({
				try: () => {
					const subjects = eventSubjectsTableName(this.config.tableName);
					const present =
						this.subjectsTablePresent ||
						this.db.get(
							"SELECT name FROM sqlite_master WHERE type = 'table' AND name = ?",
							subjects,
						) != null;

					if (!present) return;

					this.subjectsTablePresent = true;

					this.db.run(
						`DELETE FROM ${subjects}
             WHERE event_id IN (SELECT event_id FROM ${this.config.tableName}
               WHERE aggregate_type = ? AND aggregate_id = ?)`,
						this.config.aggregateType,
						id,
					);
				},
				catch: (err): DataError =>
					storageError(`Failed to tombstone aggregate ${id}`, err),
			});

			if (Result.isFailure(indexed)) return Result.fail(indexed.failure);

			const events = Result.try({
				try: () =>
					this.db.run(
						`DELETE FROM ${this.config.tableName}
             WHERE aggregate_type = ? AND aggregate_id = ?`,
						this.config.aggregateType,
						id,
					),
				catch: (err): DataError =>
					storageError(`Failed to tombstone aggregate ${id}`, err),
			});

			if (Result.isFailure(events)) return Result.fail(events.failure);

			const snapshots = this.config.snapshots;

			if (!snapshots) return Result.succeed(undefined);

			return Result.try({
				try: () =>
					this.db.run(
						`DELETE FROM ${snapshots.tableName} WHERE aggregate_id = ?`,
						id,
					),
				catch: (err): DataError =>
					storageError(`Failed to tombstone aggregate ${id}`, err),
			});
		});
	}

	/**
	 * The reason of a hold standing over the id: its subject hold, this
	 * aggregate's hold, or a subject hold over anyone its events name.
	 * Nothing while the holds table is missing.
	 */
	private heldReason(id: Id): Result.Result<string | undefined, DataError> {
		const holdsName = this.config.holdsTable ?? "retention_holds";

		return Result.try({
			try: () => {
				const present =
					this.db.get(
						"SELECT name FROM sqlite_master WHERE type = 'table' AND name = ?",
						holdsName,
					) != null;

				if (!present) return undefined;

				const holds = `"${holdsName.replaceAll('"', '""')}"`;
				const subjects = eventSubjectsTableName(this.config.tableName);

				const indexed =
					this.subjectsTablePresent ||
					this.db.get(
						"SELECT name FROM sqlite_master WHERE type = 'table' AND name = ?",
						subjects,
					) != null;

				const row = this.db.get(
					`SELECT h.reason AS reason FROM ${holds} AS h
           WHERE h.subject = ? OR (h.aggregate_type = ? AND h.aggregate_id = ?)${
							indexed
								? ` OR h.subject IN (SELECT x.subject FROM ${subjects} AS x
                 JOIN ${this.config.tableName} AS e ON e.event_id = x.event_id
                 WHERE e.aggregate_type = ? AND e.aggregate_id = ?)`
								: ""
						}
           LIMIT 1`,
					...(indexed
						? [id, this.config.aggregateType, id, this.config.aggregateType, id]
						: [id, this.config.aggregateType, id]),
				) as { reason: string } | undefined | null;

				return row?.reason ?? undefined;
			},
			catch: (err): DataError =>
				storageError(`Failed to read the holds of ${id}`, err),
		});
	}

	/** Whether the id is reserved by a tombstone. */
	private isTombstoned(id: Id): Result.Result<boolean, DataError> {
		const checked = this.ensureLifecycleSchema();

		if (Result.isFailure(checked)) return Result.fail(checked.failure);

		const tombstones = tombstonesTableName(this.config.tableName);

		try {
			// `bun:sqlite` answers a missing row with `null`.
			const row = this.db.get(
				`SELECT 1 AS tombstoned FROM ${tombstones}
         WHERE aggregate_type = ? AND aggregate_id = ?`,
				this.config.aggregateType,
				id,
			) as { tombstoned: unknown } | undefined | null;

			return Result.succeed(row != null);
		} catch (err) {
			return Result.fail(
				storageError(`Failed to read tombstones for aggregate ${id}`, err),
			);
		}
	}

	private ensureLifecycleSchema(): Result.Result<void, DataError> {
		return checkLifecycleSchema(this.db, this.config.tableName);
	}

	private saveEvents(
		id: Id,
		expectedVersion: number,
		events: ReadonlyArray<Event>,
		metadata: EventMetadata,
	): RepositoryResult<void> {
		const metadataJson = JSON.stringify(metadata);
		const subjectsTable = eventSubjectsTableName(this.config.tableName);
		const indexPresent = this.subjectsTablePresent
			? Result.succeed(true)
			: Result.try({
					try: () => hasEventSubjectsTable(this.db, subjectsTable),
					catch: (err): DataError =>
						storageError(`Failed to read the subject index`, err),
				});

		if (Result.isFailure(indexPresent)) {
			return Result.fail(indexPresent.failure);
		}

		if (indexPresent.success) this.subjectsTablePresent = true;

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

			const eventId = crypto.randomUUID();
			const payload =
				this.config.payload === undefined
					? encoded.success
					: this.config.payload.encode(encoded.success, {
							kind: "event",
							aggregateType: this.config.aggregateType,
							aggregateId: id,
							eventType: eventTypeOf(event),
							schemaVersion: this.config.schemaVersion,
							eventId,
						});

			if (isForgotten(payload)) {
				return Result.fail(
					subjectForgotten(this.config.aggregateType, id, eventId),
				);
			}

			const written = Result.try({
				try: () =>
					this.db.run(
						`INSERT INTO ${this.config.tableName}
               (event_id, aggregate_type, aggregate_id, version, event_type, schema_version, payload, metadata, occurred_at)
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
						eventId,
						this.config.aggregateType,
						id,
						version,
						eventTypeOf(event),
						this.config.schemaVersion,
						JSON.stringify(payload),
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

			if (indexPresent.success) {
				const indexed = Result.try({
					try: () =>
						insertEventSubjects(
							this.db,
							subjectsTable,
							eventId,
							subjectsOfEvent({
								events: this.config.events,
								subject: this.config.subject,
								eventType: eventTypeOf(event),
								payload: encoded.success,
								aggregateId: id,
							}),
						),
					catch: (err): DataError =>
						storageError(`Failed to index the subjects of ${eventId}`, err),
				});

				if (Result.isFailure(indexed)) return indexed;
			}
		}

		return Result.succeed(undefined);
	}

	transaction<A, E>(
		body: () => Result.Result<A, E>,
	): Result.Result<A, E | DataError> {
		return runSqliteTransaction(this.db, body, "immediate");
	}

	private readSnapshotRow(
		id: Id,
	): Result.Result<
		{ readonly raw: Schema.Json; readonly version: number } | undefined,
		DataError
	> {
		const snapshots = this.config.snapshots;

		if (!snapshots) {
			return Result.succeed(undefined);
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
			return Result.succeed(undefined);
		}

		// A snapshot is a cache, so a stale schema version is discarded rather than
		// upcast — the log is always sufficient to rebuild it.
		if (
			toSafeInteger(row.success.schema_version, "schema_version") !==
			snapshots.schemaVersion
		) {
			return Result.succeed(undefined);
		}

		return Result.succeed({
			raw: JSON.parse(row.success.payload) as Schema.Json,
			version: toSafeInteger(row.success.version, "version"),
		});
	}

	private decodeSeedAlone(
		id: Id,
		snapshotRow:
			| { readonly raw: Schema.Json; readonly version: number }
			| undefined,
	): Result.Result<
		{ readonly state: State; readonly version: number },
		DataError
	> {
		const snapshots = this.config.snapshots;

		if (snapshotRow === undefined || snapshots === undefined) {
			return Result.succeed({ state: this.config.initial(id), version: 0 });
		}

		const readable = readablePayload(
			this.config.payload === undefined
				? snapshotRow.raw
				: this.config.payload.decode(snapshotRow.raw, {
						kind: "snapshot",
						aggregateType: this.config.aggregateType,
						aggregateId: id,
						schemaVersion: snapshots.schemaVersion,
						version: snapshotRow.version,
					}),
		);

		if (readable === undefined) {
			return Result.fail(subjectForgotten(this.config.aggregateType, id));
		}

		const decoded = Schema.decodeUnknownResult(snapshots.codec)(
			readable.payload,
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
			version: snapshotRow.version,
		});
	}

	/**
	 * One decode plan for a load's snapshot and its tail. A bound protection
	 * decodes both through `decodeLoad`, so a key they name opens once; the
	 * sharing ends with this load, and a key destroyed afterwards still
	 * opens forgotten on the next one. Handwritten callbacks keep their
	 * contract: the snapshot goes through `decode`, the tail through
	 * `decodeMany`, each called on the transform.
	 */
	private decodeSeedAndTail(
		id: Id,
		snapshotRow:
			| { readonly raw: Schema.Json; readonly version: number }
			| undefined,
		eventRows: ReadonlyArray<EventRow>,
	): Result.Result<
		{
			readonly state: State;
			readonly version: number;
			readonly storedEvents: ReadonlyArray<StoredEvent>;
			readonly decodedTail: ReadonlyArray<DecodedPayload>;
		},
		DataError
	> {
		const payload = this.config.payload;
		const storedEvents = eventRows.map(toStoredEvent);

		if (payload?.decodeLoad !== undefined) {
			return this.decodeSeedAndTailTogether(id, snapshotRow, storedEvents);
		}

		const seed = this.decodeSeedAlone(id, snapshotRow);

		if (Result.isFailure(seed)) return Result.fail(seed.failure);

		const tail = this.decodeTailBatched(storedEvents);

		if (Result.isFailure(tail)) return Result.fail(tail.failure);

		return Result.succeed({
			state: seed.success.state,
			version: seed.success.version,
			storedEvents,
			decodedTail: tail.success,
		});
	}

	/** The tail beside no snapshot, or beside one: only event entries. */
	private decodeTailBatched(
		storedEvents: ReadonlyArray<StoredEvent>,
	): Result.Result<ReadonlyArray<DecodedPayload>, DataError> {
		const payload = this.config.payload;

		if (payload?.decodeMany !== undefined) {
			// Called on the transform, so a method's receiver holds.
			const decoded = payload.decodeMany(
				storedEvents.map((stored) => ({
					payload: stored.payload,
					context: eventPayloadContext(stored),
				})),
			);

			if (decoded.length !== storedEvents.length) {
				return Result.fail(
					storageError(
						"decodeMany returned the wrong number of payloads",
						undefined,
					),
				);
			}

			return Result.succeed(decoded);
		}

		return Result.succeed(
			storedEvents.map((stored) =>
				payload === undefined
					? stored.payload
					: payload.decode(stored.payload, eventPayloadContext(stored)),
			),
		);
	}

	/**
	 * A bound protection's load: the snapshot followed by its tail, through
	 * one `decodeLoad`, so one key scope covers both.
	 */
	private decodeSeedAndTailTogether(
		id: Id,
		snapshotRow:
			| { readonly raw: Schema.Json; readonly version: number }
			| undefined,
		storedEvents: ReadonlyArray<StoredEvent>,
	): Result.Result<
		{
			readonly state: State;
			readonly version: number;
			readonly storedEvents: ReadonlyArray<StoredEvent>;
			readonly decodedTail: ReadonlyArray<DecodedPayload>;
		},
		DataError
	> {
		const snapshots = this.config.snapshots;
		const payload = this.config.payload!;
		const entries: Array<SyncLoadEntry> = [];

		if (snapshotRow !== undefined && snapshots !== undefined) {
			entries.push({
				payload: snapshotRow.raw,
				context: {
					kind: "snapshot",
					aggregateType: this.config.aggregateType,
					aggregateId: id,
					schemaVersion: snapshots.schemaVersion,
					version: snapshotRow.version,
				},
			});
		}

		for (const stored of storedEvents) {
			entries.push({
				payload: stored.payload,
				context: eventPayloadContext(stored),
			});
		}

		// A transform's synchronous decode throws its failure; the
		// transaction around the load turns it into one, as for one decode.
		// Called on the transform, so a method's receiver holds.
		const decoded = payload.decodeLoad!(entries);

		if (decoded.length !== entries.length) {
			return Result.fail(
				storageError(
					"decodeLoad returned the wrong number of payloads",
					undefined,
				),
			);
		}

		if (snapshotRow === undefined || snapshots === undefined) {
			return Result.succeed({
				state: this.config.initial(id),
				version: 0,
				storedEvents,
				decodedTail: decoded,
			});
		}

		const readable = readablePayload(decoded[0]!);

		if (readable === undefined) {
			return Result.fail(subjectForgotten(this.config.aggregateType, id));
		}

		const seed = Schema.decodeUnknownResult(snapshots.codec)(readable.payload);

		if (Result.isFailure(seed)) {
			return Result.fail(
				serializationError(
					`Failed to decode snapshot for aggregate ${id}: ${seed.failure.message}`,
					seed.failure,
				),
			);
		}

		return Result.succeed({
			state: seed.success,
			version: snapshotRow.version,
			storedEvents,
			decodedTail: decoded.slice(1),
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

		const payload =
			this.config.payload === undefined
				? encoded.success
				: this.config.payload.encode(encoded.success, {
						kind: "snapshot",
						aggregateType: this.config.aggregateType,
						aggregateId: id,
						schemaVersion: snapshots.schemaVersion,
						version,
					});

		if (isForgotten(payload)) {
			return Result.fail(subjectForgotten(this.config.aggregateType, id));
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
					JSON.stringify(payload),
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

/**
 * A statement to put first in a batch that must not commit for a tombstoned
 * aggregate. When the marker exists it attempts a row that breaks a
 * constraint, refusing the batch whole; when it does not, it selects no
 * rows and commits nothing. The same compare-and-swap idea as the
 * checkpoint's `guardStatement`, for a store with no transaction to hold.
 */
export function tombstoneGuardStatement(
	tombstonesTable: string,
	aggregateType: string,
	aggregateId: string,
): BatchStatement {
	return {
		sql: `INSERT INTO ${tombstonesTable} (aggregate_type, aggregate_id, tombstoned_at) SELECT ?, ?, NULL WHERE EXISTS (SELECT 1 FROM ${tombstonesTable} WHERE aggregate_type = ? AND aggregate_id = ?)`,
		params: [aggregateType, aggregateId, aggregateType, aggregateId],
	};
}

export interface AsyncSQLiteRepositoryConfig<
	Id extends string,
	State,
	Event,
	R = never,
> extends Omit<
	SQLiteRepositoryConfig<Id, State, Event, R>,
	"payload" | "protect"
> {
	/**
	 * Rewrites each event's payload on its way in and out, and each
	 * snapshot's: see `SqliteBatchPayloadTransform`. Its statements go in
	 * the append's batch. A load decodes its events with one `decodeMany`.
	 */
	readonly payload?: SqliteBatchPayloadTransform | undefined;
	readonly protect?: BatchProtection<any, R> | undefined;
}

export class AsyncSQLiteRepository<Id extends string, State, Event> {
	private readonly upcasters: UpcasterRegistry;
	private readonly formatId: AggregateIdFormatter;
	// A positive subject-table probe is cached: every append would otherwise
	// pay a round trip to `sqlite_master`. An absence is probed again, so a
	// table created later is indexed from then on.
	private subjectsTablePresent = false;

	constructor(
		private readonly db: SqliteAsyncDatabase,
		private readonly config: AsyncSQLiteRepositoryConfig<Id, State, Event, any>,
	) {
		if (config.protect !== undefined) {
			throw new Error(
				`${config.aggregateType} states protect: bind it with makeAsyncSQLiteRepository before constructing a repository, so declared fields are never stored in the clear`,
			);
		}

		// Built directly, it is held to the database it is built on: one a
		// preset is in force for refuses a source with a declared field.
		if (!placedConfigs.has(config)) {
			refuseOutsidePrivacy(db, config as unknown as PolicySource);
		}

		this.upcasters = config.upcasters ?? {};
		this.formatId = placedConfigs.get(config) ?? aggregateIdFormatterOf(db);
		bindAggregateIdFormatter(this, this.formatId);
	}

	get aggregateType(): string {
		return this.config.aggregateType;
	}

	load(id: Id): Effect.Effect<Aggregate<Id, State>, DataError> {
		const db = this.db;
		const config = this.config;
		const upcasters = this.upcasters;
		const readSnapshotRow = this.readSnapshotRow.bind(this);
		const decodeSnapshotPayload = this.decodeSnapshotPayload.bind(this);
		const writeSnapshot = this.writeSnapshot.bind(this);
		const isTombstoned = this.isTombstoned.bind(this);
		const formatId = this.formatId;

		return Effect.gen(function* () {
			yield* Effect.annotateCurrentSpan(
				aggregateSpanAttributes(formatId, id, {
					[SpanAttributes.aggregateType]: config.aggregateType,
				}),
			);

			if (yield* isTombstoned(id)) {
				return yield* Effect.fail(streamDeleted(id));
			}

			const snapshotRow = yield* readSnapshotRow(id);
			const baseVersion = snapshotRow?.version ?? 0;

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

			const storedEvents = rows.map(toStoredEvent);
			const snapshots = config.snapshots;
			const payload = config.payload;

			let state: State;
			let version = baseVersion;
			let readable: ReadonlyArray<StoredEvent | undefined>;

			if (payload?.decodeLoad !== undefined) {
				const entries: Array<LoadEntry> = [];

				if (snapshotRow !== undefined && snapshots !== undefined) {
					entries.push({
						payload: snapshotRow.raw,
						context: {
							kind: "snapshot",
							aggregateType: config.aggregateType,
							aggregateId: id,
							schemaVersion: snapshots.schemaVersion,
							version: snapshotRow.version,
						},
					});
				}

				for (const stored of storedEvents) {
					entries.push({
						payload: stored.payload,
						context: eventPayloadContext(stored),
					});
				}

				const decoded =
					entries.length === 0 ? [] : yield* payload.decodeLoad(entries);

				if (decoded.length !== entries.length) {
					return yield* Effect.fail(
						storageError(
							`decodeLoad answered ${decoded.length} payloads for ${entries.length} entries`,
							undefined,
						),
					);
				}

				const offset =
					snapshotRow !== undefined && snapshots !== undefined ? 1 : 0;

				state =
					snapshotRow !== undefined && snapshots !== undefined
						? yield* decodeSnapshotPayload(id, snapshots, decoded[0]!)
						: config.initial(id);

				readable = storedEvents.map((stored, index) => {
					const opened = readablePayload(decoded[index + offset]!);

					return opened === undefined
						? undefined
						: {
								...stored,
								payload: opened.payload,
								...(opened.erased.length === 0
									? {}
									: { erased: opened.erased }),
							};
				});
			} else {
				state =
					snapshotRow !== undefined && snapshots !== undefined
						? yield* decodeSnapshotPayload(
								id,
								snapshots,
								payload === undefined
									? snapshotRow.raw
									: yield* payload.decode(snapshotRow.raw, {
											kind: "snapshot",
											aggregateType: config.aggregateType,
											aggregateId: id,
											schemaVersion: snapshots.schemaVersion,
											version: snapshotRow.version,
										}),
							)
						: config.initial(id);

				readable = yield* decodePayloads(payload, storedEvents);
			}

			for (const [index, stored] of storedEvents.entries()) {
				const payloadOf = readable[index];

				if (payloadOf === undefined) {
					return yield* Effect.fail(
						subjectForgotten(
							stored.aggregateType,
							stored.aggregateId,
							stored.eventId,
						),
					);
				}

				const decoded = decodeStoredEvent(
					config.events,
					config.schemaVersion,
					upcasters,
					payloadOf,
				);

				if (Result.isFailure(decoded)) {
					return yield* Effect.fail(decoded.failure);
				}

				state = config.evolve(state, decoded.success);
				version = stored.version;
			}

			if (snapshots && rows.length >= snapshots.every) {
				yield* writeSnapshot(snapshots, id, version, state);
			}

			return { id, version, state };
		}).pipe(Effect.withSpan(Spans.load));
	}

	/**
	 * The statements that append the events, for a caller that batches them
	 * with its own. Synchronous, so it cannot run a payload transform: with
	 * one configured it fails, and `appendStatements` is the one to use.
	 */
	saveStatements(
		id: Id,
		expectedVersion: number,
		events: ReadonlyArray<Event>,
		metadata: EventMetadata,
	): Result.Result<ReadonlyArray<BatchStatement>, DataError> {
		return Result.map(
			this.plainEntries(id, expectedVersion, events, metadata),
			(entries) => entries.map((entry) => entry.statement),
		);
	}

	/**
	 * Each event's insert with the id and the codec-encoded payload it was
	 * built from, so `appendStatements` can index what the event holds.
	 */
	private plainEntries(
		id: Id,
		expectedVersion: number,
		events: ReadonlyArray<Event>,
		metadata: EventMetadata,
	): Result.Result<
		ReadonlyArray<{
			readonly statement: BatchStatement;
			readonly eventId: string;
			readonly event: Event;
			readonly payload: Schema.Json;
		}>,
		DataError
	> {
		if (this.config.payload !== undefined) {
			return Result.fail(
				storageError(
					`${this.config.aggregateType} has a payload transform, which saveStatements cannot run: use appendStatements`,
					undefined,
				),
			);
		}

		const entries: Array<{
			readonly statement: BatchStatement;
			readonly eventId: string;
			readonly event: Event;
			readonly payload: Schema.Json;
		}> = [];

		let version = expectedVersion;

		for (const event of events) {
			version += 1;
			const encoded = this.encodeEvent(id, event);

			if (Result.isFailure(encoded)) return Result.fail(encoded.failure);

			const eventId = crypto.randomUUID();

			entries.push({
				statement: this.insertStatement(
					eventId,
					id,
					version,
					event,
					encoded.success,
					metadata,
				),
				eventId,
				event,
				payload: encoded.success,
			});
		}

		return Result.succeed(entries);
	}

	/**
	 * The statements that append the events, through the payload transform
	 * when there is one: each event's insert, then the transform's own
	 * statements for it. Batch them whole, with whatever else commits with
	 * the events.
	 */
	appendStatements(
		id: Id,
		expectedVersion: number,
		events: ReadonlyArray<Event>,
		metadata: EventMetadata,
	): Effect.Effect<AppendStatements, DataError> {
		const transform = this.config.payload;

		const config = this.config;
		const db = this.db;
		const encodeEvent = this.encodeEvent.bind(this);
		const insertStatement = this.insertStatement.bind(this);
		const plainEntries = this.plainEntries.bind(this);
		const subjectsTable = eventSubjectsTableName(config.tableName);

		const indexOf = (
			items: ReadonlyArray<{
				readonly eventId: string;
				readonly event: Event;
				readonly payload: Schema.Json;
			}>,
		): Effect.Effect<
			ReadonlyMap<string, ReadonlyArray<BatchStatement>>,
			DataError
		> => {
			const statementsOf = (): ReadonlyMap<
				string,
				ReadonlyArray<BatchStatement>
			> =>
				new Map(
					items.map((item) => [
						item.eventId,
						subjectIndexStatements(
							subjectsTable,
							subjectsOfEvent({
								events: config.events,
								subject: config.subject,
								eventType: eventTypeOf(item.event),
								payload: item.payload,
								aggregateId: id,
							}).map((entry) => ({ ...entry, eventId: item.eventId })),
						),
					]),
				);

			if (this.subjectsTablePresent) return Effect.succeed(statementsOf());

			return Effect.tryPromise({
				try: () => hasEventSubjectsTableAsync(db, subjectsTable),
				catch: (err): DataError =>
					storageError("Failed to read the subject index", err),
			}).pipe(
				Effect.map((present) => {
					if (!present) return new Map<string, ReadonlyArray<BatchStatement>>();

					this.subjectsTablePresent = true;

					return statementsOf();
				}),
			);
		};

		if (transform === undefined) {
			return Effect.gen(function* () {
				const entries = yield* Effect.fromResult(
					plainEntries(id, expectedVersion, events, metadata),
				);

				const indexed = yield* indexOf(entries);
				const statements: BatchStatement[] = [];
				const inserts: number[] = [];

				for (const entry of entries) {
					inserts.push(statements.length);
					statements.push(
						entry.statement,
						...(indexed.get(entry.eventId) ?? []),
					);
				}

				return { statements, inserts, rechecks: [] };
			});
		}

		return Effect.gen(function* () {
			const statements: BatchStatement[] = [];
			const inserts: number[] = [];
			const rechecks: Array<() => Effect.Effect<void, DataError>> = [];

			if (transform.encodeMany !== undefined) {
				const entries: Array<PayloadEntry> = [];
				const prepared: Array<{
					readonly eventId: string;
					readonly version: number;
					readonly event: Event;
				}> = [];

				let version = expectedVersion;

				for (const event of events) {
					version += 1;
					const encoded = encodeEvent(id, event);

					if (Result.isFailure(encoded)) {
						return yield* Effect.fail(encoded.failure);
					}

					const eventId = crypto.randomUUID();

					entries.push({
						payload: encoded.success,
						context: {
							kind: "event",
							aggregateType: config.aggregateType,
							aggregateId: id,
							eventType: eventTypeOf(event),
							schemaVersion: config.schemaVersion,
							eventId,
						},
					});
					prepared.push({ eventId, version, event });
				}

				const transformed =
					entries.length === 0 ? [] : yield* transform.encodeMany(entries);

				if (transformed.length !== entries.length) {
					return yield* Effect.fail(
						storageError(
							`encodeMany answered ${transformed.length} payloads for ${entries.length} events`,
							undefined,
						),
					);
				}

				const indexed = yield* indexOf(
					prepared.map((item, position) => ({
						eventId: item.eventId,
						event: item.event,
						payload: entries[position]?.payload as Schema.Json,
					})),
				);

				for (const [index, each] of transformed.entries()) {
					const item = prepared[index]!;

					if (isForgotten(each)) {
						return yield* Effect.fail(
							subjectForgotten(config.aggregateType, id, item.eventId),
						);
					}

					if (each.recheck !== undefined) rechecks.push(each.recheck);

					inserts.push(statements.length);
					statements.push(
						insertStatement(
							item.eventId,
							id,
							item.version,
							item.event,
							each.payload,
							metadata,
						),
						...(each.statements ?? []),
						...(indexed.get(item.eventId) ?? []),
					);
				}

				return { statements, inserts, rechecks };
			}

			let version = expectedVersion;

			const plain: Array<{
				readonly eventId: string;
				readonly event: Event;
				readonly payload: Schema.Json;
			}> = [];

			for (const event of events) {
				version += 1;
				const encoded = encodeEvent(id, event);

				if (Result.isFailure(encoded)) {
					return yield* Effect.fail(encoded.failure);
				}

				// Minted before the transform runs, so what it writes can be
				// bound to the event.
				const eventId = crypto.randomUUID();
				const transformed = yield* encodeForBatch(transform, encoded.success, {
					kind: "event",
					aggregateType: config.aggregateType,
					aggregateId: id,
					eventType: eventTypeOf(event),
					schemaVersion: config.schemaVersion,
					eventId,
				});

				if (transformed.recheck !== undefined) {
					rechecks.push(transformed.recheck);
				}

				inserts.push(statements.length);
				statements.push(
					insertStatement(
						eventId,
						id,
						version,
						event,
						transformed.payload,
						metadata,
					),
					...transformed.statements,
				);
				plain.push({ eventId, event, payload: encoded.success });
			}

			const indexed = yield* indexOf(plain);

			for (const { eventId } of plain) {
				statements.push(...(indexed.get(eventId) ?? []));
			}

			return { statements, inserts, rechecks };
		});
	}

	private encodeEvent(
		id: Id,
		event: Event,
	): Result.Result<Schema.Json, DataError> {
		const encoded = Schema.encodeResult(this.config.events)(event);

		return Result.isFailure(encoded)
			? Result.fail(
					serializationError(
						`Failed to encode ${eventTypeOf(event)} for aggregate ${id}: ${encoded.failure.message}`,
						encoded.failure,
					),
				)
			: Result.succeed(encoded.success);
	}

	private insertStatement(
		eventId: string,
		id: Id,
		version: number,
		event: Event,
		payload: Schema.Json,
		metadata: EventMetadata,
	): BatchStatement {
		return {
			sql: `INSERT INTO ${this.config.tableName}
          (event_id, aggregate_type, aggregate_id, version, event_type, schema_version, payload, metadata, occurred_at)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
			params: [
				eventId,
				this.config.aggregateType,
				id,
				version,
				eventTypeOf(event),
				this.config.schemaVersion,
				JSON.stringify(payload),
				JSON.stringify(metadata),
				(this.config.occurredAt?.(event) ?? occurredAtOf(event)).toISOString(),
			],
		};
	}

	save(
		id: Id,
		expectedVersion: number,
		events: ReadonlyArray<Event>,
		metadata: EventMetadata,
	): Effect.Effect<void, DataError> {
		const db = this.db;
		const config = this.config;
		const appendStatements = this.appendStatements.bind(this);
		const ensureLifecycleSchema = this.ensureLifecycleSchema();
		const isTombstoned = this.isTombstoned.bind(this);
		const formatId = this.formatId;

		return Effect.gen(function* () {
			yield* Effect.annotateCurrentSpan(
				aggregateSpanAttributes(formatId, id, {
					[SpanAttributes.aggregateType]: config.aggregateType,
					[SpanAttributes.aggregateVersion]: expectedVersion,
					[SpanAttributes.eventCount]: events.length,
				}),
			);

			if (events.length === 0) return;

			yield* ensureLifecycleSchema;

			if (yield* isTombstoned(id)) {
				return yield* Effect.fail(streamDeleted(id));
			}

			const append = yield* appendStatements(
				id,
				expectedVersion,
				events,
				metadata,
			);

			// The guard refuses the batch when a tombstone landed since the
			// read above: without a transaction to hold, the check cannot be
			// part of the commit any other way.
			const guarded: ReadonlyArray<BatchStatement> = [
				tombstoneGuardStatement(
					tombstonesTableName(config.tableName),
					config.aggregateType,
					id,
				),
				...append.statements,
			];

			const results = yield* Effect.tryPromise({
				try: () => db.batch(guarded),
				catch: (err): DataError =>
					uniqueConstraintOf(err) !== undefined
						? concurrencyConflict(id, expectedVersion, err)
						: storageError(`Failed to save events for aggregate ${id}`, err),
			}).pipe(
				// The guard breaks the batch when a tombstone landed after
				// the read above; whatever the driver calls that failure, a
				// marker now present says what it was. A transform's own
				// guards — kept-apart values carry one per subject — are
				// explained the same way, through their rechecks.
				Effect.catch((failure) =>
					Effect.gen(function* () {
						if (yield* isTombstoned(id)) {
							return yield* Effect.fail(streamDeleted(id));
						}

						// A recheck succeeds when the batch failure had another
						// cause, and fails with the precise error when a
						// change that landed first explains it.
						for (const recheck of append.rechecks) {
							const translated = yield* recheck().pipe(
								Effect.match({
									onFailure: (error) => error,
									onSuccess: () => undefined,
								}),
							);

							if (translated !== undefined) {
								return yield* Effect.fail(translated);
							}
						}

						return yield* Effect.fail(failure);
					}),
				),
			);

			// Past the guard, whose own row count is always zero; a
			// transform's statements may change nothing.
			for (const index of append.inserts) {
				if (results[index + 1]?.affectedRows === 0) {
					return yield* Effect.fail(
						concurrencyConflict(
							id,
							expectedVersion,
							new Error("Expected version guard affected 0 rows"),
						),
					);
				}
			}
		}).pipe(Effect.withSpan(Spans.append));
	}

	/**
	 * Marks an aggregate's events archived: readers and subscriptions skip
	 * them unless asked, while `load` still reads them. The flag is per
	 * event, so events appended afterwards stay live. Fails with
	 * `StreamDeleted` on a tombstoned id; archiving an unknown id is a
	 * no-op.
	 */
	archive(id: Id): Effect.Effect<void, DataError> {
		const db = this.db;
		const config = this.config;
		const ensureLifecycleSchema = this.ensureLifecycleSchema();
		const isTombstoned = this.isTombstoned.bind(this);

		return Effect.gen(function* () {
			yield* ensureLifecycleSchema;

			if (yield* isTombstoned(id)) {
				return yield* Effect.fail(streamDeleted(id));
			}

			yield* Effect.tryPromise({
				try: () =>
					db.batch([
						tombstoneGuardStatement(
							tombstonesTableName(config.tableName),
							config.aggregateType,
							id,
						),
						{
							sql: `UPDATE ${config.tableName} SET archived = 1
                 WHERE aggregate_type = ? AND aggregate_id = ? AND archived = 0`,
							params: [config.aggregateType, id],
						},
					]),
				catch: (err): DataError =>
					storageError(`Failed to archive aggregate ${id}`, err),
			}).pipe(
				Effect.catch((failure) =>
					Effect.flatMap(isTombstoned(id), (tombstoned) =>
						tombstoned ? Effect.fail(streamDeleted(id)) : Effect.fail(failure),
					),
				),
			);
		});
	}

	/**
	 * Deletes an aggregate's events and its snapshot row, and leaves a
	 * marker row so the id cannot be used again: `load`, `save` and
	 * `archive` fail with `StreamDeleted` from then on. Say goodbye with
	 * an event of the consumer's own first — a tombstoned consumer that is
	 * still behind never sees what it missed, and the store does not check
	 * for that farewell. Idempotent.
	 */
	tombstone(id: Id): Effect.Effect<void, DataError> {
		const db = this.db;
		const config = this.config;
		const ensureLifecycleSchema = this.ensureLifecycleSchema();

		const indexSeen = this.subjectsTablePresent;

		const noteIndexSeen = (): void => {
			this.subjectsTablePresent = true;
		};

		return Effect.gen(function* () {
			yield* ensureLifecycleSchema;

			const tombstones = tombstonesTableName(config.tableName);

			const subjectsTable = eventSubjectsTableName(config.tableName);
			const indexPresent = indexSeen
				? true
				: yield* Effect.tryPromise({
						try: () => hasEventSubjectsTableAsync(db, subjectsTable),
						catch: (err): DataError =>
							storageError(`Failed to read the subject index`, err),
					});

			if (indexPresent) noteIndexSeen();

			const statements: Array<BatchStatement> = [
				{
					sql: `INSERT OR IGNORE INTO ${tombstones} (aggregate_type, aggregate_id, tombstoned_at)
             VALUES (?, ?, ?)`,
					params: [config.aggregateType, id, new Date().toISOString()],
				},
			];

			if (indexPresent) {
				statements.push({
					sql: `DELETE FROM ${subjectsTable}
             WHERE event_id IN (SELECT event_id FROM ${config.tableName}
               WHERE aggregate_type = ? AND aggregate_id = ?)`,
					params: [config.aggregateType, id],
				});
			}

			statements.push({
				sql: `DELETE FROM ${config.tableName}
             WHERE aggregate_type = ? AND aggregate_id = ?`,
				params: [config.aggregateType, id],
			});

			if (config.snapshots) {
				statements.push({
					sql: `DELETE FROM ${config.snapshots.tableName} WHERE aggregate_id = ?`,
					params: [id],
				});
			}

			yield* Effect.tryPromise({
				try: () => db.batch(statements),
				catch: (err): DataError =>
					storageError(`Failed to tombstone aggregate ${id}`, err),
			});
		});
	}

	/** Whether the id is reserved by a tombstone. */
	private isTombstoned(id: Id): Effect.Effect<boolean, DataError> {
		const db = this.db;
		const config = this.config;

		return this.ensureLifecycleSchema().pipe(
			Effect.flatMap(() =>
				Effect.tryPromise({
					try: async () => {
						const row = await db.get<{ tombstoned: unknown }>(
							`SELECT 1 AS tombstoned FROM ${tombstonesTableName(config.tableName)}
             WHERE aggregate_type = ? AND aggregate_id = ?`,
							config.aggregateType,
							id,
						);

						return row != null;
					},
					catch: (err): DataError =>
						storageError(`Failed to read tombstones for aggregate ${id}`, err),
				}),
			),
		);
	}

	private ensureLifecycleSchema(): Effect.Effect<void, DataError> {
		return checkAsyncLifecycleSchema(this.db, this.config.tableName);
	}

	private readSnapshotRow(
		id: Id,
	): Effect.Effect<
		{ readonly raw: Schema.Json; readonly version: number } | undefined,
		DataError
	> {
		const snapshots = this.config.snapshots;

		if (!snapshots) return Effect.succeed(undefined);

		const db = this.db;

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

			if (!row) return undefined;

			const schemaVersion = toSafeInteger(row.schema_version, "schema_version");

			if (schemaVersion !== snapshots.schemaVersion) return undefined;

			const version = toSafeInteger(row.version, "version");
			const raw = JSON.parse(row.payload) as Schema.Json;

			return { raw, version };
		});
	}

	private decodeSnapshotPayload(
		id: Id,
		snapshots: SnapshotConfig<State>,
		decodedPayload: DecodedPayload,
	): Effect.Effect<State, DataError> {
		const readable = readablePayload(decodedPayload);

		if (readable === undefined) {
			return Effect.fail(subjectForgotten(this.config.aggregateType, id));
		}

		const decoded = Schema.decodeUnknownResult(snapshots.codec)(
			readable.payload,
		);

		if (Result.isFailure(decoded)) {
			return Effect.fail(
				serializationError(
					`Failed to decode snapshot for aggregate ${id}: ${decoded.failure.message}`,
					decoded.failure,
				),
			);
		}

		return Effect.succeed(decoded.success);
	}

	private writeSnapshot(
		snapshots: SnapshotConfig<State>,
		id: Id,
		version: number,
		state: State,
	): Effect.Effect<void, DataError> {
		const db = this.db;
		const ensureLifecycleSchema = this.ensureLifecycleSchema();
		const isTombstoned = this.isTombstoned.bind(this);
		const aggregateType = this.config.aggregateType;
		const tombstones = tombstonesTableName(this.config.tableName);
		const transform = this.config.payload;

		return Effect.gen(function* () {
			yield* ensureLifecycleSchema;

			const encoded = Schema.encodeResult(snapshots.codec)(state);

			if (Result.isFailure(encoded)) {
				return yield* Effect.fail(
					serializationError(
						`Failed to encode snapshot for aggregate ${id}: ${encoded.failure.message}`,
						encoded.failure,
					),
				);
			}

			const transformed =
				transform === undefined
					? { payload: encoded.success, statements: [] }
					: yield* encodeForBatch(transform, encoded.success, {
							kind: "snapshot",
							aggregateType,
							aggregateId: id,
							schemaVersion: snapshots.schemaVersion,
							version,
						});

			yield* Effect.tryPromise({
				try: () =>
					db.batch([
						tombstoneGuardStatement(tombstones, aggregateType, id),
						{
							sql: `INSERT OR REPLACE INTO ${snapshots.tableName}
                     (aggregate_id, version, schema_version, payload, created_at)
                   VALUES (?, ?, ?, ?, ?)`,
							params: [
								id,
								version,
								snapshots.schemaVersion,
								JSON.stringify(transformed.payload),
								new Date().toISOString(),
							],
						},
						...transformed.statements,
					]),
				catch: (err): DataError =>
					storageError(`Failed to write snapshot for aggregate ${id}`, err),
			}).pipe(
				Effect.catch((failure) =>
					Effect.flatMap(isTombstoned(id), (deleted) =>
						deleted ? Effect.fail(streamDeleted(id)) : Effect.fail(failure),
					),
				),
			);
		});
	}
}

export function makeAsyncSQLiteRepository<
	Id extends string,
	State,
	Event,
	R = never,
>(
	config: AsyncSQLiteRepositoryConfig<Id, State, Event, R>,
): Effect.Effect<
	AsyncSQLiteRepository<Id, State, Event>,
	never,
	SqliteAsyncDatabase | R
> {
	refuseProtectWithPayload(config);
	refuseReservedAggregateType(config);
	const target = {
		aggregateType: config.aggregateType,
		events: config.events,
		subject: config.subject,
		snapshots: config.snapshots?.codec,
	};

	const bound = isUnprotected(config.protect)
		? undefined
		: config.protect?.bind(target);

	if (bound !== undefined && !("batchTransform" in bound)) {
		throw new Error(
			`${config.aggregateType} states a protection without a batch face: an asynchronous SQLite repository cannot run its transaction transform`,
		);
	}

	return Effect.gen(function* () {
		const db = yield* SqliteAsyncDatabase;
		const placed = yield* underPrivacy(config, {
			store: db,
			face: "batchTransform",
		});

		const payload =
			bound === undefined
				? ((placed.payload as SqliteBatchPayloadTransform | undefined) ??
					config.payload)
				: yield* (
						bound as {
							readonly batchTransform: Effect.Effect<
								SqliteBatchPayloadTransform,
								never,
								R
							>;
						}
					).batchTransform;

		return new AsyncSQLiteRepository(
			db,
			placedConfig(
				{ ...placed.config, protect: undefined, payload },
				placed.aggregateIds,
			),
		);
	});
}

/**
 * Total order over every aggregate type — the cursor projection rebuilds and
 * catch-up subscriptions read from.
 */
function checkLifecycleSchema(
	db: SqliteDatabase,
	table: string,
): Result.Result<void, DataError> {
	return Result.try({
		try: () => {
			const columns = db.all(`PRAGMA table_info(${table})`) as ReadonlyArray<{
				name: string;
			}>;

			const marker = db.get(
				"SELECT name FROM sqlite_master WHERE type = 'table' AND name = ?",
				tombstonesTableName(table),
			);

			return (
				columns.some((column) => column.name === "archived") && marker != null
			);
		},
		catch: (err): DataError =>
			storageError("Failed to inspect lifecycle schema", err),
	}).pipe(
		Result.flatMap((ready) =>
			ready
				? Result.succeed(undefined)
				: Result.fail(lifecycleMigrationRequired()),
		),
	);
}

function checkAsyncLifecycleSchema(
	db: SqliteAsyncDatabase,
	table: string,
): Effect.Effect<void, DataError> {
	return Effect.tryPromise({
		try: async () => {
			const columns = await db.all<{ name: string }>(
				`PRAGMA table_info(${table})`,
			);

			const marker = await db.get(
				"SELECT name FROM sqlite_master WHERE type = 'table' AND name = ?",
				tombstonesTableName(table),
			);

			return (
				columns.some((column) => column.name === "archived") && marker != null
			);
		},
		catch: (err): DataError =>
			storageError("Failed to inspect lifecycle schema", err),
	}).pipe(
		Effect.flatMap((ready) =>
			ready ? Effect.void : Effect.fail(lifecycleMigrationRequired()),
		),
	);
}

export class SQLiteEventStoreReader {
	constructor(
		private readonly db: SqliteDatabase,
		private readonly tableName = "events",
	) {}

	/**
	 * Events after `fromGlobalSeq`, in log order. Archived ones are skipped
	 * unless `includeArchived` is set; `load` reads an aggregate's own
	 * events either way.
	 */
	readAll(
		fromGlobalSeq: number,
		limit = 1000,
		includeArchived = false,
	): RepositoryResult<ReadonlyArray<StoredEvent>> {
		const checked = checkLifecycleSchema(this.db, this.tableName);

		if (Result.isFailure(checked)) return Result.fail(checked.failure);

		return Result.try({
			try: () =>
				(
					this.db.all(
						`SELECT ${EVENT_COLUMNS} FROM ${this.tableName}
             WHERE global_seq > ?${includeArchived ? "" : " AND archived = 0"} ORDER BY ${this.tableName}.global_seq ASC LIMIT ?`,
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

	/** The saved sequence number, or `undefined` when there is no row. */
	read(name: string): RepositoryResult<number | undefined> {
		return Result.try({
			try: () => {
				const row = this.db.get(
					`SELECT CAST(global_seq AS TEXT) AS global_seq FROM ${this.tableName} WHERE name = ?`,
					name,
				) as { global_seq: number | bigint | string } | undefined;

				return row ? toSafeInteger(row.global_seq, "global_seq") : undefined;
			},
			catch: (err): DataError =>
				storageError(`Failed to read checkpoint ${name}`, err),
		});
	}

	/**
	 * Creates the row at `start` unless one exists; never moves an existing one.
	 * A projector calls this when made afresh, and a caller can use it (or
	 * `write`) to bring a removed checkpoint back on purpose.
	 */
	ensure(name: string, start = 0): RepositoryResult<void> {
		return Result.try({
			try: () =>
				this.db.run(
					`INSERT INTO ${this.tableName} (name, global_seq) VALUES (?, ?)
           ON CONFLICT (name) DO NOTHING`,
					name,
					start,
				),
			catch: (err): DataError =>
				storageError(`Failed to create checkpoint ${name}`, err),
		});
	}

	/**
	 * Moves the checkpoint, creating the row when it is missing: this is how a
	 * removed checkpoint is brought back on purpose.
	 */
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

	remove(name: string): RepositoryResult<void> {
		return Result.try({
			try: () =>
				this.db.run(`DELETE FROM ${this.tableName} WHERE name = ?`, name),
			catch: (err): DataError =>
				storageError(`Failed to remove checkpoint ${name}`, err),
		});
	}
}

/**
 * Which versions of a projection, after its first, have gone live inline. A
 * version is building, fed by its projector, until `goLive` gives it a row;
 * from then on the command bus that lists it applies it in each dispatch. A
 * version never goes back: its row goes only when it retires.
 */
export class SQLiteProjectionVersions {
	constructor(
		private readonly db: SqliteDatabase,
		private readonly tableName = "projection_versions",
	) {}

	isInline(name: string): RepositoryResult<boolean> {
		return Result.try({
			// A driver answers `null` or `undefined` for no row.
			try: () =>
				Boolean(
					this.db.get(
						`SELECT 1 AS inline FROM ${this.tableName} WHERE name = ?`,
						name,
					),
				),
			catch: (err): DataError =>
				storageError(`Failed to read projection version ${name}`, err),
		});
	}

	/** Keeps the first time it was marked, if it already was. */
	markInline(name: string): RepositoryResult<void> {
		return Result.try({
			try: () =>
				this.db.run(
					`INSERT INTO ${this.tableName} (name, inline_since) VALUES (?, ?) ON CONFLICT (name) DO NOTHING`,
					name,
					new Date().toISOString(),
				),
			catch: (err): DataError =>
				storageError(`Failed to mark projection version ${name} inline`, err),
		});
	}

	remove(name: string): RepositoryResult<void> {
		return Result.try({
			try: () =>
				this.db.run(`DELETE FROM ${this.tableName} WHERE name = ?`, name),
			catch: (err): DataError =>
				storageError(`Failed to remove projection version ${name}`, err),
		});
	}
}

/** `SQLiteEventStoreReader` for a database that answers asynchronously. */
export class AsyncSQLiteEventStoreReader {
	constructor(
		private readonly db: SqliteAsyncDatabase,
		private readonly tableName = "events",
	) {}

	/**
	 * Events after `fromGlobalSeq`, in log order. Archived ones are skipped
	 * unless `includeArchived` is set; `load` reads an aggregate's own
	 * events either way.
	 */
	readAll(
		fromGlobalSeq: number,
		limit = 1000,
		includeArchived = false,
	): Effect.Effect<ReadonlyArray<StoredEvent>, DataError> {
		return checkAsyncLifecycleSchema(this.db, this.tableName).pipe(
			Effect.flatMap(() =>
				Effect.tryPromise({
					try: async () =>
						(
							await this.db.all<EventRow>(
								`SELECT ${EVENT_COLUMNS} FROM ${this.tableName}
             WHERE global_seq > ?${includeArchived ? "" : " AND archived = 0"} ORDER BY ${this.tableName}.global_seq ASC LIMIT ?`,
								fromGlobalSeq,
								limit,
							)
						).map(toStoredEvent),
					catch: (err): DataError =>
						storageError(
							`Failed to read events after global_seq ${fromGlobalSeq}`,
							err,
						),
				}),
			),
		);
	}

	latestGlobalSeq(): Effect.Effect<number, DataError> {
		return Effect.tryPromise({
			try: async () => {
				const row = await this.db.get<{
					seq: number | bigint | string | null;
				}>(
					`SELECT CAST(MAX(global_seq) AS TEXT) AS seq FROM ${this.tableName}`,
				);

				return row?.seq == null ? 0 : toSafeInteger(row.seq, "global_seq");
			},
			catch: (err): DataError =>
				storageError("Failed to read the latest global sequence", err),
		});
	}
}

/**
 * `SQLiteProjectionCheckpoints` for a database that answers asynchronously
 * and commits a batch of statements at a time. With no transaction to read
 * and write inside, a checkpoint moves by compare-and-swap instead.
 */
export class AsyncSQLiteProjectionCheckpoints {
	constructor(
		private readonly db: SqliteAsyncDatabase,
		private readonly tableName = "projection_checkpoints",
	) {}

	/** The saved sequence number, or `undefined` when there is no row. */
	read(name: string): Effect.Effect<number | undefined, DataError> {
		return Effect.tryPromise({
			try: async () => {
				const row = await this.db.get<{
					global_seq: number | bigint | string;
				}>(
					`SELECT CAST(global_seq AS TEXT) AS global_seq FROM ${this.tableName} WHERE name = ?`,
					name,
				);

				return row ? toSafeInteger(row.global_seq, "global_seq") : undefined;
			},
			catch: (err): DataError =>
				storageError(`Failed to read checkpoint ${name}`, err),
		});
	}

	/**
	 * Creates the row at `start` unless one exists; never moves an existing one.
	 * A projector calls this when made afresh, and a caller can use it (or
	 * `writeStatement`) to bring a removed checkpoint back on purpose.
	 */
	ensure(name: string, start = 0): Effect.Effect<void, DataError> {
		return Effect.tryPromise({
			try: () => this.db.batch([this.ensureStatement(name, start)]),
			catch: (err): DataError =>
				storageError(`Failed to create checkpoint ${name}`, err),
		}).pipe(Effect.asVoid);
	}

	ensureStatement(name: string, start = 0): BatchStatement {
		return {
			sql: `INSERT INTO ${this.tableName} (name, global_seq) VALUES (?, ?) ON CONFLICT (name) DO NOTHING`,
			params: [name, start],
		};
	}

	/**
	 * A statement to put first in a batch that relies on the checkpoint still
	 * being present — and, when `expected` is given, still at that position. If
	 * it has moved or been removed since, the statement breaks a constraint and
	 * the whole batch is undone with it.
	 */
	guardStatement(name: string, expected?: number): BatchStatement {
		return expected === undefined
			? {
					sql: `INSERT INTO ${this.tableName} (name, global_seq) SELECT ?, NULL WHERE NOT EXISTS (SELECT 1 FROM ${this.tableName} WHERE name = ?)`,
					params: [name, name],
				}
			: {
					sql: `INSERT INTO ${this.tableName} (name, global_seq) SELECT ?, NULL WHERE NOT EXISTS (SELECT 1 FROM ${this.tableName} WHERE name = ? AND global_seq = ?)`,
					params: [name, name, expected],
				};
	}

	removeStatement(name: string): BatchStatement {
		return {
			sql: `DELETE FROM ${this.tableName} WHERE name = ?`,
			params: [name],
		};
	}

	/**
	 * A statement that sets the checkpoint, to put last in the same batch.
	 * Creates the row when it is missing: this is how a removed checkpoint is
	 * brought back on purpose.
	 */
	writeStatement(name: string, globalSeq: number): BatchStatement {
		return {
			sql: `INSERT INTO ${this.tableName} (name, global_seq) VALUES (?, ?) ON CONFLICT (name) DO UPDATE SET global_seq = excluded.global_seq`,
			params: [name, globalSeq],
		};
	}
}

/**
 * One table for every aggregate type: `global_seq` gives a total order, and the
 * `(aggregate_type, aggregate_id, version)` unique index is what turns a stale
 * writer into a constraint violation instead of a lost update.
 *
 * `archived` is the flag `archive` sets: readers and subscriptions skip those
 * rows unless asked, while `load` still reads them. It defaults to 0, and a
 * partial index keeps the live path — everything not archived — as fast as
 * the unfiltered scan was.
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
    archived INTEGER NOT NULL DEFAULT 0,
    UNIQUE (aggregate_type, aggregate_id, version)
  );`;
}

/**
 * The live path's index: every reader and subscription asks for rows that are
 * not archived, and the partial index answers without touching archived ones.
 */
/** One-time upgrade for an events table created before lifecycle support. */
export function makeSqliteLifecycleMigrationSql(
	eventsTable = "events",
): ReadonlyArray<string> {
	return [
		`ALTER TABLE ${eventsTable} ADD COLUMN archived INTEGER NOT NULL DEFAULT 0`,
		makeEventsArchiveIndexSql(eventsTable),
		makeSqliteTombstonesTableSql(eventsTable),
	];
}

export function makeEventsArchiveIndexSql(tableName = "events"): string {
	return `CREATE INDEX IF NOT EXISTS ${tableName}_live_seq_idx ON ${tableName} (global_seq) WHERE archived = 0;`;
}

/**
 * Where an events table's tombstones live, one row per deleted aggregate.
 * Derived from the events table, the way the tags table is, so two logs in
 * one database never share one. The row is the marker that keeps a deleted
 * id reserved: its events and snapshot are gone, the marker is not.
 */
export const tombstonesTableName = (eventsTable: string): string =>
	`${eventsTable}_tombstones`;

/** One row per tombstoned aggregate: the marker that reserves its id. */
export function makeSqliteTombstonesTableSql(eventsTable = "events"): string {
	return `CREATE TABLE IF NOT EXISTS ${tombstonesTableName(eventsTable)} (
    aggregate_type TEXT NOT NULL,
    aggregate_id TEXT NOT NULL,
    tombstoned_at TEXT NOT NULL,
    PRIMARY KEY (aggregate_type, aggregate_id)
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

/** The versions of projections that have gone live inline, one row each. */
export function makeProjectionVersionsTableSql(
	tableName = "projection_versions",
): string {
	return `CREATE TABLE IF NOT EXISTS ${tableName} (
    name TEXT PRIMARY KEY,
    inline_since TEXT NOT NULL
  );`;
}

/**
 * Where the events of `eventsTable` keep their tags, one row per event tag:
 * derived from the events table, the way Postgres derives its own, so two
 * logs in one database never share one.
 */
export const eventTagsTableName = (eventsTable: string): string =>
	`${eventsTable}_tags`;

/**
 * Where the events of `eventsTable` are indexed by the subjects they hold
 * declared data of, one row per event and subject. Derived from the events
 * table, the way the tags table is, so two logs in one database never share
 * one. Written with each event, in its transaction or batch; read by
 * `subjectEvents`, `aggregatesOf`, `subjectsIn` and `exportSubject`.
 */
export const eventSubjectsTableName = (eventsTable: string): string =>
	`${eventsTable}_subjects`;

/**
 * The subject index beside the events: which events hold declared data of
 * which subject, with the paths that are theirs. `paths` is a JSON array of
 * declared paths, read back without decoding the payload. An old store
 * without this table keeps writing: every write guards on `sqlite_master`,
 * so a missing table inserts nothing instead of failing.
 */
export function makeEventSubjectsTableSql(eventsTable = "events"): string {
	const subjects = eventSubjectsTableName(eventsTable);

	return `CREATE TABLE IF NOT EXISTS ${subjects} (
    event_id TEXT NOT NULL,
    subject TEXT NOT NULL,
    paths TEXT NOT NULL,
    PRIMARY KEY (event_id, subject)
  );
  CREATE INDEX IF NOT EXISTS ${subjects}_by_subject ON ${subjects} (subject);`;
}

/** One row of the subject index, as `insertEventSubjects` writes it. */
export interface EventSubjectRow {
	readonly eventId: string;
	readonly subject: string;
	readonly paths: ReadonlyArray<string>;
}

/**
 * The statements that index an event's subjects, for a caller that batches
 * them with the event's own insert: one row per subject. Only batched when
 * the table is there — the caller checks `hasEventSubjectsTable` first — so
 * an old store without it still writes its events.
 */
export function subjectIndexStatements(
	subjectsTable: string,
	rows: ReadonlyArray<EventSubjectRow>,
): ReadonlyArray<BatchStatement> {
	return rows.map((row) => ({
		sql: `INSERT OR IGNORE INTO ${subjectsTable} (event_id, subject, paths) VALUES (?, ?, ?)`,
		params: [row.eventId, row.subject, JSON.stringify(row.paths)],
	}));
}

/**
 * Whether the subject index table is there. An old store written before the
 * index keeps writing without it: its callers check this first and skip the
 * index rows when it is missing.
 */
export const hasEventSubjectsTable = (
	db: SqliteDatabase,
	subjectsTable: string,
): boolean =>
	db.get(
		"SELECT name FROM sqlite_master WHERE type = 'table' AND name = ?",
		subjectsTable,
	) != null;

/** `hasEventSubjectsTable`, for a store reached asynchronously, D1 among them. */
export const hasEventSubjectsTableAsync = (
	db: SqliteAsyncDatabase,
	subjectsTable: string,
): Promise<boolean> =>
	db
		.get<{ readonly name: string } | undefined>(
			"SELECT name FROM sqlite_master WHERE type = 'table' AND name = ?",
			subjectsTable,
		)
		.then((row) => row != null);

/**
 * Inserts an event's index rows through an open synchronous transaction, so
 * they commit with the event or not at all. Only called when the table is
 * there — the caller checked `hasEventSubjectsTable` first.
 */
export const insertEventSubjects = (
	db: SqliteDatabase,
	subjectsTable: string,
	eventId: string,
	subjects: ReadonlyArray<EventSubject>,
): void => {
	for (const statement of subjectIndexStatements(
		subjectsTable,
		subjects.map((entry) => ({ ...entry, eventId })),
	)) {
		db.run(statement.sql, ...(statement.params ?? []));
	}
};

/**
 * Where the events of `eventsTable` record which of their tags are a
 * subject's, for `forget` to delete them: see `personalTag`.
 */
export const eventPersonalTagsTableName = (eventsTable: string): string =>
	`${eventsTable}_personal_tags`;

/**
 * One row per personal tag of an event, naming its subject. Part of
 * `makeEventTagsTableSql`; on its own, it is the migration a log whose tags
 * table predates it runs before appending a personal tag. Such a log still
 * appends plain ones.
 */
export function makeEventPersonalTagsTableSql(eventsTable = "events"): string {
	const personal = eventPersonalTagsTableName(eventsTable);

	return `CREATE TABLE IF NOT EXISTS ${personal} (
    global_seq INTEGER NOT NULL,
    tag TEXT NOT NULL,
    subject TEXT NOT NULL,
    PRIMARY KEY (global_seq, tag, subject)
  );
  CREATE INDEX IF NOT EXISTS ${personal}_by_subject ON ${personal} (subject);`;
}

/**
 * Tags of events in the log, each tag once per event, indexed by tag: a query
 * with a tag starts from the tags table instead of scanning the log. And,
 * beside it, which of them are a subject's (`makeEventPersonalTagsTableSql`).
 */
export function makeEventTagsTableSql(eventsTable = "events"): string {
	const tags = eventTagsTableName(eventsTable);

	return `CREATE TABLE IF NOT EXISTS ${tags} (
    global_seq INTEGER NOT NULL,
    tag TEXT NOT NULL,
    PRIMARY KEY (global_seq, tag)
  );
  CREATE INDEX IF NOT EXISTS ${tags}_tag_seq_idx ON ${tags} (tag, global_seq);
  ${makeEventPersonalTagsTableSql(eventsTable)}`;
}

/** The refusal of a personal tag on a log without the table for it. */
const personalTagsMissing = (eventsTable: string): DataError => {
	const maker =
		eventsTable === "events"
			? "makeEventPersonalTagsTableSql()"
			: `makeEventPersonalTagsTableSql(${JSON.stringify(eventsTable)})`;

	return storageError(
		`A personal tag needs the table ${eventPersonalTagsTableName(eventsTable)}: create it with ${maker}, part of makeEventTagsTableSql`,
		undefined,
	);
};

/** Whether a subject is forgotten: its marker is in the log. */
const forgottenSubjectSql = (eventsTable: string): string =>
	`SELECT aggregate_id AS subject FROM ${eventsTable} WHERE aggregate_type = '${forgottenStream}' AND event_type = 'SubjectForgotten' AND aggregate_id = ?`;

export type { SqliteTaggedStatement, SqliteTaggedTables } from "./tagged-query";
export { matchingGlobalSeqsSql, taggedConditionSql } from "./tagged-query";

export interface SqliteTaggedEventStoreConfig<Event, R = never> {
	readonly protect?: SyncProtection<any, R> | undefined;
	readonly subject?: PersonalSubject | undefined;
	readonly payload?: SqlitePayloadTransform | undefined;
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
	/** Which instant the event happened at; the clock's now when omitted. */
	readonly occurredAt?: ((event: Event) => Date) | undefined;
}

/**
 * Tagged events in the SQLite log, read by query and appended on condition.
 * Positions are the log's `global_seq`: a query reads its position first and
 * matches only up to it, so what it returns covers every event committed at
 * its position and a condition after it counts exactly the ones it did not
 * see — even when another connection commits between the query's statements.
 *
 * `appendIf` takes the write lock and commits check and insert together;
 * inside a caller's transaction it runs as a savepoint of it, atomic with
 * whatever else the caller does.
 */
export type SqliteTaggedEventStore<Event> = TaggedEventStore<Event, number>;

interface PendingTaggedEvent {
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

const uniqueSortedTags = (values: Iterable<string>): ReadonlyArray<string> =>
	[...new Set(values)].toSorted();

/** Every subject a personal tag of these events names, once each. */
const personalSubjectsOf = (
	pending: ReadonlyArray<PendingTaggedEvent>,
): ReadonlyArray<string> =>
	uniqueSortedTags(
		pending.flatMap((event) => event.personal.map((each) => each.subject)),
	);

/** The event of `pending` that carries a tag of `subject`. */
const eventTaggedFor = (
	pending: ReadonlyArray<PendingTaggedEvent>,
	subject: string,
): PendingTaggedEvent =>
	pending.find((each) => each.personal.some((tag) => tag.subject === subject))!;

/**
 * One `UNION ALL` branch per query item overflows SQLite's compound-SELECT
 * limit past 500 branches, and one `?` per tag overflows the driver's
 * variable count on a wide one, so wider queries run in bounded groups:
 * at most 500 branches, and at most `CONDITION_BINDING_BUDGET` bindings
 * (below native Node's 32,766-variable ceiling) per chunk. The estimate
 * counts the `upTo` tip bound, so it covers both the query and the
 * condition check. A single item past the budget stays one chunk: callers
 * cannot split one item, and D1's smaller limit is the d1 slice's own.
 */
const CONDITION_CHUNK_SIZE = 500;
const CONDITION_BINDING_BUDGET = 30_000;

const chunkItems = <
	Item extends {
		readonly tags?: ReadonlyArray<string> | undefined;
		readonly types?: ReadonlyArray<string> | undefined;
	},
>(
	items: ReadonlyArray<Item>,
	bindingBudget = CONDITION_BINDING_BUDGET,
): Array<ReadonlyArray<Item>> => {
	if (items.length === 0) return [items];

	const costOf = (item: Item): number => {
		const tags = new Set(item.tags ?? []).size;
		const types = new Set(item.types ?? []).size;

		return tags === 0 ? types + 2 : tags + types + 2;
	};

	const total = items.reduce((sum, item) => sum + costOf(item), 0);

	if (items.length <= CONDITION_CHUNK_SIZE && total <= bindingBudget) {
		return [items];
	}

	const chunks: Array<ReadonlyArray<Item>> = [];
	let current: Array<Item> = [];
	let bindings = 0;

	for (const item of items) {
		const cost = costOf(item);

		if (
			current.length > 0 &&
			(current.length >= CONDITION_CHUNK_SIZE ||
				bindings + cost > bindingBudget)
		) {
			chunks.push(current);
			current = [];
			bindings = 0;
		}

		current.push(item);
		bindings += cost;
	}

	if (current.length > 0) {
		chunks.push(current);
	}

	return chunks.length > 0 ? chunks : [items];
};

export function makeSqliteTaggedEventStore<Event, R = never>(
	config: SqliteTaggedEventStoreConfig<Event, R>,
): Effect.Effect<SqliteTaggedEventStore<Event>, DataError, SqliteDatabase | R> {
	refuseProtectWithPayload(config);
	refuseReservedAggregateType(config);
	const target = {
		aggregateType: config.aggregateType,
		events: config.events,
		subject: config.subject,
	};

	const bound = isUnprotected(config.protect)
		? undefined
		: config.protect?.bind(target);

	if (bound !== undefined && !("syncTransform" in bound)) {
		throw new Error(
			`${config.aggregateType} states a protection without a synchronous face`,
		);
	}

	return Effect.gen(function* () {
		const placed = yield* underPrivacy(config, {
			store: yield* SqliteDatabase,
			face: "syncTransform",
		});

		const payload =
			bound === undefined
				? ((placed.payload as SyncPayloadTransform | undefined) ??
					config.payload)
				: yield* bound.syncTransform;

		return yield* makeSqliteTaggedStore({
			...placed.config,
			protect: undefined,
			payload,
		});
	});
}

function makeSqliteTaggedStore<Event>(
	config: SqliteTaggedEventStoreConfig<Event>,
): Effect.Effect<SqliteTaggedEventStore<Event>, DataError, SqliteDatabase> {
	return Effect.gen(function* () {
		const db = yield* SqliteDatabase;
		const tableName = config.tableName ?? "events";
		const tagsTable = eventTagsTableName(tableName);
		const tables: SqliteTaggedTables = { events: tableName, tags: tagsTable };
		const upcasters = config.upcasters ?? {};
		const aggregateType = config.aggregateType;

		// A positive probe is cached: every append would otherwise pay a
		// round trip to `sqlite_master`, once per event. An absence is
		// probed again, so a table created later is indexed from then on.
		let subjectIndexPresent = false;

		const present = yield* Effect.try({
			try: () =>
				db.get(
					"SELECT name FROM sqlite_master WHERE type = 'table' AND name = ? COLLATE NOCASE",
					tagsTable,
				) as { name: string } | undefined | null,
			catch: (err): DataError =>
				storageError(`Failed to find the tags table ${tagsTable}`, err),
		});

		if (!present) {
			const maker =
				tableName === "events"
					? "makeEventTagsTableSql()"
					: `makeEventTagsTableSql(${JSON.stringify(tableName)})`;

			return yield* Effect.fail(
				storageError(
					`Tagged events need the tags table ${tagsTable}: create it with ${maker}`,
					undefined,
				),
			);
		}

		const readTip = (): number => {
			const row = db.get(
				`SELECT CAST(COALESCE(MAX(global_seq), 0) AS TEXT) AS tip FROM ${tableName}`,
			) as { tip: number | bigint | string } | undefined | null;

			return toSafeInteger(row?.tip ?? 0, "global_seq");
		};

		const query = (
			eventQuery: EventQuery,
			after = 0,
		): Effect.Effect<QueryResult<Event, number>, DataError> =>
			Effect.suspend(() => {
				const read = Effect.gen(function* () {
					const tip = yield* Effect.try({
						try: () => readTip(),
						catch: (err): DataError =>
							storageError("Failed to query the event log", err),
					});

					// Through the match itself, so the parameters stay the query's
					// however many events it takes: one `?` per match overflows
					// the driver's variable count on a long-lived tag. Items run
					// in bounded groups under the same tip, so a wide query never
					// builds one compound SELECT past SQLite's branch limit or
					// one chunk past the driver's variable count.
					const rowsBySeq = new Map<number, EventRow>();
					const tagsBySeq = new Map<number, Array<string>>();
					// An event matched by items in two chunks has its tag rows
					// read once per chunk: only the first read keeps them.
					const tagsLoaded = new Set<number>();

					for (const chunk of chunkItems(eventQuery.items)) {
						const matching = matchingGlobalSeqsSql(
							tables,
							{ items: [...chunk] },
							after,
							tip,
						);

						const rows = yield* Effect.try({
							try: () =>
								db.all(
									`SELECT ${EVENT_COLUMNS} FROM ${tableName} WHERE global_seq IN (${matching.sql}) ORDER BY ${tableName}.global_seq ASC`,
									...matching.params,
								) as ReadonlyArray<EventRow>,
							catch: (err): DataError =>
								storageError("Failed to query the event log", err),
						});

						for (const row of rows) {
							rowsBySeq.set(toSafeInteger(row.global_seq, "global_seq"), row);
						}

						if (rows.length === 0) {
							continue;
						}

						const tagRows = yield* Effect.try({
							try: () =>
								db.all(
									`SELECT CAST(global_seq AS TEXT) AS global_seq, tag FROM ${tagsTable} WHERE global_seq IN (${matching.sql}) ORDER BY global_seq ASC, tag ASC`,
									...matching.params,
								) as ReadonlyArray<{
									global_seq: number | bigint | string;
									tag: string;
								}>,
							catch: (err): DataError =>
								storageError("Failed to query the event log", err),
						});

						for (const row of tagRows) {
							const seq = toSafeInteger(row.global_seq, "global_seq");

							if (!rowsBySeq.has(seq) || tagsLoaded.has(seq)) {
								continue;
							}

							const tags = tagsBySeq.get(seq);

							if (tags) {
								tags.push(row.tag);
							} else {
								tagsBySeq.set(seq, [row.tag]);
							}
						}

						for (const row of rows) {
							tagsLoaded.add(toSafeInteger(row.global_seq, "global_seq"));
						}
					}

					if (rowsBySeq.size === 0) {
						return { events: [], position: Math.max(after, tip) };
					}

					const events: Array<SequencedEvent<Event, number>> = [];

					const orderedRows = [...rowsBySeq.values()].toSorted(
						(a, b) =>
							toSafeInteger(a.global_seq, "global_seq") -
							toSafeInteger(b.global_seq, "global_seq"),
					);

					const storedEvents =
						config.payload?.decodeMany === undefined
							? undefined
							: orderedRows.map(toStoredEvent);

					const transformed =
						storedEvents === undefined
							? undefined
							: config.payload?.decodeMany?.(
									storedEvents.map((stored) => ({
										payload: stored.payload,
										context: eventPayloadContext(stored),
									})),
								);

					if (
						transformed !== undefined &&
						transformed.length !== orderedRows.length
					) {
						return yield* Effect.fail(
							storageError(
								"decodeMany returned the wrong number of payloads",
								undefined,
							),
						);
					}

					for (const [index, row] of orderedRows.entries()) {
						const stored = storedEvents?.[index] ?? toStoredEvent(row);
						const readable = readablePayload(
							config.payload === undefined
								? stored.payload
								: transformed === undefined
									? config.payload.decode(
											stored.payload,
											eventPayloadContext(stored),
										)
									: transformed[index]!,
						);

						if (readable === undefined) continue;

						const decoded = decodeStoredEvent(
							config.events,
							config.schemaVersion,
							upcasters,
							{ ...stored, payload: readable.payload },
						);

						if (Result.isFailure(decoded)) {
							return yield* Effect.fail(decoded.failure);
						}

						// The same canonical order `appendIf` stores: SQLite's
						// `ORDER BY tag` follows UTF-8 bytes while `appendIf`
						// sorts UTF-16 code units, so re-sort here.
						events.push({
							event: decoded.success,
							stored: {
								...stored,
								payload: readable.payload,
								...(readable.erased.length ? { erased: readable.erased } : {}),
							},
							tags: [...(tagsBySeq.get(stored.globalSeq) ?? [])].toSorted(),
							position: stored.globalSeq,
						});
					}

					return { events, position: Math.max(after, tip) };
				});

				if (config.payload === undefined) return read;

				const result = runSqliteTransaction(db, () =>
					Effect.runSync(Effect.result(read)),
				);

				return Result.isFailure(result)
					? Effect.fail(result.failure)
					: Effect.succeed(result.success);
			});

		const appendIf = (
			events: ReadonlyArray<TaggedEvent<Event>>,
			condition?: AppendCondition<number>,
			metadata: EventMetadata = emptyMetadata,
		): Effect.Effect<
			ReadonlyArray<TaggedSequencedEvent<Event, number>>,
			DataError | AppendConditionFailed | ConditionTooLarge
		> =>
			Effect.gen(function* () {
				if (condition) {
					const untagged = untaggedConditionItem(condition.failIfEventsMatch);

					if (untagged !== undefined) {
						return yield* Effect.die(new Error(untagged));
					}
				}

				if (events.length === 0) return [];

				const now = new Date(yield* Clock.currentTimeMillis);
				const pending: Array<PendingTaggedEvent> = [];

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
						tags: uniqueSortedTags(tags.map(tagValue)),
						personal: personalTagsOf(tags),
					});
				}

				// Bounded groups under the one write transaction, so a wide
				// condition never builds one compound SELECT past SQLite's
				// branch limit or one chunk past the driver's variable
				// count; the first matching chunk refuses the append.
				const checks =
					condition === undefined
						? undefined
						: {
								statements: chunkItems(condition.failIfEventsMatch.items).map(
									(chunk) => ({
										statement: taggedConditionSql(
											tables,
											{ items: [...chunk] },
											condition.after ?? 0,
										),
										query: condition.failIfEventsMatch,
									}),
								),
								query: condition.failIfEventsMatch,
							};

				const personalSubjects = personalSubjectsOf(pending);
				const personalTable = eventPersonalTagsTableName(tableName);

				const write = (): Result.Result<
					ReadonlyArray<TaggedSequencedEvent<Event, number>>,
					DataError | AppendConditionFailed | ConditionTooLarge
				> => {
					// Under the write lock: a `forget` either committed, and its
					// marker is read here, or waits for this transaction.
					if (personalSubjects.length > 0) {
						const refused = Result.try({
							try: (): DataError | undefined => {
								const present = db.get(
									"SELECT name FROM sqlite_master WHERE type = 'table' AND name = ?",
									personalTable,
								);

								if (present == null) return personalTagsMissing(tableName);

								for (const subject of personalSubjects) {
									if (db.get(forgottenSubjectSql(tableName), subject) == null) {
										continue;
									}

									const event = eventTaggedFor(pending, subject);

									return subjectForgotten(
										aggregateType,
										event.event_id,
										event.event_id,
									);
								}

								return undefined;
							},
							catch: (err): DataError =>
								storageError("Failed to read the tags' subjects", err),
						});

						if (Result.isFailure(refused)) return Result.fail(refused.failure);

						if (refused.success !== undefined) {
							return Result.fail(refused.success);
						}
					}

					if (checks) {
						for (const check of checks.statements) {
							const found = Result.try({
								try: () =>
									db.get(check.statement.sql, ...check.statement.params) as
										| { found: number | bigint }
										| undefined
										| null,
								catch: (err): DataError =>
									storageError("Failed to check the condition", err),
							});

							if (Result.isFailure(found)) {
								return Result.fail(found.failure);
							}

							const matched = found.success?.found ?? 0;

							if (matched !== 0 && matched !== 0n) {
								return Result.fail(
									appendConditionFailed(checks.query, undefined),
								);
							}
						}
					}

					const sequenced: Array<TaggedSequencedEvent<Event, number>> = [];

					// One probe for the whole append, cached while positive:
					// the per-event probe it replaces cost a `sqlite_master`
					// round trip for every event.
					const subjectsTable = eventSubjectsTableName(tableName);
					const indexPresent = Result.try({
						try: () => {
							if (!subjectIndexPresent) {
								subjectIndexPresent = hasEventSubjectsTable(db, subjectsTable);
							}

							return subjectIndexPresent;
						},
						catch: (err): DataError =>
							storageError("Failed to append tagged events", err),
					});

					if (Result.isFailure(indexPresent)) {
						return Result.fail(indexPresent.failure);
					}

					for (const each of pending) {
						const payload =
							config.payload === undefined
								? each.payload
								: config.payload.encode(each.payload, {
										kind: "event",
										aggregateType,
										aggregateId: each.event_id,
										eventType: each.event_type,
										schemaVersion: config.schemaVersion,
										eventId: each.event_id,
									});

						if (isForgotten(payload)) {
							return Result.fail(
								subjectForgotten(aggregateType, each.event_id, each.event_id),
							);
						}

						const seq = Result.try({
							try: () => {
								db.run(
									`INSERT INTO ${tableName}
                   (event_id, aggregate_type, aggregate_id, version, event_type, schema_version, payload, metadata, occurred_at)
                 VALUES (?, ?, ?, 1, ?, ?, ?, ?, ?)`,
									each.event_id,
									aggregateType,
									each.event_id,
									each.event_type,
									config.schemaVersion,
									JSON.stringify(payload),
									JSON.stringify(metadata),
									each.occurred_at,
								);

								const row = db.get(
									"SELECT CAST(last_insert_rowid() AS TEXT) AS seq",
								) as { seq: number | bigint | string } | undefined | null;

								return toSafeInteger(row?.seq ?? 0, "global_seq");
							},
							catch: (err): DataError =>
								storageError("Failed to append tagged events", err),
						});

						if (Result.isFailure(seq)) {
							return Result.fail(seq.failure);
						}

						for (const tag of each.tags) {
							const tagged = Result.try({
								try: () =>
									db.run(
										`INSERT INTO ${tagsTable} (global_seq, tag) VALUES (?, ?)`,
										seq.success,
										tag,
									),
								catch: (err): DataError =>
									storageError("Failed to append tagged events", err),
							});

							if (Result.isFailure(tagged)) {
								return Result.fail(tagged.failure);
							}
						}

						for (const { tag, subject } of each.personal) {
							const marked = Result.try({
								try: () =>
									db.run(
										`INSERT INTO ${personalTable} (global_seq, tag, subject) VALUES (?, ?, ?)`,
										seq.success,
										tag,
										subject,
									),
								catch: (err): DataError =>
									storageError("Failed to append tagged events", err),
							});

							if (Result.isFailure(marked)) {
								return Result.fail(marked.failure);
							}
						}

						if (indexPresent.success) {
							const indexed = Result.try({
								try: () =>
									insertEventSubjects(
										db,
										subjectsTable,
										each.event_id,
										subjectsOfEvent({
											events: config.events,
											subject: config.subject,
											eventType: each.event_type,
											payload: each.payload,
											aggregateId: each.event_id,
										}),
									),
								catch: (err): DataError =>
									storageError("Failed to append tagged events", err),
							});

							if (Result.isFailure(indexed)) {
								return Result.fail(indexed.failure);
							}
						}

						sequenced.push({
							event: events[each.ordinal]?.event as Event,
							stored: {
								globalSeq: seq.success,
								eventId: each.event_id,
								aggregateType,
								aggregateId: each.event_id,
								version: 1,
								eventType: each.event_type,
								schemaVersion: config.schemaVersion,
								payload,
								metadata: JSON.parse(JSON.stringify(metadata)) as Schema.Json,
								occurredAt: new Date(each.occurred_at),
							},
							tags: each.tags,
							position: seq.success,
						});
					}

					return Result.succeed(sequenced);
				};

				const immediate = runSqliteImmediateTransaction(db, write);

				// Inside a caller's transaction the write lock is the outer
				// one's to take: run as a savepoint of it, the way the
				// Postgres store stays atomic with whatever else its caller
				// does. Anything but a refused lock runs where it started.
				const nested =
					Result.isFailure(immediate) &&
					String(
						(immediate.failure as { readonly message?: unknown }).message ?? "",
					).includes("cannot begin inside another");

				const outcome = nested ? runSqliteTransaction(db, write) : immediate;

				if (Result.isFailure(outcome)) {
					return yield* Effect.fail(outcome.failure);
				}

				return outcome.success;
			});

		return { aggregateType, transactionBinding: db, query, appendIf };
	});
}

export interface SqliteAsyncTaggedEventStoreConfig<
	Event,
	R = never,
> extends Omit<SqliteTaggedEventStoreConfig<Event>, "payload" | "protect"> {
	readonly protect?: BatchProtection<any, R> | undefined;
	/**
	 * Rewrites each event's payload on its way in and out: see
	 * `SqliteBatchPayloadTransform`. Its statements go in the append's batch,
	 * and a query decodes what it read with one `decodeMany`; an event whose
	 * subject is forgotten is left out of it. A tagged event is its own
	 * stream: the transform is given its id as the aggregate id.
	 */
	readonly payload?: SqliteBatchPayloadTransform | undefined;
	/**
	 * Bound parameters in one statement. The guards and the reads run in
	 * bounded groups of the condition's items under it; one item cannot be
	 * split, so an item past it is refused as `ConditionTooLarge`.
	 * Defaults to the driver's own ceiling; D1 takes 100.
	 */
	readonly maxStatementParams?: number | undefined;
}

/**
 * Tagged events in the SQLite log for a database that answers
 * asynchronously, read by query and appended on condition with the same
 * contract as `makeSqliteTaggedEventStore`.
 *
 * A read cannot be part of a batch, so the condition travels as guard
 * statements first in the batch, the way `guardStatement` moves a
 * checkpoint by compare-and-swap: each inserts nothing when no event
 * matches, and breaks a `NOT NULL` constraint when one does, so the batch
 * is refused whole. A refused batch fails as `AppendConditionFailed` and
 * writes neither events nor tags.
 */
export type SqliteAsyncTaggedEventStore<Event> = TaggedEventStore<
	Event,
	number
>;

export function makeSqliteAsyncTaggedEventStore<Event, R = never>(
	config: SqliteAsyncTaggedEventStoreConfig<Event, R>,
): Effect.Effect<
	SqliteAsyncTaggedEventStore<Event>,
	DataError,
	SqliteAsyncDatabase | R
> {
	refuseProtectWithPayload(config);
	refuseReservedAggregateType(config);
	const target = {
		aggregateType: config.aggregateType,
		events: config.events,
		subject: config.subject,
	};

	const bound = isUnprotected(config.protect)
		? undefined
		: config.protect?.bind(target);

	if (bound !== undefined && !("batchTransform" in bound)) {
		throw new Error(
			`${config.aggregateType} states a protection without a batch face`,
		);
	}

	return Effect.gen(function* () {
		const placed = yield* underPrivacy(config, {
			store: yield* SqliteAsyncDatabase,
			face: "batchTransform",
		});

		const payload =
			bound === undefined
				? ((placed.payload as SqliteBatchPayloadTransform | undefined) ??
					config.payload)
				: yield* bound.batchTransform;

		return yield* makeSqliteAsyncTaggedStore({
			...placed.config,
			protect: undefined,
			payload,
		});
	});
}

function makeSqliteAsyncTaggedStore<Event>(
	config: SqliteAsyncTaggedEventStoreConfig<Event>,
): Effect.Effect<
	SqliteAsyncTaggedEventStore<Event>,
	DataError,
	SqliteAsyncDatabase
> {
	return Effect.gen(function* () {
		const db = yield* SqliteAsyncDatabase;
		const tableName = config.tableName ?? "events";
		const tagsTable = eventTagsTableName(tableName);
		const tables: SqliteTaggedTables = { events: tableName, tags: tagsTable };
		const upcasters = config.upcasters ?? {};
		const aggregateType = config.aggregateType;

		// A positive probe is cached: every append would otherwise pay a
		// round trip to `sqlite_master`. An absence is probed again, so a
		// table created later is indexed from then on.
		let subjectIndexPresent = false;
		let personalTagsPresent = false;
		const personalTable = eventPersonalTagsTableName(tableName);

		const maxParams = config.maxStatementParams ?? CONDITION_BINDING_BUDGET;

		const present = yield* Effect.tryPromise({
			try: () =>
				db.get(
					"SELECT name FROM sqlite_master WHERE type = 'table' AND name = ? COLLATE NOCASE",
					tagsTable,
				) as Promise<{ name: string } | undefined | null>,
			catch: (err): DataError =>
				storageError(`Failed to find the tags table ${tagsTable}`, err),
		});

		if (!present) {
			const maker =
				tableName === "events"
					? "makeEventTagsTableSql()"
					: `makeEventTagsTableSql(${JSON.stringify(tableName)})`;

			return yield* Effect.fail(
				storageError(
					`Tagged events need the tags table ${tagsTable}: create it with ${maker}`,
					undefined,
				),
			);
		}

		const readTip = async (): Promise<number> => {
			const row = (await db.get(
				`SELECT CAST(COALESCE(MAX(global_seq), 0) AS TEXT) AS tip FROM ${tableName}`,
			)) as { tip: number | bigint | string } | undefined | null;

			return toSafeInteger(row?.tip ?? 0, "global_seq");
		};

		/** Whether any event after `after` matches the query, in bounded groups. */
		const conditionMatches = (
			eventQuery: EventQuery,
			after: number,
		): Effect.Effect<boolean, DataError> =>
			Effect.gen(function* () {
				for (const chunk of chunkItems(eventQuery.items, maxParams)) {
					const statement = taggedConditionSql(
						tables,
						{ items: [...chunk] },
						after,
					);

					const row = yield* Effect.tryPromise({
						try: () =>
							db.get(statement.sql, ...statement.params) as Promise<
								{ found: number | bigint } | undefined | null
							>,
						catch: (err): DataError =>
							storageError("Failed to check the condition", err),
					});

					const matched = row?.found ?? 0;

					if (matched !== 0 && matched !== 0n) return true;
				}

				return false;
			});

		const query = (
			eventQuery: EventQuery,
			after = 0,
		): Effect.Effect<QueryResult<Event, number>, DataError> =>
			Effect.gen(function* () {
				const tip = yield* Effect.tryPromise({
					try: () => readTip(),
					catch: (err): DataError =>
						storageError("Failed to query the event log", err),
				});

				// As the synchronous store reads: through the match itself, in
				// bounded groups under the same tip, with each event's tags
				// read once.
				const rowsBySeq = new Map<number, EventRow>();
				const tagsBySeq = new Map<number, Array<string>>();
				const tagsLoaded = new Set<number>();

				for (const chunk of chunkItems(eventQuery.items, maxParams)) {
					const matching = matchingGlobalSeqsSql(
						tables,
						{ items: [...chunk] },
						after,
						tip,
					);

					const rows = yield* Effect.tryPromise({
						try: () =>
							db.all(
								`SELECT ${EVENT_COLUMNS} FROM ${tableName} WHERE global_seq IN (${matching.sql}) ORDER BY ${tableName}.global_seq ASC`,
								...matching.params,
							) as Promise<ReadonlyArray<EventRow>>,
						catch: (err): DataError =>
							storageError("Failed to query the event log", err),
					});

					for (const row of rows) {
						rowsBySeq.set(toSafeInteger(row.global_seq, "global_seq"), row);
					}

					if (rows.length === 0) {
						continue;
					}

					const tagRows = yield* Effect.tryPromise({
						try: () =>
							db.all(
								`SELECT CAST(global_seq AS TEXT) AS global_seq, tag FROM ${tagsTable} WHERE global_seq IN (${matching.sql}) ORDER BY global_seq ASC, tag ASC`,
								...matching.params,
							) as Promise<
								ReadonlyArray<{
									global_seq: number | bigint | string;
									tag: string;
								}>
							>,
						catch: (err): DataError =>
							storageError("Failed to query the event log", err),
					});

					for (const row of tagRows) {
						const seq = toSafeInteger(row.global_seq, "global_seq");

						if (!rowsBySeq.has(seq) || tagsLoaded.has(seq)) {
							continue;
						}

						const tags = tagsBySeq.get(seq);

						if (tags) {
							tags.push(row.tag);
						} else {
							tagsBySeq.set(seq, [row.tag]);
						}
					}

					for (const row of rows) {
						tagsLoaded.add(toSafeInteger(row.global_seq, "global_seq"));
					}
				}

				if (rowsBySeq.size === 0) {
					return { events: [], position: Math.max(after, tip) };
				}

				const events: Array<SequencedEvent<Event, number>> = [];
				const ordered = [...rowsBySeq.values()]
					.toSorted(
						(a, b) =>
							toSafeInteger(a.global_seq, "global_seq") -
							toSafeInteger(b.global_seq, "global_seq"),
					)
					.map(toStoredEvent);

				const readable = yield* decodePayloads(config.payload, ordered);

				for (const [index, stored] of ordered.entries()) {
					const payloadOf = readable[index];

					// Its subject is forgotten: as if it were not there.
					if (payloadOf === undefined) continue;

					const decoded = decodeStoredEvent(
						config.events,
						config.schemaVersion,
						upcasters,
						payloadOf,
					);

					if (Result.isFailure(decoded)) {
						return yield* Effect.fail(decoded.failure);
					}

					events.push({
						event: decoded.success,
						stored: payloadOf,
						tags: [...(tagsBySeq.get(stored.globalSeq) ?? [])].toSorted(),
						position: stored.globalSeq,
					});
				}

				return { events, position: Math.max(after, tip) };
			});

		const appendIf = (
			events: ReadonlyArray<TaggedEvent<Event>>,
			condition?: AppendCondition<number>,
			metadata: EventMetadata = emptyMetadata,
		): Effect.Effect<
			ReadonlyArray<TaggedSequencedEvent<Event, number>>,
			DataError | AppendConditionFailed | ConditionTooLarge
		> =>
			Effect.gen(function* () {
				if (condition) {
					const untagged = untaggedConditionItem(condition.failIfEventsMatch);

					if (untagged !== undefined) {
						return yield* Effect.die(new Error(untagged));
					}
				}

				if (events.length === 0) return [];

				const now = new Date(yield* Clock.currentTimeMillis);
				const pending: Array<PendingTaggedEvent> = [];
				const sideStatements = new Map<string, ReadonlyArray<BatchStatement>>();
				const subjectsTable = eventSubjectsTableName(tableName);
				const subjectsById = new Map<string, ReadonlyArray<EventSubject>>();

				const entries: Array<{
					payload: Schema.Json;
					context: Extract<PayloadContext, { kind: "event" }>;
				}> = [];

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

					const eventId = crypto.randomUUID();

					subjectsById.set(
						eventId,
						subjectsOfEvent({
							events: config.events,
							subject: config.subject,
							eventType: eventTypeOf(event),
							payload: encoded.success,
							aggregateId: eventId,
						}),
					);

					const context: Extract<PayloadContext, { kind: "event" }> = {
						kind: "event",
						aggregateType,
						aggregateId: eventId,
						eventType: eventTypeOf(event),
						schemaVersion: config.schemaVersion,
						eventId,
					};

					let payload = encoded.success;

					if (
						config.payload !== undefined &&
						config.payload.encodeMany === undefined
					) {
						const transformed = yield* encodeForBatch(
							config.payload,
							payload,
							context,
						);

						payload = transformed.payload;
						sideStatements.set(eventId, transformed.statements);
					} else if (config.payload?.encodeMany !== undefined) {
						entries.push({ payload, context });
					}

					pending.push({
						ordinal,
						event_id: eventId,
						event_type: eventTypeOf(event),
						payload,
						occurred_at: (config.occurredAt?.(event) ?? now).toISOString(),
						tags: uniqueSortedTags(tags.map(tagValue)),
						personal: personalTagsOf(tags),
					});
				}

				if (config.payload?.encodeMany !== undefined) {
					const transformed = yield* config.payload.encodeMany(entries);

					if (transformed.length !== entries.length) {
						return yield* Effect.fail(
							storageError(
								"encodeMany returned the wrong number of payloads",
								undefined,
							),
						);
					}

					for (const [index, result] of transformed.entries()) {
						const each = pending[index]!;

						if (isForgotten(result)) {
							return yield* Effect.fail(
								subjectForgotten(aggregateType, each.event_id, each.event_id),
							);
						}

						pending[index] = { ...each, payload: result.payload };
						sideStatements.set(each.event_id, result.statements ?? []);
					}
				}

				const storedMetadata = JSON.parse(
					JSON.stringify(metadata),
				) as Schema.Json;

				const after = condition?.after ?? 0;

				// One guard per bounded group, first in the batch: each
				// inserts nothing while no event matches, and breaks a
				// `NOT NULL` constraint when one does, refusing the batch
				// whole. One item cannot be split, so an item past the
				// statement's parameter limit is refused here instead.
				const guards =
					condition === undefined
						? []
						: chunkItems(condition.failIfEventsMatch.items, maxParams).map(
								(chunk) => {
									const matching = matchingGlobalSeqsSql(
										tables,
										{ items: [...chunk] },
										after,
									);

									return {
										sql: `INSERT INTO ${tagsTable} (global_seq, tag) SELECT NULL, NULL WHERE EXISTS (${matching.sql})`,
										params: matching.params,
									};
								},
							);

				for (const guard of guards) {
					if (guard.params.length > maxParams) {
						return yield* Effect.fail(
							conditionTooLarge(
								condition?.failIfEventsMatch as EventQuery,
								guard.params.length,
								maxParams,
							),
						);
					}
				}

				const indexPresent = subjectIndexPresent
					? true
					: yield* Effect.tryPromise({
							try: () =>
								hasEventSubjectsTableAsync(
									db,
									eventSubjectsTableName(tableName),
								),
							catch: (err): DataError =>
								storageError("Failed to read the subject index", err),
						});

				if (indexPresent) subjectIndexPresent = true;

				const personalSubjects = personalSubjectsOf(pending);

				if (personalSubjects.length > 0 && !personalTagsPresent) {
					personalTagsPresent = yield* Effect.tryPromise({
						try: () => hasEventSubjectsTableAsync(db, personalTable),
						catch: (err): DataError =>
							storageError("Failed to find the personal tags table", err),
					});

					if (!personalTagsPresent) {
						return yield* Effect.fail(personalTagsMissing(tableName));
					}
				}

				/** The first subject of a personal tag found forgotten, if any. */
				const forgottenSubject = Effect.gen(function* () {
					for (const subject of personalSubjects) {
						const row = yield* Effect.tryPromise({
							try: () =>
								db.get<{ readonly subject: string } | undefined>(
									forgottenSubjectSql(tableName),
									subject,
								),
							catch: (err): DataError =>
								storageError("Failed to read the tags' subjects", err),
						});

						if (row != null) return subject;
					}

					return undefined;
				});

				const refuseForgotten = (subject: string) => {
					const event = eventTaggedFor(pending, subject);

					return Effect.fail(
						subjectForgotten(aggregateType, event.event_id, event.event_id),
					);
				};

				const forgottenBefore = yield* forgottenSubject;

				if (forgottenBefore !== undefined) {
					return yield* refuseForgotten(forgottenBefore);
				}

				// A forget that commits after the read above refuses the batch
				// here: each guard breaks a `NOT NULL` constraint when its
				// subject's marker is in the log.
				const statements: Array<BatchStatement> = [
					...guards,
					...personalSubjects.map((subject) => ({
						sql: `INSERT INTO ${tagsTable} (global_seq, tag) SELECT NULL, NULL WHERE EXISTS (${forgottenSubjectSql(tableName)})`,
						params: [subject],
					})),
				];

				for (const each of pending) {
					statements.push({
						sql: `INSERT INTO ${tableName}
              (event_id, aggregate_type, aggregate_id, version, event_type, schema_version, payload, metadata, occurred_at)
            VALUES (?, ?, ?, 1, ?, ?, ?, ?, ?)`,
						params: [
							each.event_id,
							aggregateType,
							each.event_id,
							each.event_type,
							config.schemaVersion,
							JSON.stringify(each.payload),
							JSON.stringify(metadata),
							each.occurred_at,
						],
					});

					// The batch cannot read the insert's `global_seq` back, so
					// each tag finds it through the event's id instead.
					for (const tag of each.tags) {
						statements.push({
							sql: `INSERT INTO ${tagsTable} (global_seq, tag) SELECT global_seq, ? FROM ${tableName} WHERE event_id = ?`,
							params: [tag, each.event_id],
						});
					}

					for (const { tag, subject } of each.personal) {
						statements.push({
							sql: `INSERT INTO ${personalTable} (global_seq, tag, subject) SELECT global_seq, ?, ? FROM ${tableName} WHERE event_id = ?`,
							params: [tag, subject, each.event_id],
						});
					}

					statements.push(...(sideStatements.get(each.event_id) ?? []));

					if (indexPresent) {
						statements.push(
							...subjectIndexStatements(
								subjectsTable,
								(subjectsById.get(each.event_id) ?? []).map((entry) => ({
									...entry,
									eventId: each.event_id,
								})),
							),
						);
					}
				}

				const committed = yield* Effect.tryPromise({
					try: () =>
						db.batch(statements).then(
							() => ({ _tag: "committed" }) as const,
							(cause: unknown) => ({ _tag: "refused", cause }) as const,
						),
					catch: (error): DataError =>
						storageError("Failed to append tagged events", error),
				});

				if (committed._tag === "refused") {
					const cause = committed.cause;

					if (condition !== undefined) {
						const matched = yield* conditionMatches(
							condition.failIfEventsMatch,
							after,
						).pipe(Effect.catch(() => Effect.succeed(false)));

						if (matched) {
							return yield* Effect.fail(
								appendConditionFailed(condition.failIfEventsMatch, cause),
							);
						}
					}

					const forgottenSince = yield* forgottenSubject.pipe(
						Effect.catch(() => Effect.succeed(undefined)),
					);

					if (forgottenSince !== undefined) {
						return yield* refuseForgotten(forgottenSince);
					}

					const constraint = uniqueConstraintOf(cause);

					return yield* Effect.fail(
						constraint === undefined
							? storageError("Failed to append tagged events", cause)
							: constraintViolation(constraint, cause),
					);
				}

				// The batch cannot hand back the inserts' sequences either.
				const byEventId = new Map<string, number>();

				for (
					let index = 0;
					index < pending.length;
					index += Math.max(maxParams, 1)
				) {
					const group = pending.slice(index, index + Math.max(maxParams, 1));

					const rows = yield* Effect.tryPromise({
						try: () =>
							db.all(
								`SELECT CAST(global_seq AS TEXT) AS seq, event_id FROM ${tableName} WHERE event_id IN (${group.map(() => "?").join(", ")})`,
								...group.map((each) => each.event_id),
							) as Promise<
								ReadonlyArray<{
									seq: number | bigint | string;
									event_id: string;
								}>
							>,
						catch: (err): DataError =>
							storageError("Failed to read back the appended events", err),
					});

					for (const row of rows) {
						byEventId.set(row.event_id, toSafeInteger(row.seq, "global_seq"));
					}
				}

				let sequenced: ReadonlyArray<TaggedSequencedEvent<Event, number>>;

				try {
					sequenced = pending.map(
						(each): TaggedSequencedEvent<Event, number> => {
							const position = byEventId.get(each.event_id);

							if (position === undefined) {
								throw new Error(`Event ${each.event_id} was not returned`);
							}

							return {
								event: events[each.ordinal]?.event as Event,
								stored: {
									globalSeq: position,
									eventId: each.event_id,
									aggregateType,
									aggregateId: each.event_id,
									version: 1,
									eventType: each.event_type,
									schemaVersion: config.schemaVersion,
									payload: each.payload,
									metadata: storedMetadata,
									occurredAt: new Date(each.occurred_at),
								},
								tags: each.tags,
								position,
							};
						},
					);
				} catch (error) {
					return yield* Effect.fail(
						storageError("Failed to read back the appended events", error),
					);
				}

				return sequenced;
			});

		return { aggregateType, query, appendIf };
	});
}
