import { type DataError, storageError } from "@lemol/framework/core";
import { Effect } from "effect";
import { SqlClient } from "effect/sql/SqlClient";
import type { SqlError } from "effect/sql/SqlError";

export const DEFAULT_EVENTS_TABLE = "events";
export const DEFAULT_SNAPSHOTS_TABLE = "snapshots";
export const DEFAULT_CHECKPOINTS_TABLE = "subscription_checkpoints";
export const DEFAULT_PROJECTION_VERSIONS_TABLE = "projection_versions";

/**
 * Quotes a possibly schema-qualified name for use in DDL, the way the SQL
 * client quotes one in a query.
 */
export function quoteIdentifier(name: string): string {
	return name
		.split(".")
		.map((part) => `"${part.replaceAll('"', '""')}"`)
		.join(".");
}

/** Quotes a string as a literal, for DDL that cannot take parameters. */
function quoteLiteral(value: string): string {
	return `'${value.replaceAll("'", "''")}'`;
}

/** `schema.events` + `_notify` → `schema.events_notify`, still qualified. */
export function derivedName(tableName: string, suffix: string): string {
	return `${tableName}${suffix}`;
}

const unqualified = (name: string): string => name.split(".").at(-1) ?? name;

/** A constraint or index name: never schema-qualified, even if the table is. */
const localName = (tableName: string, suffix: string): string =>
	quoteIdentifier(`${unqualified(tableName)}${suffix}`);

/** The constraint a stale writer trips over. */
export const streamConstraintName = (tableName: string): string =>
	`${unqualified(tableName)}_stream_version_key`;

/**
 * One table for every aggregate type. `(aggregate_type, aggregate_id, version)`
 * is what turns a stale writer into a constraint violation instead of a lost
 * update.
 *
 * `global_seq` alone is not a safe cursor here: sequence values are handed out
 * when a row is inserted, but rows become visible when their transaction
 * commits, and those two orders differ under concurrency. `transaction_id`
 * records the writer, so a reader can hold back everything a still-running
 * transaction might yet add and read `(transaction_id, global_seq)` as a total
 * order with no late arrivals.
 *
 * `archived` is the flag `archive` sets: readers and subscriptions skip those
 * rows unless asked, while `load` still reads them. It defaults to false, and
 * a partial index keeps the live path — everything not archived — as fast as
 * the unfiltered scan was.
 */
export function makePgEventsTableSql(
	tableName = DEFAULT_EVENTS_TABLE,
): ReadonlyArray<string> {
	const table = quoteIdentifier(tableName);

	return [
		`CREATE TABLE IF NOT EXISTS ${table} (
    global_seq BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    transaction_id XID8 NOT NULL DEFAULT pg_current_xact_id(),
    event_id UUID NOT NULL,
    aggregate_type TEXT NOT NULL,
    aggregate_id TEXT NOT NULL,
    version INTEGER NOT NULL CHECK (version > 0),
    event_type TEXT NOT NULL,
    schema_version INTEGER NOT NULL,
    payload JSONB NOT NULL,
    metadata JSONB NOT NULL,
    occurred_at TIMESTAMPTZ NOT NULL,
    recorded_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    archived BOOLEAN NOT NULL DEFAULT false,
    CONSTRAINT ${localName(tableName, "_event_id_key")} UNIQUE (event_id),
    CONSTRAINT ${localName(tableName, "_stream_version_key")} UNIQUE (aggregate_type, aggregate_id, version)
  )`,
		// A table made before archiving has no flag for the partial index
		// below to read; `CREATE TABLE IF NOT EXISTS` leaves it as it is.
		// The column is added here, before the index, the way the
		// checkpoints table gains its later columns, so this list migrates
		// an old store in place wherever it runs, keeping every row.
		`DO $do$
  BEGIN
    IF to_regclass(${quoteLiteral(table)}) IS NOT NULL
      AND NOT EXISTS (
        SELECT FROM pg_attribute
        WHERE attrelid = to_regclass(${quoteLiteral(table)})
          AND attname = 'archived'
          AND NOT attisdropped
      ) THEN
      ALTER TABLE ${table} ADD COLUMN archived BOOLEAN NOT NULL DEFAULT false;
    END IF;
  END
  $do$`,
		`CREATE INDEX IF NOT EXISTS ${localName(tableName, "_position_idx")} ON ${table} (transaction_id, global_seq)`,
		// The live path's index: every reader and subscription asks for rows
		// that are not archived, and the partial index answers without
		// touching archived ones.
		`CREATE INDEX IF NOT EXISTS ${localName(tableName, "_live_position_idx")} ON ${table} (transaction_id, global_seq) WHERE archived = false`,
	];
}

/** Where an events table keeps its tombstones, one row per deleted aggregate. */
export const tombstonesTableName = (eventsTable: string): string =>
	derivedName(eventsTable, "_tombstones");

/**
 * One row per tombstoned aggregate: the marker that reserves its id after
 * its events and snapshot are gone. Derived from the events table, the way
 * the tags tables are, so two logs in one database never share one.
 */
export function makePgTombstonesTableSql(
	tableName = DEFAULT_EVENTS_TABLE,
): ReadonlyArray<string> {
	return [
		`CREATE TABLE IF NOT EXISTS ${quoteIdentifier(tombstonesTableName(tableName))} (
    aggregate_type TEXT NOT NULL,
    aggregate_id TEXT NOT NULL,
    tombstoned_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (aggregate_type, aggregate_id)
  )`,
	];
}

/**
 * What a store made before archiving holds that a new one does not: the flag
 * on its events and the marker table. The column addition is guarded, the way
 * a fresh table's own is, so running it twice adds nothing: `ALTER TABLE`
 * would lock the whole table even when there is nothing to add. Running it on
 * an old store migrates it in place, leaving its log order and every
 * checkpoint untouched.
 */
export function makePgArchiveMigrationSql(
	tableName = DEFAULT_EVENTS_TABLE,
): ReadonlyArray<string> {
	const table = quoteIdentifier(tableName);

	return [
		`DO $do$
  BEGIN
    IF to_regclass(${quoteLiteral(table)}) IS NOT NULL
      AND NOT EXISTS (
        SELECT FROM pg_attribute
        WHERE attrelid = to_regclass(${quoteLiteral(table)})
          AND attname = 'archived'
          AND NOT attisdropped
      ) THEN
      ALTER TABLE ${table} ADD COLUMN archived BOOLEAN NOT NULL DEFAULT false;
    END IF;
  END
  $do$`,
		`CREATE INDEX IF NOT EXISTS ${localName(tableName, "_live_position_idx")} ON ${table} (transaction_id, global_seq) WHERE archived = false`,
		...makePgTombstonesTableSql(tableName),
	];
}

/** Where an events table keeps its events' tags. */
export const tagsTableName = (eventsTable: string): string =>
	derivedName(eventsTable, "_tags");

/** Where an events table keeps a row to lock per tag value. */
export const tagLocksTableName = (eventsTable: string): string =>
	derivedName(eventsTable, "_tag_locks");

/**
 * Where an events table records which of its tags are a subject's, for
 * `forget` to delete them.
 */
export const personalTagsTableName = (eventsTable: string): string =>
	derivedName(eventsTable, "_personal_tags");

/** Where an events table keeps its subject index. */
export const subjectsTableName = (eventsTable: string): string =>
	derivedName(eventsTable, "_subjects");

/**
 * The subject index beside the events: one row per event and subject, with
 * the paths that are the subject's as JSON. Written with each event, in its
 * transaction; read by `subjectEvents`, `aggregatesOf`, `subjectsIn` and
 * `exportSubject`. A store without this table keeps writing: every write
 * guards on `to_regclass`, so a missing table inserts nothing instead of
 * failing.
 */
export function makePgEventSubjectsTableSql(
	eventsTable = DEFAULT_EVENTS_TABLE,
): ReadonlyArray<string> {
	const subjects = subjectsTableName(eventsTable);

	return [
		`CREATE TABLE IF NOT EXISTS ${quoteIdentifier(subjects)} (
    event_id UUID NOT NULL,
    subject TEXT NOT NULL,
    paths JSONB NOT NULL,
    PRIMARY KEY (event_id, subject)
  )`,
		`CREATE INDEX IF NOT EXISTS ${localName(subjects, "_by_subject")} ON ${quoteIdentifier(subjects)} (subject)`,
	];
}

/**
 * Tags in a table beside the events, one row per tag of an event, indexed by
 * tag and position, so a query starts from a tag instead of scanning the log.
 * An event a repository writes has none.
 *
 * And a row per tag value, which is what concurrent appends serialize on: an
 * append share-locks the row of every tag it writes and locks the row of every
 * tag in its condition for update, so a conditional append waits for every
 * writer that could add an event it would have to see.
 *
 * And a row per personal tag of an event, naming its subject (see
 * `personalTag`): what `forget` deletes the subject's tags by. A log whose
 * tags tables predate it appends plain tags still; run these again, or
 * `installPgEventStore`, before appending a personal one.
 */
export function makePgEventTagsTableSql(
	eventsTable = DEFAULT_EVENTS_TABLE,
): ReadonlyArray<string> {
	const tags = tagsTableName(eventsTable);
	const locks = tagLocksTableName(eventsTable);
	const personal = personalTagsTableName(eventsTable);

	return [
		`CREATE TABLE IF NOT EXISTS ${quoteIdentifier(tags)} (
    global_seq BIGINT NOT NULL,
    tag TEXT NOT NULL,
    transaction_id XID8 NOT NULL,
    PRIMARY KEY (global_seq, tag)
  )`,
		`CREATE INDEX IF NOT EXISTS ${localName(tags, "_position_idx")} ON ${quoteIdentifier(tags)} (tag, transaction_id, global_seq)`,
		`CREATE TABLE IF NOT EXISTS ${quoteIdentifier(locks)} (
    tag TEXT PRIMARY KEY
  )`,
		`CREATE TABLE IF NOT EXISTS ${quoteIdentifier(personal)} (
    global_seq BIGINT NOT NULL,
    tag TEXT NOT NULL,
    subject TEXT NOT NULL,
    PRIMARY KEY (global_seq, tag, subject)
  )`,
		`CREATE INDEX IF NOT EXISTS ${localName(personal, "_by_subject")} ON ${quoteIdentifier(personal)} (subject)`,
	];
}

/**
 * Wakes listeners when a statement appends events. The channel is derived from
 * the table's own schema and name inside the trigger, so two schemas in one
 * database never hear each other, and hashed because a channel name is capped
 * at 63 bytes.
 */
export function makePgEventsNotifySql(
	tableName = DEFAULT_EVENTS_TABLE,
): ReadonlyArray<string> {
	const table = quoteIdentifier(tableName);
	const fn = quoteIdentifier(derivedName(tableName, "_notify"));

	return [
		`CREATE OR REPLACE FUNCTION ${fn}() RETURNS trigger LANGUAGE plpgsql AS $fn$
  BEGIN
    PERFORM pg_notify('es_' || md5(TG_TABLE_SCHEMA || '.' || TG_TABLE_NAME), '');
    RETURN NULL;
  END
  $fn$`,
		`CREATE OR REPLACE TRIGGER ${localName(tableName, "_notify")} AFTER INSERT ON ${table}
    FOR EACH STATEMENT EXECUTE FUNCTION ${fn}()`,
	];
}

/** One row per aggregate: a snapshot is a cache, so only the latest is kept. */
export function makePgSnapshotsTableSql(
	tableName = DEFAULT_SNAPSHOTS_TABLE,
): ReadonlyArray<string> {
	return [
		`CREATE TABLE IF NOT EXISTS ${quoteIdentifier(tableName)} (
    aggregate_type TEXT NOT NULL,
    aggregate_id TEXT NOT NULL,
    version INTEGER NOT NULL,
    schema_version INTEGER NOT NULL,
    payload JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (aggregate_type, aggregate_id)
  )`,
	];
}

/**
 * Where each subscription has read up to, as a position in the log, and what
 * every instance has to know of it: whether it is paused or its gate shut, how
 * its handler has been failing, and which events it takes.
 *
 * The columns after `updated_at` came after 0.3.0, and a table created by it
 * gains them here. `ALTER TABLE` locks the whole table, waiting for every
 * batch in flight and holding up every one behind it, even when there is
 * nothing to add; so it runs only when a column is missing.
 */
export function makePgCheckpointsTableSql(
	tableName = DEFAULT_CHECKPOINTS_TABLE,
): ReadonlyArray<string> {
	const table = quoteIdentifier(tableName);
	const added = ["paused", "failures", "last_error", "filter", "closed"];

	return [
		`CREATE TABLE IF NOT EXISTS ${table} (
    name TEXT PRIMARY KEY,
    transaction_id XID8 NOT NULL DEFAULT '0',
    global_seq BIGINT NOT NULL DEFAULT 0,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    paused BOOLEAN NOT NULL DEFAULT false,
    failures INTEGER NOT NULL DEFAULT 0,
    last_error TEXT,
    filter JSONB,
    closed BOOLEAN NOT NULL DEFAULT false
  )`,
		`DO $do$
  BEGIN
    IF (
      SELECT count(*) FROM pg_attribute
      WHERE attrelid = to_regclass(${quoteLiteral(table)})
        AND attname IN (${added.map(quoteLiteral).join(", ")})
        AND NOT attisdropped
    ) < ${added.length} THEN
      ALTER TABLE ${table}
        ADD COLUMN IF NOT EXISTS paused BOOLEAN NOT NULL DEFAULT false,
        ADD COLUMN IF NOT EXISTS failures INTEGER NOT NULL DEFAULT 0,
        ADD COLUMN IF NOT EXISTS last_error TEXT,
        ADD COLUMN IF NOT EXISTS filter JSONB,
        ADD COLUMN IF NOT EXISTS closed BOOLEAN NOT NULL DEFAULT false;
    END IF;
  END
  $do$`,
	];
}

/**
 * Who feeds each version of a projection after its first: building while its
 * projector does, inline once the command bus does.
 */
export function makePgProjectionVersionsTableSql(
	tableName = DEFAULT_PROJECTION_VERSIONS_TABLE,
): ReadonlyArray<string> {
	return [
		`CREATE TABLE IF NOT EXISTS ${quoteIdentifier(tableName)} (
    name TEXT PRIMARY KEY,
    inline_since TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
  )`,
	];
}

export interface PgEventStoreSchemaOptions {
	readonly eventsTable?: string | undefined;
	readonly snapshotsTable?: string | undefined;
	readonly checkpointsTable?: string | undefined;
	readonly projectionVersionsTable?: string | undefined;
	/** Install the trigger that wakes listeners on append. Defaults to true. */
	readonly notify?: boolean | undefined;
}

export function makePgEventStoreSchemaSql(
	options: PgEventStoreSchemaOptions = {},
): ReadonlyArray<string> {
	const events = options.eventsTable ?? DEFAULT_EVENTS_TABLE;

	return [
		...makePgEventsTableSql(events),
		...makePgEventTagsTableSql(events),
		...makePgTombstonesTableSql(events),
		...(options.notify === false ? [] : makePgEventsNotifySql(events)),
		...makePgSnapshotsTableSql(options.snapshotsTable),
		...makePgCheckpointsTableSql(options.checkpointsTable),
		...makePgProjectionVersionsTableSql(options.projectionVersionsTable),
	];
}

/**
 * Runs DDL in one transaction behind an advisory lock. `CREATE … IF NOT
 * EXISTS` still fails when two sessions race to create the same object, and
 * every node of a deployment runs this at startup.
 */
export const installSchema = Effect.fn("installSchema")(function* (
	statements: ReadonlyArray<string>,
): Effect.fn.Return<void, DataError, SqlClient> {
	const sql = yield* SqlClient;

	yield* withSchemaLock(
		Effect.forEach(statements, (statement) => sql.unsafe(statement), {
			discard: true,
		}),
	).pipe(
		Effect.mapError((error) =>
			storageError("Failed to install the schema", error),
		),
	);
});

/**
 * Runs an effect that changes the schema in one transaction, after every
 * other holder of the same lock has finished.
 */
export const withSchemaLock = <A, E, R>(
	effect: Effect.Effect<A, E, R>,
): Effect.Effect<A, E | SqlError, R | SqlClient> =>
	Effect.flatMap(Effect.service(SqlClient), (sql) =>
		sql.withTransaction(
			Effect.andThen(
				sql`SELECT pg_advisory_xact_lock(hashtext('lemol/framework/schema'))`,
				effect,
			),
		),
	);

/**
 * The same lock, held by a session of its own instead of a transaction: for
 * schema changes that manage their own transactions, such as another
 * library's migrations. It occupies one connection for as long as it runs, so
 * the pool needs a second one for the work itself.
 */
export const withSchemaSessionLock = <A, E, R>(
	effect: Effect.Effect<A, E, R>,
): Effect.Effect<A, E | SqlError, R | SqlClient> =>
	Effect.scoped(
		Effect.gen(function* () {
			const sql = yield* SqlClient;
			const connection = yield* sql.reserve;

			yield* Effect.acquireRelease(
				connection.execute(
					"SELECT pg_advisory_lock(hashtext('lemol/framework/schema'))",
					[],
					undefined,
				),
				() =>
					Effect.ignore(
						connection.execute(
							"SELECT pg_advisory_unlock(hashtext('lemol/framework/schema'))",
							[],
							undefined,
						),
					),
			);

			return yield* effect;
		}),
	);

/**
 * Creates the event store's tables if they are missing, and checks that the
 * log still belongs to this cluster. Safe to run on every start, and usable
 * as a migration with Effect's `Migrator`.
 */
export const installPgEventStore = (
	options: PgEventStoreSchemaOptions = {},
): Effect.Effect<void, DataError, SqlClient> =>
	Effect.andThen(
		installSchema(makePgEventStoreSchemaSql(options)),
		verifyPgEventStore(options.eventsTable),
	);

/**
 * Fails when the log holds transaction ids this cluster has not reached yet.
 *
 * The log is ordered by the cluster's transaction counter. A physical backup,
 * a streaming replica and `pg_upgrade` carry that counter along; `pg_dump`
 * and logical replication copy the rows into a cluster with a counter of its
 * own. If that counter is behind the rows, new events would be filed before
 * old ones — before every consumer's checkpoint, never to be delivered. That
 * is not something to start writing into: the counter has to be moved past
 * the log first (`pg_resetwal --next-transaction-id`, on the stopped cluster).
 */
export const verifyPgEventStore = Effect.fn("verifyPgEventStore")(function* (
	eventsTable: string = DEFAULT_EVENTS_TABLE,
): Effect.fn.Return<void, DataError, SqlClient> {
	const sql = (yield* SqlClient).withoutTransforms();

	const rows = yield* sql<{ readonly newest: string; readonly next: string }>`
		SELECT ev.transaction_id::text AS newest,
			pg_snapshot_xmax(pg_current_snapshot())::text AS next
		FROM ${sql(eventsTable)} AS ev
		ORDER BY ev.transaction_id DESC
		LIMIT 1
	`.pipe(
		Effect.mapError((error) =>
			storageError("Failed to check the event log", error),
		),
	);

	const row = rows[0];

	if (row !== undefined && BigInt(row.newest) >= BigInt(row.next)) {
		return yield* Effect.fail(
			storageError(
				`The event log holds transaction id ${row.newest}, but this cluster's next one is ${row.next}: the database was copied logically (pg_dump, logical replication) into a cluster whose transaction counter is behind it. New events would be ordered before existing ones and never reach consumers. Advance the cluster's transaction counter past ${row.newest} before writing.`,
				undefined,
			),
		);
	}
});
