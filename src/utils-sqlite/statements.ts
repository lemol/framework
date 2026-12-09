import {
	type DataError,
	constraintViolation,
	storageError,
} from "@lemol/framework/core";
import {
	SqliteDatabase,
	makeEventTagsTableSql,
	makeEventsArchiveIndexSql,
	makeEventsTableSql,
	makeProjectionCheckpointsTableSql,
	makeProjectionVersionsTableSql,
	makeSnapshotsTableSql,
	makeSqliteTombstonesTableSql,
	uniqueConstraintOf,
} from "@lemol/framework/eventstore-sqlite";
import { Effect } from "effect";

export { makeSqliteLifecycleMigrationSql } from "@lemol/framework/eventstore-sqlite";

const toDataError =
	(sql: string) =>
	(error: unknown): DataError => {
		const constraint = uniqueConstraintOf(error);

		return constraint === undefined
			? storageError(`Statement failed: ${sql}`, error)
			: constraintViolation(constraint, error);
	};

/**
 * Runs one statement against the database in context. Synchronous, so it is
 * safe inside a transaction the driver holds open only for a synchronous call
 * — which is where projection and event handlers run.
 */
export const execute = (
	sql: string,
	...params: ReadonlyArray<unknown>
): Effect.Effect<void, DataError, SqliteDatabase> =>
	Effect.flatMap(Effect.service(SqliteDatabase), (db) =>
		Effect.try({
			try: () => db.run(sql, ...params),
			catch: toDataError(sql),
		}),
	);

export const query = <Row = unknown>(
	sql: string,
	...params: ReadonlyArray<unknown>
): Effect.Effect<ReadonlyArray<Row>, DataError, SqliteDatabase> =>
	Effect.flatMap(Effect.service(SqliteDatabase), (db) =>
		Effect.try({
			try: () => db.all(sql, ...params) as ReadonlyArray<Row>,
			catch: toDataError(sql),
		}),
	);

export interface SqliteEventStoreSchemaOptions {
	readonly eventsTable?: string | undefined;
	readonly checkpointsTable?: string | undefined;
	/** Where a projection's later versions are marked inline by `goLive`. */
	readonly projectionVersionsTable?: string | undefined;
	/** One table per aggregate type that keeps snapshots. */
	readonly snapshotTables?: ReadonlyArray<string> | undefined;
}

/** Every statement the event store needs, for `initSqliteDb` or a migration. */
export function makeSqliteEventStoreSchemaSql(
	options: SqliteEventStoreSchemaOptions = {},
): ReadonlyArray<string> {
	return [
		makeEventsTableSql(options.eventsTable),
		makeEventsArchiveIndexSql(options.eventsTable),
		makeSqliteTombstonesTableSql(options.eventsTable),
		makeEventTagsTableSql(options.eventsTable),
		makeProjectionCheckpointsTableSql(options.checkpointsTable),
		makeProjectionVersionsTableSql(options.projectionVersionsTable),
		...(options.snapshotTables ?? []).map(makeSnapshotsTableSql),
	];
}
