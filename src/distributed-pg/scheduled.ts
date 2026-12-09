import { quoteIdentifier } from "@lemol/framework/eventstore-pg";
import { Clock, Context, Duration, Effect, Layer, Schedule } from "effect";
import type * as PersistedQueue from "effect/persistence/PersistedQueue";
import { SqlClient } from "effect/sql/SqlClient";
import type { SqlError } from "effect/sql/SqlError";

export const DEFAULT_QUEUE_TABLE = "effect_queue";

const DEFAULT_RELAY_BATCH_SIZE = 100;
const CLEANUP_BATCH_SIZE = 1000;

export const scheduledTableName = (tableName = DEFAULT_QUEUE_TABLE): string =>
	`${tableName}_scheduled`;

/** A string as a SQL literal, for DDL that takes no parameters. */
const quoteLiteral = (value: string): string =>
	`'${value.replaceAll("'", "''")}'`;

/**
 * The schedule table and its partial indexes for due polling and cleanup.
 *
 * `CREATE INDEX IF NOT EXISTS` takes a `SHARE` lock on the table before
 * checking whether the index exists, which waits behind open writers and
 * blocks writers queued behind it. The catalog is checked first so repeated
 * installs on running nodes take no table lock.
 */
export function makePgScheduledTableSql(
	tableName = DEFAULT_QUEUE_TABLE,
): ReadonlyArray<string> {
	const scheduled = scheduledTableName(tableName);
	const table = quoteIdentifier(scheduled);
	const dueIndexName = `${scheduled}_due_idx`;
	const cleanupIndexName = `${scheduled}_cleanup_idx`;
	const dueIndex = quoteIdentifier(dueIndexName);
	const cleanupIndex = quoteIdentifier(cleanupIndexName);

	const body = `BEGIN
    IF NOT EXISTS (
      SELECT 1 FROM pg_index i
      JOIN pg_class c ON c.oid = i.indexrelid
      WHERE i.indrelid = ${quoteLiteral(table)}::regclass
        AND c.relname = ${quoteLiteral(dueIndexName)}::name
        AND i.indisvalid AND i.indisready
    ) THEN
      CREATE INDEX ${dueIndex} ON ${table} (queue_name, deliver_at, id) WHERE state = 'pending';
    END IF;
    IF NOT EXISTS (
      SELECT 1 FROM pg_index i
      JOIN pg_class c ON c.oid = i.indexrelid
      WHERE i.indrelid = ${quoteLiteral(table)}::regclass
        AND c.relname = ${quoteLiteral(cleanupIndexName)}::name
        AND i.indisvalid AND i.indisready
    ) THEN
      CREATE INDEX ${cleanupIndex} ON ${table} (updated_at) WHERE state <> 'pending';
    END IF;
  END`;

	return [
		`CREATE TABLE IF NOT EXISTS ${table} (
			queue_name VARCHAR(255) NOT NULL,
			id VARCHAR(255) NOT NULL,
			element TEXT NOT NULL,
			deliver_at TIMESTAMPTZ NOT NULL,
			state TEXT NOT NULL CHECK (state IN ('pending', 'moved', 'cancelled')),
			created_at TIMESTAMPTZ NOT NULL,
			updated_at TIMESTAMPTZ NOT NULL,
			PRIMARY KEY (queue_name, id)
		)`,
		`DO ${quoteLiteral(body)}`,
	];
}

export const installPgScheduledQueue = (options?: {
	readonly tableName?: string | undefined;
}): Effect.Effect<void, SqlError, SqlClient> =>
	Effect.gen(function* () {
		const sql = (yield* SqlClient).withoutTransforms();

		for (const statement of makePgScheduledTableSql(options?.tableName)) {
			yield* sql.unsafe(statement);
		}
	});

export interface PgScheduledQueue {
	readonly pollInterval: Duration.Duration;
	readonly batchSize: number;
	readonly exists: (options: {
		readonly queue: string;
		readonly id: string;
	}) => Effect.Effect<boolean, SqlError>;
	readonly schedule: (options: {
		readonly queue: string;
		readonly id: string;
		readonly element: unknown;
		readonly deliverAt: Date;
	}) => Effect.Effect<void, SqlError>;
	readonly cancel: (options: {
		readonly queue: string;
		readonly id: string;
	}) => Effect.Effect<boolean, SqlError>;
	readonly moveDue: (options: {
		readonly queue: string;
		readonly offer: (options: {
			readonly name: string;
			readonly id: string;
			readonly element: unknown;
			readonly isCustomId: boolean;
		}) => Effect.Effect<void, PersistedQueue.PersistedQueueError>;
	}) => Effect.Effect<number, SqlError | PersistedQueue.PersistedQueueError>;
	readonly cleanup: (options: {
		readonly olderThan: Duration.Duration;
	}) => Effect.Effect<number, SqlError>;
}

export const PgScheduledQueue = Context.Service<PgScheduledQueue>(
	"@lemol/framework/distributed-pg/PgScheduledQueue",
);

export const layerPgScheduledQueue = (options?: {
	readonly tableName?: string | undefined;
	readonly pollInterval?: Duration.Input | undefined;
}): Layer.Layer<PgScheduledQueue, never, SqlClient> =>
	Layer.effect(
		PgScheduledQueue,
		Effect.map(SqlClient, (client) => {
			const sql = client.withoutTransforms();
			const queueTable = sql(options?.tableName ?? DEFAULT_QUEUE_TABLE);
			const table = sql(scheduledTableName(options?.tableName));
			const pollInterval = Duration.max(
				options?.pollInterval !== undefined
					? Duration.fromInputUnsafe(options.pollInterval)
					: Duration.seconds(1),
				Duration.millis(1),
			);

			const exists: PgScheduledQueue["exists"] = Effect.fnUntraced(function* ({
				queue,
				id,
			}) {
				const rows = yield* sql<{ readonly present: number }>`
					SELECT 1 AS present
					FROM ${table}
					WHERE queue_name = ${queue} AND id = ${id}
					LIMIT 1
				`;

				return rows.length > 0;
			});

			const schedule: PgScheduledQueue["schedule"] = Effect.fnUntraced(
				function* ({ queue, id, element, deliverAt }) {
					const now = new Date(yield* Clock.currentTimeMillis).toISOString();

					yield* sql`
						INSERT INTO ${table}
							(queue_name, id, element, deliver_at, state, created_at, updated_at)
						SELECT
							${queue},
							${id},
							${JSON.stringify(element)},
							${deliverAt.toISOString()}::timestamptz,
							'pending',
							${now}::timestamptz,
							${now}::timestamptz
						WHERE NOT EXISTS (
							SELECT 1 FROM ${queueTable}
							WHERE id = ${id} AND queue_name = ${queue}
						)
						ON CONFLICT (queue_name, id) DO NOTHING
					`;
				},
			);

			const cancel: PgScheduledQueue["cancel"] = Effect.fnUntraced(function* ({
				queue,
				id,
			}) {
				const now = new Date(yield* Clock.currentTimeMillis).toISOString();

				const rows = yield* sql<{ readonly id: string }>`
					UPDATE ${table}
					SET state = 'cancelled', updated_at = ${now}::timestamptz
					WHERE queue_name = ${queue}
						AND id = ${id}
						AND state = 'pending'
						AND deliver_at > ${now}::timestamptz
						AND NOT EXISTS (
							SELECT 1 FROM ${queueTable}
							WHERE id = ${id} AND queue_name = ${queue}
						)
					RETURNING id
				`;

				return rows.length > 0;
			});

			const moveDue: PgScheduledQueue["moveDue"] = ({ queue, offer }) =>
				sql.withTransaction(
					Effect.gen(function* () {
						const now = new Date(yield* Clock.currentTimeMillis).toISOString();

						const due = yield* sql<{
							readonly id: string;
							readonly element: string;
						}>`
							SELECT id, element
							FROM ${table}
							WHERE queue_name = ${queue}
								AND state = 'pending'
								AND deliver_at <= ${now}::timestamptz
							ORDER BY deliver_at, id
							LIMIT ${DEFAULT_RELAY_BATCH_SIZE}
							FOR UPDATE SKIP LOCKED
						`;

						if (due.length === 0) return 0;

						for (const row of due) {
							yield* offer({
								name: queue,
								id: row.id,
								element: JSON.parse(row.element),
								isCustomId: true,
							});

							yield* sql`
								UPDATE ${table}
								SET state = 'moved', updated_at = ${now}::timestamptz
								WHERE queue_name = ${queue} AND id = ${row.id}
							`;
						}

						return due.length;
					}),
				);

			const cleanup: PgScheduledQueue["cleanup"] = Effect.fnUntraced(
				function* ({ olderThan }) {
					if (!Duration.isFinite(olderThan)) return 0;

					const now = yield* Clock.currentTimeMillis;
					const cutoff = new Date(
						now - Duration.toMillis(olderThan),
					).toISOString();

					let total = 0;

					for (;;) {
						const rows = yield* sql<{ readonly deleted: string }>`
							WITH doomed AS (
								SELECT queue_name, id FROM ${table}
								WHERE state <> 'pending' AND updated_at <= ${cutoff}::timestamptz
								ORDER BY updated_at
								LIMIT ${CLEANUP_BATCH_SIZE}
								FOR UPDATE SKIP LOCKED
							), deleted AS (
								DELETE FROM ${table} AS t USING doomed
								WHERE t.queue_name = doomed.queue_name AND t.id = doomed.id
								RETURNING 1
							)
							SELECT count(*)::text AS deleted FROM deleted
						`;

						const deleted = Number(rows[0]?.deleted ?? 0);

						total += deleted;

						if (deleted < CLEANUP_BATCH_SIZE) return total;
					}
				},
			);

			return {
				pollInterval,
				batchSize: DEFAULT_RELAY_BATCH_SIZE,
				exists,
				schedule,
				cancel,
				moveDue,
				cleanup,
			};
		}),
	);

const toCleanupRetention = (
	olderThan: Duration.Input | undefined,
): Duration.Duration => {
	const retention = Duration.fromInputUnsafe(olderThan ?? "7 days");

	if (Duration.isLessThan(retention, Duration.zero)) {
		throw new RangeError(
			`A queue cleanup retention cannot be negative, not ${Duration.format(retention)}`,
		);
	}

	return retention;
};

const toCleanupInterval = (
	every: Duration.Input | undefined,
): Duration.Duration => {
	const interval = Duration.fromInputUnsafe(every ?? "1 hour");

	if (
		!Duration.isFinite(interval) ||
		Duration.isLessThanOrEqualTo(interval, Duration.zero)
	) {
		throw new RangeError(
			`A queue cleanup must run every finite, positive interval, not ${Duration.format(interval)}`,
		);
	}

	return interval;
};

export const layerPgScheduledCleanup = (options?: {
	readonly olderThan?: Duration.Input | undefined;
	readonly every?: Duration.Input | undefined;
}): Layer.Layer<never, never, PgScheduledQueue> => {
	const olderThan = toCleanupRetention(options?.olderThan);
	const interval = toCleanupInterval(options?.every);

	if (!Duration.isFinite(olderThan)) return Layer.empty;

	return Layer.effectDiscard(
		Effect.flatMap(PgScheduledQueue, (scheduled) =>
			scheduled.cleanup({ olderThan }).pipe(
				Effect.catchCause((cause) =>
					Effect.logWarning("Failed to clean up scheduled queue", cause),
				),
				Effect.repeat(Schedule.spaced(interval)),
				Effect.interruptible,
				Effect.annotateLogs({
					module: "@lemol/framework/distributed-pg",
					fiber: "scheduled queue cleanup",
				}),
				Effect.forkScoped,
			),
		),
	);
};
