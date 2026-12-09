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

export function makePgScheduledTableSql(
	tableName = DEFAULT_QUEUE_TABLE,
): ReadonlyArray<string> {
	const scheduled = scheduledTableName(tableName);
	const table = quoteIdentifier(scheduled);
	const dueIndex = quoteIdentifier(`${scheduled}_due_idx`);
	const cleanupIndex = quoteIdentifier(`${scheduled}_cleanup_idx`);

	return [
		`CREATE TABLE IF NOT EXISTS ${table} (
			queue_name TEXT NOT NULL,
			id TEXT NOT NULL,
			element TEXT NOT NULL,
			deliver_at TIMESTAMPTZ NOT NULL,
			state TEXT NOT NULL CHECK (state IN ('pending', 'moved', 'cancelled')),
			created_at TIMESTAMPTZ NOT NULL,
			updated_at TIMESTAMPTZ NOT NULL,
			PRIMARY KEY (queue_name, id)
		)`,
		`CREATE INDEX IF NOT EXISTS ${dueIndex} ON ${table} (queue_name, deliver_at, id) WHERE state = 'pending'`,
		`CREATE INDEX IF NOT EXISTS ${cleanupIndex} ON ${table} (updated_at) WHERE state <> 'pending'`,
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
			const table = sql(scheduledTableName(options?.tableName));
			const pollInterval = Duration.max(
				options?.pollInterval !== undefined
					? Duration.fromInputUnsafe(options.pollInterval)
					: Duration.seconds(1),
				Duration.millis(1),
			);

			const schedule: PgScheduledQueue["schedule"] = Effect.fnUntraced(
				function* ({ queue, id, element, deliverAt }) {
					const now = new Date(yield* Clock.currentTimeMillis).toISOString();

					yield* sql`
						INSERT INTO ${table}
							(queue_name, id, element, deliver_at, state, created_at, updated_at)
						VALUES (
							${queue},
							${id},
							${JSON.stringify(element)},
							${deliverAt.toISOString()}::timestamptz,
							'pending',
							${now}::timestamptz,
							${now}::timestamptz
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
