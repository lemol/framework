import { quoteIdentifier } from "@lemol/framework/eventstore-pg";
import { Context, Effect, Layer } from "effect";
import { SqlClient } from "effect/sql/SqlClient";
import type { SqlError } from "effect/sql/SqlError";
import { DEFAULT_QUEUE_TABLE, scheduledTableName } from "./scheduled";

/**
 * The subject index of messages: one row per message and subject whose
 * declared data it holds, written in the transaction that publishes it. A
 * scheduled message and the queued one it becomes share an id, so one row
 * finds both. `forget` finds a subject's messages through it.
 *
 * @module distributed-pg/subjects
 */

export const messageSubjectsTableName = (
	tableName = DEFAULT_QUEUE_TABLE,
): string => `${tableName}_subjects`;

export const makePgMessageSubjectsTableSql = (
	tableName = DEFAULT_QUEUE_TABLE,
): ReadonlyArray<string> => {
	const bare = messageSubjectsTableName(tableName);
	const table = quoteIdentifier(bare);

	return [
		`CREATE TABLE IF NOT EXISTS ${table} (
			subject TEXT NOT NULL,
			queue_name VARCHAR(255) NOT NULL,
			id VARCHAR(255) NOT NULL,
			PRIMARY KEY (subject, queue_name, id)
		)`,
		`CREATE INDEX IF NOT EXISTS ${quoteIdentifier(`${bare}_message_idx`)}
			ON ${table} (queue_name, id)`,
	];
};

export const installPgMessageSubjects = (options?: {
	readonly tableName?: string | undefined;
}): Effect.Effect<void, SqlError, SqlClient> =>
	Effect.gen(function* () {
		const sql = (yield* SqlClient).withoutTransforms();

		for (const statement of makePgMessageSubjectsTableSql(options?.tableName)) {
			yield* sql.unsafe(statement);
		}
	});

/** Writes the subject index of messages, for a protected outbox. */
export interface PgMessageSubjects {
	readonly index: (options: {
		readonly queue: string;
		readonly id: string;
		readonly subjects: ReadonlyArray<string>;
	}) => Effect.Effect<void, SqlError>;
}

export const PgMessageSubjects = Context.Service<PgMessageSubjects>(
	"@lemol/framework/distributed-pg/PgMessageSubjects",
);

export const layerPgMessageSubjects = (options?: {
	readonly tableName?: string | undefined;
}): Layer.Layer<PgMessageSubjects, never, SqlClient> =>
	Layer.effect(
		PgMessageSubjects,
		Effect.map(SqlClient, (client) => {
			const sql = client.withoutTransforms();
			const table = sql(messageSubjectsTableName(options?.tableName));

			return {
				index: ({ queue, id, subjects }) =>
					subjects.length === 0
						? Effect.void
						: sql`
								INSERT INTO ${table} (subject, queue_name, id)
								SELECT subject, ${queue}, ${id}
								FROM jsonb_array_elements_text(${JSON.stringify(subjects)}::text::jsonb) AS subject
								ON CONFLICT DO NOTHING
							`.pipe(Effect.asVoid),
			};
		}),
	);

/** A message of a subject that has not been delivered. */
export interface PendingMessage {
	readonly queue: string;
	readonly id: string;
	/** Waiting or failed in the queue, or scheduled for later. */
	readonly state: "pending" | "failed" | "scheduled";
}

export interface PgMessagesOfOptions {
	/** The queue table, as `layerPgQueues` was given it. */
	readonly tableName?: string | undefined;
}

const presentTable = (name: string) =>
	Effect.flatMap(SqlClient, (client) =>
		client.withoutTransforms()<{ readonly present: boolean }>`
			SELECT to_regclass(${quoteIdentifier(name)}::text) IS NOT NULL AS present
		`.pipe(Effect.map((rows) => rows[0]?.present === true)),
	);

/**
 * The subject's messages that are waiting, failed or scheduled, by the
 * index. None when the queues were never installed.
 */
export const pgPendingMessagesOf = (
	subject: string,
	options?: PgMessagesOfOptions,
): Effect.Effect<ReadonlyArray<PendingMessage>, SqlError, SqlClient> =>
	Effect.gen(function* () {
		const tableName = options?.tableName ?? DEFAULT_QUEUE_TABLE;

		if (!(yield* presentTable(messageSubjectsTableName(tableName)))) return [];

		const sql = (yield* SqlClient).withoutTransforms();
		const index = sql(messageSubjectsTableName(tableName));
		const queue = sql(tableName);
		const scheduled = sql(scheduledTableName(tableName));

		const rows = yield* sql<{
			readonly queue_name: string;
			readonly id: string;
			readonly state: PendingMessage["state"];
		}>`
			SELECT q.queue_name, q.id, q.state FROM ${queue} AS q
			JOIN ${index} AS x ON x.queue_name = q.queue_name AND x.id = q.id
			WHERE x.subject = ${subject} AND q.state IN ('pending', 'failed')
			UNION ALL
			SELECT s.queue_name, s.id, 'scheduled' AS state FROM ${scheduled} AS s
			JOIN ${index} AS x ON x.queue_name = s.queue_name AND x.id = s.id
			WHERE x.subject = ${subject} AND s.state = 'pending'
			ORDER BY queue_name, id
		`;

		return rows.map((row) => ({
			queue: row.queue_name,
			id: row.id,
			state: row.state,
		}));
	});

interface DeletedMessage {
	readonly queue_name: string;
	readonly id: string;
}

/**
 * Deletes the subject's messages that are waiting, failed or scheduled, and
 * every index row of the subject, in the transaction in context. A message
 * a worker holds goes too: its worker finds the key destroyed and resolves
 * it as rejected. Completed messages stay for the cleanup: their rows only
 * hold ciphertext under a key that is gone, and drop a second publish of
 * their id. Answers the messages that went, by queue and id, so that the
 * caller deletes what else they own — their kept-apart values, under each
 * one's `messageOwner` — in the same transaction.
 */
export const deletePgMessagesOf = (
	subject: string,
	options?: PgMessagesOfOptions,
): Effect.Effect<
	ReadonlyArray<{ readonly queue: string; readonly id: string }>,
	SqlError,
	SqlClient
> =>
	Effect.gen(function* () {
		const tableName = options?.tableName ?? DEFAULT_QUEUE_TABLE;

		if (!(yield* presentTable(messageSubjectsTableName(tableName)))) return [];

		const sql = (yield* SqlClient).withoutTransforms();
		const index = sql(messageSubjectsTableName(tableName));
		const queue = sql(tableName);
		const scheduled = sql(scheduledTableName(tableName));

		const queued = yield* sql<DeletedMessage>`
			DELETE FROM ${queue} AS q USING ${index} AS x
			WHERE x.subject = ${subject}
				AND q.queue_name = x.queue_name AND q.id = x.id
				AND q.state IN ('pending', 'failed')
			RETURNING q.queue_name, q.id
		`;

		const waiting = yield* sql<DeletedMessage>`
			DELETE FROM ${scheduled} AS s USING ${index} AS x
			WHERE x.subject = ${subject}
				AND s.queue_name = x.queue_name AND s.id = x.id
				AND s.state = 'pending'
			RETURNING s.queue_name, s.id
		`;

		yield* sql`DELETE FROM ${index} WHERE subject = ${subject}`;

		return [...queued, ...waiting].map((row) => ({
			queue: row.queue_name,
			id: row.id,
		}));
	});
