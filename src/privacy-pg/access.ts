import {
	type AccessWhat,
	type DataError,
	markAccessLog,
	type ReadKind,
	storageError,
} from "@lemol/framework/core";
import {
	asDataError,
	installSchema,
	quoteIdentifier,
} from "@lemol/framework/eventstore-pg";
import {
	type AccessLog,
	type AccessLogOptions,
	type AccessQuery,
	type AccessRecord,
	AccessSink,
	layerAccessLog,
} from "@lemol/framework/privacy";
import { Effect, Layer } from "effect";
import { SqlClient } from "effect/sql/SqlClient";

/**
 * The access record on Postgres: who read a subject's protected data, when
 * and why, in a table beside the events.
 *
 * @module privacy-pg/access
 */

export const DEFAULT_SUBJECT_ACCESS_TABLE = "subject_access";

export interface PgSubjectAccessOptions {
	/** The access table; `subject_access` by default. */
	readonly table?: string | undefined;
}

/** The name of a thing that lives beside `table`, in its schema. */
const besideTable = (table: string, suffix: string): string => {
	const parts = table.split(".");
	const bare = parts.at(-1) ?? table;

	return [...parts.slice(0, -1), `${bare}_${suffix}`].join(".");
};

/**
 * The access table, append-only: a trigger refuses every `UPDATE`,
 * `DELETE` and `TRUNCATE`, so a record, once written, stays. Nothing prunes
 * it; an operator who must drops the guard, deletes, and restores it.
 *
 * It holds ids and codes, and names a subject only by its id: forgetting the
 * subject destroys their key and leaves this table, which is evidence.
 */
export const makePgSubjectAccessTableSql = (
	table: string = DEFAULT_SUBJECT_ACCESS_TABLE,
): ReadonlyArray<string> => {
	const quoted = quoteIdentifier(table);
	const bare = table.split(".").at(-1) ?? table;
	const guard = quoteIdentifier(besideTable(table, "append_only"));
	const safeXidFn = quoteIdentifier(besideTable(table, "set_safe_xid"));
	const quotedSeq = quoteIdentifier(besideTable(table, "seq_seq"));
	const rowTrigger = `${bare}_append_only`;
	const truncateTrigger = `${bare}_no_truncate`;
	const safeXidTrigger = `${bare}_safe_xid`;
	const literal = `'${quoted.replaceAll("'", "''")}'`;
	const seqLiteral = `'${quotedSeq.replaceAll("'", "''")}'`;

	return [
		`CREATE TABLE IF NOT EXISTS ${quoted} (
			seq bigserial PRIMARY KEY,
			safe_xid xid8 NOT NULL DEFAULT '0'::xid8,
			id text NOT NULL UNIQUE,
			subject text NOT NULL,
			actor text,
			purpose text,
			emergency boolean NOT NULL,
			what jsonb NOT NULL,
			at timestamptz NOT NULL,
			instance text NOT NULL,
			kind text NOT NULL
		)`,
		`ALTER TABLE ${quoted}
			ADD COLUMN IF NOT EXISTS safe_xid xid8 NOT NULL DEFAULT '0'::xid8`,
		// Assign the transaction's XID before allocating `seq` so any later
		// writer whose `seq` is higher sees this writer's XID in `pg_locks`.
		`ALTER TABLE ${quoted}
			ALTER COLUMN seq SET DEFAULT (CASE WHEN pg_current_xact_id() IS NOT NULL THEN nextval(${seqLiteral}::regclass) END)`,
		`CREATE INDEX IF NOT EXISTS ${quoteIdentifier(`${bare}_by_subject`)}
			ON ${quoted} (subject, at)`,
		`CREATE INDEX IF NOT EXISTS ${quoteIdentifier(`${bare}_by_actor`)}
			ON ${quoted} (actor, at)`,
		`CREATE INDEX IF NOT EXISTS ${quoteIdentifier(`${bare}_emergency`)}
			ON ${quoted} (at) WHERE emergency`,
		`CREATE OR REPLACE FUNCTION ${guard}() RETURNS trigger LANGUAGE plpgsql AS $$
			BEGIN
				RAISE EXCEPTION 'The access record % is append-only', TG_TABLE_NAME;
			END;
		$$`,
		// Records the highest XID among writers active on this table when the
		// row is inserted. Once `pg_snapshot_xmin(pg_current_snapshot())` passes
		// `safe_xid`, no earlier `seq` can still be in flight, so the sealer
		// reads a monotone `seq` prefix without blocking on later writers.
		`CREATE OR REPLACE FUNCTION ${safeXidFn}() RETURNS trigger LANGUAGE plpgsql AS $$
			DECLARE
				cur_xid bigint := pg_current_xact_id()::text::bigint;
				cur_low bigint := cur_xid & 4294967295;
				max_xid bigint;
			BEGIN
				SELECT MAX(
					cur_xid + ((((l2.transactionid::text::bigint - cur_low) + 2147483648) & 4294967295) - 2147483648)
				)
				INTO max_xid
				FROM pg_locks l1
				JOIN pg_locks l2
					ON l2.virtualtransaction = l1.virtualtransaction
				 AND l2.locktype = 'transactionid'
				 AND l2.mode = 'ExclusiveLock'
				 AND l2.granted
				WHERE l1.relation = TG_RELID
					AND l1.mode IN (
						'RowExclusiveLock',
						'ShareUpdateExclusiveLock',
						'ShareRowExclusiveLock',
						'ExclusiveLock',
						'AccessExclusiveLock'
					);

				NEW.safe_xid := GREATEST(cur_xid, COALESCE(max_xid, cur_xid))::text::xid8;
				RETURN NEW;
			END;
		$$`,
		`DO $$
			BEGIN
				IF NOT EXISTS (
					SELECT 1 FROM pg_trigger
					WHERE tgrelid = ${literal}::regclass AND tgname = '${rowTrigger.replaceAll("'", "''")}'
				) THEN
					CREATE TRIGGER ${quoteIdentifier(rowTrigger)}
						BEFORE UPDATE OR DELETE ON ${quoted}
						FOR EACH ROW EXECUTE FUNCTION ${guard}();
				END IF;
				IF NOT EXISTS (
					SELECT 1 FROM pg_trigger
					WHERE tgrelid = ${literal}::regclass AND tgname = '${truncateTrigger.replaceAll("'", "''")}'
				) THEN
					CREATE TRIGGER ${quoteIdentifier(truncateTrigger)}
						BEFORE TRUNCATE ON ${quoted}
						FOR EACH STATEMENT EXECUTE FUNCTION ${guard}();
				END IF;
				IF NOT EXISTS (
					SELECT 1 FROM pg_trigger
					WHERE tgrelid = ${literal}::regclass AND tgname = '${safeXidTrigger.replaceAll("'", "''")}'
				) THEN
					CREATE TRIGGER ${quoteIdentifier(safeXidTrigger)}
						BEFORE INSERT ON ${quoted}
						FOR EACH ROW EXECUTE FUNCTION ${safeXidFn}();
				END IF;
			END
		$$`,
	];
};

/** Creates the access table if it is missing. Safe to run on every start. */
export const installPgSubjectAccess = (
	options: PgSubjectAccessOptions = {},
): Effect.Effect<void, DataError, SqlClient> =>
	installSchema(makePgSubjectAccessTableSql(options.table));

interface AccessRow {
	readonly id: string;
	readonly subject: string;
	readonly actor: string | null;
	readonly purpose: string | null;
	readonly emergency: boolean;
	readonly what: string;
	readonly at: string;
	readonly instance: string;
	readonly kind: string;
}

const toRecord = (row: AccessRow): AccessRecord => ({
	id: row.id,
	subject: row.subject,
	actor: row.actor,
	purpose: row.purpose,
	emergency: row.emergency,
	what: JSON.parse(row.what) as AccessWhat,
	at: row.at,
	instance: row.instance,
	kind: row.kind as ReadKind,
});

/**
 * The access table as a sink, over the `SqlClient` in context: the
 * application's by default, so a record is written in the transaction of
 * the read that makes it, where there is one. Give it a client of its own
 * to write elsewhere — the primary, when reads go to a replica.
 */
export const makePgAccessSink = Effect.fnUntraced(function* (
	options: PgSubjectAccessOptions = {},
) {
	const client = yield* SqlClient;
	const sql = client.withoutTransforms();

	markAccessLog(client);

	const table = sql(options.table ?? DEFAULT_SUBJECT_ACCESS_TABLE);

	// Every record of a read in one statement, as one JSON parameter: the
	// same on every driver.
	const append = (
		records: ReadonlyArray<AccessRecord>,
	): Effect.Effect<void, DataError> =>
		records.length === 0
			? Effect.void
			: sql`
				INSERT INTO ${table} (id, subject, actor, purpose, emergency, what, at, instance, kind)
				SELECT r.id, r.subject, r.actor, r.purpose, r.emergency, r.what, r.at, r.instance, r.kind
				FROM jsonb_to_recordset(${JSON.stringify(records)}::text::jsonb) AS r(
					id text, subject text, actor text, purpose text, emergency boolean,
					what jsonb, at timestamptz, instance text, kind text
				)
			`.pipe(
					asDataError("Failed to record a read of protected data"),
					Effect.asVoid,
				);

	const read = (
		query: AccessQuery,
	): Effect.Effect<ReadonlyArray<AccessRecord>, DataError> => {
		const conditions = [sql.literal("TRUE")];

		if (query.subject !== undefined) {
			conditions.push(sql`subject = ${query.subject}`);
		}

		if (query.actor !== undefined) {
			conditions.push(sql`actor = ${query.actor}`);
		}

		if (query.purposes !== undefined) {
			conditions.push(
				sql`purpose IN (SELECT jsonb_array_elements_text(${JSON.stringify(query.purposes)}::text::jsonb))`,
			);
		}

		if (query.fromMillis !== undefined) {
			conditions.push(
				sql`at >= ${new Date(query.fromMillis).toISOString()}::timestamptz`,
			);
		}

		if (query.toMillis !== undefined) {
			conditions.push(
				sql`at < ${new Date(query.toMillis).toISOString()}::timestamptz`,
			);
		}

		if (query.emergency !== undefined) {
			conditions.push(sql`emergency = ${query.emergency}`);
		}

		return sql<AccessRow>`
			SELECT id, subject, actor, purpose, emergency, what::text AS what,
				to_char(at AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.MS"Z"') AS at,
				instance, kind
			FROM ${table}
			WHERE ${sql.and(conditions)}
			ORDER BY seq
		`.pipe(
			asDataError("Failed to read the access record"),
			Effect.flatMap((rows) =>
				Effect.try({
					try: () => rows.map(toRecord),
					catch: (error) =>
						storageError("Failed to read the access record", error),
				}),
			),
		);
	};

	return AccessSink.of({ append, read });
});

/** `makePgAccessSink` as a layer, over the `SqlClient` it is given. */
export const layerPgAccessSink = (
	options: PgSubjectAccessOptions = {},
): Layer.Layer<AccessSink, never, SqlClient> =>
	Layer.effect(AccessSink, makePgAccessSink(options));

export interface PgAccessLogOptions
	extends AccessLogOptions, PgSubjectAccessOptions {}

/** The access log over the Postgres access table. */
export const layerPgAccessLog = (
	options: PgAccessLogOptions = {},
): Layer.Layer<AccessLog, never, SqlClient> =>
	layerAccessLog(options).pipe(Layer.provide(layerPgAccessSink(options)));
