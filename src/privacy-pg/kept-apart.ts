import type { DataError } from "@lemol/framework/core";
import {
	asDataError,
	installSchema,
	quoteIdentifier,
} from "@lemol/framework/eventstore-pg";
import { type KeptRow, KeptValues } from "@lemol/framework/privacy";
import { Effect, Layer } from "effect";
import { SqlClient } from "effect/sql/SqlClient";

/**
 * The values table on Postgres: declared fields kept out of the log, beside
 * the events, through the application's `SqlClient`, so an event's row
 * commits in the append's transaction.
 *
 * @module privacy-pg/kept-apart
 */

export const DEFAULT_KEPT_VALUES_TABLE = "personal_values";

export interface PgKeptValuesOptions {
	/** The values table; `personal_values` by default. */
	readonly table?: string | undefined;
}

/**
 * One row per owner — an event, or an aggregate's snapshot — and subject:
 * that subject's declared values in it, keyed by their place. Indexed by
 * subject, which is how a subject's rows are deleted or corrected.
 */
export const makePgKeptValuesTableSql = (
	table: string = DEFAULT_KEPT_VALUES_TABLE,
): ReadonlyArray<string> => {
	const quoted = quoteIdentifier(table);
	const bare = table.split(".").at(-1) ?? table;

	return [
		`CREATE TABLE IF NOT EXISTS ${quoted} (
			owner text NOT NULL,
			subject text NOT NULL,
			aggregate_type text NOT NULL,
			aggregate_id text NOT NULL,
			fields jsonb NOT NULL,
			written_at timestamptz NOT NULL DEFAULT now(),
			PRIMARY KEY (owner, subject)
		)`,
		`CREATE INDEX IF NOT EXISTS ${quoteIdentifier(`${bare}_subject`)}
			ON ${quoted} (subject)`,
	];
};

/** Creates the values table if it is missing. Safe to run on every start. */
export const installPgKeptValues = (
	options: PgKeptValuesOptions = {},
): Effect.Effect<void, DataError, SqlClient> =>
	installSchema(makePgKeptValuesTableSql(options.table));

interface ValueRow {
	readonly owner: string;
	readonly subject: string;
	readonly aggregate_type: string;
	readonly aggregate_id: string;
	readonly fields: string;
}

const recordsOf = (rows: ReadonlyArray<KeptRow>): string =>
	JSON.stringify(
		rows.map((row) => ({
			owner: row.owner,
			subject: row.subject,
			aggregate_type: row.aggregateType,
			aggregate_id: row.aggregateId,
			fields: row.fields,
		})),
	);

/**
 * `KeptValues` over the `SqlClient` in context, which must be the one the
 * events are written through: the rows are written in the append's
 * transaction, and read with one query per load or page.
 */
export const layerPgKeptValues = (
	options: PgKeptValuesOptions = {},
): Layer.Layer<KeptValues, never, SqlClient> =>
	Layer.effect(
		KeptValues,
		Effect.gen(function* () {
			const sql = (yield* SqlClient).withoutTransforms();
			const table = sql(options.table ?? DEFAULT_KEPT_VALUES_TABLE);

			const insertRows = (rows: ReadonlyArray<KeptRow>) => sql`
				INSERT INTO ${table} (owner, subject, aggregate_type, aggregate_id, fields)
				SELECT r.owner, r.subject, r.aggregate_type, r.aggregate_id, r.fields
				FROM jsonb_to_recordset(${recordsOf(rows)}::text::jsonb)
					AS r(owner text, subject text, aggregate_type text, aggregate_id text, fields jsonb)
			`;

			return KeptValues.of({
				insert: (rows) =>
					insertRows(rows).pipe(
						Effect.asVoid,
						asDataError("Failed to write the kept values"),
					),
				// An upsert, not a delete and an insert: two loads may write one
				// aggregate's snapshot at once, and the later one waits on the
				// earlier's rows instead of colliding with them.
				replace: (owner, rows) =>
					Effect.gen(function* () {
						const records = recordsOf(rows);

						yield* sql`
							DELETE FROM ${table}
							WHERE owner = ${owner}
								AND subject NOT IN (
									SELECT r.subject
									FROM jsonb_to_recordset(${records}::text::jsonb) AS r(subject text)
								)
						`;

						if (rows.length > 0) {
							yield* sql`
								INSERT INTO ${table} (owner, subject, aggregate_type, aggregate_id, fields)
								SELECT r.owner, r.subject, r.aggregate_type, r.aggregate_id, r.fields
								FROM jsonb_to_recordset(${records}::text::jsonb)
									AS r(owner text, subject text, aggregate_type text, aggregate_id text, fields jsonb)
								ON CONFLICT (owner, subject) DO UPDATE
								SET aggregate_type = excluded.aggregate_type,
									aggregate_id = excluded.aggregate_id,
									fields = excluded.fields,
									written_at = now()
							`;
						}
					}).pipe(asDataError(`Failed to replace the kept values of ${owner}`)),
				read: (owners) =>
					sql<ValueRow>`
						SELECT owner, subject, aggregate_type, aggregate_id, fields::text AS fields
						FROM ${table}
						WHERE ${sql.in("owner", owners)}
					`.pipe(
						Effect.map((rows) =>
							rows.map((row): KeptRow => ({
								owner: row.owner,
								subject: row.subject,
								aggregateType: row.aggregate_type,
								aggregateId: row.aggregate_id,
								fields: JSON.parse(row.fields) as KeptRow["fields"],
							})),
						),
						asDataError("Failed to read the kept values"),
					),
			});
		}),
	);
