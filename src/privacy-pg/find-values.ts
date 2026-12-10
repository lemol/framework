import { type DataError, storageError } from "@lemol/framework/core";
import { quoteIdentifier } from "@lemol/framework/eventstore-pg";
import {
	type FindValuesOptions,
	type FoundValue,
	findInRow,
	scansTable,
} from "@lemol/framework/privacy";
import { Effect } from "effect";
import { SqlClient } from "effect/sql/SqlClient";

/**
 * Looking for a subject's values in every table of the Postgres schema the
 * client is on.
 *
 * @module privacy-pg/find-values
 */

/** How many rows one read takes. */
const PAGE = 1000;

interface CatalogRow {
	readonly table: string;
	readonly column: string;
	readonly type: string;
	readonly keyOrder: number | null;
}

interface Table {
	readonly name: string;
	readonly columns: ReadonlyArray<{
		readonly name: string;
		readonly type: string;
	}>;
	readonly key: ReadonlyArray<string>;
}

const tablesOf = (rows: ReadonlyArray<CatalogRow>): ReadonlyArray<Table> => {
	const tables = new Map<string, Array<CatalogRow>>();

	for (const row of rows) {
		const columns = tables.get(row.table) ?? [];

		columns.push(row);
		tables.set(row.table, columns);
	}

	return [...tables].map(([name, columns]) => ({
		name,
		columns: columns.map((each) => ({ name: each.column, type: each.type })),
		key: columns
			.filter((each) => each.keyOrder !== null)
			.toSorted((a, b) => (a.keyOrder ?? 0) - (b.keyOrder ?? 0))
			.map((each) => each.column),
	}));
};

/** A `bytea` is read as bytes, to be read as UTF-8; anything else as text. */
const selectOf = (column: { readonly name: string; readonly type: string }) =>
	column.type === "bytea"
		? quoteIdentifier(column.name)
		: `${quoteIdentifier(column.name)}::text`;

const scanTable = (
	sql: SqlClient,
	table: Table,
	needles: ReadonlyArray<string>,
) =>
	Effect.gen(function* () {
		const keyed = table.key.length > 0;

		const query = `SELECT ctid::text AS "c_ctid", ${table.columns
			.map((column, i) => `${selectOf(column)} AS "c${i}"`)
			.join(
				", ",
			)} FROM ${quoteIdentifier(table.name)} WHERE ctid > $1::tid ORDER BY ctid LIMIT ${PAGE}`;

		const found: Array<FoundValue> = [];
		let after = "(0,0)";

		for (;;) {
			const rows = yield* sql.unsafe<Record<string, unknown>>(query, [after]);

			for (const row of rows) {
				const cells = table.columns.map(
					(column, i) => [column.name, row[`c${i}`]] as const,
				);

				const key: Record<string, string> = {};

				if (keyed) {
					for (const name of table.key) {
						const cell = cells.find(([column]) => column === name)?.[1];

						key[name] = String(cell);
					}
				} else {
					key.ctid = String(row.c_ctid);
				}

				found.push(...findInRow(table.name, key, cells, needles));
			}

			if (rows.length < PAGE) break;

			after = String(rows[rows.length - 1]?.c_ctid);
		}

		return found;
	});

/**
 * Where each of `needles` is still held, in every table of the schema the
 * client is on — the framework's, whatever their names, and the
 * application's read models — found through the catalog. A row is named by
 * its primary key, or by its `ctid` when it has none. Every column is read:
 * as text, and a `bytea` as UTF-8, behind JSON escapes at any depth.
 *
 * It reads every row of every table it is pointed at, a page at a time and
 * with no snapshot across pages: `tables` narrows it, `except` leaves some
 * out. An empty answer proves these strings are absent, not that no
 * personal data is.
 */
export const findPgValues = (
	needles: ReadonlyArray<string>,
	options: FindValuesOptions = {},
): Effect.Effect<ReadonlyArray<FoundValue>, DataError, SqlClient> =>
	Effect.gen(function* () {
		const sql = (yield* SqlClient).withoutTransforms();

		const catalog = yield* sql<CatalogRow>`
			SELECT c.relname AS "table", a.attname AS "column",
				format_type(a.atttypid, a.atttypmod) AS "type",
				array_position(i.indkey::int2[], a.attnum) AS "keyOrder"
			FROM pg_class c
			JOIN pg_namespace n ON n.oid = c.relnamespace
			JOIN pg_attribute a
				ON a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped
			LEFT JOIN pg_index i ON i.indrelid = c.oid AND i.indisprimary
			WHERE n.nspname = current_schema() AND c.relkind = 'r'
			ORDER BY c.relname, a.attnum
		`;

		const tables = tablesOf(catalog).filter((table) =>
			scansTable(table.name, options),
		);

		const found: Array<FoundValue> = [];

		for (const table of tables) {
			found.push(...(yield* scanTable(sql, table, needles)));
		}

		return found;
	}).pipe(
		Effect.mapError((cause) =>
			storageError("Could not look for values in the database", cause),
		),
	);
