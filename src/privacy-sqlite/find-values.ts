import { type DataError, storageError } from "@lemol/framework/core";
import {
	SqliteAsyncDatabase,
	SqliteDatabase,
} from "@lemol/framework/eventstore-sqlite";
import {
	type FindValuesOptions,
	type FoundValue,
	findInRow,
	scansTable,
} from "@lemol/framework/privacy";
import { Effect } from "effect";

/**
 * Looking for a subject's values in every table of a SQLite database: on a
 * synchronous `SqliteDatabase`, and on a `SqliteAsyncDatabase`, which is how
 * D1 and libSQL reach it.
 *
 * @module privacy-sqlite/find-values
 */

type Rows = ReadonlyArray<Record<string, unknown>>;

/** How a scan reads: one query, its rows. */
type Read = (
	sql: string,
	...params: ReadonlyArray<unknown>
) => Effect.Effect<Rows, unknown>;

interface ColumnRow {
	readonly table: string;
	readonly column: string;
	readonly pk: number | bigint;
}

const quote = (name: string) => `"${name.replaceAll('"', '""')}"`;

// SQLite's own tables, and those D1 keeps for itself and refuses to show.
const CATALOG = `SELECT m.name AS "table", p.name AS "column", p.pk AS "pk"
	FROM sqlite_master m, pragma_table_info(m.name) p
	WHERE m.type = 'table'
		AND m.name NOT LIKE 'sqlite\\_%' ESCAPE '\\'
		AND m.name NOT LIKE '\\_cf\\_%' ESCAPE '\\'
	ORDER BY m.name, p.cid`;

const scan = (
	read: Read,
	needles: ReadonlyArray<string>,
	options: FindValuesOptions,
): Effect.Effect<ReadonlyArray<FoundValue>, DataError> =>
	Effect.gen(function* () {
		const catalog = (yield* read(
			CATALOG,
		)) as unknown as ReadonlyArray<ColumnRow>;

		const tables = new Map<string, Array<ColumnRow>>();

		for (const row of catalog) {
			if (!scansTable(row.table, options)) continue;

			const columns = tables.get(row.table) ?? [];

			columns.push(row);
			tables.set(row.table, columns);
		}

		const found: Array<FoundValue> = [];

		for (const [table, columns] of tables) {
			const key = columns
				.filter((each) => Number(each.pk) > 0)
				.toSorted((a, b) => Number(a.pk) - Number(b.pk))
				.map((each) => each.column);

			const keyed = key.length > 0;

			const rows = yield* read(
				`SELECT ${keyed ? "" : `rowid AS "c_rowid", `}${columns
					.map((each, i) => `${quote(each.column)} AS "c${i}"`)
					.join(", ")} FROM ${quote(table)}`,
			);

			for (const row of rows) {
				const cells = columns.map(
					(each, i) => [each.column, row[`c${i}`]] as const,
				);

				const named: Record<string, string> = {};

				if (keyed) {
					for (const name of key) {
						named[name] = String(
							cells.find(([column]) => column === name)?.[1],
						);
					}
				} else {
					named.rowid = String(row.c_rowid);
				}

				found.push(...findInRow(table, named, cells, needles));
			}
		}

		return found;
	}).pipe(
		Effect.mapError((cause) =>
			storageError("Could not look for values in the database", cause),
		),
	);

/**
 * Where each of `needles` is still held, in every table of the database —
 * the framework's, whatever their names, and the application's read models —
 * found through its catalog, all but SQLite's own and D1's `_cf_` tables. A
 * row is named by its primary key, or by its `rowid` when it has none. Every
 * column is read, a `BLOB` as UTF-8, behind JSON escapes at any depth.
 *
 * It reads every row of every table it is pointed at: `tables` narrows it,
 * `except` leaves some out. An empty answer proves these strings are
 * absent, not that no personal data is.
 */
export const findSqliteValues = (
	needles: ReadonlyArray<string>,
	options: FindValuesOptions = {},
): Effect.Effect<ReadonlyArray<FoundValue>, DataError, SqliteDatabase> =>
	Effect.flatMap(SqliteDatabase, (db) =>
		scan(
			(sql, ...params) =>
				Effect.try({
					try: () => db.all(sql, ...params) as Rows,
					catch: (cause) => cause,
				}),
			needles,
			options,
		),
	);

/** `findSqliteValues` on a `SqliteAsyncDatabase`: D1, libSQL. */
export const findSqliteAsyncValues = (
	needles: ReadonlyArray<string>,
	options: FindValuesOptions = {},
): Effect.Effect<ReadonlyArray<FoundValue>, DataError, SqliteAsyncDatabase> =>
	Effect.flatMap(SqliteAsyncDatabase, (db) =>
		scan(
			(sql, ...params) =>
				Effect.tryPromise({
					try: () => db.all<Record<string, unknown>>(sql, ...params),
					catch: (cause) => cause,
				}),
			needles,
			options,
		),
	);
