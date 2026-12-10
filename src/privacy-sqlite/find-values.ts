import { type DataError, storageError } from "@lemol/framework/core";
import {
	SqliteAsyncDatabase,
	SqliteDatabase,
} from "@lemol/framework/eventstore-sqlite";
import {
	type FindValuesOptions,
	type FoundValue,
	findInRow,
	rowKey,
	selectTables,
} from "@lemol/framework/privacy";
import { Effect } from "effect";

/**
 * Looking for a subject's values in every table of a SQLite database: on a
 * synchronous `SqliteDatabase`, and on a `SqliteAsyncDatabase`, which is how
 * D1 and libSQL reach it.
 *
 * @module privacy-sqlite/find-values
 */

const isStorageError = (cause: unknown): cause is DataError =>
	typeof cause === "object" &&
	cause !== null &&
	(cause as { readonly _tag?: unknown })._tag === "StorageError";

type Rows = ReadonlyArray<Record<string, unknown>>;

/** How a scan reads: one query, its rows. */
type Read = (
	sql: string,
	...params: ReadonlyArray<unknown>
) => Effect.Effect<Rows, unknown>;

interface ColumnRow {
	readonly table: string;
	readonly column: string | null;
	readonly pk: number | bigint | null;
}

interface Table {
	readonly name: string;
	readonly selectedBy: ReadonlyArray<string>;
	readonly columns: ReadonlyArray<string>;
	readonly key: ReadonlyArray<string>;
}

const quote = (name: string) => `"${name.replaceAll('"', '""')}"`;

/** The tables D1 keeps for itself, and refuses to show. */
const D1_TABLES = ["_cf_KV", "_cf_METADATA"];

/**
 * Every table of the main database and its columns, generated ones among
 * them (`table_xinfo`; a virtual table's hidden columns are left out, its
 * shadow tables hold its rows). SQLite's own tables and D1's are not read.
 */
const CATALOG = `SELECT m.name AS "table", p.name AS "column", p.pk AS "pk"
	FROM main.sqlite_master m
	LEFT JOIN pragma_table_xinfo(m.name, 'main') p ON p.hidden <> 1
	WHERE m.type = 'table'
		AND m.name NOT LIKE 'sqlite\\_%' ESCAPE '\\'
		AND m.name NOT IN (${D1_TABLES.map((name) => `'${name}'`).join(", ")})
		AND coalesce(m.sql, '') NOT LIKE 'CREATE VIRTUAL TABLE%'
	ORDER BY m.name, p.cid`;

/** The names a row without a key can be reached by, in the order tried. */
const ROWID = ["rowid", "_rowid_", "oid"];

/**
 * A number as SQLite writes it, so an integer past 2^53 reads exactly on a
 * driver that would hand it over as a JavaScript number; text and bytes as
 * they are.
 */
const selectOf = (column: string) =>
	`CASE WHEN typeof(${quote(column)}) IN ('integer', 'real') THEN CAST(${quote(column)} AS TEXT) ELSE ${quote(column)} END`;

const keyText = (cell: unknown): string =>
	cell instanceof Uint8Array ? new TextDecoder().decode(cell) : String(cell);

const tablesOf = (rows: ReadonlyArray<ColumnRow>): ReadonlyArray<Table> => {
	const tables = new Map<string, Array<ColumnRow>>();

	for (const row of rows) {
		const columns = tables.get(row.table) ?? [];

		if (row.column !== null) columns.push(row);

		tables.set(row.table, columns);
	}

	return [...tables].map(([name, columns]) => ({
		name,
		selectedBy: [name],
		columns: columns.map((each) => each.column as string),
		key: columns
			.filter((each) => Number(each.pk) > 0)
			.toSorted((a, b) => Number(a.pk) - Number(b.pk))
			.map((each) => each.column as string),
	}));
};

const scan = (
	read: Read,
	needles: ReadonlyArray<string>,
	options: FindValuesOptions,
): Effect.Effect<ReadonlyArray<FoundValue>, DataError> =>
	Effect.gen(function* () {
		const catalog = (yield* read(
			CATALOG,
		)) as unknown as ReadonlyArray<ColumnRow>;

		const tables = tablesOf(catalog);

		const { selected, unknown } = selectTables(
			tables,
			tables.map((each) => each.name),
			options,
		);

		if (unknown.length > 0) {
			return yield* Effect.fail(
				storageError(
					`No table named ${unknown.join(", ")} in the database: a scan of it would read as clean`,
					undefined,
				),
			);
		}

		const found: Array<FoundValue> = [];

		for (const table of selected) {
			if (table.columns.length === 0) continue;

			const keyed = table.key.length > 0;
			const rowid = ROWID.find((name) => !table.columns.includes(name));

			if (!keyed && rowid === undefined) {
				return yield* Effect.fail(
					storageError(
						`The table ${table.name} has no primary key, and columns hide each name of its rowid: no row of it can be named`,
						undefined,
					),
				);
			}

			const rows = yield* read(
				`SELECT ${keyed ? "" : `${rowid} AS "c_rowid", `}${table.columns
					.map((column, i) => `${selectOf(column)} AS "c${i}"`)
					.join(", ")} FROM main.${quote(table.name)}`,
			).pipe(
				Effect.mapError((cause) =>
					storageError(`Could not read ${table.name}`, cause),
				),
			);

			for (const row of rows) {
				const cells = table.columns.map(
					(column, i) => [column, row[`c${i}`]] as const,
				);

				const key = keyed
					? rowKey(
							table.key.map((name) => [
								name,
								keyText(cells.find(([column]) => column === name)?.[1]),
							]),
						)
					: rowKey([["rowid", String(row.c_rowid)]]);

				found.push(...findInRow(table.name, key, cells, needles));
			}
		}

		return found;
	}).pipe(
		Effect.mapError((cause) =>
			isStorageError(cause)
				? cause
				: storageError("Could not look for values in the database", cause),
		),
	);

/**
 * Where each of `needles` is still held, in every table of the main
 * database — the framework's, whatever their names, and the application's
 * read models — found through its catalog, all but SQLite's own and D1's
 * `_cf_KV` and `_cf_METADATA`. A row is named by its primary key, or by its
 * `rowid` when it has none; a table whose columns hide every name of its
 * rowid fails the scan. Every column is read, generated ones too: a number
 * as SQLite writes it, a `BLOB` as UTF-8, behind JSON escapes at any depth.
 *
 * It reads every row of every table it is pointed at, a table a query:
 * `tables` narrows it, `except` leaves some out, and a name in either that
 * is no table fails the scan. With no transaction around it, a writer may
 * move a value between two tables' reads, so an absence it reports holds
 * for a database nothing writes to meanwhile. An empty answer proves these
 * strings absent, not that no personal data is.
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
