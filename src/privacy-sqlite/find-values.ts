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
import { bytesOfHex } from "#crypto";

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

interface CatalogRow {
	readonly table: string;
	/** `table`, `shadow` (a virtual table's storage), or `virtual`. */
	readonly type: string;
	/** 1 for a table `WITHOUT ROWID`. */
	readonly wr: number | bigint;
	readonly column: string | null;
	readonly pk: number | bigint | null;
}

interface Table {
	readonly name: string;
	readonly selectedBy: ReadonlyArray<string>;
	readonly columns: ReadonlyArray<string>;
	readonly key: ReadonlyArray<string>;
	/**
	 * The name its rowid is read by, the first of `rowid`, `_rowid_` and `oid`
	 * no column hides; none for a table without one.
	 */
	readonly rowid: string | undefined;
}

const quote = (name: string) => `"${name.replaceAll('"', '""')}"`;

const literal = (text: string) => `'${text.replaceAll("'", "''")}'`;

/**
 * Every table of the main database and its columns, generated ones among
 * them (`table_xinfo`, hidden columns of a virtual table left out), with
 * the virtual tables, whose rows are in their shadow tables. SQLite's own
 * tables and those the platform reserves are not read.
 */
const catalog = (reserved: ReadonlyArray<string>) =>
	`SELECT l.name AS "table", l.type AS "type", l.wr AS "wr",
		p.name AS "column", p.pk AS "pk"
	FROM pragma_table_list l
	LEFT JOIN pragma_table_xinfo(l.name, 'main') p
		ON l.type IN ('table', 'shadow') AND p.hidden <> 1
	WHERE l.schema = 'main' AND l.type IN ('table', 'shadow', 'virtual')
		AND l.name NOT LIKE 'sqlite\\_%' ESCAPE '\\'${
			reserved.length === 0
				? ""
				: ` AND l.name NOT IN (${reserved.map(literal).join(", ")})`
		}
	ORDER BY l.name, p.cid`;

/** The names a rowid can be reached by, in the order tried. */
const ROWID = ["rowid", "_rowid_", "oid"];

/**
 * A cell as its type, and its value as SQLite writes it: a number as text,
 * so an integer past 2^53 reads exactly; text and bytes in hex, so no driver
 * stops at a NUL or decodes a byte-order mark away.
 */
const selectOf = (column: string, i: number) => {
	const q = quote(column);

	return `typeof(${q}) AS "t${i}", CASE typeof(${q}) WHEN 'integer' THEN CAST(${q} AS TEXT) WHEN 'real' THEN CAST(${q} AS TEXT) WHEN 'null' THEN NULL ELSE hex(${q}) END AS "c${i}"`;
};

// `ignoreBOM`: a byte-order mark the bytes begin with is part of the value.
const utf8 = new TextDecoder("utf-8", { fatal: false, ignoreBOM: true });

/** What a scan reads of one cell: its type, and its value as text or bytes. */
const cellOf = (type: unknown, value: unknown): unknown =>
	(type === "text" || type === "blob") && typeof value === "string"
		? bytesOfHex(value)
		: value;

/** A key cell as text: bytes as a blob literal; `undefined` for NULL. */
const keyTextOf = (type: unknown, value: unknown): string | undefined => {
	if (value === null || value === undefined) return undefined;

	if (type === "blob") return `x'${String(value).toUpperCase()}'`;

	if (type === "text") return utf8.decode(bytesOfHex(String(value)));

	return String(value);
};

const tablesOf = (rows: ReadonlyArray<CatalogRow>) => {
	const virtual: Array<string> = [];
	const tables = new Map<string, Array<CatalogRow>>();

	for (const row of rows) {
		if (row.type === "virtual") {
			if (!virtual.includes(row.table)) virtual.push(row.table);

			continue;
		}

		const columns = tables.get(row.table) ?? [];

		if (row.column !== null) columns.push(row);

		tables.set(row.table, columns);
	}

	const kinds = new Map(rows.map((row) => [row.table, row]));

	const scannable = [...tables].map(([name, columns]): Table => {
		const names = columns.map((each) => each.column as string);
		const lower = names.map((each) => each.toLowerCase());
		const info = kinds.get(name) as CatalogRow;

		return {
			name,
			// A virtual table's name selects the shadow tables its rows are in.
			selectedBy: [
				name,
				...(info.type === "shadow"
					? virtual.filter((each) => name.startsWith(`${each}_`))
					: []),
			],
			columns: names,
			key: columns
				.filter((each) => Number(each.pk) > 0)
				.toSorted((a, b) => Number(a.pk) - Number(b.pk))
				.map((each) => each.column as string),
			rowid:
				Number(info.wr) === 1
					? undefined
					: ROWID.find((alias) => !lower.includes(alias)),
		};
	});

	return { known: [...tables.keys(), ...virtual], scannable };
};

const unnamed = (table: string) =>
	storageError(
		`A row of ${table} has no primary key, and columns hide each name of its rowid: it cannot be named`,
		undefined,
	);

const scan = (
	read: Read,
	reserved: ReadonlyArray<string>,
	needles: ReadonlyArray<string>,
	options: FindValuesOptions,
): Effect.Effect<ReadonlyArray<FoundValue>, DataError> =>
	Effect.gen(function* () {
		const rows = (yield* read(
			catalog(reserved),
		)) as unknown as ReadonlyArray<CatalogRow>;

		const { known, scannable } = tablesOf(rows);
		const { selected, unknown } = selectTables(scannable, known, options);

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

			if (!keyed && table.rowid === undefined) {
				return yield* Effect.fail(unnamed(table.name));
			}

			const cells = yield* read(
				`SELECT ${table.rowid === undefined ? "" : `CAST(${table.rowid} AS TEXT) AS "c_rowid", `}${table.columns
					.map(selectOf)
					.join(", ")} FROM main.${quote(table.name)}`,
			).pipe(
				Effect.mapError((cause) =>
					storageError(`Could not read ${table.name}`, cause),
				),
			);

			yield* Effect.try({
				try: () => {
					for (const row of cells) {
						const keyCells = table.key.map((name) => {
							const i = table.columns.indexOf(name);

							return [name, keyTextOf(row[`t${i}`], row[`c${i}`])] as const;
						});

						// A key with a NULL in it names no row for sure: SQLite lets a
						// rowid table's primary key hold several.
						const byKey =
							keyed && keyCells.every(([, text]) => text !== undefined);

						if (!byKey && table.rowid === undefined) throw unnamed(table.name);

						const key = byKey
							? rowKey(keyCells as ReadonlyArray<readonly [string, string]>)
							: rowKey([[table.rowid as string, String(row.c_rowid)]]);

						findInRow(
							table.name,
							key,
							table.columns.map(
								(column, i) =>
									[column, cellOf(row[`t${i}`], row[`c${i}`])] as const,
							),
							needles,
							found,
						);
					}
				},
				catch: (cause) =>
					isStorageError(cause)
						? cause
						: storageError(
								cause instanceof Error ? cause.message : String(cause),
								cause,
							),
			});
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
 * read models — found through its catalog, all but SQLite's own and those
 * the database reserves (D1's `_cf_KV` and `_cf_METADATA`, on D1 only). A
 * virtual table's rows are read in its shadow tables, and its name selects
 * them; a virtual table with none, which keeps its rows elsewhere, is not
 * read. A row is named by its primary key, or by its rowid, under the name
 * it was read by, when it has none or a NULL in it; a row neither names
 * fails the scan. Every column is read, generated ones too: a number as
 * SQLite writes it, text and `BLOB` as UTF-8 from their bytes, behind JSON
 * escapes at any depth; a binary key is named as a blob literal, `x'80'`.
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
			[],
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
			db.reservedTables ?? [],
			needles,
			options,
		),
	);
