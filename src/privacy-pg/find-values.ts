import { randomUUID } from "node:crypto";
import { type DataError, storageError } from "@lemol/framework/core";
import {
	type FindValuesOptions,
	type FoundValue,
	type ScannableTable,
	findInRow,
	rowKey,
	selectTables,
} from "@lemol/framework/privacy";
import { Effect, Option } from "effect";
import { SqlClient } from "effect/sql/SqlClient";

/**
 * Looking for a subject's values in every table of the Postgres schema the
 * client is on.
 *
 * @module privacy-pg/find-values
 */

/** How many rows one fetch from a table's cursor takes. */
const PAGE = 1000;

/**
 * A cursor's name, new for each table: a driver that prepares statements
 * keeps one `FETCH` per text, with the columns of the first table it read.
 */
const cursorName = () =>
	`framework_find_values_${randomUUID().replaceAll("-", "")}`;

interface CatalogRow {
	readonly schema: string;
	readonly table: string;
	/** `r` a table, `m` a materialized view, `p` a partitioned table. */
	readonly kind: string;
	readonly column: string | null;
	readonly bytes: boolean | null;
	readonly keyOrder: number | string | null;
	/** The tables it is a partition or child of, as a JSON array. */
	readonly ancestors: string;
}

interface Column {
	readonly name: string;
	readonly bytes: boolean;
}

interface Table extends ScannableTable {
	readonly schema: string;
	readonly columns: ReadonlyArray<Column>;
	readonly key: ReadonlyArray<string>;
}

/**
 * Every relation of the schema that holds rows, or that a selector may name.
 * A column's type is followed through its domains, so a domain over `bytea`
 * is read as bytes. A key is the primary key's own columns, not those it
 * `INCLUDE`s.
 */
const CATALOG = `
	WITH RECURSIVE bases (type, base) AS (
		SELECT oid, oid FROM pg_type WHERE typtype <> 'd'
		UNION ALL
		SELECT t.oid, b.base FROM pg_type t JOIN bases b ON t.typbasetype = b.type
		WHERE t.typtype = 'd'
	), ancestry (relation, ancestor) AS (
		SELECT inhrelid, inhparent FROM pg_inherits
		UNION
		SELECT a.relation, i.inhparent
		FROM ancestry a JOIN pg_inherits i ON i.inhrelid = a.ancestor
	)
	SELECT n.nspname::text AS "schema", c.relname::text AS "table",
		c.relkind::text AS "kind", a.attname::text AS "column",
		(b.base = 'bytea'::regtype) AS "bytes",
		-- indkey counts from 0; the first indnkeyatts are the key, the rest
		-- what it INCLUDEs.
		CASE WHEN array_position(i.indkey::int2[], a.attnum) < i.indnkeyatts
			THEN array_position(i.indkey::int2[], a.attnum) END AS "keyOrder",
		array_to_json(ARRAY(
			SELECT p.relname::text FROM ancestry x
			JOIN pg_class p ON p.oid = x.ancestor
			WHERE x.relation = c.oid
		))::text AS "ancestors"
	FROM pg_class c
	JOIN pg_namespace n ON n.oid = c.relnamespace
	LEFT JOIN pg_attribute a ON c.relkind IN ('r', 'm')
		AND a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped
	LEFT JOIN bases b ON b.type = a.atttypid
	LEFT JOIN pg_index i ON i.indrelid = c.oid AND i.indisprimary
	WHERE n.nspname = current_schema() AND c.relkind IN ('r', 'm', 'p')
	ORDER BY c.relname, a.attnum
`;

const tablesOf = (rows: ReadonlyArray<CatalogRow>) => {
	const known = new Set<string>();
	const tables = new Map<string, Array<CatalogRow>>();

	for (const row of rows) {
		known.add(row.table);

		if (row.kind === "p" || row.column === null) continue;

		const columns = tables.get(row.table) ?? [];

		columns.push(row);
		tables.set(row.table, columns);
	}

	const scannable = [...tables].map(([name, columns]): Table => {
		const first = columns[0] as CatalogRow;

		return {
			name,
			schema: first.schema,
			selectedBy: [name, ...(JSON.parse(first.ancestors) as Array<string>)],
			columns: columns.map((each) => ({
				name: each.column as string,
				bytes: each.bytes === true,
			})),
			key: columns
				.filter((each) => each.keyOrder !== null)
				.toSorted((a, b) => Number(a.keyOrder) - Number(b.keyOrder))
				.map((each) => each.column as string),
		};
	});

	return { known: [...known], scannable };
};

/** One identifier, quoted: a dot in it is part of the name. */
const quote = (name: string) => `"${name.replaceAll('"', '""')}"`;

/**
 * Bytes as hex, so every driver hands them over the same way, to be read as
 * UTF-8; anything else as text.
 */
const selectOf = (column: Column) =>
	column.bytes
		? `encode(${quote(column.name)}::bytea, 'hex')`
		: `${quote(column.name)}::text`;

const fromHex = (text: unknown): unknown =>
	typeof text === "string" ? Buffer.from(text, "hex") : text;

const keyText = (cell: unknown): string =>
	cell instanceof Uint8Array
		? Buffer.from(cell).toString("utf8")
		: String(cell);

const scanTable = (
	sql: SqlClient,
	table: Table,
	needles: ReadonlyArray<string>,
) =>
	Effect.gen(function* () {
		const keyed = table.key.length > 0;
		const cursor = cursorName();

		// `ONLY`: a child's rows are read in the child, not again in its parent.
		yield* sql.unsafe(
			`DECLARE ${cursor} NO SCROLL CURSOR FOR SELECT ctid::text AS "c_ctid", ${table.columns
				.map((column, i) => `${selectOf(column)} AS "c${i}"`)
				.join(", ")} FROM ONLY ${quote(table.schema)}.${quote(table.name)}`,
		);

		const found: Array<FoundValue> = [];

		for (;;) {
			const rows = yield* sql.unsafe<Record<string, unknown>>(
				`FETCH FORWARD ${PAGE} FROM ${cursor}`,
			);

			for (const row of rows) {
				const cells = table.columns.map((column, i) => {
					const cell = row[`c${i}`];

					return [column.name, column.bytes ? fromHex(cell) : cell] as const;
				});

				const key = keyed
					? rowKey(
							table.key.map((name) => [
								name,
								keyText(cells.find(([column]) => column === name)?.[1]),
							]),
						)
					: rowKey([["ctid", String(row.c_ctid)]]);

				found.push(...findInRow(table.name, key, cells, needles));
			}

			if (rows.length < PAGE) break;
		}

		yield* sql.unsafe(`CLOSE ${cursor}`);

		return found;
	});

/**
 * Where each of `needles` is still held, in every table of the schema the
 * client is on — the framework's, whatever their names, and the
 * application's read models, materialized views among them — found through
 * the catalog. A partition or an inheriting table is read as itself, once,
 * and `tables` naming its parent selects it. A row is named by its primary
 * key, or by its `ctid` when it has none. Every column is read: as text, and
 * `bytea` (or a domain over it) as UTF-8, behind JSON escapes at any depth.
 *
 * It reads every row of every table it is pointed at, through a cursor, in
 * one read-only `REPEATABLE READ` transaction: every table is read as of one
 * moment, so a value a writer moves from one table to another mid-scan is
 * seen once, not missed. Inside a transaction of the caller's, it reads in
 * that one instead, as that one sees. `tables` narrows it, `except` leaves
 * some out; a name in either that is no table of the schema fails the scan.
 * An empty answer proves these strings were absent at that moment, not that
 * no personal data is.
 */
export const findPgValues = (
	needles: ReadonlyArray<string>,
	options: FindValuesOptions = {},
): Effect.Effect<ReadonlyArray<FoundValue>, DataError, SqlClient> =>
	Effect.gen(function* () {
		const sql = (yield* SqlClient).withoutTransforms();
		const outer = yield* Effect.serviceOption(sql.transactionService);

		const scan = Effect.gen(function* () {
			if (Option.isNone(outer)) {
				yield* sql.unsafe(
					"SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY",
				);
			}

			const catalog = yield* sql.unsafe<CatalogRow>(CATALOG);
			const { known, scannable } = tablesOf(catalog);
			const { selected, unknown } = selectTables(scannable, known, options);

			if (unknown.length > 0) {
				return yield* Effect.fail(
					storageError(
						`No table named ${unknown.join(", ")} in the schema: a scan of it would read as clean`,
						undefined,
					),
				);
			}

			const found: Array<FoundValue> = [];

			for (const table of selected) {
				found.push(...(yield* scanTable(sql, table, needles)));
			}

			return found;
		});

		return yield* sql.withTransaction(scan);
	}).pipe(
		Effect.mapError((cause) =>
			cause._tag === "StorageError"
				? cause
				: storageError("Could not look for values in the database", cause),
		),
	);
