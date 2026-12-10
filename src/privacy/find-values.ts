/**
 * Looking for a subject's values in what a store holds: the part of the scan
 * that knows no store. Each store reads its tables and hands every cell to
 * `findInText`; `findPgValues` and `findSqliteValues` are the scans.
 *
 * A scan proves that the strings it was given are absent, not that no
 * personal data is: a value nobody named, or one stored in another form
 * (hashed, base64, split across rows), is not looked for.
 *
 * @module privacy/find-values
 */

/** One value found: the table, the column, and the row's key. */
export interface FoundValue {
	readonly value: string;
	readonly table: string;
	readonly column: string;
	/** The row's primary key, column by column, as text. */
	readonly key: Readonly<Record<string, string>>;
}

export interface FindValuesOptions {
	/** Only these tables. Every table of the database by default. */
	readonly tables?: ReadonlyArray<string> | undefined;
	/** Leave these tables out. */
	readonly except?: ReadonlyArray<string> | undefined;
}

/** How many layers of JSON-in-a-JSON-string are decoded. */
const MAX_DEPTH = 8;

const escape = /\\(?:u([0-9a-fA-F]{4})|(["\\/bfnrt]))/g;

const simple: Readonly<Record<string, string>> = {
	'"': '"',
	"\\": "\\",
	"/": "/",
	b: "\b",
	f: "\f",
	n: "\n",
	r: "\r",
	t: "\t",
};

/**
 * Decodes a JSON string's escapes wherever they are. A `\u` pair of
 * surrogates becomes the one character it encodes, since JavaScript strings
 * are UTF-16 too.
 */
const unescapeJson = (text: string): string =>
	text.replace(
		escape,
		(_, hex: string | undefined, char: string | undefined) =>
			hex === undefined
				? (simple[char ?? ""] ?? "")
				: String.fromCharCode(Number.parseInt(hex, 16)),
	);

/**
 * The needles `text` holds, each once and in the order given: as written,
 * or behind a JSON string's escapes, at any depth of JSON held in a JSON
 * string. A match is a substring, case and all.
 */
export const findInText = (
	text: string,
	needles: ReadonlyArray<string>,
): ReadonlyArray<string> => {
	const forms = [text];
	let current = text;

	for (let depth = 0; depth < MAX_DEPTH && current.includes("\\"); depth++) {
		const next = unescapeJson(current);

		if (next === current) break;

		forms.push(next);
		current = next;
	}

	return needles.filter(
		(needle, i) =>
			needle !== "" &&
			needles.indexOf(needle) === i &&
			forms.some((form) => form.includes(needle)),
	);
};

const decoder = new TextDecoder("utf-8", { fatal: false });

/**
 * A cell as text, however its driver hands it over: bytes read as UTF-8, so
 * a value written in bytes in the clear is found and ciphertext is not; an
 * object a driver decoded from JSON written back as JSON.
 */
export const cellText = (cell: unknown): string | undefined => {
	if (cell === null || cell === undefined) return undefined;

	if (typeof cell === "string") return cell;

	if (
		typeof cell === "number" ||
		typeof cell === "bigint" ||
		typeof cell === "boolean"
	) {
		return String(cell);
	}

	if (cell instanceof Uint8Array) return decoder.decode(cell);

	if (cell instanceof ArrayBuffer) return decoder.decode(new Uint8Array(cell));

	if (ArrayBuffer.isView(cell)) {
		return decoder.decode(
			new Uint8Array(cell.buffer, cell.byteOffset, cell.byteLength),
		);
	}

	if (
		Array.isArray(cell) &&
		cell.length > 0 &&
		cell.every((byte) => Number.isInteger(byte) && byte >= 0 && byte < 256)
	) {
		return decoder.decode(Uint8Array.from(cell as ReadonlyArray<number>));
	}

	if (cell instanceof Date) return cell.toISOString();

	try {
		return JSON.stringify(cell, (_, value: unknown) =>
			typeof value === "bigint" ? value.toString() : value,
		);
	} catch {
		return String(cell);
	}
};

/** Whether a table is scanned, given the options. */
export const scansTable = (
	table: string,
	options: FindValuesOptions = {},
): boolean =>
	(options.tables === undefined || options.tables.includes(table)) &&
	(options.except === undefined || !options.except.includes(table));

/**
 * Everything one row holds of the needles: a `FoundValue` per value and
 * column. `key` is the row's key; `columns` the cells, by column.
 */
export const findInRow = (
	table: string,
	key: Readonly<Record<string, string>>,
	columns: ReadonlyArray<readonly [column: string, cell: unknown]>,
	needles: ReadonlyArray<string>,
): ReadonlyArray<FoundValue> =>
	columns.flatMap(([column, cell]) => {
		const text = cellText(cell);

		if (text === undefined) return [];

		return findInText(text, needles).map((value) => ({
			value,
			table,
			column,
			key,
		}));
	});
