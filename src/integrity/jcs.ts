import { Predicate, type Schema } from "effect";

const compareUtf16 = (a: string, b: string): number =>
	a < b ? -1 : a > b ? 1 : 0;

/**
 * Serializes a JSON value in RFC 8785 (JSON Canonicalization Scheme / JCS)
 * form: no insignificant whitespace, object keys sorted by UTF-16 code unit
 * order, ES2015+ string escaping and IEEE 754 number formatting (`-0` -> `0`).
 *
 * Computed in the application so Postgres `jsonb` normalization and SQLite
 * `TEXT` storage produce byte-identical UTF-8 before hashing.
 */
export function canonicalizeJson(value: Schema.Json): string {
	if (value === null) return "null";

	if (Predicate.isBoolean(value)) return value ? "true" : "false";

	if (Predicate.isNumber(value)) {
		if (!Number.isFinite(value)) {
			throw new RangeError(
				`Cannot canonicalize non-finite JSON number: ${value}`,
			);
		}

		// ES2015+ Number.prototype.toString() / JSON.stringify matches RFC 8785 §3.2.2.3,
		// and JSON.stringify(-0) produces "0".
		return Object.is(value, -0) ? "0" : JSON.stringify(value);
	}

	if (Predicate.isString(value)) return JSON.stringify(value);

	if (Array.isArray(value)) {
		const parts: Array<string> = [];

		for (let i = 0; i < value.length; i++) {
			parts.push(canonicalizeJson(value[i] as Schema.Json));
		}

		return `[${parts.join(",")}]`;
	}

	if (Predicate.isObject(value)) {
		const record = value as Readonly<Record<string, Schema.Json | undefined>>;
		const keys = Object.keys(record).toSorted(compareUtf16);
		const parts: Array<string> = [];

		for (const key of keys) {
			const entry = record[key];

			if (entry === undefined) continue;

			parts.push(`${JSON.stringify(key)}:${canonicalizeJson(entry)}`);
		}

		return `{${parts.join(",")}}`;
	}

	throw new TypeError(`Unsupported JSON value for JCS: ${typeof value}`);
}

/** UTF-8 bytes of the RFC 8785 canonical JSON serialization. */
export const canonicalJsonBytes = (value: Schema.Json): Uint8Array =>
	new TextEncoder().encode(canonicalizeJson(value));

/**
 * Exact normalized decimal form of a valid JSON number literal (e.g.
 * `"1.0"` -> `"1e0"`, `"1e+21"` -> `"1e21"`, `"-0.0"` -> `"0"`). Two JSON
 * number tokens represent the same mathematical real number iff their
 * normalized decimal forms are identical.
 */
const normalizedDecimal = (token: string): string => {
	let s = token;
	let negative = false;

	if (s.startsWith("-")) {
		negative = true;
		s = s.slice(1);
	}

	const eIndex = s.search(/[eE]/);
	const mantissa = eIndex === -1 ? s : s.slice(0, eIndex);
	const expStr = eIndex === -1 ? "0" : s.slice(eIndex + 1).replace(/^\+/, "");
	let exp = BigInt(expStr);

	const dotIndex = mantissa.indexOf(".");
	const intPart = dotIndex === -1 ? mantissa : mantissa.slice(0, dotIndex);
	const fracPart = dotIndex === -1 ? "" : mantissa.slice(dotIndex + 1);

	exp -= BigInt(fracPart.length);

	const digits = `${intPart}${fracPart}`.replace(/^0+/, "");

	if (digits.length === 0) return "0";

	const trimmed = digits.replace(/0+$/, "");

	exp += BigInt(digits.length - trimmed.length);

	return `${negative ? "-" : ""}${trimmed}e${exp.toString()}`;
};

const isJsonWhitespace = (code: number): boolean =>
	code === 0x20 || code === 0x09 || code === 0x0a || code === 0x0d;

const isNumberChar = (code: number): boolean =>
	(code >= 0x30 && code <= 0x39) ||
	code === 0x2d ||
	code === 0x2b ||
	code === 0x2e ||
	code === 0x65 ||
	code === 0x45;

/**
 * Parses a stored JSON text strictly for canonical hashing: rejects invalid
 * JSON, duplicate object keys, non-finite numbers (`1e400`), and numbers whose
 * exact decimal value cannot be represented losslessly by IEEE 754 `number`
 * (`1.00000000000000000001`, `9007199254740993`, `1e-400`).
 */
export function parseCanonicalJson(raw: string): Schema.Json {
	const parsed = JSON.parse(raw) as Schema.Json;
	let index = 0;

	const skipWs = () => {
		while (index < raw.length && isJsonWhitespace(raw.charCodeAt(index))) {
			index++;
		}
	};

	const readString = (): string => {
		const start = index;

		index++; // opening '"'

		while (index < raw.length) {
			const code = raw.charCodeAt(index);

			if (code === 0x5c) {
				index += 2;
				continue;
			}

			index++;

			if (code === 0x22) return raw.slice(start, index);
		}

		return raw.slice(start, index);
	};

	const walk = () => {
		skipWs();

		const code = raw.charCodeAt(index);

		if (code === 0x7b) {
			index++; // '{'
			skipWs();

			if (raw.charCodeAt(index) === 0x7d) {
				index++;

				return;
			}

			const keys = new Set<string>();

			while (index < raw.length) {
				skipWs();

				const key = JSON.parse(readString()) as string;

				if (keys.has(key)) {
					throw new SyntaxError(`Duplicate JSON object key: ${key}`);
				}

				keys.add(key);
				skipWs();
				index++; // ':'
				walk();
				skipWs();

				if (raw.charCodeAt(index) === 0x7d) {
					index++;

					return;
				}

				index++; // ','
			}

			return;
		}

		if (code === 0x5b) {
			index++; // '['
			skipWs();

			if (raw.charCodeAt(index) === 0x5d) {
				index++;

				return;
			}

			while (index < raw.length) {
				walk();
				skipWs();

				if (raw.charCodeAt(index) === 0x5d) {
					index++;

					return;
				}

				index++; // ','
			}

			return;
		}

		if (code === 0x22) {
			readString();

			return;
		}

		if (code === 0x74 || code === 0x6e) {
			index += 4; // true | null

			return;
		}

		if (code === 0x66) {
			index += 5; // false

			return;
		}

		const start = index;

		while (index < raw.length && isNumberChar(raw.charCodeAt(index))) {
			index++;
		}

		const token = raw.slice(start, index);
		const num = Number(token);

		if (!Number.isFinite(num)) {
			throw new RangeError(`Non-finite JSON number: ${token}`);
		}

		const canonicalNum = Object.is(num, -0) ? "0" : JSON.stringify(num);

		if (normalizedDecimal(token) !== normalizedDecimal(canonicalNum)) {
			throw new RangeError(`Lossy JSON number: ${token}`);
		}
	};

	walk();

	return parsed;
}
