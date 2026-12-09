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
