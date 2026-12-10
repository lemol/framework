import { describe, expect, test } from "bun:test";
import {
	EscapesTooDeep,
	cellText,
	findInRow,
	findInText,
} from "@lemol/framework/privacy";

describe("findInText", () => {
	test("finds a value as it is", () => {
		expect(findInText("Ada Lovelace wrote it", ["Ada Lovelace"])).toEqual([
			"Ada Lovelace",
		]);
	});

	test("finds nothing it was not given, and is case sensitive", () => {
		expect(findInText("ada lovelace", ["Ada Lovelace", "Grace"])).toEqual([]);
	});

	test("finds a value behind JSON escapes", () => {
		const stored = JSON.stringify({ name: 'Ada "the countess" Lovelace' });

		expect(findInText(stored, ['Ada "the countess" Lovelace'])).toEqual([
			'Ada "the countess" Lovelace',
		]);
	});

	test("finds a value split across a JSON string's \\u sequences", () => {
		const stored = '{"name":"A\\u0064a Lov\\u0065lace"}';

		expect(findInText(stored, ["Ada Lovelace"])).toEqual(["Ada Lovelace"]);
	});

	test("finds a value outside the BMP written as a surrogate pair", () => {
		const stored = '{"name":"Ada \\ud83d\\ude00"}';

		expect(findInText(stored, ["Ada \u{1f600}"])).toEqual(["Ada \u{1f600}"]);
	});

	test("finds a value in a JSON string that holds JSON", () => {
		const inner = JSON.stringify({ name: 'Ada "A" Lovelace' });
		const stored = JSON.stringify({ error: `failed on ${inner}` });

		expect(findInText(stored, ['Ada "A" Lovelace'])).toEqual([
			'Ada "A" Lovelace',
		]);
	});

	test("finds a value however deep the JSON in JSON strings goes", () => {
		// Past the eight levels the scan once stopped at. A, then a backslash and
		// u0064, then "a Lovelace": "Ada Lovelace" once
		// the escape is read.
		let stored = `A${"\\"}u0064a Lovelace`;

		for (let depth = 0; depth < 12; depth++) {
			stored = JSON.stringify({ wrapped: stored });
		}

		expect(stored.length).toBeGreaterThan(4000);
		expect(findInText(stored, ["Ada Lovelace"])).toEqual(["Ada Lovelace"]);
	});

	test("finds a value at the end of a chain of escaped backslashes", () => {
		// A backslash written as an escape, then "u005c" ten times: each round
		// of decoding makes the next backslash, until "u0041" reads as A.
		const backslash = "\\";
		const stored = `${backslash}u005c${"u005c".repeat(10)}u0041da Lovelace`;

		expect(findInText(stored, ["Ada Lovelace"])).toEqual(["Ada Lovelace"]);
	});

	test("refuses a chain of escapes deeper than any JSON could nest, at once", () => {
		const backslash = "\\";
		const stored = `${backslash}u005c${"u005c".repeat(150_000)}u0041da Lovelace`;
		const started = performance.now();

		expect(() => findInText(stored, ["Ada Lovelace"])).toThrow(EscapesTooDeep);
		expect(performance.now() - started).toBeLessThan(2000);
	});

	test("a cell too deep to read is named by where it is", () => {
		const backslash = "\\";
		const stored = `${backslash}u005c${"u005c".repeat(100)}u0041da Lovelace`;

		expect(() =>
			findInRow("notes", { id: "n-1" }, [["note", stored]], ["Ada Lovelace"]),
		).toThrow('notes.note at {"id":"n-1"}');
	});

	test("a value given twice is named once", () => {
		expect(
			findInText("Ada Lovelace", ["Ada Lovelace", "Ada Lovelace"]),
		).toEqual(["Ada Lovelace"]);
	});

	test("names each value found once, in the order given", () => {
		expect(
			findInText("ada@example.org, Ada Lovelace, ada@example.org", [
				"Ada Lovelace",
				"ada@example.org",
				"Grace",
			]),
		).toEqual(["Ada Lovelace", "ada@example.org"]);
	});
});

describe("cellText", () => {
	test("reads strings and numbers as text", () => {
		expect(cellText("x")).toBe("x");
		expect(cellText(12)).toBe("12");
		expect(cellText(12n)).toBe("12");
	});

	test("reads bytes as UTF-8, however the driver hands them over", () => {
		const bytes = new TextEncoder().encode("Ada Lovelace");

		expect(cellText(bytes)).toBe("Ada Lovelace");
		expect(cellText(bytes.buffer)).toBe("Ada Lovelace");
		expect(cellText([...bytes])).toBe("Ada Lovelace");
		expect(cellText(Buffer.from(bytes))).toBe("Ada Lovelace");
	});

	test("keeps a byte-order mark at the start of bytes", () => {
		const bom = String.fromCharCode(0xfeff);
		const bytes = new TextEncoder().encode(`${bom}Ada Lovelace`);

		expect(cellText(bytes)).toBe(`${bom}Ada Lovelace`);
		expect(findInText(cellText(bytes) ?? "", [`${bom}Ada Lovelace`])).toEqual([
			`${bom}Ada Lovelace`,
		]);
	});

	test("reads nothing in null", () => {
		expect(cellText(null)).toBeUndefined();
		expect(cellText(undefined)).toBeUndefined();
	});

	test("reads an object a driver decoded as JSON", () => {
		expect(cellText({ name: "Ada" })).toBe('{"name":"Ada"}');
	});
});
