import { describe, expect, test } from "bun:test";
import { cellText, findInText } from "@lemol/framework/privacy";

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

	test("reads nothing in null", () => {
		expect(cellText(null)).toBeUndefined();
		expect(cellText(undefined)).toBeUndefined();
	});

	test("reads an object a driver decoded as JSON", () => {
		expect(cellText({ name: "Ada" })).toBe('{"name":"Ada"}');
	});
});
