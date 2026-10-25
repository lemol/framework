import { expect, test } from "bun:test";
import { readFileSync } from "node:fs";
import { Glob } from "bun";

/** Any `@lemol/*` name but this package's own is an edge to another repository. */
const otherLemolPackage = /@lemol\/(?!framework\b)/;

const forbidden = ["org-cli"];

test("framework source and manifest have no edge to another lemol package", () => {
	const files = [
		"package.json",
		...new Glob("src/**/*.ts").scanSync({ onlyFiles: true }),
	];

	for (const file of files) {
		const text = readFileSync(file, "utf8");

		expect(text, `${file} must not name another @lemol package`).not.toMatch(
			otherLemolPackage,
		);

		for (const edge of forbidden) {
			expect(text, `${file} must not contain ${edge}`).not.toContain(edge);
		}
	}
});
