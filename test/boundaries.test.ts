import { expect, test } from "bun:test";
import { readFileSync } from "node:fs";
import { Glob } from "bun";

const forbidden = [
	"@mionso/",
	"@project83/",
	"@nzila/",
	"@lemol/nzila",
	"@lemol/org",
	"mionso",
	"nzila",
	"org-cli",
];

test("framework source and manifest have no Mionso, nzila, or org edge", () => {
	const files = [
		"package.json",
		...new Glob("src/**/*.ts").scanSync({ onlyFiles: true }),
	];

	for (const file of files) {
		const text = readFileSync(file, "utf8");

		for (const edge of forbidden) {
			expect(text, `${file} must not contain ${edge}`).not.toContain(edge);
		}
	}
});
