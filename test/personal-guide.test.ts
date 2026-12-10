import { expect, test } from "bun:test";
import { readFileSync } from "node:fs";

test("the obligation table covers the exported policy and protection functions", () => {
	const guide = readFileSync("docs/personal-data.md", "utf8");
	const table = guide.split("<!-- capabilities -->")[1] ?? "";
	const files = [
		"src/core/policy.ts",
		"src/core/personal.ts",
		"src/core/access.ts",
		"src/core/retention.ts",
		"src/privacy/access.ts",
		"src/privacy/keys.ts",
		"src/privacy/pseudonym.ts",
		"src/privacy/retention.ts",
		"src/privacy/subjects.ts",
		"src/privacy/encrypted.ts",
		"src/privacy/kept-apart.ts",
	];

	for (const file of files) {
		const source = readFileSync(file, "utf8");
		const names = [...source.matchAll(/export (?:const|function) (\w+)/g)].map(
			(match) => match[1],
		);

		for (const name of new Set(names)) {
			expect(table, `${file}: ${name}`).toContain(`\`${name}\``);
		}
	}

	expect(guide).not.toMatch(/\b(?:compliant|validated|anonymised)\b/i);
});

test("examples declaring personal fields run a policy check", () => {
	const files = [
		"examples/bank/domain.ts",
		"examples/d1-worker/worker.ts",
		"examples/pg-access/main.ts",
		"examples/pg-adopt/main.ts",
		"examples/pg-distributed/main.ts",
		"examples/pg-forget/main.ts",
		"examples/pg-kept-apart/main.ts",
		"examples/pg-retention/main.ts",
		"examples/sqlite-forget/main.ts",
	];

	for (const file of files) {
		const source = readFileSync(file, "utf8");

		expect(source, file).toContain("checkPolicy(");
		expect(source, file).toContain("definePolicy(");
	}
});
