import { expect, test } from "bun:test";
import { readFileSync, unlinkSync, writeFileSync } from "node:fs";
import * as privacy from "@lemol/framework/privacy";
import * as pg from "@lemol/framework/privacy-pg";
import * as pgRewrite from "@lemol/framework/privacy-pg/rewrite";
import * as sqlite from "@lemol/framework/privacy-sqlite";
import * as sqliteRewrite from "@lemol/framework/privacy-sqlite/rewrite";
import * as personal from "../src/core/personal";
import * as policy from "../src/core/policy";
import * as preset from "../src/core/preset";

const capabilities = (guide: string) => {
	const table = guide.split("<!-- capabilities -->")[1] ?? "";

	return table
		.split("\n")
		.filter((line) => line.startsWith("| "))
		.map((line) => line.split("|")[2] ?? "")
		.join("\n");
};

const coverageNames = () =>
	new Set([
		...Object.keys(privacy),
		...Object.keys(pgRewrite),
		...Object.keys(pg),
		...Object.keys(sqlite),
		...Object.keys(sqliteRewrite),
		...Object.keys(personal),
		...Object.keys(policy),
		...Object.keys(preset),
	]);

test("the obligation table covers public privacy capabilities", () => {
	const guide = readFileSync("docs/personal-data.md", "utf8");
	const cells = capabilities(guide);

	for (const name of coverageNames()) {
		expect(cells, name).toContain(`\`${name}\``);
	}

	expect(guide).toContain("helps implement");
	expect(guide).not.toMatch(/\b(?:compliant|validated|anonymised)\b/i);
});

test("the preset policy example supplies erasure sources", () => {
	const guide = readFileSync("docs/personal-data.md", "utf8");

	expect(guide).toContain(
		"checkPolicy(preset.policy, { sources, projections, queues, access, erasure: { sources } })",
	);
});

test("core policy and declaration exports are included in coverage", () => {
	for (const name of [
		"definePolicy",
		"checkPolicy",
		"personal",
		"notPersonal",
		"definePreset",
		"combine",
	]) {
		expect(coverageNames()).toContain(name);
	}
});

test("a prose mention does not count as a capability row", () => {
	expect(
		capabilities(
			"<!-- capabilities -->\n| obligation | `other` | work |\nMention `missing` here.\n<!-- capabilities -->",
		),
	).not.toContain("`missing`");
});

test("policy checks run before database setup and both worker entry points", () => {
	for (const name of ["access", "adopt", "forget", "kept-apart", "retention"]) {
		const source = readFileSync(`examples/pg-${name}/main.ts`, "utf8");

		expect(
			source.indexOf("Effect.runSync(checkExamplePolicy)"),
			name,
		).toBeGreaterThan(0);
		expect(
			source.indexOf("Effect.runSync(checkExamplePolicy)"),
			name,
		).toBeLessThan(source.lastIndexOf("layerExampleDatabase("));
	}

	const worker = readFileSync("examples/d1-worker/worker.ts", "utf8");

	expect(worker.match(/checkExamplePolicy\(\)/g)?.length).toBe(2);
});

test("every example with declarations has an executable policy check", () => {
	const files = new Bun.Glob("examples/**/*.ts").scanSync(".");

	for (const file of files) {
		const source = readFileSync(file, "utf8").replace(
			/\/\*[\s\S]*?\*\/|\/\/[^\n]*/g,
			"",
		);

		if (!/\b(?:personal|notPersonal)\s*\(/.test(source)) continue;

		expect(source, file).toMatch(/\bdefinePolicy\s*\(/);
		expect(source, file).toMatch(/\bcheckPolicy\s*\(/);
	}
});

test("invalid worker policy refuses HTTP and cron before database access", async () => {
	const path = `examples/d1-worker/.policy-test-${process.pid}.ts`;
	const source = readFileSync("examples/d1-worker/worker.ts", "utf8").replace(
		'name: { protection: "encrypted" }',
		'name: { protection: "kept-apart" }',
	);

	writeFileSync(path, source);

	try {
		const worker = (await import(`../${path}`)).default;
		const env = { DB: {}, MASTER_KEY: "" };

		expect(() =>
			worker.fetch(new Request("http://example.test/"), env),
		).toThrow("requires kept-apart");
		expect(() => worker.scheduled({}, env)).toThrow("requires kept-apart");
	} finally {
		unlinkSync(path);
	}
});

test("an invalid Postgres policy fails before connecting to the database", async () => {
	const path = `examples/pg-access/.policy-test-${process.pid}.ts`;
	const source = readFileSync("examples/pg-access/main.ts", "utf8").replace(
		'health: { protection: "encrypted", reads: "recorded" }',
		'health: { protection: "kept-apart", reads: "recorded" }',
	);

	writeFileSync(path, source);

	try {
		const child = Bun.spawn(["bun", path], {
			env: {
				...process.env,
				DATABASE_URL: "postgres://localhost:1/unreachable",
			},
			stdout: "pipe",
			stderr: "pipe",
		});

		const [output, errors, exitCode] = await Promise.all([
			new Response(child.stdout).text(),
			new Response(child.stderr).text(),
			child.exited,
		]);

		expect(exitCode).not.toBe(0);
		expect(output + errors).toContain("requires kept-apart");
	} finally {
		unlinkSync(path);
	}
});
