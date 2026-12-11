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

		// A preset's policy is checked by layerPrivacy where each place is built.
		if (/\blayerPrivacy\s*\(/.test(source)) continue;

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

/** The rows of a page's settings table, as its cells. */
const settingRows = (page: string) =>
	(page.split("<!-- settings -->")[1] ?? "")
		.split("\n")
		.filter((line) => line.startsWith("| `"))
		.map((line) => line.split("|").map((cell) => cell.trim()));

const presetPages = [
	["docs/presets/gdpr.md", privacy.gdpr(), ["scrub", "retention"]],
	[
		"docs/presets/hipaa.md",
		privacy.hipaa({ keepAtLeast: "6 years" }),
		["keepAtLeast", "emergencyPurposes"],
	],
	["docs/presets/pci-dss.md", privacy.pciDss(), ["cardCategories"]],
] as const;

test.each(presetPages)(
	"%s lists every setting its preset turns on, with its clause and options",
	(path, preset, options) => {
		const page = readFileSync(path, "utf8");
		const rows = settingRows(page);

		for (const entry of preset.settings) {
			const category = entry.category ?? "all";

			const row = rows.find(
				(cells) => cells[1] === `\`${entry.setting}\`` && cells[2] === category,
			);

			expect(row, `${entry.setting} for ${category}`).toBeDefined();
			expect(row?.[3], `${entry.setting} value`).toBe(
				`\`${JSON.stringify(entry.value)}\``,
			);

			if (entry.clause !== undefined) {
				expect(row?.[4], `${entry.setting} clause`).toBe(entry.clause);
			}
		}

		expect(rows.length).toBe(preset.settings.length);

		for (const option of options) {
			expect(page, option).toContain(`\`${option}\``);
		}

		expect(page).toContain("## What no setting provides");
		expect(page).not.toMatch(/\bcompliant\b|\bcompliance\b|\bcertif/i);
	},
);

test("the guide links each preset page and says what a preset of one's own cannot do", () => {
	const guide = readFileSync("docs/personal-data.md", "utf8");

	for (const [path] of presetPages) {
		expect(guide).toContain(`(${path.replace("docs/", "")})`);
	}

	expect(guide).toContain("examples/pg-own-preset");
	expect(guide).toContain("is a change to the framework, not a preset");
});
