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

test("only its own module needs the Effect Postgres driver", () => {
	for (const file of new Glob("src/**/*.ts").scanSync({ onlyFiles: true })) {
		if (file === "src/eventstore-pg/effect-pg.ts") continue;

		expect(
			readFileSync(file, "utf8"),
			`${file} must depend on effect's SqlClient, not on a driver`,
		).not.toContain("@effect/sql-pg");
	}
});

test("a module for one store does not reach into the other's", () => {
	for (const file of new Glob("src/**/*.ts").scanSync({ onlyFiles: true })) {
		const text = readFileSync(file, "utf8");
		const module = file.split("/")[1] ?? "";

		if (module === "core") {
			expect(text, `${file}: core knows no store`).not.toMatch(
				/@lemol\/framework\/(?!core\b)/,
			);
		}

		// D1 and Durable Objects are SQLite, reached another way: they build on
		// the SQLite modules.
		if (
			module.endsWith("-sqlite") ||
			module.endsWith("-d1") ||
			module.endsWith("-do")
		) {
			expect(text, `${file} must not import a Postgres module`).not.toMatch(
				/@lemol\/framework\/[a-z-]+-pg\b/,
			);
		}

		if (module.endsWith("-pg")) {
			expect(text, `${file} must not import a SQLite module`).not.toMatch(
				/@lemol\/framework\/[a-z-]+-(sqlite|d1|do)\b/,
			);
		}
	}
});

// Personal data declarations need their schemas and nothing that stores them.
test("privacy imports nothing but core", () => {
	const files = [
		...new Glob("src/privacy/**/*.ts").scanSync({ onlyFiles: true }),
	];

	for (const file of files) {
		const text = readFileSync(file, "utf8");

		for (const [, specifier = ""] of text.matchAll(/from "([^"]+)"/g)) {
			expect(
				specifier === "@lemol/framework/core" ||
					specifier === "effect" ||
					specifier.startsWith("./"),
				`${file}: privacy imports nothing but core, not ${specifier}`,
			).toBe(true);
		}
	}
});

// Privacy for one store never reaches into the other's: D1 builds on SQLite.
test("privacy for one store does not reach into the other's", () => {
	for (const file of new Glob("src/privacy-pg/**/*.ts").scanSync({
		onlyFiles: true,
	})) {
		expect(
			readFileSync(file, "utf8"),
			`${file} must not import a SQLite module`,
		).not.toMatch(/@lemol\/framework\/[a-z-]+-sqlite\b/);
	}

	for (const file of new Glob("src/privacy-sqlite/**/*.ts").scanSync({
		onlyFiles: true,
	})) {
		expect(
			readFileSync(file, "utf8"),
			`${file} must not import a Postgres module`,
		).not.toMatch(/@lemol\/framework\/[a-z-]+-pg\b/);
	}
});

test("only Cloudflare drivers touch Cloudflare imports", () => {
	for (const file of new Glob("src/**/*.ts").scanSync({ onlyFiles: true })) {
		if (
			file === "src/eventstore-d1/index.ts" ||
			file === "src/eventstore-do/index.ts"
		) {
			continue;
		}

		const text = readFileSync(file, "utf8");

		expect(
			text,
			`${file} must not import anything from Cloudflare`,
		).not.toMatch(/from\s+["'](?:cloudflare:|@cloudflare\/)/);
	}
});

// A domain's tests need its model and nothing that stores it.
test("testing imports nothing but core", () => {
	const files = [
		...new Glob("src/testing/**/*.ts").scanSync({ onlyFiles: true }),
	];

	expect(files.length).toBeGreaterThan(0);

	for (const file of files) {
		const text = readFileSync(file, "utf8");

		for (const [, specifier = ""] of text.matchAll(/from "([^"]+)"/g)) {
			expect(
				specifier === "@lemol/framework/core" ||
					specifier === "effect" ||
					specifier.startsWith("./"),
				`${file}: testing imports nothing but core, not ${specifier}`,
			).toBe(true);
		}
	}
});
