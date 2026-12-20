import { expect, test } from "bun:test";
import { readFileSync } from "node:fs";
// TypeScript 7 ships no in-process compiler API; the 6.0 API parses here.
import ts from "@typescript/typescript6";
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

test("only its own module needs the libSQL client", () => {
	for (const file of new Glob("src/**/*.ts").scanSync({ onlyFiles: true })) {
		if (file === "src/eventstore-libsql/index.ts") continue;

		expect(
			readFileSync(file, "utf8"),
			`${file} must depend on SqliteAsyncDatabase, not on a driver`,
		).not.toContain("@libsql/client");
	}
});

test("only its own driver needs sql.js", () => {
	for (const file of new Glob("src/**/*.ts").scanSync({ onlyFiles: true })) {
		if (file === "src/eventstore-sqlite/sql-js.ts") continue;

		expect(
			moduleSpecifiers(readFileSync(file, "utf8")),
			`${file} must depend on SqliteDatabase, not on a driver`,
		).not.toContain("sql.js");
	}
});

// What runs in a browser cannot ask for Node or Bun: the WebAssembly driver
// reaches the stores through core and the SQLite module, and nothing else.
test("the sql.js driver imports nothing a browser lacks", () => {
	const text = readFileSync("src/eventstore-sqlite/sql-js.ts", "utf8");

	for (const specifier of moduleSpecifiers(text)) {
		expect(
			specifier === "@lemol/framework/core" ||
				specifier === "effect" ||
				specifier === "sql.js" ||
				specifier.startsWith("../core/") ||
				specifier.startsWith("./"),
			`sql-js.ts must run in a browser, not import ${specifier}`,
		).toBe(true);
	}
});

// One seam for cryptography: `#crypto` resolves to a file over `node:crypto`
// or to one over the @noble libraries, by the conditions in `package.json`.
// Nothing else imports either, so what a browser bundles never meets
// `node:crypto`, and a server never needs the libraries.
test("only the crypto seam imports node:crypto or the @noble libraries", () => {
	for (const file of new Glob("src/**/*.ts").scanSync({ onlyFiles: true })) {
		for (const specifier of moduleSpecifiers(readFileSync(file, "utf8"))) {
			if (file !== "src/crypto/node.ts") {
				expect(specifier, `${file} must ask #crypto, not node:crypto`).not.toBe(
					"node:crypto",
				);
			}

			if (file !== "src/crypto/noble.ts") {
				expect(
					specifier.startsWith("@noble/"),
					`${file} must ask #crypto, not ${specifier}`,
				).toBe(false);
			}
		}
	}
});

test("the crypto seam imports nothing of the package", () => {
	const files = [
		...new Glob("src/crypto/**/*.ts").scanSync({ onlyFiles: true }),
	];

	expect(files.length).toBeGreaterThan(0);

	for (const file of files) {
		for (const specifier of moduleSpecifiers(readFileSync(file, "utf8"))) {
			expect(
				specifier === "node:crypto" ||
					specifier.startsWith("@noble/") ||
					specifier.startsWith("./"),
				`${file}: the crypto seam stands alone, not on ${specifier}`,
			).toBe(true);
		}
	}
});

test("#crypto resolves to the two implementations, a Worker asked before a browser", () => {
	const manifest = JSON.parse(readFileSync("package.json", "utf8")) as {
		readonly imports: Record<string, Record<string, string>>;
	};

	// In this order: a Worker meets `workerd` first and keeps node:crypto.
	expect(Object.entries(manifest.imports["#crypto"] ?? {})).toEqual([
		["pure-crypto", "./src/crypto/noble.ts"],
		["workerd", "./src/crypto/node.ts"],
		["browser", "./src/crypto/noble.ts"],
		["default", "./src/crypto/node.ts"],
	]);
});

// `Buffer` is Node's, and a browser has none: bytes go through the helpers
// of `#crypto`. Named in a comment it is harmless, so the code is parsed.
test("only the node:crypto side of the seam uses Buffer", () => {
	const usesBuffer = (node: ts.Node): boolean =>
		(ts.isIdentifier(node) && node.text === "Buffer") ||
		(ts.forEachChild(node, usesBuffer) ?? false);

	expect(
		usesBuffer(
			ts.createSourceFile(
				"probe.ts",
				"Buffer.from([])",
				ts.ScriptTarget.ESNext,
			),
		),
	).toBe(true);

	for (const file of new Glob("src/**/*.ts").scanSync({ onlyFiles: true })) {
		if (file === "src/crypto/node.ts") continue;

		expect(
			usesBuffer(
				ts.createSourceFile(
					file,
					readFileSync(file, "utf8"),
					ts.ScriptTarget.ESNext,
				),
			),
			`${file} must use the byte helpers of #crypto, not Buffer`,
		).toBe(false);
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

		// D1, Durable Objects and libSQL are SQLite, reached another way:
		// they build on the SQLite modules.
		if (
			module.endsWith("-sqlite") ||
			module.endsWith("-d1") ||
			module.endsWith("-do") ||
			module.endsWith("-libsql")
		) {
			expect(text, `${file} must not import a Postgres module`).not.toMatch(
				/@lemol\/framework\/[a-z-]+-pg\b/,
			);
		}

		if (module.endsWith("-pg")) {
			expect(text, `${file} must not import a SQLite module`).not.toMatch(
				/@lemol\/framework\/[a-z-]+-(sqlite|d1|do|libsql)\b/,
			);
		}
	}
});

// Personal data declarations need their schemas and nothing that stores them.
// The one exception is `#crypto`, the package's own cryptography: a
// synchronous store unwraps synchronously, on a server and in a browser.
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
					specifier === "#crypto" ||
					specifier.startsWith("./"),
				`${file}: privacy imports nothing but core, not ${specifier}`,
			).toBe(true);
		}
	}
});

// Integrity primitives (canonical JSON, SHA-256 hashing, HMAC/Ed25519 signing)
// know no store; only `#crypto` is used alongside `core` and `effect`.
test("integrity imports nothing but core", () => {
	const files = [
		...new Glob("src/integrity/**/*.ts").scanSync({ onlyFiles: true }),
	];

	expect(files.length).toBeGreaterThan(0);

	for (const file of files) {
		const text = readFileSync(file, "utf8");

		for (const [, specifier = ""] of text.matchAll(/from "([^"]+)"/g)) {
			expect(
				specifier === "@lemol/framework/core" ||
					specifier === "effect" ||
					specifier === "#crypto" ||
					specifier.startsWith("./"),
				`${file}: integrity imports nothing but core, not ${specifier}`,
			).toBe(true);
		}
	}
});

// The Postgres sealer and verifier build on the integrity primitives and the
// Postgres event store, and on nothing of another store's.
test("integrity-pg imports only core, integrity and eventstore-pg", () => {
	const files = [
		...new Glob("src/integrity-pg/**/*.ts").scanSync({ onlyFiles: true }),
	];

	expect(files.length).toBeGreaterThan(0);

	for (const file of files) {
		const text = readFileSync(file, "utf8");

		for (const [, specifier = ""] of text.matchAll(/from "([^"]+)"/g)) {
			expect(
				specifier === "@lemol/framework/core" ||
					specifier === "@lemol/framework/integrity" ||
					specifier === "@lemol/framework/eventstore-pg" ||
					specifier === "effect" ||
					specifier.startsWith("effect/sql/") ||
					specifier.startsWith("./"),
				`${file}: integrity-pg imports only core, integrity and eventstore-pg, not ${specifier}`,
			).toBe(true);
		}
	}
});

// The SQLite sealer and verifier, D1's among them, build on the integrity
// primitives and the SQLite event store: what they share with Postgres is in
// `integrity`, never imported from `integrity-pg`.
test("integrity-sqlite imports only core, integrity and eventstore-sqlite", () => {
	const files = [
		...new Glob("src/integrity-sqlite/**/*.ts").scanSync({ onlyFiles: true }),
	];

	expect(files.length).toBeGreaterThan(0);

	for (const file of files) {
		const text = readFileSync(file, "utf8");

		for (const [, specifier = ""] of text.matchAll(/from "([^"]+)"/g)) {
			expect(
				specifier === "@lemol/framework/core" ||
					specifier === "@lemol/framework/integrity" ||
					specifier === "@lemol/framework/eventstore-sqlite" ||
					specifier === "effect" ||
					specifier.startsWith("./"),
				`${file}: integrity-sqlite imports only core, integrity and eventstore-sqlite, not ${specifier}`,
			).toBe(true);
		}
	}
});

// A description is made from definitions, and a recording from what a store
// hands over: `inspect` reads schemas and stored events, and knows no store.
test("inspect imports nothing but core", () => {
	const files = [
		...new Glob("src/inspect/**/*.ts").scanSync({ onlyFiles: true }),
	];

	expect(files.length).toBeGreaterThan(0);

	for (const file of files) {
		const text = readFileSync(file, "utf8");

		for (const [, specifier = ""] of text.matchAll(/from "([^"]+)"/g)) {
			expect(
				specifier === "@lemol/framework/core" ||
					specifier === "effect" ||
					specifier.startsWith("./"),
				`${file}: inspect imports nothing but core, not ${specifier}`,
			).toBe(true);
		}
	}
});

// Reading a SQLite store into a recording needs its tables, and the access
// log a clear recording answers to.
test("inspect-sqlite imports only core, inspect, privacy and eventstore-sqlite", () => {
	const files = [
		...new Glob("src/inspect-sqlite/**/*.ts").scanSync({ onlyFiles: true }),
	];

	expect(files.length).toBeGreaterThan(0);

	for (const file of files) {
		const text = readFileSync(file, "utf8");

		for (const [, specifier = ""] of text.matchAll(/from "([^"]+)"/g)) {
			expect(
				specifier === "@lemol/framework/core" ||
					specifier === "@lemol/framework/inspect" ||
					specifier === "@lemol/framework/privacy" ||
					specifier === "@lemol/framework/eventstore-sqlite" ||
					specifier === "effect" ||
					specifier.startsWith("./"),
				`${file}: inspect-sqlite imports only core, inspect, privacy and eventstore-sqlite, not ${specifier}`,
			).toBe(true);
		}
	}
});

test("inspect-pg imports only core, inspect, privacy and eventstore-pg", () => {
	const files = [
		...new Glob("src/inspect-pg/**/*.ts").scanSync({ onlyFiles: true }),
	];

	expect(files.length).toBeGreaterThan(0);

	for (const file of files) {
		const text = readFileSync(file, "utf8");

		for (const [, specifier = ""] of text.matchAll(/from "([^"]+)"/g)) {
			expect(
				specifier === "@lemol/framework/core" ||
					specifier === "@lemol/framework/inspect" ||
					specifier === "@lemol/framework/privacy" ||
					specifier === "@lemol/framework/eventstore-pg" ||
					specifier === "effect" ||
					specifier === "effect/sql/SqlClient" ||
					specifier.startsWith("./"),
				`${file}: inspect-pg imports only core, inspect, privacy and eventstore-pg, not ${specifier}`,
			).toBe(true);
		}
	}
});

// The viewer is an application beside the package: it reads what `inspect`
// writes, and nothing the package ships depends on it.
test("no module reaches into an application", () => {
	for (const file of new Glob("src/**/*.ts").scanSync({ onlyFiles: true })) {
		for (const specifier of moduleSpecifiers(readFileSync(file, "utf8"))) {
			expect(
				/(^|\/)apps\//.test(specifier),
				`${file} must not import from apps/, not ${specifier}`,
			).toBe(false);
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

const moduleSpecifiers = (text: string): ReadonlyArray<string> => {
	const info = ts.preProcessFile(text, true, true);

	return [
		...info.importedFiles.map((file) => file.fileName),
		...info.typeReferenceDirectives.map((directive) => directive.fileName),
	];
};

const isCloudflareSpecifier = (specifier: string): boolean =>
	specifier.startsWith("cloudflare:") || specifier.startsWith("@cloudflare/");

test("only Cloudflare drivers touch Cloudflare imports", () => {
	const forms = [
		'import { DurableObject } from "cloudflare:workers";',
		'import type { D1Database } from "@cloudflare/workers-types";',
		'import "cloudflare:workers";',
		'const m = await import("cloudflare:workers");',
		'const r = require("@cloudflare/workers-types");',
		'import { x } from /* comment */ "cloudflare:workers";',
		'export { DurableObject } from "cloudflare:workers";',
		'export type { D1Database } from "@cloudflare/workers-types";',
		'type X = import("cloudflare:workers").DurableObject;',
		'/// <reference types="@cloudflare/workers-types" />',
	];

	for (const form of forms) {
		expect(
			moduleSpecifiers(form).some(isCloudflareSpecifier),
			`boundary scanner must catch: ${form}`,
		).toBe(true);
	}

	for (const file of new Glob("src/**/*.ts").scanSync({ onlyFiles: true })) {
		if (
			file === "src/eventstore-d1/index.ts" ||
			file === "src/eventstore-do/index.ts"
		) {
			continue;
		}

		const text = readFileSync(file, "utf8");

		for (const specifier of moduleSpecifiers(text)) {
			expect(
				isCloudflareSpecifier(specifier),
				`${file} must not import anything from Cloudflare (found ${specifier})`,
			).toBe(false);
		}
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
