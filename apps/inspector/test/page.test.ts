import { afterAll, describe, expect, it } from "bun:test";
import { existsSync, mkdtempSync, readFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import * as path from "node:path";

const app = path.resolve(import.meta.dir, "..");
const framework = path.resolve(app, "../..");

const manifest = JSON.parse(
	readFileSync(path.join(framework, "package.json"), "utf8"),
) as {
	exports: Record<string, string>;
	imports: Record<string, Record<string, string>>;
};

/** What only a server can load: a page that reached one would not start. */
const serverOnly = new Set(
	[
		"app/assets.ts",
		"app/files.ts",
		"app/router.ts",
		"app/actions/served.tsx",
		"app/ui/document.tsx",
	].map((file) => path.join(app, file)),
);

const ofAServer = (specifier: string): boolean =>
	specifier.startsWith("node:") ||
	specifier === "bun" ||
	specifier.startsWith("bun:") ||
	specifier.startsWith("remix/middleware/") ||
	[
		"remix/assets",
		"remix/cli",
		"remix/component/server",
		"@lemol/ui/mini/document",
	].includes(specifier);

/**
 * Where a specifier leads inside this repository, as a browser build
 * resolves it: a file beside the importer, a module of the package by its
 * name, or the cryptography seam. A package of someone else's leads nowhere
 * here.
 */
const leadsTo = (specifier: string, from: string): string | undefined => {
	if (specifier.startsWith(".")) {
		return Bun.resolveSync(specifier, path.dirname(from));
	}

	if (specifier.startsWith("@lemol/framework/")) {
		const target =
			manifest.exports[`./${specifier.slice("@lemol/framework/".length)}`];

		return target === undefined ? undefined : path.join(framework, target);
	}

	const seam = manifest.imports[specifier]?.browser;

	return seam === undefined ? undefined : path.join(framework, seam);
};

describe.each(["campus", "bank"])("the %s page", (name) => {
	it("loads nothing of a server's, from its entry down to the package's own modules", () => {
		const scanners = {
			ts: new Bun.Transpiler({ loader: "ts" }),
			tsx: new Bun.Transpiler({ loader: "tsx" }),
		};

		const seen = new Set<string>();
		const faults: Array<string> = [];

		const walk = (file: string) => {
			if (seen.has(file)) return;

			seen.add(file);

			const near = path.relative(framework, file);

			if (serverOnly.has(file)) faults.push(`${near} is loaded`);

			const scanner = file.endsWith(".tsx") ? scanners.tsx : scanners.ts;

			for (const each of scanner.scanImports(readFileSync(file, "utf8"))) {
				if (ofAServer(each.path)) {
					faults.push(`${near} imports ${each.path}`);

					continue;
				}

				const next = leadsTo(each.path, file);

				if (next !== undefined) walk(next);
			}
		};

		walk(path.join(app, "page", `${name}.ts`));

		const loaded = [...seen].map((file) => path.relative(framework, file));

		expect(faults).toEqual([]);

		// The walk went where the page does: the pages, the example, the store.
		expect(loaded).toContain("apps/inspector/app/actions/controller.tsx");
		expect(loaded).toContain("apps/inspector/app/ui/pages/log.tsx");
		expect(loaded).toContain(
			name === "bank"
				? "examples/bank/playground-sqlite.ts"
				: "examples/campus/playground.ts",
		);
		expect(loaded).toContain("src/eventstore-sqlite/sql-js.ts");
		expect(loaded).toContain("src/inspect-sqlite/index.ts");

		// The bank seals names and signs seals: in a page, in JavaScript alone.
		if (name === "bank") {
			expect(loaded).toContain("src/crypto/noble.ts");
			expect(loaded).not.toContain("src/crypto/node.ts");
		}
	});

	const out = mkdtempSync(path.join(tmpdir(), "inspector-page-"));

	afterAll(() => rmSync(out, { recursive: true, force: true }));

	it("builds to a document, one whole script and the files beside them", async () => {
		const build = Bun.spawn(
			[
				process.execPath,
				path.join(app, "scripts/build-page.tsx"),
				name,
				"--out",
				out,
			],
			{
				// Bun takes its JSX settings from the directory a command starts in.
				cwd: app,
				env: { ...process.env, NODE_ENV: "production" },
				stdout: "pipe",
				stderr: "pipe",
			},
		);

		const [code, err] = await Promise.all([
			build.exited,
			new Response(build.stderr).text(),
		]);

		expect(`${code} ${err}`).toBe("0 ");

		for (const file of [
			"index.html",
			"inspector.css",
			"assets/page.js",
			"assets/sql-wasm-browser.wasm",
			"fonts/archivo-latin.woff2",
		]) {
			expect(`${file} ${existsSync(path.join(out, name, file))}`).toBe(
				`${file} true`,
			);
		}

		const html = readFileSync(path.join(out, name, "index.html"), "utf8");
		const script = readFileSync(path.join(out, name, "assets/page.js"), "utf8");

		expect(html.startsWith("<!DOCTYPE html>")).toBe(true);
		expect(html).toContain('<script type="module" src="/assets/page.js">');
		expect(html).toContain('<link rel="stylesheet" href="/inspector.css"');
		expect(html).toContain("<noscript>");

		// Whole: nothing left for the page to fetch but the WebAssembly, which
		// it is told to look for beside the script.
		expect(
			new Bun.Transpiler({ loader: "js" })
				.scanImports(script)
				.map((each) => each.path),
		).toEqual([]);
		expect(script).toContain("sql-wasm-browser.wasm");
		expect(script).not.toContain("INSPECT_DATA");
	}, 30_000);
});
