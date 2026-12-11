import { afterAll, expect, it } from "bun:test";
import { mkdtempSync, rmSync } from "node:fs";
import { createRequire } from "node:module";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { makePseudonyms } from "@lemol/framework/privacy";

const dir = mkdtempSync(join(tmpdir(), "framework-browser-"));

afterAll(() => rmSync(dir, { recursive: true, force: true }));

/**
 * A browser is not at hand in a test run, so this is the nearest thing: the
 * bundle a browser would load, in a process with Node's globals removed. It
 * catches what a bundler lets through and a page would trip on.
 */
it("runs a store, sealed fields, a pseudonym and signed seals from a browser bundle, with nothing of Node's", async () => {
	const built = await Bun.build({
		entrypoints: [join(import.meta.dir, "../support/browser-entry.ts")],
		target: "browser",
		format: "esm",
		outdir: dir,
		naming: "bundle.js",
	});

	if (!built.success) {
		throw new AggregateError(built.logs, "Could not bundle for a browser");
	}

	const bundle = join(dir, "bundle.js");

	// Whole: nothing left for a page to fetch but the WebAssembly.
	expect(
		new Bun.Transpiler({ loader: "js" })
			.scanImports(await Bun.file(bundle).text())
			.map((each) => each.path),
	).toEqual([]);

	const wasm = createRequire(import.meta.url).resolve(
		"sql.js/dist/sql-wasm-browser.wasm",
	);

	const run = Bun.spawn(
		[
			process.execPath,
			join(import.meta.dir, "../support/browser-realm.ts"),
			wasm,
			bundle,
		],
		{ stdout: "pipe", stderr: "pipe" },
	);

	const [code, out, err] = await Promise.all([
		run.exited,
		new Response(run.stdout).text(),
		new Response(run.stderr).text(),
	]);

	if (code !== 0) throw new Error(err);

	expect(JSON.parse(out)).toEqual({
		buffer: "undefined",
		process: "undefined",
		cipher: "noble",
		digest: "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad",
		// What this process answers too, on `node:crypto`, under the same key.
		pseudonym: makePseudonyms({
			email: { keys: [{ version: 1, key: new Uint8Array(32).fill(7) }] },
		}).pseudonym("email", "ada@example.org"),
		stored: {
			name: "Secret Name",
			email: "secret@example.com",
			events: 1,
			everySealed: true,
		},
		signed: {
			algorithm: "ed25519",
			bySigner: true,
			byPublicKey: true,
			byAnotherKey: false,
			ofAnotherSeal: false,
			hmac: true,
			hmacOfAnotherSeal: false,
		},
	});
}, 60_000);
