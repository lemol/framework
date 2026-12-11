import { mkdir, readdir, rm } from "node:fs/promises";
import { createRequire } from "node:module";
import * as path from "node:path";
import { renderToString } from "remix/component/server";
import { inspectorCss } from "../app/styles.ts";
import { documentOf } from "../app/ui/document.tsx";

/**
 * A system and the inspector as one page: a document with an empty body, one
 * script that holds the system, the store and every page, and the
 * WebAssembly, the stylesheet and the fonts beside them. Nothing answers
 * behind it: any server of files serves it, from its root, giving the
 * document for an address it has no file for.
 *
 *   bun scripts/build-page.tsx                 # every page, each in ./dist-page/<name>
 *   bun scripts/build-page.tsx bank            # one of them
 *   bun scripts/build-page.tsx bank --out dir  # in dir/bank
 */

/** The pages there are: `page/<name>.ts` is the entry of each. */
const pages: Readonly<Record<string, { title: string; heading: string }>> = {
	bank: { title: "Bank", heading: "The bank, to play with" },
	campus: { title: "Campus", heading: "The campus, to play with" },
};

const root = path.resolve(import.meta.dirname, "..");
const args = process.argv.slice(2);
const at = args.indexOf("--out");

const out = path.resolve(
	at === -1 ? path.join(root, "dist-page") : (args[at + 1] ?? ""),
);

const asked = args.filter(
	(arg, index) => !arg.startsWith("--") && (at === -1 || index !== at + 1),
);

const names = asked.length === 0 ? Object.keys(pages) : asked;

for (const name of names) {
	if (!Object.hasOwn(pages, name)) {
		console.error(
			`No page is named ${name}: there are ${Object.keys(pages).join(" and ")}.`,
		);
		process.exit(2);
	}
}

// The file sql.js's browser entry asks for, where the pages say it is.
const wasm = "sql-wasm-browser.wasm";

const wasmBytes = await Bun.file(
	createRequire(import.meta.url).resolve(`sql.js/dist/${wasm}`),
).arrayBuffer();

const fonts = await readdir(path.join(root, "public/fonts"));

const near = (target: string) => path.relative(process.cwd(), target) || ".";

for (const name of names) {
	const page = pages[name] as { title: string; heading: string };
	const target = path.join(out, name);

	const write = async (file: string, body: string | ArrayBuffer) => {
		await mkdir(path.dirname(path.join(target, file)), { recursive: true });
		await Bun.write(path.join(target, file), body);
	};

	await rm(target, { recursive: true, force: true });

	// Whole: nothing is left for the page to fetch but the WebAssembly. A
	// browser build takes sql.js's browser entry and cryptography in
	// JavaScript.
	const bundle = await Bun.build({
		entrypoints: [path.join(root, "page", `${name}.ts`)],
		format: "esm",
		minify: true,
		target: "browser",
	});

	const script = bundle.outputs[0];

	if (!bundle.success || script === undefined) {
		throw new AggregateError(bundle.logs, `The ${name} page did not build.`);
	}

	await write("assets/page.js", await script.text());
	await write(path.join("assets", wasm), wasmBytes);

	const html = await renderToString(
		documentOf({
			title: page.title,
			entry: { href: "/assets/page.js", preloads: [], importMap: {} },
			children: (
				<noscript>
					<main class="body">
						<h1>{page.heading}</h1>
						<p class="note">
							This page runs a system and its inspector in the browser, and
							needs script to do it.
						</p>
					</main>
				</noscript>
			),
		}),
	);

	await write(
		"index.html",
		html.startsWith("<!DOCTYPE") ? html : `<!DOCTYPE html>${html}`,
	);

	await write("inspector.css", inspectorCss);

	for (const font of fonts) {
		await write(
			path.join("fonts", font),
			await Bun.file(path.join(root, "public/fonts", font)).arrayBuffer(),
		);
	}

	console.log(
		`${name} as a page, ${(script.size / 1024 / 1024).toFixed(2)} MB of script, written to ${near(target).startsWith("..") ? target : near(target)}`,
	);
}
