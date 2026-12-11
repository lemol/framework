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
 *   bun scripts/build-page.tsx [out]
 */
const root = path.resolve(import.meta.dirname, "..");
const out = path.resolve(process.argv[2] ?? path.join(root, "dist-page"));

const write = async (file: string, body: string | ArrayBuffer) => {
	const target = path.join(out, file);

	await mkdir(path.dirname(target), { recursive: true });
	await Bun.write(target, body);
};

await rm(out, { recursive: true, force: true });

// Whole: nothing is left for the page to fetch but the WebAssembly. A
// browser build takes sql.js's browser entry and cryptography in JavaScript.
const bundle = await Bun.build({
	entrypoints: [path.join(root, "page/campus.ts")],
	format: "esm",
	minify: true,
	target: "browser",
});

const script = bundle.outputs[0];

if (!bundle.success || script === undefined) {
	throw new AggregateError(bundle.logs, "The page did not build.");
}

await write("assets/page.js", await script.text());

// The file sql.js's browser entry asks for, where the page says it is.
const wasm = "sql-wasm-browser.wasm";

await write(
	path.join("assets", wasm),
	await Bun.file(
		createRequire(import.meta.url).resolve(`sql.js/dist/${wasm}`),
	).arrayBuffer(),
);

const html = await renderToString(
	documentOf({
		title: "Campus",
		entry: { href: "/assets/page.js", preloads: [], importMap: {} },
		children: (
			<noscript>
				<main class="body">
					<h1>The campus, to play with</h1>
					<p class="note">
						This page runs a system and its inspector in the browser, and needs
						script to do it.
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

for (const font of await readdir(path.join(root, "public/fonts"))) {
	await write(
		path.join("fonts", font),
		await Bun.file(path.join(root, "public/fonts", font)).arrayBuffer(),
	);
}

const near = path.relative(process.cwd(), out) || ".";

console.log(
	`The campus as a page, ${(script.size / 1024 / 1024).toFixed(2)} MB of script, written to ${near.startsWith("..") ? out : near}`,
);
