import { mkdir, readdir, rm } from "node:fs/promises";
import * as path from "node:path";
import { loadSystems } from "../app/files.ts";
import { createInspectorRouter } from "../app/router.ts";
import { pagesOf } from "./pages.ts";

/**
 * The inspector as files: every page the bundles give rise to, rendered by
 * the same router the server runs, with the stylesheet, the fonts and one
 * script beside them. What comes out needs no server but one that serves
 * files from a root — the bundles are data, so the pages are too.
 *
 *   INSPECT_DATA=./bundles bun scripts/build.ts [out]
 */
// Files answer no form: the pages leave out what would send one.
process.env.INSPECT_STATIC = "1";

const root = path.resolve(import.meta.dirname, "..");
const out = path.resolve(process.argv[2] ?? path.join(root, "dist"));
const router = createInspectorRouter();
const systems = loadSystems();

const fetchPage = async (page: string): Promise<Response> => {
	const response = await router.fetch(new Request(`http://inspector${page}`));

	if (!response.ok) {
		throw new Error(`${page} answered ${response.status}`);
	}

	return response;
};

const write = async (file: string, body: string | ArrayBuffer) => {
	const target = path.join(out, file);

	await mkdir(path.dirname(target), { recursive: true });
	await Bun.write(target, body);
};

await rm(out, { recursive: true, force: true });

// One script in place of the module graph the server compiles on demand.
const bundle = await Bun.build({
	entrypoints: [path.join(root, "app/public/entry.ts")],
	minify: true,
	target: "browser",
});

const script = bundle.outputs[0];

if (!bundle.success || script === undefined) {
	throw new AggregateError(bundle.logs, "The browser entry did not build.");
}

await write("assets/entry.js", await script.text());

const pages = pagesOf(systems);

for (const page of pages) {
	const html = (await (await fetchPage(page)).text())
		.replace(/<script data-rmx-import-map[^>]*>.*?<\/script>/s, "")
		.replace(
			/<script type="module" src="[^"]*"><\/script>/,
			'<script type="module" src="/assets/entry.js"></script>',
		);

	// A page's address is percent-encoded; the file a server looks for is not.
	await write(path.join(decodeURIComponent(page), "index.html"), html);
}

await write("inspector.css", await (await fetchPage("/inspector.css")).text());

for (const font of await readdir(path.join(root, "public/fonts"))) {
	await write(
		path.join("fonts", font),
		await Bun.file(path.join(root, "public/fonts", font)).arrayBuffer(),
	);
}

const near = path.relative(process.cwd(), out) || ".";

console.log(
	`${pages.length} pages written to ${near.startsWith("..") ? out : near}`,
);
