import { existsSync } from "node:fs";
import * as path from "node:path";

/**
 * A server of files for the page `build-page.tsx` writes, on this machine:
 *
 *   bun scripts/serve-page.ts [campus | bank | directory] [--port 4610]
 *
 * It answers nothing of its own. A file is sent as it is; an address that
 * has none gets the document, which draws the page for it; and a form that
 * arrives here was not answered in the page, and is refused.
 */
const args = process.argv.slice(2);
const at = args.indexOf("--port");

const named = args.find(
	(arg, index) => !arg.startsWith("--") && (at === -1 || index !== at + 1),
);

// A page by its name, as the build wrote it, or a directory that holds one.
const built = path.join(import.meta.dirname, "../dist-page", named ?? "campus");

const root =
	named === undefined || existsSync(path.join(built, "index.html"))
		? built
		: path.resolve(named);

const index = Bun.file(path.join(root, "index.html"));

if (!(await index.exists())) {
	console.error(`No page in ${root}: run \`bun run build:page\` first.`);
	process.exit(1);
}

const server = Bun.serve({
	// This machine alone, as the inspector's own server.
	hostname: "127.0.0.1",
	port: Number(at === -1 ? process.env.PORT : args[at + 1]) || 4610,
	async fetch(request) {
		if (request.method !== "GET" && request.method !== "HEAD") {
			return new Response("The page answers its own forms", { status: 405 });
		}

		const target = path.join(
			root,
			decodeURIComponent(new URL(request.url).pathname),
		);

		const file = Bun.file(target);

		if (target.startsWith(`${root}${path.sep}`) && (await file.exists())) {
			return new Response(file);
		}

		// An address of the page's own, asked for as a document: a reload, or
		// a link opened elsewhere.
		return (request.headers.get("accept") ?? "").includes("text/html")
			? new Response(index, {
					headers: { "content-type": "text/html; charset=utf-8" },
				})
			: new Response("Not Found", { status: 404 });
	},
});

console.log(`The page at http://127.0.0.1:${server.port}/`);
