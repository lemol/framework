import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import * as path from "node:path";
import { composeBundles } from "./app/compose.ts";

/**
 * A static report of your own system, from what its export wrote:
 *
 *   bun apps/inspector/report.ts bundle.json --out report
 *   bun apps/inspector/report.ts description.json recording.json --out report
 *
 * Any number of files, in any order: a bundle, or a description and the
 * recordings of the system it names. What comes out is a directory of pages
 * that any server of files can serve from its root.
 */
const args = process.argv.slice(2);
const at = args.indexOf("--out");
const out = path.resolve(at === -1 ? "report" : (args[at + 1] ?? "report"));

const files = args.filter(
	(arg, index) => !arg.startsWith("--") && (at === -1 || index !== at + 1),
);

if (files.length === 0) {
	console.error(
		"usage: bun report.ts <bundle.json | description.json recording.json ...> [--out report]",
	);
	process.exit(2);
}

const read = async () => {
	try {
		return composeBundles(
			await Promise.all(
				files.map(async (file) => ({
					name: path.basename(file),
					value: JSON.parse(await readFile(file, "utf8")) as unknown,
				})),
			),
		);
	} catch (error) {
		// What is wrong with a file is said in a line, not as a stack.
		console.error(error instanceof Error ? error.message : String(error));
		process.exit(1);
	}
};

const bundles = await read();

const data = await mkdtemp(path.join(tmpdir(), "inspector-report-"));

try {
	for (const [index, bundle] of bundles.entries()) {
		await writeFile(
			path.join(data, `${String(index).padStart(3, "0")}.json`),
			JSON.stringify(bundle),
		);
	}

	const build = Bun.spawn(
		["bun", path.join(import.meta.dirname, "scripts/build.ts"), out],
		{
			// Bun takes its JSX settings from the directory a command starts
			// in: the pages render from here, wherever the report was asked for.
			cwd: import.meta.dirname,
			env: {
				...process.env,
				NODE_ENV: "production",
				INSPECT_DATA: data,
				INSPECT_LIVE: "",
			},
			stdout: "inherit",
			stderr: "inherit",
		},
	);

	process.exitCode = await build.exited;
} finally {
	await rm(data, { recursive: true, force: true });
}
