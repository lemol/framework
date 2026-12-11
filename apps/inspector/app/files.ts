import { readFileSync, readdirSync } from "node:fs";
import * as path from "node:path";
import { type LoadedSystem, loadSystem } from "./data.ts";
import { type Bundle, decodeBundle } from "./inspect.ts";

/**
 * The bundles a directory holds. Server-only: this is the one module that
 * reads them from files, and a page in a browser never loads it.
 */

/** Where the bundles are read from: every `*.json` in the directory. */
export const dataDir =
	process.env.INSPECT_DATA ?? path.resolve(import.meta.dirname, "../data");

/** Every bundle in a directory, decoded: a file that is not one fails here. */
export const loadBundles = (
	directory: string = dataDir,
): ReadonlyArray<Bundle> =>
	readdirSync(directory)
		.filter((file) => file.endsWith(".json"))
		.toSorted()
		.map((file) =>
			decodeBundle(
				JSON.parse(readFileSync(path.join(directory, file), "utf8")),
			),
		);

/** The same bundles with what every page asks of them worked out. */
export const loadSystems = (
	directory: string = dataDir,
): ReadonlyArray<LoadedSystem> => loadBundles(directory).map(loadSystem);
