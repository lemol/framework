import * as path from "node:path";
import { fileURLToPath } from "node:url";
import { createAssetServer } from "remix/assets";
import { loadConfig } from "remix/cli";
import { componentHmr } from "remix/component-hmr/assets";

const config = await loadConfig(path.resolve(import.meta.dirname, ".."));

if (config.assets === undefined) {
	throw new Error("apps/inspector/remix.json is missing its `assets` block");
}

/**
 * Development gets a file watcher and sourcemaps; anything else — a static
 * build among them — gets immutable fingerprinted URLs.
 */
const isDevelopment = process.env.NODE_ENV === "development";
const isTest = process.env.NODE_ENV === "test";
const isProduction = !isDevelopment && !isTest;

// Bun keeps a store and symlinks each package into its consumer's
// `node_modules`, so the files behind `remix` resolve outside this app's
// rootDir. Mount the store: an allow-list cannot reach files that no mount
// covers. Derived, because the store sits at a different depth when this
// repository is installed alone than when a parent workspace hoists it.
const remixDir = path.dirname(
	fileURLToPath(import.meta.resolve("remix/package.json")),
);

const bunStoreDir = path.resolve(remixDir, "../../..");

const hmr =
	isDevelopment && process.env["REMIX_BUN_HMR"] === "1"
		? {
				channel: async () =>
					(await import("remix/bun-hmr/runtime")).createBrowserHmrChannel(),
				moduleImporter: "remix/multiple-import-maps-polyfill",
			}
		: undefined;

export const assetServer = createAssetServer({
	...config.assets,
	mounts: {
		app: "app",
		npm: path.relative(config.assets.rootDir, bunStoreDir),
	},
	target: { es: "2022", chrome: "114", safari: "17", firefox: "125" },
	...(isDevelopment ? { sourceMaps: "external" as const } : {}),
	minify: isProduction,
	fingerprint: isProduction,
	watch: isDevelopment,
	...(hmr ? { hmr, scripts: { loaders: [componentHmr()] } } : {}),
});
