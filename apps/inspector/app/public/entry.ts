import { installCommandRuntime } from "@lemol/ui/remix/runtime";
import { run } from "remix/component";
import { enhanceEveryPage } from "./enhance.ts";

// The scheme toggle and every other invoker command of the component library.
installCommandRuntime();

/**
 * The document's browser entry. The pages are finished before this runs; it
 * hydrates whatever client entries a page marked up and adds the behaviours
 * in `enhance.ts`, each of which leaves the page as it was when it cannot run.
 */
const app = run({
	async loadModule(moduleUrl, exportName) {
		const module: Record<string, unknown> = await import(moduleUrl);
		const component = module[exportName];

		if (typeof component !== "function") {
			throw new Error(`Unknown component: ${moduleUrl}#${exportName}`);
		}

		return component;
	},
});

void app.ready();

enhanceEveryPage(document);

if (import.meta.hot) {
	import.meta.hot.on("server:update", async () => {
		await app.ready();
		await app.frames.top.reload();
	});
}
