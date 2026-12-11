import { render } from "remix/middleware/render";
import {
	type MiddlewareContext,
	type Router,
	createRouter,
} from "remix/router";
import { createPages } from "./actions/controller.tsx";
import servedController, { show as showDocument } from "./actions/served.tsx";
import { assetServer } from "./assets.ts";
import { loadBundles } from "./files.ts";
import { refreshLive, show } from "./live.ts";
import { routes, served } from "./routes.ts";

// The data directory's bundles, read once per process: a bundle is a file,
// and a file that is not one should stop the server rather than a page.
show(loadBundles());

/**
 * Passing the asset server to `render()` is what resolves a client entry to a
 * browser module URL, an import map and its preloads.
 */
function createMiddleware() {
	return [
		render({
			assets: assetServer,
			onError(error) {
				console.error("render failed", error);
			},
		}),
	] as const;
}

/** The request context every action sees. */
export type InspectorContext = MiddlewareContext<
	ReturnType<typeof createMiddleware>
>;

declare module "remix" {
	interface RouterTypes {
		context: InspectorContext;
	}
}

export function createInspectorRouter(): Router<InspectorContext> {
	const router = createRouter({ middleware: createMiddleware() });

	router.map(routes, createPages({ show: showDocument }));
	router.map(served, servedController);

	// A followed system is read again before the page that shows it is made.
	const answer = router.fetch.bind(router);

	router.fetch = async (...input) => {
		await refreshLive();

		return answer(...input);
	};

	return router;
}
