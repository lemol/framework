import { render } from "remix/middleware/render";
import {
	type MiddlewareContext,
	type Router,
	createRouter,
} from "remix/router";
import rootController from "./actions/controller.tsx";
import { assetServer } from "./assets.ts";
import { refreshLive } from "./live.ts";
import { routes } from "./routes.ts";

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

	router.map(routes, rootController);

	// A followed system is read again before the page that shows it is made.
	const answer = router.fetch.bind(router);

	router.fetch = async (...input) => {
		await refreshLive();

		return answer(...input);
	};

	return router;
}
