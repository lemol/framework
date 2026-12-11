import * as path from "node:path";
import { createController } from "remix/router";
import { assetServer } from "../assets.ts";
import { ask, currentSystems, sourceOf } from "../live.ts";
import { served } from "../routes.ts";
import { inspectorCss } from "../styles.ts";
import { documentOf } from "../ui/document.tsx";
import { Shell } from "../ui/shell.tsx";
import type { Show } from "./controller.tsx";

/**
 * What only a server does: write each page as a whole document, serve the
 * files beside it, and pass a followed system's stream through.
 */

const browserEntry = path.resolve(import.meta.dirname, "../public/entry.ts");
const fontsDir = path.resolve(import.meta.dirname, "../../public/fonts");

/** A scheme to pin, for a capture or a static build; unset, the reader's own. */
const pinned =
	process.env.INSPECT_SCHEME === "light" ||
	process.env.INSPECT_SCHEME === "dark"
		? process.env.INSPECT_SCHEME
		: undefined;

/** A page as a document of its own, complete before any script runs. */
export const show: Show = async (context, page) => {
	const { body, status, ...shell } = page;

	return context.render(
		documentOf({
			title: page.title,
			entry: await assetServer.getScriptEntry(browserEntry),
			scheme: pinned,
			children: (
				<Shell {...shell} systems={currentSystems()}>
					{body}
				</Shell>
			),
		}),
		status === undefined ? undefined : { status },
	);
};

export default createController(served, {
	actions: {
		styles() {
			return new Response(inspectorCss, {
				headers: {
					"content-type": "text/css; charset=utf-8",
					"cache-control": "no-cache",
				},
			});
		},

		async fonts(context) {
			const file = Bun.file(
				path.join(fontsDir, path.basename(context.params.file)),
			);

			return (await file.exists())
				? new Response(file, {
						headers: {
							"content-type": "font/woff2",
							"cache-control": "public, max-age=31536000, immutable",
						},
					})
				: new Response("Not Found", { status: 404 });
		},

		// A followed system's stream, passed through: the browser asks this
		// server, which is the one that knows where the system runs.
		async following(context) {
			const source = sourceOf(context.params.system);

			if (source === undefined) {
				return new Response("Not a system this inspector follows", {
					status: 404,
				});
			}

			try {
				const upstream = await ask(source, "/stream", {
					signal: context.request.signal,
				});

				if (!upstream.ok || upstream.body === null) {
					throw new Error("no stream");
				}

				return new Response(upstream.body, {
					headers: {
						"content-type": "text/event-stream; charset=utf-8",
						"cache-control": "no-store",
					},
				});
			} catch {
				return new Response("The system cannot be reached", { status: 502 });
			}
		},

		async assets({ request }) {
			return (
				(await assetServer.fetch(request)) ??
				new Response("Not Found", { status: 404 })
			);
		},
	},
});
