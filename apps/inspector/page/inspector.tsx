import { installCommandRuntime } from "@lemol/ui/remix/runtime";
import { spaResponse } from "remix/component";
import { createRouter } from "remix/router";
import { render, run } from "remix/spa";
import {
	type Page,
	type Show,
	createPages,
	missing,
} from "../app/actions/controller.tsx";
import {
	type InspectHandler,
	currentSystems,
	mount,
	refreshLive,
} from "../app/live.ts";
import { enhanceEveryPage } from "../app/public/enhance.ts";
import { routes } from "../app/routes.ts";
import { Shell, titleOf } from "../app/ui/shell.tsx";

/**
 * The inspector in a page, with no server behind it: the pages a server
 * would write are drawn here, and every link and form is answered by the
 * same router, called in the page. The systems it shows run in the page too,
 * each asked through its handler as a function.
 */

/** The answers that carry a page, which Remix's runtime puts in the body. */
const pages = new WeakSet<Response>();

/** A page as the shell around its body, and the document's title set to its own. */
const shellOf = (page: Page) => {
	const { body, status, ...shell } = page;

	document.title = titleOf(page.title);

	return {
		node: (
			<Shell {...shell} systems={currentSystems()} follows={false}>
				{body}
			</Shell>
		),
		init: status === undefined ? undefined : { status },
	};
};

/**
 * A page drawn into the document that is already there: the answer carries
 * the page itself, not its markup.
 */
const show: Show = async (context, page) => {
	const { node, init } = shellOf(page);
	const response = await context.render(node, init);

	pages.add(response);

	return response;
};

/**
 * Whether the browser lets a script answer a navigation, and says which link
 * or form began it: what Remix's runtime needs to answer one in the page.
 * Without it a link would ask a server for a page only this one can draw.
 */
const answersNavigation = (): boolean =>
	"navigation" in window &&
	typeof NavigateEvent !== "undefined" &&
	"sourceElement" in NavigateEvent.prototype;

/** Says in the page why it shows nothing else. */
export const refuse = (title: string, why: string): void => {
	const heading = document.createElement("h1");
	const note = document.createElement("p");
	const main = document.createElement("main");

	heading.textContent = title;
	note.textContent = why;
	note.className = "note";
	main.className = "body";
	main.setAttribute("role", "alert");
	main.append(heading, note);
	document.body.replaceChildren(main);
};

/**
 * Starts the inspector over systems that run in this page. Each is named by
 * the path its handler takes itself to be mounted under, its `basePath`.
 */
export const runInspector = async (
	systems: Readonly<Record<string, InspectHandler>>,
): Promise<void> => {
	if (!answersNavigation()) {
		refuse(
			"This browser cannot run the inspector in a page",
			"The page answers its own links and forms, which needs the browser's Navigation API with the element a navigation began at. This browser does not offer it.",
		);

		return;
	}

	for (const [basePath, handler] of Object.entries(systems)) {
		mount(`${location.origin}${basePath}`, handler);
	}

	const router = createRouter({ middleware: [render()] });

	router.map(routes, createPages({ show, inPage: true }));

	// A system is read again before the page that shows it is made. Whatever
	// the router answers that is neither a page nor the way to one, such as an
	// address it has no route for, is told as a page too: the runtime can put
	// nothing else on the screen.
	const answer = router.fetch.bind(router);

	router.fetch = async (...input) => {
		await refreshLive();

		const response = await answer(...input);

		if (pages.has(response) || response.headers.has("location")) {
			return response;
		}

		const { node, init } = shellOf(
			missing("This inspector has no page at that address."),
		);

		return spaResponse.create(node, init);
	};

	// The scheme toggle and every other invoker command of the component library.
	installCommandRuntime();

	await run(router).ready();

	enhanceEveryPage(document);
};
