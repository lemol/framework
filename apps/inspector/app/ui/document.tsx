import { Document, type DocumentScript } from "@lemol/ui/mini/document";
import type { RemixNode } from "remix/component";
import { inspectorTheme } from "../theme.ts";
import { titleOf } from "./shell.tsx";

const head = (
	<>
		<meta name="color-scheme" content="light dark" />
		<link
			rel="preload"
			href="/fonts/archivo-latin.woff2"
			as="font"
			type="font/woff2"
			crossorigin="anonymous"
		/>
		<link rel="stylesheet" href="/inspector.css" />
	</>
);

/**
 * The inspector's document: its theme, its stylesheet and its one script,
 * around whatever the body is. A server writes it for every page; the page
 * that holds the inspector is written once, by its build, with a body it
 * fills. Server-only either way: a document is written where there is none
 * yet, and a page never loads this.
 */
export const documentOf = (options: {
	readonly title: string;
	readonly entry: DocumentScript | null;
	/** A scheme to pin, for a capture or a static build; unset, the reader's own. */
	readonly scheme?: "light" | "dark" | undefined;
	readonly children?: RemixNode | undefined;
}): RemixNode => (
	<Document
		entry={options.entry}
		head={head}
		scheme={options.scheme}
		theme={inspectorTheme}
		title={titleOf(options.title)}
	>
		{options.children}
	</Document>
);
