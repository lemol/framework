import { Document, type DocumentScript } from "@lemol/ui/mini/document";
import type { RemixNode } from "remix/component";
import { inspectorTheme } from "../theme.ts";

/** The name every page's title ends with. */
export const SITE = "Inspector";

/** A page's title as the browser's tab tells it. */
export const titleOf = (title: string): string => `${title} · ${SITE}`;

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
 * around whatever the body is. A server writes it for every page; a page
 * that holds the inspector is written once, with an empty body it fills.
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
		site={SITE}
		theme={inspectorTheme}
		title={options.title}
	>
		{options.children}
	</Document>
);
