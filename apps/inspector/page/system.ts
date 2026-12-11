import { layerSqlite } from "../../../src/eventstore-sqlite/sql-js.ts";
import type { InspectHandler } from "../app/live.ts";
import { refuse } from "./inspector.tsx";

/**
 * What every page that brings a system shares: where its stores are opened,
 * how its opening moves are asked, and what it says when it cannot start.
 */

// One way of finding the WebAssembly, for every store the page opens: the
// build puts it beside the script.
const sqlJs = { locateFile: (file: string) => `/assets/${file}` };

/** Opens a store in this page's memory, on SQLite compiled to WebAssembly. */
export const openInPage = (schemaStatements: ReadonlyArray<string>) =>
	layerSqlite({ dbPath: ":memory:", schemaStatements, sqlJs });

/**
 * Makes moves before anything is shown, so that there is a log to read and a
 * rule to run into. Each is asked of the handler as the pages ask: an action
 * by its name, with its input.
 */
export const play = async (
	handler: InspectHandler,
	basePath: string,
	moves: ReadonlyArray<readonly [action: string, input?: object]>,
): Promise<void> => {
	for (const [action, input] of moves) {
		await handler(
			new Request(`${location.origin}${basePath}/actions/${action}`, {
				method: "POST",
				headers: { "content-type": "application/json" },
				body: JSON.stringify({ input }),
			}),
		);
	}
};

/** Starts a page's system, and says in the page why when it cannot. */
export const begin = (what: string, start: () => Promise<void>): void => {
	start().catch((error: unknown) => {
		refuse(
			`${what} could not be started`,
			error instanceof Error ? error.message : String(error),
		);
	});
};
