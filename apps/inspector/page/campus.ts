import {
	campusSchemaStatements,
	makeCampusPlayground,
} from "../../../examples/campus/playground.ts";
import { layerSqlite } from "../../../src/eventstore-sqlite/sql-js.ts";
import { refuse, runInspector } from "./inspector.tsx";

/**
 * The campus and the inspector in one page: the store is SQLite compiled to
 * WebAssembly, in this page's memory, and the rules decide here. Nothing is
 * sent anywhere, and loading the page again starts the campus afresh.
 */

/**
 * A few moves made before anything is shown, so that there is a log to read
 * and a rule to run into: ana's name is taken, and algebra's one seat too.
 */
const opening: ReadonlyArray<readonly [string, object]> = [
	["register", { id: "u-1", username: "ana" }],
	["register", { id: "u-2", username: "bea" }],
	["course", { id: "algebra", seats: 1 }],
	["join", { student: "u-1", course: "algebra" }],
];

const start = async (): Promise<void> => {
	const playground = await makeCampusPlayground(
		layerSqlite({
			dbPath: ":memory:",
			schemaStatements: campusSchemaStatements(),
			// The build puts the WebAssembly beside the script.
			sqlJs: { locateFile: (file) => `/assets/${file}` },
		}),
	);

	for (const [action, input] of opening) {
		await playground.inspect(
			new Request(`${location.origin}/_inspect/actions/${action}`, {
				method: "POST",
				headers: { "content-type": "application/json" },
				body: JSON.stringify({ input }),
			}),
		);
	}

	await runInspector({ "/_inspect": playground.inspect });
};

start().catch((error: unknown) => {
	refuse(
		"The campus could not be started",
		error instanceof Error ? error.message : String(error),
	);
});
