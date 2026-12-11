import { makeCampusPlayground } from "../../../examples/campus/playground.ts";
import { runInspector } from "./inspector.tsx";
import { begin, openInPage, play } from "./system.ts";

/**
 * The campus and the inspector in one page: the store is SQLite compiled to
 * WebAssembly, in this page's memory, and the rules decide here. Nothing is
 * sent anywhere, and loading the page again starts the campus afresh.
 */
begin("The campus", async () => {
	const playground = await makeCampusPlayground(openInPage);

	// ana's name is taken, and algebra's one seat too.
	await play(playground.inspect, "/_inspect", [
		["register", { id: "u-1", username: "ana" }],
		["register", { id: "u-2", username: "bea" }],
		["course", { id: "algebra", seats: 1 }],
		["join", { student: "u-1", course: "algebra" }],
	]);

	await runInspector({ "/_inspect": playground.inspect });
});
