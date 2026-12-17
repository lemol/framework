import { createInspectorRouter } from "./app/router.ts";

const router = createInspectorRouter();

const server = Bun.serve({
	port: Number(process.env.PORT) || 4600,
	// A followed system's stream stays open; its source sends a line every few
	// seconds, well inside this.
	idleTimeout: 60,
	fetch(request) {
		return router.fetch(request);
	},
});

console.log(`Inspector running at http://localhost:${server.port}`);

if (process.env["REMIX_BUN_HMR"] === "1") {
	(await import("remix/bun-hmr/runtime")).emitServerReady();
}
