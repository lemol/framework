import { run } from "remix/bun-hmr";

run("./server.ts", {
	transforms: ["remix/component-hmr/bun-hmr", "./hmr-jsx.ts"],
});
