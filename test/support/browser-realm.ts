/**
 * Runs a bundle built for a browser where a browser's globals are all there
 * is: `Buffer`, `process` and the rest of Node's are taken away before the
 * bundle loads. Run as `bun browser-realm.ts <wasm> <bundle>`; prints the
 * bundle's `outcome` as JSON.
 */
import { argv } from "node:process";

const [wasm, bundle] = argv.slice(2);

if (wasm === undefined || bundle === undefined) {
	throw new Error("usage: browser-realm.ts <wasm> <bundle>");
}

const print = console.log.bind(console);

Object.assign(globalThis, { __sqlWasm: await Bun.file(wasm).bytes() });

for (const name of [
	"Buffer",
	"process",
	"global",
	"setImmediate",
	"clearImmediate",
]) {
	Reflect.deleteProperty(globalThis, name);
}

const { outcome } = (await import(bundle)) as {
	readonly outcome: Promise<unknown>;
};

print(JSON.stringify(await outcome));
