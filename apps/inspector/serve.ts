import { existsSync, readdirSync, statSync, watch } from "node:fs";
import { readFile } from "node:fs/promises";
import { connect } from "node:net";
import * as path from "node:path";
import type { Bundle } from "./app/inspect.ts";

/**
 * The inspector on this machine, over what you name:
 *
 *   bun apps/inspector/serve.ts bundle.json
 *   bun apps/inspector/serve.ts description.json recording.json
 *   bun apps/inspector/serve.ts out/
 *   bun apps/inspector/serve.ts http://localhost:4700/_inspect
 *   bun apps/inspector/serve.ts
 *
 * A file is a bundle, or a description and the recordings of the system it
 * names; a directory is every `*.json` in it; an address is where a running
 * system mounts `inspectHandler`, and is followed. Any number, in any order.
 * With nothing named it shows the bundles of the data directory.
 *
 * It listens on this machine alone, on 4600 or on a free port when that one
 * is taken (`--port` names one, and 0 asks for any), reads a file again when
 * it changes, and with `--open` opens the browser. It can be called from any
 * directory: a path is read from where the command was called.
 */
const USAGE =
	"usage: bun serve.ts [bundle.json | description.json recording.json | directory | http://host/_inspect ...] [--port 4600] [--open]";

const DEFAULT_PORT = 4600;

const fail = (message: string, code = 1): never => {
	console.error(message);
	process.exit(code);
};

const says = (error: unknown): string =>
	error instanceof Error ? error.message : String(error);

const home = import.meta.dirname;

/** Where the command was called from: what a path given to it starts at. */
const calledFrom = process.env.INSPECT_CALLED_FROM ?? process.cwd();

// Bun takes its JSX settings from the directory a command starts in, for the
// app's pages and for the packages they are drawn with alike. Called from
// anywhere else, the command starts itself again here, once, and steps aside.
if (
	process.env.INSPECT_CALLED_FROM === undefined &&
	path.resolve(process.cwd()) !== home
) {
	const here = Bun.spawn(
		[process.execPath, import.meta.filename, ...process.argv.slice(2)],
		{
			cwd: home,
			env: { ...process.env, INSPECT_CALLED_FROM: process.cwd() },
			stdin: "inherit",
			stdout: "inherit",
			stderr: "inherit",
		},
	);

	for (const signal of ["SIGINT", "SIGTERM", "SIGHUP"] as const) {
		process.on(signal, () => here.kill(signal));
	}

	process.exit(await here.exited);
}

const { composeBundles } = await import("./app/compose.ts");
const { to } = await import("./app/links.ts");
const { currentSystems, neverRead, refreshLive, show } =
	await import("./app/live.ts");

const { createInspectorRouter } = await import("./app/router.ts");

const args = process.argv.slice(2);
const named: Array<string> = [];

let asked =
	process.env.PORT === undefined || process.env.PORT === ""
		? undefined
		: Number(process.env.PORT);

let opens = false;

for (let index = 0; index < args.length; index += 1) {
	const arg = args[index] as string;

	if (arg === "--help" || arg === "-h") {
		console.log(USAGE);
		process.exit(0);
	}

	if (arg === "--open") {
		opens = true;
	} else if (arg === "--port" || arg === "-p") {
		index += 1;
		asked = Number(args[index]);
	} else if (arg.startsWith("-")) {
		fail(`${arg} is not an option.\n${USAGE}`, 2);
	} else {
		named.push(arg);
	}
}

if (
	asked !== undefined &&
	(!Number.isInteger(asked) || asked < 0 || asked > 65535)
) {
	fail(`A port is a whole number from 0 to 65535.\n${USAGE}`, 2);
}

const isAddress = (name: string): boolean => /^https?:\/\//.test(name);

const addresses = named.filter(isAddress);

const sources = named
	.filter((name) => !isAddress(name))
	.map((name) => {
		const at = path.resolve(calledFrom, name);

		if (!existsSync(at)) fail(`No such file or directory: ${at}`);

		return { at, directory: statSync(at).isDirectory() };
	});

/** The files named, a directory standing for every `*.json` in it now. */
const files = (): ReadonlyArray<string> =>
	sources.flatMap((source) =>
		source.directory
			? readdirSync(source.at)
					.filter((file) => file.endsWith(".json"))
					.toSorted()
					.map((file) => path.join(source.at, file))
			: [source.at],
	);

const parse = async (file: string) => {
	const name = path.basename(file);

	try {
		return { name, value: JSON.parse(await readFile(file, "utf8")) as unknown };
	} catch (error) {
		throw new Error(`${name} cannot be read as JSON: ${says(error)}`, {
			cause: error,
		});
	}
};

const read = async (): Promise<ReadonlyArray<Bundle>> =>
	composeBundles(await Promise.all(files().map(parse)));

// What is named is all that is shown: the data directory's bundles are for
// when nothing is.
if (named.length > 0) {
	try {
		show(await read());
	} catch (error) {
		// What is wrong with a file is said in a line, not as a stack.
		fail(says(error));
	}
}

if (addresses.length > 0) {
	process.env.INSPECT_LIVE = [process.env.INSPECT_LIVE ?? "", ...addresses]
		.filter((each) => each !== "")
		.join(",");
}

const router = createInspectorRouter();

const listen = (port: number) =>
	Bun.serve({
		// This machine alone: a page here can act on a system it follows, and
		// takes in whatever file is handed to it.
		hostname: "127.0.0.1",
		port,
		// A followed system's stream stays open; its source sends a line every
		// few seconds, well inside this.
		idleTimeout: 60,
		fetch: (request) => router.fetch(request),
	});

/**
 * Whether something answers on the port already. Asked before listening: a
 * program that listens on every address of the machine does not stop another
 * from listening on this one, and the two would then share the port.
 */
const taken = (port: number): Promise<boolean> =>
	new Promise((resolve) => {
		const socket = connect({ host: "127.0.0.1", port });

		socket.once("connect", () => {
			socket.destroy();
			resolve(true);
		});

		socket.once("error", () => resolve(false));
	});

const start = async () => {
	const port = asked ?? DEFAULT_PORT;

	try {
		if (port === 0 || !(await taken(port))) return listen(port);
	} catch (error) {
		if ((error as { code?: string }).code !== "EADDRINUSE") throw error;
	}

	// A port that was asked for is not quietly swapped for another.
	if (asked !== undefined) return fail(`Port ${asked} is taken.`);

	return listen(0);
};

const server = await start();

await refreshLive({ now: true });

const systems = currentSystems();
const only = systems.length === 1 ? systems[0] : undefined;

// The address it is bound to, not `localhost`: that name may reach another
// program listening on the same port over IPv6.
const address = `http://127.0.0.1:${server.port}${only === undefined ? to.home() : to.model(only.slug)}`;

let pending: ReturnType<typeof setTimeout> | undefined;

/** Reads the files again, a moment after the last of a burst of changes. */
const again = () => {
	clearTimeout(pending);

	pending = setTimeout(async () => {
		try {
			const shown = show(await read());

			console.log(
				`Read again: ${shown.map((system) => system.description.name).join(", ") || "nothing"}`,
			);
		} catch (error) {
			// A file half written, or no longer an export: the pages keep
			// showing the last read that held.
			console.error(`Kept what was read before: ${says(error)}`);
		}
	}, 150);
};

// The directory is watched, not the file: an editor that saves by renaming
// leaves a watcher of the file itself looking at the one it replaced.
for (const source of sources) {
	const wanted = source.directory ? undefined : path.basename(source.at);

	watch(source.directory ? source.at : path.dirname(source.at), (_, file) => {
		if (
			file === null ||
			(wanted === undefined ? file.endsWith(".json") : file === wanted)
		) {
			again();
		}
	});
}

// Said once the files are watched: whoever reads the address may change
// one at once.
console.log(`Inspector at ${address}`);

for (const system of systems) {
	const recordings = system.recordings.length;

	console.log(
		`  ${system.description.name}: ${
			system.live === undefined
				? `${recordings} ${recordings === 1 ? "recording" : "recordings"}`
				: "running, followed"
		}`,
	);
}

for (const url of neverRead()) {
	console.log(
		`  ${url} has not answered: it is asked again whenever a page is`,
	);
}

if (systems.length === 0 && neverRead().length === 0) {
	console.log("  nothing named holds a system yet");
}

if (opens) {
	const opener =
		process.platform === "darwin"
			? ["open"]
			: process.platform === "win32"
				? ["cmd", "/c", "start", ""]
				: ["xdg-open"];

	try {
		Bun.spawn([...opener, address], { stdout: "ignore", stderr: "ignore" });
	} catch {
		console.error("No browser could be opened: the address is above.");
	}
}
