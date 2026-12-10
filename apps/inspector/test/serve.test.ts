import { afterEach, describe, expect, it } from "bun:test";
import { copyFileSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import * as path from "node:path";

const root = path.resolve(import.meta.dirname, "..");

const bundle = (name: string) => path.join(root, "data", `${name}.json`);

const cleanups: Array<() => void> = [];

afterEach(() => {
	for (const cleanup of cleanups.splice(0)) cleanup();
});

const scratch = () => {
	const directory = mkdtempSync(path.join(tmpdir(), "inspector-serve-"));

	cleanups.push(() => rmSync(directory, { recursive: true, force: true }));

	return directory;
};

const run = (...args: ReadonlyArray<string>) => runFrom(root, ...args);

const runFrom = (cwd: string, ...args: ReadonlyArray<string>) => {
	const served = Bun.spawn(["bun", path.join(root, "serve.ts"), ...args], {
		cwd,
		env: { ...process.env, NODE_ENV: "test", INSPECT_LIVE: "", PORT: "" },
		stdout: "pipe",
		stderr: "pipe",
	});

	cleanups.push(() => served.kill());

	return served;
};

/** The address the command prints once it listens. */
const addressOf = async (served: ReturnType<typeof run>) => {
	const decoder = new TextDecoder();
	const reader = served.stdout.getReader();
	let said = "";

	for (;;) {
		const { done, value } = await reader.read();

		if (done) {
			throw new Error(`The command stopped before it listened: ${said}`);
		}

		said += decoder.decode(value);

		const found = /Inspector at (http:\/\/127\.0\.0\.1:\d+)(\S*)/.exec(said);

		if (found !== null) return { origin: found[1] as string, page: found[2] };
	}
};

const home = async (origin: string) => (await fetch(`${origin}/`)).text();

const until = async (holds: () => Promise<boolean>) => {
	for (let tries = 0; tries < 100; tries += 1) {
		if (await holds()) return true;

		await Bun.sleep(50);
	}

	return false;
};

describe("the serve command", () => {
	it("shows the file it is given and nothing else, and reads it again when it changes", async () => {
		const file = path.join(scratch(), "mine.json");

		copyFileSync(bundle("customers"), file);

		const { origin, page } = await addressOf(run(file, "--port", "0"));

		// One system: the address is that system's.
		expect(page).toBe("/s/customers");

		const first = await home(origin);

		expect(first).toContain('href="/s/customers"');
		expect(first).not.toContain('href="/s/bank"');

		copyFileSync(bundle("bank"), file);

		expect(
			await until(async () => (await home(origin)).includes('href="/s/bank"')),
		).toBe(true);

		// A file that stops being an export leaves the last read standing.
		writeFileSync(file, "{");
		await Bun.sleep(400);

		expect(await home(origin)).toContain('href="/s/bank"');
	});

	it("shows every bundle of a directory, one added later among them", async () => {
		const directory = scratch();

		copyFileSync(bundle("bank"), path.join(directory, "a.json"));

		const { origin, page } = await addressOf(run(directory, "--port", "0"));

		expect(page).toBe("/s/bank");

		copyFileSync(bundle("retention"), path.join(directory, "b.json"));

		expect(
			await until(async () => {
				const html = await home(origin);

				return (
					html.includes('href="/s/bank"') &&
					html.includes('href="/s/retention"')
				);
			}),
		).toBe(true);
	});

	it("is called from any directory, a path read from there", async () => {
		const directory = scratch();

		copyFileSync(bundle("retention"), path.join(directory, "mine.json"));

		const { origin, page } = await addressOf(
			runFrom(directory, "mine.json", "--port", "0"),
		);

		expect(page).toBe("/s/retention");
		expect((await fetch(`${origin}${page}`)).status).toBe(200);
	});

	it("refuses a taken port that was asked for, and finds another when none was", async () => {
		// Held on every address of the machine: listening on one of them is
		// not refused, so the command has to look first. When something else
		// holds the port already, it is taken all the same.
		const hold = (port: number) => {
			try {
				const holder = Bun.serve({
					hostname: "0.0.0.0",
					port,
					fetch: () => new Response("held"),
				});

				cleanups.push(() => void holder.stop(true));

				return holder.port;
			} catch {
				return port;
			}
		};

		const held = hold(0);
		const refused = run(bundle("bank"), "--port", String(held));

		expect(await refused.exited).toBe(1);

		expect(await new Response(refused.stderr).text()).toContain(
			`Port ${held} is taken.`,
		);

		const usual = hold(4600);
		const { origin } = await addressOf(run(bundle("bank")));

		expect(origin).not.toBe(`http://127.0.0.1:${usual}`);
		expect(await home(origin)).toContain('href="/s/bank"');
	});

	it("says in a line what is wrong with what it is given", async () => {
		const directory = scratch();
		const stray = path.join(directory, "stray.json");

		writeFileSync(stray, JSON.stringify({ hello: "world" }));

		for (const [args, says] of [
			[[path.join(directory, "absent.json")], "No such file or directory"],
			[
				[stray],
				"stray.json is neither a bundle, a description nor a recording.",
			],
			[[bundle("bank"), "--port", "seventy"], "A port is a whole number"],
			[["--loud"], "--loud is not an option."],
		] as const) {
			const served = run(...args);
			const code = await served.exited;
			const error = await new Response(served.stderr).text();

			expect(code).not.toBe(0);
			expect(error).toContain(says);
			expect(error).not.toContain("    at ");
		}
	});
});
