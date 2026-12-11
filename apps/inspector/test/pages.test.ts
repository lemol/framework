import { describe, expect, it } from "bun:test";
import { existsSync, mkdtempSync, readFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import * as path from "node:path";
import { fileURLToPath } from "node:url";
import { Effect, Schema } from "effect";
import { loadSystems } from "../app/files.ts";
import { decodeBundle, defineAction, inspectHandler } from "../app/inspect.ts";
import { to } from "../app/links.ts";
import { mount } from "../app/live.ts";
import { createInspectorRouter } from "../app/router.ts";
import { pagesOf } from "../scripts/pages.ts";

const router = createInspectorRouter();
const systems = loadSystems();

const get = async (path: string) => {
	const response = await router.fetch(new Request(`http://inspector${path}`));

	return { status: response.status, html: await response.text() };
};

const bank = systems.find((system) => system.slug === "bank");
const customers = systems.find((system) => system.slug === "customers");

describe("the bundles the app ships with", () => {
	it("holds the bank and the customers", () => {
		expect(bank?.recordings.length).toBe(1);
		expect(customers?.recordings.length).toBe(1);
	});
});

describe("every page", () => {
	it("renders, names itself, and links only to pages that exist", async () => {
		const pages = pagesOf(systems);
		const known = new Set(pages);

		expect(pages.length).toBeGreaterThan(30);

		for (const page of pages) {
			const { status, html } = await get(page);

			expect(`${page} ${status}`).toBe(`${page} 200`);
			expect(html).toContain("<h1>");
			expect(html).toContain('<meta name="color-scheme" content="light dark"');

			for (const [, href] of html.matchAll(/href="(\/s\/[^"#]*)/g)) {
				expect(`${page} -> ${href} ${known.has(href as string)}`).toBe(
					`${page} -> ${href} true`,
				);
			}
		}
	});

	it("answers 404 for what the bundle does not hold", async () => {
		for (const page of [
			"/s/nope",
			"/s/bank/aggregates/Nope",
			"/s/bank/r/9",
			"/s/bank/r/1/streams/Account/nobody",
			"/s/bank/r/1/subjects/nobody",
			"/s/bank/r/1/conversations/nope",
		]) {
			expect(`${page} ${(await get(page)).status}`).toBe(`${page} 404`);
		}
	});
});

describe("the model", () => {
	it("draws the diagram on the server, with a table that tells the same edges", async () => {
		const { html } = await get(to.model("bank"));

		expect(html).toContain('class="pele pele-flowchart"');
		expect(html).toContain('data-id="c_OpenAccount"');
		expect(html).toContain('data-node="c_OpenAccount"');
		expect(html).toContain("seen ×3");
	});

	it("draws the same model in lanes", async () => {
		const { html } = await get(to.lanes("bank"));

		expect(html).toContain("pele-eventmodeling");
	});
});

describe("the aggregate", () => {
	it("tells each decision once, with every source it was seen in", async () => {
		const { html } = await get(to.aggregate("bank", "Account"));

		expect(html).toContain("InsufficientFunds");
		expect(html).toContain("ev-recording");
		expect(html).toContain("ev-explored");
		expect(html).toContain("pele-state");
	});
});

describe("the log", () => {
	it("gives every event a row the core links to", async () => {
		const { html } = await get(to.log("bank", "1"));

		for (const event of bank?.recordings[0]?.events ?? []) {
			expect(html).toContain(`id="p${event.position}"`);
			expect(html).toContain(`#p${event.position}"`);
		}
	});

	it("tells a refusal where it happened, though it stored nothing", async () => {
		const { html } = await get(to.log("bank", "1"));

		expect(html).toContain("InsufficientFunds");
		expect(html).toContain("stored nothing");
	});

	it("never shows a personal value of a masked recording", async () => {
		for (const page of pagesOf(systems)) {
			const { html } = await get(page);

			for (const value of [
				"Alice Liddell",
				"Bob Marley",
				'"Alice"',
				"&quot;Alice&quot;",
				"&#34;Alice&#34;",
			]) {
				expect(`${page} ${html.includes(value)}`).toBe(`${page} false`);
			}
		}
	});

	it("draws an erased value as erased", async () => {
		const { html } = await get(to.log("customers", "1"));

		expect(html).toContain("masked is-erased");
		expect(html).toContain("key destroyed");
		expect(html).toContain("h-erased");
		expect(html).toContain("h-sealed");
	});
});

describe("the privacy map", () => {
	it("puts what is left open first", async () => {
		const { html } = await get(to.privacy("customers"));

		expect(html).toContain("personal-data-without-retention");
		expect(html.indexOf("To answer for")).toBeLessThan(
			html.indexOf("Field by field"),
		);
	});
});

describe("the stylesheet", () => {
	it("is served, with the fonts it names", async () => {
		const css = await router.fetch(
			new Request("http://inspector/inspector.css"),
		);

		const text = await css.text();

		expect(css.headers.get("content-type")).toContain("text/css");
		expect(text).toContain("light-dark(");

		for (const [, font] of text.matchAll(/url\("(\/fonts\/[^"]+)"\)/g)) {
			const response = await router.fetch(
				new Request(`http://inspector${font}`),
			);

			expect(`${font} ${response.status}`).toBe(`${font} 200`);
		}
	});
});

describe("a system that is running", () => {
	const bundleOf = (events: number) => {
		const file = JSON.parse(
			readFileSync(new URL("../data/bank.json", import.meta.url), "utf8"),
		) as {
			description: { name: string };
			recordings: Array<{
				system: string;
				entries: Array<{ kind: string; position?: number }>;
			}>;
		};

		const recording = file.recordings[0]!;

		return {
			description: { ...file.description, name: "bank-live" },
			recordings: [
				{
					...recording,
					system: "bank-live",
					entries: recording.entries.filter(
						(entry) =>
							entry.kind !== "event" || (entry.position ?? 0) <= events,
					),
				},
			],
		};
	};

	it("is read again for every page, followed by its stream, and kept when it stops answering", async () => {
		let events = 4;

		const running = Bun.serve({
			port: 0,
			fetch(request) {
				const route = new URL(request.url).pathname;

				if (route === "/_inspect/bundle") {
					return Response.json(bundleOf(events));
				}

				if (route === "/_inspect/stream") {
					return new Response(
						`event: revision\ndata: ${JSON.stringify({ revision: "r1", events, tip: events })}\n\n`,
						{ headers: { "content-type": "text/event-stream" } },
					);
				}

				return new Response("no", { status: 404 });
			},
		});

		process.env.INSPECT_LIVE = `http://localhost:${running.port}/_inspect/`;

		try {
			const home = await get("/");
			const log = await get("/s/bank-live/r/1");

			expect(home.html).toContain('href="/s/bank-live"');
			expect(home.html).toContain("running");
			expect(log.status).toBe(200);
			expect(log.html).toContain('data-live="/s/bank-live/following"');
			expect(log.html).toContain('data-events="4"');
			expect(log.html).toContain("following · tip 4");

			// A file's pages say nothing of following.
			expect((await get("/s/bank/r/1")).html).not.toContain("data-live=");

			const stream = await router.fetch(
				new Request("http://inspector/s/bank-live/following"),
			);

			expect(stream.headers.get("content-type")).toContain("text/event-stream");
			expect(await stream.text()).toContain('"tip":4');
			expect((await get("/s/bank/following")).status).toBe(404);

			events = 9;
			await Bun.sleep(250);

			const moved = await get("/s/bank-live/r/1");

			expect(moved.html).toContain('data-events="9"');
			expect(moved.html).not.toContain(
				log.html.match(/data-revision="([^"]*)"/)?.[0] ?? "none",
			);

			await running.stop(true);
			await Bun.sleep(250);

			const stopped = await get("/s/bank-live/r/1");

			expect(stopped.status).toBe(200);
			expect(stopped.html).toContain('data-reachable="no"');
			expect(stopped.html).toContain('data-events="9"');
			expect((await get("/s/bank-live/following")).status).toBe(502);
		} finally {
			await running.stop(true);
			delete process.env.INSPECT_LIVE;
		}

		expect((await get("/s/bank-live")).status).toBe(404);
	});

	it("says which address has never answered", async () => {
		process.env.INSPECT_LIVE = "http://localhost:9/_inspect";

		try {
			const home = await get("/");

			expect(home.status).toBe(200);
			expect(home.html).toContain("http://localhost:9/_inspect");
			expect(home.html).toContain("has not answered");
		} finally {
			delete process.env.INSPECT_LIVE;
		}
	});
});

describe("a system that runs where the inspector does", () => {
	it("is asked as a function, for its pages, its actions and its stream, with no request sent", async () => {
		const file = decodeBundle(
			JSON.parse(
				readFileSync(new URL("../data/bank.json", import.meta.url), "utf8"),
			),
		);

		const recording = file.recordings[0]!;
		let events = 4;

		const handler = inspectHandler(
			{
				description: { ...file.description, name: "bank-here" },
				recording: Effect.sync(() => ({
					...recording,
					system: "bank-here",
					entries: recording.entries.filter(
						(entry) => entry.kind !== "event" || entry.position <= events,
					),
				})),
			},
			{ runPromise: Effect.runPromise },
			{
				basePath: "/_inspect",
				actions: {
					show: defineAction({
						label: "Show more of the log",
						input: Schema.Struct({ through: Schema.Number }),
						run: ({ through }) =>
							through < events
								? Effect.fail({ _tag: "AlreadyShown" })
								: Effect.sync(() => {
										events = through;

										return { through };
									}),
					}),
				},
			},
		);

		// An address nothing answers at: were a request sent, it would fail.
		const stop = mount("http://nowhere.invalid/_inspect/", handler);

		const post = (through: number) =>
			router.fetch(
				new Request("http://inspector/s/bank-here/act/show", {
					method: "POST",
					body: new URLSearchParams({ through: String(through) }),
				}),
			);

		try {
			const home = await get("/");
			const act = await get("/s/bank-here/act");

			expect(home.html).toContain('href="/s/bank-here"');
			expect(home.html).toContain("running");
			expect(home.html).not.toContain("has not answered");
			expect(act.status).toBe(200);
			expect(act.html).toContain("Show more of the log");
			expect((await get("/s/bank-here/r/1")).html).toContain('data-events="4"');

			const done = await (await post(9)).text();

			expect(done).toContain("is-success");
			expect(done).toContain('value="9"');
			expect((await get("/s/bank-here/r/1")).html).toContain('data-events="9"');

			// The form's address asked for again, without the form: the way back
			// in a page that answers its own navigation, or the address pasted.
			const again = await router.fetch(
				new Request("http://inspector/s/bank-here/act/show"),
			);

			expect(`${again.status} ${again.headers.get("location")}`).toBe(
				"303 /s/bank-here/act",
			);

			const refused = await (await post(2)).text();

			expect(refused).toContain("AlreadyShown");
			expect(refused).toContain("Refused. Nothing was stored.");

			const gone = new AbortController();

			const stream = await router.fetch(
				new Request("http://inspector/s/bank-here/following", {
					signal: gone.signal,
				}),
			);

			const first = await stream.body?.getReader().read();

			gone.abort();

			expect(stream.headers.get("content-type")).toContain("text/event-stream");
			expect(new TextDecoder().decode(first?.value)).toContain('"tip":9');
		} finally {
			stop();
		}

		expect((await get("/s/bank-here")).status).toBe(404);
	});
});

describe("a recording of part of a log", () => {
	const file = decodeBundle(
		JSON.parse(
			readFileSync(new URL("../data/bank.json", import.meta.url), "utf8"),
		),
	);

	const recording = file.recordings[0]!;

	// Each at an address of its own: what an address answered is kept for a
	// moment, and these three would be read as one.
	const shown = async (
		name: string,
		scope: NonNullable<typeof recording.scope>,
	) => {
		const stop = mount(
			`http://${name}.invalid/_inspect/`,
			inspectHandler(
				{
					description: { ...file.description, name },
					recording: Effect.succeed({
						...recording,
						system: name,
						scope,
					}),
				},
				{ runPromise: Effect.runPromise },
				{ basePath: "/_inspect" },
			),
		);

		try {
			return (await get(`/s/${name}/r/1`)).html;
		} finally {
			stop();
		}
	};

	it("says on its pages which part it is, and where the whole log stood", async () => {
		expect(await shown("bank-latest", { last: 200, tip: 187219 })).toContain(
			"part of the log: latest 200 events, log at 187,219",
		);

		expect(
			await shown("bank-stream", {
				streams: [{ aggregateType: "Account", aggregateId: "alice" }],
				tip: 9,
			}),
		).toContain("part of the log: Account/alice, log at 9");

		expect(
			await shown("bank-both", {
				streams: [{ aggregateType: "Account" }, { aggregateType: "Customer" }],
				last: 1,
				tip: 9,
			}),
		).toContain("part of the log: latest 1 event of 2 streams, log at 9");
	});

	it("says nothing of the kind for a whole log", async () => {
		expect((await get(to.log("bank", "1"))).html).not.toContain(
			"part of the log",
		);
	});

	it("says a stream told with phases and no states was folded, and its states not told", async () => {
		const account = recording.entries.find(
			(entry) => entry.kind === "event" && entry.state !== undefined,
		);

		if (account?.kind !== "event") throw new Error("no event with a state");

		const stop = mount(
			"http://bank-phases.invalid/_inspect/",
			inspectHandler(
				{
					description: { ...file.description, name: "bank-phases" },
					recording: Effect.succeed({
						...recording,
						system: "bank-phases",
						entries: recording.entries.map((entry) => {
							if (entry.kind !== "event") return entry;

							const { state: _state, ...told } = entry;

							return told;
						}),
					}),
				},
				{ runPromise: Effect.runPromise },
				{ basePath: "/_inspect" },
			),
		);

		try {
			const { html } = await get(
				`/s/bank-phases/r/1/streams/${account.aggregateType}/${account.aggregateId}`,
			);

			expect(html).toContain("The recording tells no state for this stream.");
			expect(html).toContain("Not told.");
			expect(html).not.toContain("Not folded.");
			expect(html).not.toContain("No state was folded");
		} finally {
			stop();
		}
	});

	it("draws no gap where an event's time and its position disagree", async () => {
		const strata = (html: string) => html.split('class="gap ').length;

		const events = recording.entries.filter((entry) => entry.kind === "event");
		const [first, second] = [events[0]!, events[1]!];

		// Told in order of time, the second event before the first.
		const swapped = recording.entries.map((entry) =>
			entry === first ? second : entry === second ? first : entry,
		);

		const stop = mount(
			"http://bank-swapped.invalid/_inspect/",
			inspectHandler(
				{
					description: { ...file.description, name: "bank-swapped" },
					recording: Effect.succeed({
						...recording,
						system: "bank-swapped",
						entries: swapped,
					}),
				},
				{ runPromise: Effect.runPromise },
				{ basePath: "/_inspect" },
			),
		);

		try {
			expect(strata((await get("/s/bank-swapped/r/1")).html)).toBe(
				strata((await get(to.log("bank", "1"))).html),
			);
		} finally {
			stop();
		}
	});

	it("draws the positions it leaves out as one bed, not one stratum each", async () => {
		const last = Math.max(
			...recording.entries.map((entry) =>
				entry.kind === "event" ? entry.position : 0,
			),
		);

		const html = await shown("bank-far", { last: 200, tip: 187219 });

		expect(html).toContain(
			`${last + 1} to 187219 are not part of this recording`,
		);
		expect(html).toContain(`to ${last} of 187219`);
		expect(html.split('class="gap ').length).toBeLessThan(50);
	});
});

describe("a system mounted here that has nothing to show yet", () => {
	it("is not told as an address that never answered", async () => {
		// A fork before anything was forked: its handler is there, and empty.
		const stop = mount("http://nowhere.invalid/_fork", async () =>
			Promise.resolve(new Response("Nothing was forked yet", { status: 404 })),
		);

		try {
			const home = await get("/");

			expect(home.status).toBe(200);
			expect(home.html).not.toContain("has not answered");
			expect(home.html).not.toContain("nowhere.invalid");
		} finally {
			stop();
		}
	});
});

describe("a system opened from the home page", () => {
	const file = readFileSync(
		new URL("../data/bank.json", import.meta.url),
		"utf8",
	);

	const bundle = JSON.parse(file) as {
		description: { name: string };
		recordings: Array<{ system: string }>;
	};

	const send = async (
		files: ReadonlyArray<readonly [string, unknown]>,
		headers: Record<string, string> = {},
	) => {
		const form = new FormData();

		for (const [name, value] of files) {
			form.append(
				"bundle",
				new File(
					[typeof value === "string" ? value : JSON.stringify(value)],
					name,
					{ type: "application/json" },
				),
			);
		}

		const response = await router.fetch(
			new Request("http://inspector/open", {
				method: "POST",
				body: form,
				headers,
			}),
		);

		return {
			status: response.status,
			location: response.headers.get("location"),
			html: await response.text(),
		};
	};

	it("is offered where a server answers", async () => {
		const home = await get("/");

		expect(home.html).toContain('action="/open"');
		expect(home.html).toContain('enctype="multipart/form-data"');
	});

	it("takes a bundle, or a description and its recordings, and shows it like any other", async () => {
		const whole = await send([
			[
				"mine.json",
				{
					description: { ...bundle.description, name: "mine" },
					recordings: [{ ...bundle.recordings[0], system: "mine" }],
				},
			],
		]);

		expect(whole.status).toBe(303);
		expect(whole.location).toBe("/s/mine");
		expect((await get("/s/mine")).status).toBe(200);
		expect((await get("/s/mine/r/1")).status).toBe(200);
		expect((await get("/")).html).toContain("opened here");

		// The parts, in the order a reader happened to pick them.
		const parts = await send([
			["recording.json", { ...bundle.recordings[0], system: "parts" }],
			["description.json", { ...bundle.description, name: "parts" }],
		]);

		expect(parts.status).toBe(303);
		expect(parts.location).toBe("/s/parts");
		expect((await get("/s/parts/r/1")).status).toBe(200);
	});

	it("says why a file was not opened, and holds nothing of it", async () => {
		const stray = await send([
			["stray.json", { ...bundle.recordings[0], system: "nowhere" }],
		]);

		expect(stray.status).toBe(400);
		expect(stray.html).toContain(
			"stray.json records nowhere, which nothing given here describes.",
		);

		const broken = await send([["broken.json", "{ not json"]]);

		expect(broken.status).toBe(400);
		expect(broken.html).toContain("broken.json is not JSON.");

		const other = await send([["other.json", { hello: "world" }]]);

		expect(other.status).toBe(400);
		expect(other.html).toContain(
			"neither a bundle, a description nor a recording",
		);

		const malformed = await send([
			["bad.json", { description: { name: "bad" }, recordings: [] }],
		]);

		expect(malformed.status).toBe(400);
		expect(malformed.html).toContain(
			"bad.json does not hold what an export writes",
		);
		expect((await get("/s/bad")).status).toBe(404);
		expect((await send([])).status).toBe(400);
	});

	it("is taken only from this inspector's own pages", async () => {
		const foreign = await send([["mine.json", bundle]], {
			origin: "http://elsewhere.test",
		});

		expect(foreign.status).toBe(403);
	});
});

describe("a report of one's own system", () => {
	it("is written as files from a bundle, with nothing in them that needs a server", async () => {
		const out = mkdtempSync(path.join(tmpdir(), "inspector-report-test-"));

		try {
			const made = Bun.spawnSync(
				[
					"bun",
					fileURLToPath(new URL("../report.ts", import.meta.url)),
					fileURLToPath(new URL("../data/customers.json", import.meta.url)),
					"--out",
					out,
				],
				{ stdout: "pipe", stderr: "pipe" },
			);

			expect(made.exitCode).toBe(0);

			const home = readFileSync(path.join(out, "index.html"), "utf8");

			expect(home).toContain("customers");
			expect(home).not.toContain('action="/open"');
			expect(existsSync(path.join(out, "s/customers/index.html"))).toBe(true);
			expect(existsSync(path.join(out, "s/bank"))).toBe(false);
		} finally {
			rmSync(out, { recursive: true, force: true });
		}
	}, 30_000);
});

describe("a system that lets an inspector act", () => {
	it("draws a form for each action, sends what was typed as the action's input, and shows what came of it", async () => {
		const asked: Array<{ name: string; body: unknown }> = [];
		const file = readFileSync(
			new URL("../data/bank.json", import.meta.url),
			"utf8",
		);

		const bundle = JSON.parse(file) as {
			description: { name: string };
			recordings: Array<{ system: string }>;
		};

		const running = Bun.serve({
			port: 0,
			async fetch(request) {
				const route = new URL(request.url).pathname;

				if (route === "/_inspect/bundle") {
					return Response.json({
						description: { ...bundle.description, name: "playground" },
						recordings: [{ ...bundle.recordings[0], system: "playground" }],
					});
				}

				if (route === "/_inspect/actions") {
					return Response.json({
						actions: [
							{
								name: "dispatch",
								label: "Dispatch a command",
								changes: true,
								dryRun: true,
								forms: [
									{
										type: "Deposit",
										fields: [
											{ path: "id", type: "string", optional: false },
											{ path: "amount", type: "bigint", optional: false },
											{ path: "note", type: "string", optional: true },
											{ path: "count", type: "number", optional: false },
											{
												path: "limit",
												type: "number | undefined",
												optional: true,
											},
											{ path: "urgent", type: "boolean", optional: false },
											// Neither text nor a number: typed as JSON.
											{ path: "by", type: "Person | Agent", optional: true },
											{ path: "tags", type: "string[]", optional: true },
											{ path: "score", type: "1 | 2 | 3", optional: true },
											{ path: "when", type: "Date", optional: true },
										],
									},
								],
							},
							{
								name: "verify",
								label: "Verify the log",
								changes: false,
								dryRun: false,
								forms: [{ fields: [] }],
							},
						],
					});
				}

				if (
					route.startsWith("/_inspect/actions/") &&
					request.method === "POST"
				) {
					const name = route.slice("/_inspect/actions/".length);
					const body = (await request.json()) as { dryRun?: boolean };

					asked.push({ name, body });

					return Response.json(
						name === "verify"
							? { status: "done", dryRun: false, result: { status: "sound" } }
							: body.dryRun === true
								? {
										status: "refused",
										dryRun: true,
										error: "InsufficientFunds",
									}
								: {
										status: "done",
										dryRun: false,
										result: { accepted: true, spec: "a\n\t.given([])" },
									},
					);
				}

				return new Response("no", { status: 404 });
			},
		});

		process.env.INSPECT_LIVE = `http://localhost:${running.port}/_inspect`;

		const post = async (
			path: string,
			fields: Record<string, string>,
			headers: Record<string, string> = {},
		) => {
			const response = await router.fetch(
				new Request(`http://inspector${path}`, {
					method: "POST",
					headers: {
						"content-type": "application/x-www-form-urlencoded",
						...headers,
					},
					body: new URLSearchParams(fields).toString(),
				}),
			);

			return { status: response.status, html: await response.text() };
		};

		try {
			const model = await get("/s/playground");
			const page = await get("/s/playground/act");

			expect(model.html).toContain('href="/s/playground/act"');
			expect(page.status).toBe(200);
			expect(page.html).toContain(
				'action="/s/playground/act/dispatch#dispatch-Deposit"',
			);
			expect(page.html).toContain('name="amount"');
			expect(page.html).toContain('pattern="-?[0-9]+"');
			expect(page.html.split('placeholder="as JSON"').length).toBe(4);
			expect(page.html).toContain("Try, storing nothing");
			expect(page.html).toContain("stores nothing");

			const done = await post("/s/playground/act/dispatch", {
				_type: "Deposit",
				id: "alice",
				amount: "100",
				note: "",
				count: "2",
				limit: "7",
				urgent: "on",
				by: '{"_tag":"Person","name":"alice"}',
				tags: '["a","b"]',
				score: "2",
				// Not JSON: sent as the text it is.
				when: "2026-12-11T10:00:00Z",
			});

			expect(done.status).toBe(200);
			expect(asked[0]).toEqual({
				name: "dispatch",
				body: {
					input: {
						_tag: "Deposit",
						id: "alice",
						amount: "100",
						count: 2,
						limit: 7,
						urgent: true,
						by: { _tag: "Person", name: "alice" },
						tags: ["a", "b"],
						score: 2,
						when: "2026-12-11T10:00:00Z",
					},
					dryRun: false,
				},
			});
			expect(done.html).toContain("See the log");
			expect(done.html).toContain(".given([])");
			expect(done.html).toContain('value="alice"');

			const tried = await post("/s/playground/act/dispatch", {
				_type: "Deposit",
				id: "bob",
				amount: "5",
				count: "1",
				_dry: "1",
			});

			expect(asked[1]?.body).toMatchObject({
				dryRun: true,
				input: { urgent: false },
			});
			expect(tried.html).toContain("InsufficientFunds");
			expect(tried.html).toContain("It would be refused. Nothing was stored.");

			const verified = await post("/s/playground/act/verify", {});

			expect(verified.html).toContain("sound");

			// Another site's form says where it came from, and is not sent on.
			const foreign = await post(
				"/s/playground/act/verify",
				{},
				{ origin: "http://evil.test" },
			);

			expect(foreign.status).toBe(403);
			expect(asked).toHaveLength(3);
			expect((await post("/s/playground/act/nope", {})).status).toBe(404);
			expect((await post("/s/bank/act/verify", {})).status).toBe(404);
			expect((await get("/s/bank/act")).status).toBe(404);
		} finally {
			await running.stop(true);
			delete process.env.INSPECT_LIVE;
		}
	});
});
