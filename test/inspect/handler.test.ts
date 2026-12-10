import { describe, expect, it } from "bun:test";
import {
	CONTRACT_VERSION,
	type Recording,
	decodeBundle,
	entriesAfter,
	inspectHandler,
	revisionOf,
} from "@lemol/framework/inspect";
import { Effect } from "effect";
import { describeBank } from "../../examples/bank/inspect";

const description = describeBank({ name: "bank" });

const event = (position: number): Recording["entries"][number] => ({
	kind: "event",
	position,
	id: `e-${position}`,
	aggregateType: "Account",
	aggregateId: "alice",
	version: position,
	type: "Deposited",
	schemaVersion: 1,
	at: "2026-01-01T00:00:00.000Z",
	payload: { _tag: "Deposited", id: "alice", amount: "1" },
	correlationId: "c-1",
	causationId: "Deposit",
	actor: null,
	context: {},
});

const recordingOf = (events: number): Recording => ({
	version: CONTRACT_VERSION,
	system: "bank",
	recordedAt: "2026-01-01T00:00:00.000Z",
	values: "masked",
	entries: [
		...Array.from({ length: events }, (_, index) => event(index + 1)),
		{
			kind: "consumer",
			at: "2026-01-01T00:00:00.000Z",
			name: "balances",
			role: "projection",
			position: events,
		},
	],
});

const runtime = { runPromise: Effect.runPromise };

const get = (path: string) => new Request(`http://inspect.test${path}`);

describe("inspectHandler", () => {
	it("answers the description, the recording and both as a bundle", async () => {
		const handler = inspectHandler(
			{ description, recording: Effect.succeed(recordingOf(3)) },
			runtime,
		);

		const described = await handler(get("/description"));
		const recorded = await handler(get("/recording"));
		const bundle = await handler(get("/bundle"));

		expect(described.headers.get("content-type")).toContain("application/json");
		expect(await described.json()).toEqual(
			JSON.parse(JSON.stringify(description)),
		);
		expect(await recorded.json()).toEqual(recordingOf(3));

		const decoded = decodeBundle(await bundle.json());

		expect(decoded.description.name).toBe("bank");
		expect(decoded.recordings[0]?.entries).toHaveLength(4);
	});

	it("gives a reader who holds the log through a position only the rest", async () => {
		const handler = inspectHandler(
			{ description, recording: Effect.succeed(recordingOf(5)) },
			runtime,
		);

		const rest = (await (
			await handler(get("/recording?after=3"))
		).json()) as Recording;

		expect(
			rest.entries.map((entry) =>
				entry.kind === "event" ? entry.position : entry.kind,
			),
		).toEqual([4, 5, "consumer"]);
		expect(entriesAfter(recordingOf(2), 2).entries).toHaveLength(1);
		expect((await handler(get("/recording?after=x"))).status).toBe(400);
		expect((await handler(get("/recording?after=-1"))).status).toBe(400);
	});

	it("reads the store again for every answer", async () => {
		let events = 1;

		const handler = inspectHandler(
			{ description, recording: Effect.sync(() => recordingOf(events)) },
			runtime,
		);

		const before = (await (
			await handler(get("/recording"))
		).json()) as Recording;

		events = 4;

		const after = (await (
			await handler(get("/recording"))
		).json()) as Recording;

		expect(before.entries).toHaveLength(2);
		expect(after.entries).toHaveLength(5);
		expect(revisionOf(before).revision).not.toBe(revisionOf(after).revision);
		expect(revisionOf(after)).toMatchObject({ events: 4, tip: 4 });
	});

	it("holds its revision while nothing happens, whenever it is read", () => {
		const read = (at: string): Recording => ({
			...recordingOf(2),
			recordedAt: at,
			entries: recordingOf(2).entries.map((entry) =>
				entry.kind === "consumer" ? { ...entry, at } : entry,
			),
		});

		expect(revisionOf(read("2026-01-01T00:00:01.000Z")).revision).toBe(
			revisionOf(read("2026-01-01T00:00:09.000Z")).revision,
		);
	});

	it("only reads: any other method is refused, and so is any other path", async () => {
		const handler = inspectHandler(
			{ description, recording: Effect.succeed(recordingOf(1)) },
			runtime,
		);

		for (const method of ["POST", "PUT", "PATCH", "DELETE"]) {
			const response = await handler(
				new Request("http://inspect.test/recording", { method }),
			);

			expect(response.status).toBe(405);
			expect(response.headers.get("allow")).toBe("GET");
		}

		expect((await handler(get("/dispatch"))).status).toBe(404);
		expect((await handler(get("/"))).status).toBe(404);
	});

	it("mounts under a path and answers nothing outside it", async () => {
		const handler = inspectHandler(
			{ description, recording: Effect.succeed(recordingOf(1)) },
			runtime,
			{ basePath: "/_inspect/" },
		);

		expect((await handler(get("/_inspect/description"))).status).toBe(200);
		expect((await handler(get("/description"))).status).toBe(404);
	});

	it("tells nothing of a store that could not be read", async () => {
		const handler = inspectHandler(
			{
				description,
				recording: Effect.fail(new Error("password=hunter2 refused")),
			},
			runtime,
		);

		const response = await handler(get("/recording"));

		expect(response.status).toBe(500);
		expect(await response.text()).not.toContain("hunter2");
	});

	it("lets no other origin read unless one is named", async () => {
		const closed = inspectHandler(
			{ description, recording: Effect.succeed(recordingOf(1)) },
			runtime,
		);

		const open = inspectHandler(
			{ description, recording: Effect.succeed(recordingOf(1)) },
			runtime,
			{ allowOrigin: "http://localhost:4600" },
		);

		expect(
			(await closed(get("/description"))).headers.get(
				"access-control-allow-origin",
			),
		).toBeNull();
		expect(
			(await open(get("/description"))).headers.get(
				"access-control-allow-origin",
			),
		).toBe("http://localhost:4600");
	});

	it("streams a revision at once, and another when the recording moves", async () => {
		let events = 1;

		const handler = inspectHandler(
			{ description, recording: Effect.sync(() => recordingOf(events)) },
			runtime,
			{ pollMillis: 50 },
		);

		const abort = new AbortController();

		const response = await handler(
			new Request("http://inspect.test/stream", { signal: abort.signal }),
		);

		expect(response.headers.get("content-type")).toContain("text/event-stream");

		const reader = response.body!.getReader();
		const decoder = new TextDecoder();

		const next = async () => {
			const chunk = await reader.read();
			const text = decoder.decode(chunk.value);

			return JSON.parse(text.slice(text.indexOf("data: ") + 6)) as {
				events: number;
				tip: number;
			};
		};

		expect(await next()).toMatchObject({ events: 1, tip: 1 });

		events = 3;

		expect(await next()).toMatchObject({ events: 3, tip: 3 });

		abort.abort();
	});
});
