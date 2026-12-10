import { describe, expect, it } from "bun:test";
import {
	isConnectionResetError,
	makeDurableObjectCaller,
	makeDurableObjectSingleCall,
} from "../support/durable-object";

const resetConnection = (): Error =>
	Object.assign(new TypeError("fetch failed"), {
		cause: Object.assign(new Error("read ECONNRESET"), {
			code: "ECONNRESET",
		}),
	});

// The shape the gate actually saw, cut from the recorded log
// (attempt 01M9EVSSRK6P5DMV27J3R4NNBD, output.log:2320-2323): Bun's own
// TypeError with a top-level code and no cause.
const bunResetConnection = (): Error =>
	Object.assign(
		new TypeError(
			"ECONNRESET: The socket connection was closed unexpectedly. For more information, pass `verbose: true` in the second argument to fetch()",
		),
		{ code: "ECONNRESET", errno: 0 },
	);

const objectNameOf = (url: string): string =>
	new URL(url).searchParams.get("do") ?? "";

describe("the Durable Object test harness", () => {
	it("retries a reset connection once on a fresh object", async () => {
		const urls: Array<string> = [];

		let calls = 0;

		const call = makeDurableObjectCaller(
			async (url: string) => {
				urls.push(url);
				calls += 1;

				if (calls === 1) {
					throw resetConnection();
				}

				return Response.json({ ok: true });
			},
			"do-1",
			() => "do-2",
		);

		expect(await call<{ readonly ok: boolean }>("/check/integers")).toEqual({
			ok: true,
		});
		expect(urls).toHaveLength(2);
		expect(objectNameOf(urls[0] ?? "")).toBe("do-1");
		expect(objectNameOf(urls[1] ?? "")).toBe("do-2");
	});

	it("retries the reset shape the gate actually saw", async () => {
		const urls: Array<string> = [];

		let calls = 0;

		const call = makeDurableObjectCaller(
			async (url: string) => {
				urls.push(url);
				calls += 1;

				if (calls === 1) {
					throw bunResetConnection();
				}

				return Response.json({ ok: true });
			},
			"do-1",
			() => "do-2",
		);

		expect(await call<{ readonly ok: boolean }>("/check/integers")).toEqual({
			ok: true,
		});
		expect(urls).toHaveLength(2);
		expect(objectNameOf(urls[1] ?? "")).toBe("do-2");
	});

	it("gives up when the fresh object drops the connection too", async () => {
		const urls: Array<string> = [];

		const call = makeDurableObjectCaller(
			async (url: string) => {
				urls.push(url);

				throw resetConnection();
			},
			"do-1",
			() => "do-2",
		);

		await expect(call("/check/integers")).rejects.toThrow("fetch failed");
		expect(urls).toHaveLength(2);
	});

	it("does not retry an answer from the object, even a failing one", async () => {
		const urls: Array<string> = [];

		const call = makeDurableObjectCaller(
			async (url: string) => {
				urls.push(url);

				return Response.json(
					{ error: { name: "Error", message: "boom" } },
					{ status: 400 },
				);
			},
			"do-1",
			() => "do-2",
		);

		await expect(call("/check/integers")).rejects.toThrow("boom");
		expect(urls).toHaveLength(1);
	});

	it.each([
		"fetch failed upstream",
		"Network connection lost.",
		"statement terminated",
		"Connection refused by policy",
		"process terminated by limit",
	])("never retries a 400 that says %j", async (message) => {
		const urls: Array<string> = [];

		const call = makeDurableObjectCaller(
			async (url: string) => {
				urls.push(url);

				return Response.json(
					{ error: { name: "Error", message } },
					{ status: 400 },
				);
			},
			"do-1",
			() => "do-2",
		);

		await expect(call("/check/integers")).rejects.toThrow(message);
		expect(urls).toHaveLength(1);
	});

	it("keeps a stateful sequence on its object instead of replaying it fresh", async () => {
		const urls: Array<string> = [];

		let calls = 0;

		const single = makeDurableObjectSingleCall(async (url: string) => {
			urls.push(url);
			calls += 1;

			if (calls === 2) {
				throw resetConnection();
			}

			return Response.json({ ok: true });
		}, "do-1");

		expect(await single<{ readonly ok: boolean }>("/exec")).toEqual({
			ok: true,
		});

		const failure = await single("/exec").catch((error: unknown) => error);

		expect(isConnectionResetError(failure)).toBe(true);
		expect(urls).toHaveLength(2);
		expect(urls.every((url) => objectNameOf(url) === "do-1")).toBe(true);
	});

	it("tells a dropped connection apart from any other failure", () => {
		expect(isConnectionResetError(resetConnection())).toBe(true);
		expect(isConnectionResetError(bunResetConnection())).toBe(true);
		expect(
			isConnectionResetError(
				Object.assign(new Error("socket hang up"), { code: "EPIPE" }),
			),
		).toBe(true);
		expect(isConnectionResetError(new RangeError("refused"))).toBe(false);
		expect(isConnectionResetError(new Error("boom"))).toBe(false);
		expect(isConnectionResetError(undefined)).toBe(false);
	});
});
