import { afterAll, describe, expect, it } from "bun:test";
import { join } from "node:path";
import { Miniflare } from "miniflare";

let miniflare: Miniflare | undefined;

const start = async (): Promise<Miniflare> => {
	if (miniflare !== undefined) return miniflare;

	const built = await Bun.build({
		entrypoints: [join(import.meta.dir, "../support/do-preset-worker.ts")],
		target: "browser",
		format: "esm",
		external: ["cloudflare:workers", "node:*"],
	});

	if (!built.success || built.outputs[0] === undefined) {
		throw new AggregateError(built.logs, "Could not bundle the preset worker");
	}

	miniflare = new Miniflare({
		modules: true,
		script: await built.outputs[0].text(),
		compatibilityDate: "2026-01-01",
		compatibilityFlags: ["nodejs_compat"],
		durableObjects: {
			PRESET_DO: { className: "PresetDO", useSQLite: true },
		},
	});

	return miniflare;
};

afterAll(async () => {
	await miniflare?.dispose();
});

interface Outcome {
	readonly email?: string | undefined;
	readonly refused?: unknown;
	readonly events: { readonly count: number; readonly everyEncrypted: boolean };
	readonly snapshots: {
		readonly count: number;
		readonly everyEncrypted: boolean;
	};
}

const call = async (mode: string, object: string): Promise<Outcome> => {
	const response = await (
		await start()
	).dispatchFetch(`http://do.test/?mode=${mode}&do=${object}`);

	return (await response.json()) as Outcome;
};

describe("layerPrivacy on a Durable Object's synchronous storage", () => {
	it("under gdpr() and nothing else, stores each event and snapshot encrypted, and loads it back", async () => {
		expect(await call("preset", "under-preset")).toEqual({
			email: "secret@example.com",
			events: { count: 1, everyEncrypted: true },
			snapshots: { count: 1, everyEncrypted: true },
		});
	});

	it("refuses at start a repository built beside the preset on the same storage, before it writes", async () => {
		const outcome = await call("outside", "beside-preset");

		expect(outcome.events.count).toBe(0);
		expect(outcome.email).toBeUndefined();
		expect(outcome.refused).toContainEqual([
			"outside-preset",
			"Customer",
			"email",
			"GDPR Art. 32(1)(a)",
		]);
	});
});
