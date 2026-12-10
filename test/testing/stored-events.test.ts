import { describe, expect, it } from "bun:test";
import {
	applyProjection,
	defineProjection,
	emptyMetadata,
	on,
} from "@lemol/framework/core";
import { storedEvents } from "@lemol/framework/testing";
import { Effect } from "effect";
import { type AccountEvent, accountSource } from "../../examples/bank/domain";

const history: ReadonlyArray<AccountEvent> = [
	{ _tag: "AccountOpened", id: "acc-1", owner: "Ana" },
	{ _tag: "Deposited", id: "acc-1", amount: 10n },
	{ _tag: "Withdrawn", id: "acc-1", amount: 4n },
];

describe("storedEvents", () => {
	it("fills in what a log would have", () => {
		const log = storedEvents(accountSource, "acc-1", history);

		expect(log.map((stored) => stored.globalSeq)).toEqual([1, 2, 3]);
		expect(log.map((stored) => stored.version)).toEqual([1, 2, 3]);
		expect(log.map((stored) => stored.eventType)).toEqual([
			"AccountOpened",
			"Deposited",
			"Withdrawn",
		]);
		expect(new Set(log.map((stored) => stored.eventId)).size).toBe(3);

		expect(log[1]).toMatchObject({
			aggregateType: "Account",
			aggregateId: "acc-1",
			schemaVersion: 1,
			// Encoded, as a store keeps it: a bigint is a string in JSON.
			payload: { _tag: "Deposited", id: "acc-1", amount: "10" },
			metadata: emptyMetadata,
		});
	});

	it("continues a log it is given, per aggregate", () => {
		const first = storedEvents(accountSource, "acc-1", history.slice(0, 2));

		const second = storedEvents(
			accountSource,
			"acc-2",
			[{ _tag: "AccountOpened", id: "acc-2", owner: "Bia" }],
			{ after: first },
		);

		const third = storedEvents(accountSource, "acc-1", history.slice(2), {
			after: [...first, ...second],
		});

		expect(
			[...first, ...second, ...third].map(
				(stored) =>
					`${stored.globalSeq} ${stored.aggregateId}@${stored.version}`,
			),
		).toEqual(["1 acc-1@1", "2 acc-1@2", "3 acc-2@1", "4 acc-1@3"]);
	});

	it("continues a history of any length", () => {
		const deposits: ReadonlyArray<AccountEvent> = Array.from(
			{ length: 1_000_000 },
			() => ({ _tag: "Deposited", id: "acc-1", amount: 1n }),
		);

		const long = storedEvents(accountSource, "acc-1", deposits);

		const other = storedEvents(
			accountSource,
			"acc-2",
			[{ _tag: "AccountOpened", id: "acc-2", owner: "Bia" }],
			{ after: long },
		);

		const next = storedEvents(accountSource, "acc-1", history.slice(1), {
			after: [...long, ...other],
		});

		expect(
			next.map(
				(stored) =>
					`${stored.globalSeq} ${stored.aggregateId}@${stored.version}`,
			),
		).toEqual(["1000002 acc-1@1000001", "1000003 acc-1@1000002"]);
	});

	it("takes the metadata and time it is given", () => {
		const occurredAt = new Date("2026-01-02T03:04:05Z");

		const metadata = {
			correlationId: "corr-1",
			causationId: "cmd-1",
			actor: "ana",
		};

		const [stored] = storedEvents(accountSource, "acc-1", history, {
			metadata,
			occurredAt,
		});

		expect(stored?.metadata).toEqual(metadata);
		expect(stored?.occurredAt).toEqual(occurredAt);
	});

	it("feeds a projection through applyProjection", async () => {
		const seen: Array<string> = [];

		const projection = defineProjection({
			name: "movements",
			forget: "nothing to do",
			on: [
				on(accountSource, {
					Deposited: (event, stored) =>
						Effect.sync(() => seen.push(`v${stored.version} +${event.amount}`)),
					Withdrawn: (event, stored) =>
						Effect.sync(() => seen.push(`v${stored.version} -${event.amount}`)),
				}),
			],
		});

		const handled = await Effect.runPromise(
			Effect.forEach(storedEvents(accountSource, "acc-1", history), (stored) =>
				applyProjection(projection, stored),
			),
		);

		expect(handled).toEqual([false, true, true]);
		expect(seen).toEqual(["v2 +10", "v3 -4"]);
	});

	it("refuses an event its source cannot encode", () => {
		const bad = { _tag: "Deposited", id: "acc-1", amount: 1 } as never;

		expect(() => storedEvents(accountSource, "acc-1", [bad])).toThrow(
			/cannot encode Deposited for Account acc-1/,
		);
	});
});
