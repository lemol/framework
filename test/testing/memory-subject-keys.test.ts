import { describe, expect, test } from "bun:test";
import {
	type StoredEvent,
	applyProjection,
	defineProjection,
	eventPayloadContext,
	on,
} from "@lemol/framework/core";
import { SubjectKeys, encrypted } from "@lemol/framework/privacy";
import {
	makeMemorySubjectKeys,
	specify,
	storedEvents,
} from "@lemol/framework/testing";
import { Effect, Layer } from "effect";
import {
	type AccountEvent,
	accountSource,
	decideAccount,
	evolveAccount,
	initialAccount,
} from "../../examples/bank/domain";

const protectedAccount = { ...accountSource, protect: encrypted() } as const;

const opened: AccountEvent = {
	_tag: "AccountOpened",
	id: "acc-1",
	owner: "Ada Lovelace",
};

/** The rows a store would hold: encoded, then sealed under the keys given. */
const sealed = (events: ReadonlyArray<AccountEvent>) =>
	Effect.gen(function* () {
		const transform =
			yield* protectedAccount.protect.bind(protectedAccount).transform;

		return yield* Effect.forEach(
			storedEvents(accountSource, "acc-1", events),
			(stored) =>
				Effect.map(
					transform.encode(stored.payload, eventPayloadContext(stored)),
					(payload): StoredEvent => ({
						...stored,
						payload: payload as StoredEvent["payload"],
					}),
				),
		);
	});

/** A read model in memory, over the sealed source: who holds each account. */
const holders = () => {
	const rows = new Map<string, string>();

	const projection = defineProjection({
		name: "holders",
		on: [
			on(protectedAccount, {
				AccountOpened: (event) =>
					Effect.sync(() => rows.set(event.id, event.owner)),
			}),
		],
		forget: (subject) => Effect.sync(() => rows.delete(subject)),
	});

	return { rows, projection };
};

describe("makeMemorySubjectKeys", () => {
	test("seals and opens a protected model's events with no store", async () => {
		const { rows, projection } = holders();

		const log = await Effect.runPromise(
			Effect.gen(function* () {
				const log = yield* sealed([opened]);

				for (const stored of log) yield* applyProjection(projection, stored);

				return log;
			}).pipe(
				Effect.provide(Layer.succeed(SubjectKeys, makeMemorySubjectKeys())),
			),
		);

		expect(JSON.stringify(log[0]?.payload)).not.toContain("Ada Lovelace");
		expect(rows.get("acc-1")).toBe("Ada Lovelace");
	});

	test("the same fixed bytes open what another instance sealed", async () => {
		const log = await Effect.runPromise(
			sealed([opened]).pipe(
				Effect.provide(Layer.succeed(SubjectKeys, makeMemorySubjectKeys())),
			),
		);

		const { rows, projection } = holders();

		await Effect.runPromise(
			Effect.forEach(log, (stored) => applyProjection(projection, stored)).pipe(
				Effect.provide(Layer.succeed(SubjectKeys, makeMemorySubjectKeys())),
			),
		);

		expect(rows.get("acc-1")).toBe("Ada Lovelace");
	});

	test("a destroyed subject reads erased and cannot be written again", async () => {
		const keys = makeMemorySubjectKeys();
		const { rows, projection } = holders();

		const outcome = await Effect.runPromise(
			Effect.gen(function* () {
				const log = yield* sealed([opened]);

				yield* keys.destroy("acc-1");

				for (const stored of log) yield* applyProjection(projection, stored);

				const status = yield* keys.status("acc-1");
				const again = yield* Effect.flip(keys.keyFor("acc-1"));

				return { status, again };
			}).pipe(Effect.provide(Layer.succeed(SubjectKeys, keys))),
		);

		expect(rows.get("acc-1")).toBe("");
		expect(outcome.status.state).toBe("destroyed");
		expect(outcome.again).toMatchObject({
			_tag: "SubjectForgotten",
			subject: "acc-1",
		});
	});

	test("a key of the caller's bytes, and one per subject", async () => {
		const bytes = new Uint8Array(32).fill(9);
		const keys = makeMemorySubjectKeys({ key: bytes });

		const [a, b] = await Effect.runPromise(
			Effect.all([keys.keyFor("acc-1"), keys.keyFor("acc-2")]),
		);

		expect(a?.key).toEqual(bytes);
		expect(a?.keyId).not.toBe(b?.keyId);
		expect(await Effect.runPromise(keys.keyFor("acc-1"))).toEqual(a);
	});

	test("refuses a key that is not 32 bytes", () => {
		expect(() => makeMemorySubjectKeys({ key: new Uint8Array(16) })).toThrow(
			/32 bytes/,
		);
	});
});

describe("specify over a model with declared fields", () => {
	test("is unchanged: the holder's name is a value like any other", () => {
		specify(
			{ initial: initialAccount, evolve: evolveAccount, decide: decideAccount },
			"acc-1",
		)
			.given([])
			.when({ _tag: "OpenAccount", id: "acc-1", owner: "Ada Lovelace" })
			.thenEmits([opened]);
	});
});
