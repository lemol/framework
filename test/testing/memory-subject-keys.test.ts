import { describe, expect, test } from "bun:test";
import {
	type StoredEvent,
	applyProjection,
	defineProjection,
	eventPayloadContext,
	on,
} from "@lemol/framework/core";
import { SqliteAsyncDatabase } from "@lemol/framework/eventstore-sqlite";
import { SubjectKeys, encrypted } from "@lemol/framework/privacy";
import {
	installSqliteAsyncSubjectKeys,
	layerSqliteAsyncSubjectKeys,
} from "@lemol/framework/privacy-sqlite";
import {
	makeMemorySubjectKeys,
	specify,
	storedEvents,
} from "@lemol/framework/testing";
import { DateTime, Effect, Layer } from "effect";
import {
	type AccountEvent,
	accountSource,
	decideAccount,
	evolveAccount,
	initialAccount,
} from "../../examples/bank/domain";
import { sqliteDrivers } from "../support/sqlite";
import { wrapLayer } from "../support/subject-keys-suite";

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

	test("a subject any string names is forgotten, whatever its characters", async () => {
		const keys = makeMemorySubjectKeys();

		for (const subject of [
			"\uFEFFacc-1",
			"acc-\uD800",
			"acc-1\u0000",
			"é-acc",
		]) {
			const key = await Effect.runPromise(keys.keyFor(subject));

			expect(await Effect.runPromise(keys.subjectOf(key.keyId, 1))).toBe(
				subject,
			);

			await Effect.runPromise(keys.destroy(subject));

			const opened = await Effect.runPromise(
				Effect.flip(keys.open(key.keyId, key.version)),
			);

			expect(opened).toMatchObject({ _tag: "SubjectForgotten", subject });
		}
	});

	test("a key id or version it never gave is not opened", async () => {
		const keys = makeMemorySubjectKeys();
		const key = await Effect.runPromise(keys.keyFor("acc-1"));

		const bad = await Effect.runPromise(Effect.flip(keys.open("bad", 1)));
		const later = await Effect.runPromise(
			Effect.flip(keys.open(key.keyId, 999)),
		);

		const zero = await Effect.runPromise(Effect.flip(keys.open(key.keyId, 0)));

		expect(bad).toMatchObject({ _tag: "StorageError" });
		expect(later).toMatchObject({ _tag: "StorageError" });
		expect(zero).toMatchObject({ _tag: "StorageError" });
		expect(await Effect.runPromise(keys.subjectOf(key.keyId, 999))).toBe(
			undefined,
		);
		expect(await Effect.runPromise(keys.subjectOf("bad", 1))).toBe(undefined);

		const rotated = await Effect.runPromise(keys.rotateSubject("acc-1"));

		expect(rotated.version).toBe(2);
		expect(await Effect.runPromise(keys.open(key.keyId, 2))).toEqual(
			rotated.key,
		);
	});

	test("a key past its end reads erased, and a sweep destroys it", async () => {
		const keys = makeMemorySubjectKeys();
		const now = DateTime.makeUnsafe(Date.now());
		const past = DateTime.subtract(now, { minutes: 1 });
		const future = DateTime.add(now, { days: 1 });

		const ending = await Effect.runPromise(
			keys.keyFor("acc-ending", { expiresAt: future }),
		);

		// Minted past its end, as the stored service mints it; the next use
		// destroys it.
		await Effect.runPromise(keys.keyFor("acc-ended", { expiresAt: past }));

		const ended = await Effect.runPromise(
			keys.keyFor("acc-ended").pipe(Effect.flip),
		);

		expect(ended).toMatchObject({ _tag: "SubjectForgotten" });

		const status = await Effect.runPromise(keys.status("acc-ending"));

		expect(status).toEqual({
			state: "active",
			keyId: ending.keyId,
			version: 1,
			expiresAt: DateTime.toEpochMillis(future),
		});

		const swept = await Effect.runPromise(
			keys.sweepExpired(DateTime.add(future, { minutes: 1 })),
		);

		expect(swept).toEqual({ destroyed: 1 });
		expect((await Effect.runPromise(keys.status("acc-ending"))).state).toBe(
			"destroyed",
		);
		expect(
			await Effect.runPromise(
				Effect.flip(keys.open(ending.keyId, ending.version)),
			),
		).toMatchObject({ _tag: "SubjectForgotten", subject: "acc-ending" });
		expect(
			await Effect.runPromise(
				keys.sweepExpired(DateTime.add(future, { days: 1 })),
			),
		).toEqual({ destroyed: 0 });
	});

	test("the bytes stay fixed whatever a caller does to those it was given", async () => {
		const bytes = new Uint8Array(32).fill(9);
		const keys = makeMemorySubjectKeys({ key: bytes });
		const first = await Effect.runPromise(keys.keyFor("acc-1"));

		first.key.fill(0);
		bytes.fill(0);

		const again = await Effect.runPromise(keys.keyFor("acc-1"));
		const opened = await Effect.runPromise(keys.open(again.keyId, 1));

		expect(again.key).toEqual(new Uint8Array(32).fill(9));
		expect(opened).toEqual(new Uint8Array(32).fill(9));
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

/**
 * The same calls on the stored service, over SQLite in memory, and on the
 * memory keys: each answers the same way, success or the failure's tag.
 */
describe("makeMemorySubjectKeys answers as the stored service does", () => {
	const sequence = (keys: {
		readonly keyFor: SubjectKeys["keyFor"];
		readonly open: SubjectKeys["open"];
		readonly destroy: SubjectKeys["destroy"];
	}) =>
		Effect.gen(function* () {
			const outcome = <A, E extends { readonly _tag: string }>(
				effect: Effect.Effect<A, E>,
			) =>
				Effect.map(Effect.result(effect), (result) =>
					result._tag === "Success" ? "Success" : result.failure._tag,
				);

			const past = DateTime.subtract(DateTime.makeUnsafe(Date.now()), {
				minutes: 1,
			});

			const mintedPast = yield* outcome(
				keys.keyFor("ended", { expiresAt: past }),
			);

			const usedPast = yield* outcome(keys.keyFor("ended"));
			const kept = yield* keys.keyFor("kept");

			yield* keys.destroy("kept");

			const destroyedV1 = yield* outcome(keys.open(kept.keyId, 1));
			const unissuedV2 = yield* outcome(keys.open(kept.keyId, 2));

			return { mintedPast, usedPast, destroyedV1, unissuedV2 };
		});

	test("on minting past its end, and on a version after a destroy", async () => {
		const [, open] = sqliteDrivers[0] as (typeof sqliteDrivers)[number];
		const handle = open();

		try {
			const db = Layer.succeed(SqliteAsyncDatabase, handle.asyncDb);

			await Effect.runPromise(
				Effect.provide(installSqliteAsyncSubjectKeys(), db),
			);

			const stored = await Effect.runPromise(
				Effect.flatMap(SubjectKeys, sequence).pipe(
					Effect.provide(
						layerSqliteAsyncSubjectKeys().pipe(
							Layer.provide(Layer.merge(db, wrapLayer)),
						),
					),
				),
			);

			const memory = await Effect.runPromise(
				sequence(makeMemorySubjectKeys() as unknown as SubjectKeys),
			);

			expect(stored).toEqual({
				mintedPast: "Success",
				usedPast: "SubjectForgotten",
				destroyedV1: "SubjectForgotten",
				unissuedV2: "StorageError",
			});
			expect(memory).toEqual(stored);
		} finally {
			handle.close();
		}
	});
});
