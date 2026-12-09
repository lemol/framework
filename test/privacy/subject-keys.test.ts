import { describe, expect, it } from "bun:test";
import {
	KeyWrap,
	type SubjectKeyRow,
	SubjectKeyStore,
	layerLocalKeyWrap,
	layerMemorySubjectKeyStore,
	layerSubjectKeys,
	rewrapSubjectKeys,
	SubjectKeys,
} from "@lemol/framework/privacy";
import { Config, DateTime, Effect, Redacted } from "effect";

const masterKey = Buffer.from(
	"0123456789abcdef0123456789abcdef",
	"utf8",
).toString("base64");

const wrapLayer = layerLocalKeyWrap(
	Config.succeed(Redacted.make(masterKey)),
	"master-1",
);

describe("SubjectKeys on the in-memory store", () => {
	it("three nodes asking for a new subject's key at once get one key", async () => {
		const program = Effect.gen(function* () {
			const keys = yield* SubjectKeys;
			const store = yield* SubjectKeyStore;

			const [a, b, c] = yield* Effect.all(
				[keys.keyFor("cus-1"), keys.keyFor("cus-1"), keys.keyFor("cus-1")],
				{ concurrency: "unbounded" },
			);

			expect(a.keyId).toBe(b.keyId);
			expect(b.keyId).toBe(c.keyId);
			expect(a.version).toBe(1);

			const row = yield* store.bySubject("cus-1");

			expect(row?.keyId).toBe(a.keyId);
			expect(row?.version).toBe(1);
		}).pipe(
			Effect.provide(layerSubjectKeys({ cacheFor: "1 second" })),
			Effect.provide(wrapLayer),
			Effect.provide(layerMemorySubjectKeyStore()),
		);

		await Effect.runPromise(program);
	});

	it("after destroy, no node can open the key and keyFor fails forgotten", async () => {
		const program = Effect.gen(function* () {
			const keys = yield* SubjectKeys;

			const before = yield* keys.keyFor("cus-9");
			const opened = yield* keys.open(before.keyId, before.version);

			expect(opened).toEqual(before.key);

			yield* keys.destroy("cus-9");

			const status = yield* keys.status("cus-9");

			expect(status.state).toBe("destroyed");

			const openResult = yield* Effect.flip(keys.open(before.keyId, 1));
			const keyForResult = yield* Effect.flip(keys.keyFor("cus-9"));

			expect(openResult._tag).toBe("SubjectForgotten");
			expect(keyForResult._tag).toBe("SubjectForgotten");
		}).pipe(
			Effect.provide(layerSubjectKeys({ cacheFor: "1 second" })),
			Effect.provide(wrapLayer),
			Effect.provide(layerMemorySubjectKeyStore()),
		);

		await Effect.runPromise(program);
	});

	it("a wrapped key copied onto another subject's row does not unwrap", async () => {
		const program = Effect.gen(function* () {
			const keys = yield* SubjectKeys;
			const store = yield* SubjectKeyStore;

			yield* keys.keyFor("cus-victim");

			const victimRow = (yield* store.bySubject("cus-victim")) as SubjectKeyRow;

			// The victim's bytes, transplanted onto a row that names another
			// key id: the associated data no longer matches, so unwrap fails.
			yield* store.insert({
				keyId: "forged-key",
				subject: "cus-forged",
				version: 1,
				wrappedKey: victimRow.wrappedKey as Uint8Array,
				wrappedBy: victimRow.wrappedBy,
				createdAt: victimRow.createdAt,
				expiresAt: undefined,
				destroyedAt: undefined,
			});

			const result = yield* Effect.flip(keys.open("forged-key", 1));

			expect(result._tag).toBe("KeyWrapError");
		}).pipe(
			Effect.provide(layerSubjectKeys({ cacheFor: "1 second" })),
			Effect.provide(wrapLayer),
			Effect.provide(layerMemorySubjectKeyStore()),
		);

		await Effect.runPromise(program);
	});

	it("after the master key rotates, every row names the new one and old values still open", async () => {
		const nextMasterKey = Config.succeed(
			Redacted.make(
				Buffer.from("fedcba9876543210fedcba9876543210", "utf8").toString(
					"base64",
				),
			),
		);

		const program = Effect.gen(function* () {
			const keys = yield* SubjectKeys;
			const store = yield* SubjectKeyStore;
			const from = yield* KeyWrap;
			const to = yield* Effect.provide(
				Effect.service(KeyWrap),
				layerLocalKeyWrap(nextMasterKey, "master-2"),
			);

			const before = yield* keys.keyFor("cus-rotate");

			const report = yield* rewrapSubjectKeys({ from, to, batchSize: 10 });

			expect(report.rewrapped).toBe(1);

			const row = (yield* store.bySubject("cus-rotate")) as SubjectKeyRow;

			expect(row.wrappedBy).toBe("master-2");

			const opened = yield* keys.open(before.keyId, before.version);

			expect(opened).toEqual(before.key);
		}).pipe(
			Effect.provide(layerSubjectKeys({ cacheFor: "1 second" })),
			Effect.provide(wrapLayer),
			Effect.provide(layerMemorySubjectKeyStore()),
		);

		await Effect.runPromise(program);
	});

	it("an expired key is destroyed by the sweeper, once, with three nodes sweeping", async () => {
		const program = Effect.gen(function* () {
			const keys = yield* SubjectKeys;

			const past = DateTime.subtract(DateTime.nowUnsafe(), { hours: 1 });

			yield* keys.keyFor("cus-old", { expiresAt: past });

			const [a, b, c] = yield* Effect.all(
				[keys.sweepExpired(), keys.sweepExpired(), keys.sweepExpired()],
				{ concurrency: "unbounded" },
			);

			expect(a.destroyed + b.destroyed + c.destroyed).toBe(1);

			const status = yield* keys.status("cus-old");

			expect(status.state).toBe("destroyed");
		}).pipe(
			Effect.provide(layerSubjectKeys({ cacheFor: "1 second" })),
			Effect.provide(wrapLayer),
			Effect.provide(layerMemorySubjectKeyStore()),
		);

		await Effect.runPromise(program);
	});
});
