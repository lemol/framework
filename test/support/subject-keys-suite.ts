import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import {
	KeyWrap,
	type SubjectKeyRow,
	SubjectKeyStore,
	SubjectKeys,
	layerLocalKeyWrap,
	rewrapSubjectKeys,
} from "@lemol/framework/privacy";
import { Config, DateTime, Effect, Layer, Redacted } from "effect";

/**
 * The wrapped-key stores' one suite: the memory store, Postgres on both
 * drivers, synchronous SQLite and D1 each pass it, through a fixture that
 * makes as many nodes as a test asks for over one store.
 */

export const masterKey = Buffer.from(
	"0123456789abcdef0123456789abcdef",
	"utf8",
).toString("base64");

export const nextMasterKey = Buffer.from(
	"fedcba9876543210fedcba9876543210",
	"utf8",
).toString("base64");

export const wrapLayer: Layer.Layer<KeyWrap> = layerLocalKeyWrap(
	Config.succeed(Redacted.make(masterKey)),
	"master-1",
).pipe(Layer.orDie);

export type KeysServices = SubjectKeys | SubjectKeyStore | KeyWrap;

/** One instance of an application: its own cache over the shared store. */
export interface KeysNode {
	readonly run: <A, E>(effect: Effect.Effect<A, E, KeysServices>) => Promise<A>;
}

export interface SubjectKeysFixture {
	/**
	 * Makes `count` nodes over one store, each with its own `SubjectKeys`,
	 * under `wrap` or, by default, `wrapLayer`.
	 */
	readonly nodes: (
		count: number,
		wrap?: Layer.Layer<KeyWrap> | undefined,
	) => Promise<ReadonlyArray<KeysNode>>;
	readonly teardown?: (() => Promise<void>) | undefined;
}

const outcome = <A, E>(effect: Effect.Effect<A, E, KeysServices>) =>
	effect.pipe(
		Effect.as("success"),
		Effect.catch((error) =>
			Effect.succeed((error as { readonly _tag?: string })._tag ?? "error"),
		),
	);

export function runSubjectKeysSuite(
	name: string,
	make: () => Promise<SubjectKeysFixture>,
): void {
	describe(`SubjectKeys conformance [${name}]`, () => {
		let fixture: SubjectKeysFixture;

		beforeEach(async () => {
			fixture = await make();
		});

		afterEach(async () => {
			await fixture.teardown?.();
		});

		const subject = (label: string) => `${label}-${crypto.randomUUID()}`;

		it("three nodes asking for a new subject's key at once get one key", async () => {
			const nodes = await fixture.nodes(3);
			const customer = subject("cus");

			const keys = await Promise.all(
				nodes.map((node) =>
					node.run(Effect.flatMap(SubjectKeys, (k) => k.keyFor(customer))),
				),
			);

			const [a, b, c] = keys;

			expect(a?.keyId).toBe(b?.keyId as string);
			expect(b?.keyId).toBe(c?.keyId as string);
			expect(a?.version).toBe(1);
			expect(a?.key).toEqual(b?.key as Uint8Array);
			expect(b?.key).toEqual(c?.key as Uint8Array);

			const versions = await nodes[0]!.run(
				Effect.flatMap(SubjectKeyStore, (store) => store.versions(customer)),
			);

			expect(versions.map((row) => [row.keyId, row.version])).toEqual([
				[a?.keyId as string, 1],
			]);
		});

		it("after destroy on one node, no node can open the key and keyFor fails forgotten", async () => {
			const nodes = await fixture.nodes(3);
			const customer = subject("cus");

			const before = await nodes[0]!.run(
				Effect.flatMap(SubjectKeys, (k) => k.keyFor(customer)),
			);

			// Every node holds the key unwrapped in its cache.
			for (const node of nodes) {
				const opened = await node.run(
					Effect.flatMap(SubjectKeys, (k) =>
						k.open(before.keyId, before.version),
					),
				);

				expect(opened).toEqual(before.key);
			}

			await nodes[1]!.run(
				Effect.flatMap(SubjectKeys, (k) => k.destroy(customer)),
			);

			for (const node of nodes) {
				const result = await node.run(
					Effect.gen(function* () {
						const keys = yield* SubjectKeys;

						return {
							open: yield* outcome(keys.open(before.keyId, before.version)),
							keyFor: yield* outcome(keys.keyFor(customer)),
							status: (yield* keys.status(customer)).state,
						};
					}),
				);

				expect(result).toEqual({
					open: "SubjectForgotten",
					keyFor: "SubjectForgotten",
					status: "destroyed",
				});
			}

			const rows = await nodes[2]!.run(
				Effect.flatMap(SubjectKeyStore, (store) => store.versions(customer)),
			);

			expect(rows.map((row) => row.wrappedKey)).toEqual([undefined]);
			expect(rows.every((row) => row.destroyedAt !== undefined)).toBe(true);
		});

		it("a subject destroyed before it was ever seen is never given a key", async () => {
			const nodes = await fixture.nodes(2);
			const customer = subject("cus");

			await nodes[0]!.run(
				Effect.flatMap(SubjectKeys, (k) => k.destroy(customer)),
			);

			const result = await nodes[1]!.run(
				Effect.gen(function* () {
					const keys = yield* SubjectKeys;

					return {
						keyFor: yield* outcome(keys.keyFor(customer)),
						status: (yield* keys.status(customer)).state,
					};
				}),
			);

			expect(result).toEqual({
				keyFor: "SubjectForgotten",
				status: "destroyed",
			});
		});

		it("a destroy racing mints and rotations on other nodes leaves no live version", async () => {
			const [minter, rotator, eraser] = await fixture.nodes(3);
			const customers = Array.from({ length: 8 }, () => subject("cus-race"));

			const ignore = <A, E>(effect: Effect.Effect<A, E, KeysServices>) =>
				Effect.ignore(effect);

			await Promise.all(
				customers.flatMap((customer) => [
					minter!.run(
						ignore(Effect.flatMap(SubjectKeys, (k) => k.keyFor(customer))),
					),
					rotator!.run(
						ignore(
							Effect.flatMap(SubjectKeys, (k) =>
								Effect.andThen(k.keyFor(customer), k.rotateSubject(customer)),
							),
						),
					),
					eraser!.run(Effect.flatMap(SubjectKeys, (k) => k.destroy(customer))),
				]),
			);

			for (const customer of customers) {
				const result = await minter!.run(
					Effect.gen(function* () {
						const keys = yield* SubjectKeys;
						const store = yield* SubjectKeyStore;

						return {
							keyFor: yield* outcome(keys.keyFor(customer)),
							live: (yield* store.versions(customer)).filter(
								(row) =>
									row.wrappedKey !== undefined || row.destroyedAt === undefined,
							).length,
						};
					}),
				);

				expect(result).toEqual({ keyFor: "SubjectForgotten", live: 0 });
			}
		});

		it("a new version of a subject's key is used from now on and the old one still opens", async () => {
			const [node] = await fixture.nodes(1);
			const customer = subject("cus");

			const result = await node!.run(
				Effect.gen(function* () {
					const keys = yield* SubjectKeys;

					const first = yield* keys.keyFor(customer);
					const second = yield* keys.rotateSubject(customer);
					const current = yield* keys.keyFor(customer);
					const old = yield* keys.open(first.keyId, first.version);

					return { first, second, current, old };
				}),
			);

			expect(result.second.version).toBe(2);
			expect(result.current.keyId).toBe(result.second.keyId);
			expect(result.current.version).toBe(2);
			expect(result.old).toEqual(result.first.key);
		});

		it("a wrapped key copied onto another subject's row does not unwrap", async () => {
			const [node] = await fixture.nodes(1);
			const victim = subject("cus-victim");
			const forged = subject("cus-forged");

			const result = await node!.run(
				Effect.gen(function* () {
					const keys = yield* SubjectKeys;
					const store = yield* SubjectKeyStore;

					yield* keys.keyFor(victim);

					const victimRow = (yield* store.bySubject(victim)) as SubjectKeyRow;

					// The victim's bytes, transplanted onto a row that names another
					// key id: the associated data no longer matches, so unwrap fails.
					yield* store.insert({
						keyId: `forged-${crypto.randomUUID()}`,
						subject: forged,
						version: 1,
						wrappedKey: victimRow.wrappedKey as Uint8Array,
						wrappedBy: victimRow.wrappedBy,
						createdAt: victimRow.createdAt,
						expiresAt: undefined,
						destroyedAt: undefined,
					});

					const forgedRow = (yield* store.bySubject(forged)) as SubjectKeyRow;

					return yield* outcome(keys.open(forgedRow.keyId, forgedRow.version));
				}),
			);

			expect(result).toBe("KeyWrapError");
		});

		it("after the master key rotates, every row names the new one and old values still open", async () => {
			const [node] = await fixture.nodes(1);
			const customers = [subject("cus-a"), subject("cus-b"), subject("cus-c")];

			const next = layerLocalKeyWrap(
				Config.succeed(Redacted.make(nextMasterKey)),
				"master-2",
			).pipe(Layer.orDie);

			const result = await node!.run(
				Effect.gen(function* () {
					const keys = yield* SubjectKeys;
					const store = yield* SubjectKeyStore;
					const from = yield* KeyWrap;
					const to = yield* Effect.provide(Effect.service(KeyWrap), next);

					const before = yield* Effect.forEach(customers, (customer) =>
						keys.keyFor(customer),
					);

					const report = yield* rewrapSubjectKeys({ from, to, batchSize: 2 });

					const rows = yield* Effect.forEach(customers, (customer) =>
						store.versions(customer),
					);

					const unwrapped = yield* Effect.forEach(rows.flat(), (row) =>
						to.unwrap(row.keyId, row.version, row.wrappedKey as Uint8Array),
					);

					return { before, report, rows, unwrapped };
				}),
			);

			// A node that knows only the new master key still opens them.
			const [rotated] = await fixture.nodes(1, next);

			const opened = await rotated!.run(
				Effect.flatMap(SubjectKeys, (keys) =>
					Effect.forEach(result.before, (key) =>
						keys.open(key.keyId, key.version),
					),
				),
			);

			expect(result.report.rewrapped).toBe(3);
			expect(result.rows.flat().map((row) => row.wrappedBy)).toEqual([
				"master-2",
				"master-2",
				"master-2",
			]);
			expect(opened).toEqual(result.before.map((key) => key.key));
			expect(result.unwrapped).toEqual(result.before.map((key) => key.key));
		});

		it("an expired key is destroyed by the sweeper, once, with three nodes sweeping", async () => {
			const nodes = await fixture.nodes(3);
			const customer = subject("cus-old");
			const past = DateTime.subtract(DateTime.nowUnsafe(), { hours: 1 });

			const before = await nodes[0]!.run(
				Effect.flatMap(SubjectKeys, (k) =>
					k.keyFor(customer, { expiresAt: past }),
				),
			);

			const expired = await nodes[1]!.run(
				Effect.flatMap(SubjectKeyStore, (store) => store.expired(Date.now())),
			);

			expect(expired.map((row) => row.subject)).toEqual([customer]);

			const sweeps = await Promise.all(
				nodes.map((node) =>
					node.run(Effect.flatMap(SubjectKeys, (keys) => keys.sweepExpired())),
				),
			);

			expect(sweeps.reduce((sum, sweep) => sum + sweep.destroyed, 0)).toBe(1);

			const result = await nodes[2]!.run(
				Effect.gen(function* () {
					const keys = yield* SubjectKeys;

					return {
						status: (yield* keys.status(customer)).state,
						open: yield* outcome(keys.open(before.keyId, before.version)),
					};
				}),
			);

			expect(result).toEqual({ status: "destroyed", open: "SubjectForgotten" });
		});
	});
}
