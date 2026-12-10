import { describe, expect, it } from "bun:test";
import { randomBytes } from "node:crypto";
import {
	Pseudonyms,
	layerPseudonyms,
	makePseudonyms,
	wrapPseudonymKey,
} from "@lemol/framework/privacy";
import { Config, Effect, Layer, Redacted, Result } from "effect";
import { wrapLayer } from "../support/subject-keys-suite";

const key1 = new Uint8Array(randomBytes(32));
const key2 = new Uint8Array(randomBytes(32));

const pseudonyms = makePseudonyms({
	email: {
		normalize: ["trim", "lower-case"],
		keys: [{ version: 1, key: key1 }],
	},
	phone: { normalize: ["digits-only"], keys: [{ version: 1, key: key1 }] },
	raw: { keys: [{ version: 1, key: key1 }] },
});

/** The hash after `<namespace>:p<version>.` */
const hashOf = (value: string) => value.slice(value.indexOf(".") + 1);

describe("pseudonym", () => {
	it("answers <namespace>:p<version>.<22 base64url characters>", () => {
		const value = pseudonyms.pseudonym("email", "ada@example.org");

		expect(value).toMatch(/^email:p1\.[A-Za-z0-9_-]{22}$/);
		expect(value).not.toContain("ada");
	});

	it("gives the same string for the same value on every instance", () => {
		const other = makePseudonyms({
			email: {
				normalize: ["trim", "lower-case"],
				keys: [{ version: 1, key: new Uint8Array(key1) }],
			},
		});

		expect(other.pseudonym("email", "ada@example.org")).toBe(
			pseudonyms.pseudonym("email", "ada@example.org"),
		);
	});

	it("normalizes as the namespace declares, so two spellings meet", () => {
		expect(pseudonyms.pseudonym("email", "  Ada@Example.ORG ")).toBe(
			pseudonyms.pseudonym("email", "ada@example.org"),
		);
		expect(pseudonyms.pseudonym("phone", "+1 (555) 010-9999")).toBe(
			pseudonyms.pseudonym("phone", "15550109999"),
		);
		// A namespace that declares nothing keeps the value as it is.
		expect(pseudonyms.pseudonym("raw", "Ada")).not.toBe(
			pseudonyms.pseudonym("raw", "ada"),
		);
	});

	it("takes nfkc and a function as normalizers, in order", () => {
		const custom = makePseudonyms({
			name: {
				normalize: ["nfkc", (value) => value.replaceAll(" ", ""), "lower-case"],
				keys: [{ version: 1, key: key1 }],
			},
		});

		// U+FB01 is the "fi" ligature; NFKC spells it out.
		expect(custom.pseudonym("name", "Ｆiﬁ X")).toBe(
			custom.pseudonym("name", "fifix"),
		);
	});

	it("gives another string under another namespace, and the hash differs too", () => {
		const asEmail = pseudonyms.pseudonym("email", "15550109999");
		const asPhone = pseudonyms.pseudonym("phone", "15550109999");

		expect(asEmail).not.toBe(asPhone);
		expect(hashOf(asEmail)).not.toBe(hashOf(asPhone));
	});

	it("gives another string under another key", () => {
		const other = makePseudonyms({
			email: {
				normalize: ["trim", "lower-case"],
				keys: [{ version: 1, key: key2 }],
			},
		});

		expect(other.pseudonym("email", "ada@example.org")).not.toBe(
			pseudonyms.pseudonym("email", "ada@example.org"),
		);
	});

	it("writes under the newest version and answers every version for a query", () => {
		const rotated = makePseudonyms({
			email: {
				normalize: ["lower-case"],
				keys: [
					{ version: 1, key: key1 },
					{ version: 2, key: key2 },
				],
			},
		});

		const current = rotated.pseudonym("email", "Ada@example.org");
		const every = rotated.pseudonymsOf("email", "Ada@example.org");

		expect(current).toMatch(/^email:p2\./);
		expect(every).toHaveLength(2);
		expect(every[0]).toBe(current);
		expect(every[1]).toMatch(/^email:p1\./);
		// The old version's string is what a key-1-only instance writes.
		expect(every[1]).toBe(
			makePseudonyms({
				email: { normalize: ["lower-case"], keys: [{ version: 1, key: key1 }] },
			}).pseudonym("email", "ada@example.org"),
		);
	});

	it("refuses an unknown namespace, a bad namespace, a short key and a repeated version", () => {
		expect(() => pseudonyms.pseudonym("card", "4111")).toThrow(/card/);
		expect(() =>
			makePseudonyms({ "e:mail": { keys: [{ version: 1, key: key1 }] } }),
		).toThrow(/e:mail/);
		expect(() =>
			makePseudonyms({
				email: { keys: [{ version: 1, key: new Uint8Array(16) }] },
			}),
		).toThrow(/32 bytes/);
		expect(() =>
			makePseudonyms({
				email: {
					keys: [
						{ version: 1, key: key1 },
						{ version: 1, key: key2 },
					],
				},
			}),
		).toThrow(/version 1/);
		expect(() => makePseudonyms({ email: { keys: [] } })).toThrow(/email/);
	});
});

describe("layerPseudonyms", () => {
	it("reads a key from Config.redacted and one unwrapped by KeyWrap", async () => {
		const wrapped = await Effect.runPromise(
			wrapPseudonymKey("phone", 3, key2).pipe(Effect.provide(wrapLayer)),
		);

		const layer = layerPseudonyms({
			email: {
				normalize: ["trim", "lower-case"],
				keys: [
					{
						version: 1,
						key: Config.succeed(
							Redacted.make(Buffer.from(key1).toString("base64")),
						),
					},
				],
			},
			phone: {
				normalize: ["digits-only"],
				keys: [{ version: 3, wrapped }],
			},
		}).pipe(Layer.provide(wrapLayer));

		const [email, phone] = await Effect.runPromise(
			Effect.gen(function* () {
				const service = yield* Pseudonyms;

				return [
					service.pseudonym("email", "Ada@Example.org"),
					service.pseudonym("phone", "555 0109"),
				] as const;
			}).pipe(Effect.provide(layer)),
		);

		expect(email).toBe(pseudonyms.pseudonym("email", "ada@example.org"));
		expect(phone).toBe(
			makePseudonyms({
				phone: {
					normalize: ["digits-only"],
					keys: [{ version: 3, key: key2 }],
				},
			}).pseudonym("phone", "5550109"),
		);
	});

	it("fails to build on a wrapped key moved to another namespace, or without KeyWrap", async () => {
		const wrapped = await Effect.runPromise(
			wrapPseudonymKey("phone", 1, key2).pipe(Effect.provide(wrapLayer)),
		);

		const moved = await Effect.runPromise(
			Effect.result(
				Layer.build(
					layerPseudonyms({ email: { keys: [{ version: 1, wrapped }] } }).pipe(
						Layer.provide(wrapLayer),
					),
				).pipe(Effect.scoped),
			),
		);

		expect(Result.isFailure(moved)).toBe(true);

		const unwrapped = await Effect.runPromise(
			Effect.result(
				Layer.build(
					layerPseudonyms({ phone: { keys: [{ version: 1, wrapped }] } }),
				).pipe(Effect.scoped),
			),
		);

		expect(Result.isFailure(unwrapped)).toBe(true);

		if (Result.isFailure(unwrapped)) {
			expect(String(unwrapped.failure.message)).toContain("KeyWrap");
		}
	});
});
