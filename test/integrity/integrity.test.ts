import { describe, expect, test } from "bun:test";
import {
	GENESIS_SEAL_HASH,
	type RecordedRewrite,
	type Seal,
	type SealEntry,
	type SealSignatureInput,
	canonicalizeJson,
	combineEventHash,
	compareSealPositions,
	computeSealHash,
	deserializeSeal,
	ed25519Seal,
	ed25519SealVerifier,
	generateEd25519SealKeyPair,
	hashAccessRecord,
	hashEventEnvelope,
	hashPayload,
	hashStoredEvent,
	hmacSeal,
	parseCanonicalJson,
	serializeSeal,
	verifyRewriteChain,
} from "@lemol/framework/integrity";
import { Config, ConfigProvider, Effect, Redacted, type Schema } from "effect";

const sampleEvent = () => ({
	eventId: "00000000-0000-4000-8000-000000000001",
	aggregateType: "account",
	aggregateId: "acc-1",
	version: 1,
	eventType: "AccountOpened",
	schemaVersion: 1,
	payload: { owner: "Ada", balance: 100, tags: ["vip", "eu"] } as Schema.Json,
	metadata: {
		correlationId: "corr-1",
		causationId: null,
		actor: "user-1",
	} as Schema.Json,
	occurredAt: new Date("2026-01-15T10:30:00.123Z"),
});

const sampleSignatureInput = (
	overrides: Partial<SealSignatureInput> = {},
): SealSignatureInput => ({
	sealSeq: 1,
	previousHash: GENESIS_SEAL_HASH,
	sealHash: "a".repeat(64),
	eventCount: 10,
	position: { globalSeq: 10, transactionId: "42" },
	sealedAt: "2026-01-15T10:31:00.000Z",
	...overrides,
});

describe("RFC 8785 (JCS) canonical JSON", () => {
	test("sorts object keys by UTF-16 code units and strips whitespace", () => {
		// RFC 8785 §3.2.3 sorting test vector:
		// U+1F600 (surrogate pair 0xD83D 0xDE00) sorts BEFORE U+E000 (0xE000) in UTF-16.
		const input = {
			"\u20ac": "Euro Sign",
			"\r": "Carriage Return",
			"1": "One",
			"\u0080": "Control",
			"\ufb33": "Hebrew Letter Dalet With Dagesh",
			"\ud83d\ude00": "Emoji: Grinning Face",
			"\ue000": "Private Use",
		} as Schema.Json;

		expect(canonicalizeJson(input)).toBe(
			'{"\\r":"Carriage Return","1":"One","\u0080":"Control","\u20ac":"Euro Sign","\ud83d\ude00":"Emoji: Grinning Face","\ue000":"Private Use","\ufb33":"Hebrew Letter Dalet With Dagesh"}',
		);
	});

	test("produces identical output regardless of property insertion order", () => {
		const a = { b: 2, a: { y: true, x: [3, 1, 2] }, c: null } as Schema.Json;
		const b = { c: null, a: { x: [3, 1, 2], y: true }, b: 2 } as Schema.Json;

		expect(canonicalizeJson(a)).toBe(
			'{"a":{"x":[3,1,2],"y":true},"b":2,"c":null}',
		);
		expect(canonicalizeJson(b)).toBe(canonicalizeJson(a));
	});

	test("normalizes numbers per RFC 8785 and rejects non-finite numbers", () => {
		expect(canonicalizeJson(-0)).toBe("0");
		expect(canonicalizeJson(1.0)).toBe("1");
		expect(canonicalizeJson(1e20)).toBe("100000000000000000000");
		expect(canonicalizeJson(1e21)).toBe("1e+21");
		expect(canonicalizeJson(0.0000001)).toBe("1e-7");
		expect(() => canonicalizeJson(Number.NaN)).toThrow();
		expect(() => canonicalizeJson(Number.POSITIVE_INFINITY)).toThrow();
		expect(() => canonicalizeJson(Number.NEGATIVE_INFINITY)).toThrow();
	});
});

describe("event hashing", () => {
	test("hashes stored event deterministically independent of JSON key order", () => {
		const a = sampleEvent();
		const b = {
			...sampleEvent(),
			payload: {
				tags: ["vip", "eu"],
				balance: 100,
				owner: "Ada",
			} as Schema.Json,
			metadata: {
				actor: "user-1",
				causationId: null,
				correlationId: "corr-1",
			} as Schema.Json,
		};

		const digestA = hashStoredEvent(a);
		const digestB = hashStoredEvent(b);

		expect(digestA.eventHash).toMatch(/^[0-9a-f]{64}$/);
		expect(digestA.payloadHash).toMatch(/^[0-9a-f]{64}$/);
		expect(digestA.envelopeHash).toMatch(/^[0-9a-f]{64}$/);
		expect(digestA).toEqual(digestB);
		expect(combineEventHash(digestA.envelopeHash, digestA.payloadHash)).toBe(
			digestA.eventHash,
		);
		expect(hashPayload(a.payload)).toBe(digestA.payloadHash);
		expect(hashEventEnvelope(a)).toBe(digestA.envelopeHash);
	});

	test("every stored event field affects eventHash", () => {
		const base = hashStoredEvent(sampleEvent());

		const mutations = [
			{ ...sampleEvent(), eventId: "00000000-0000-4000-8000-000000000002" },
			{ ...sampleEvent(), aggregateType: "ledger" },
			{ ...sampleEvent(), aggregateId: "acc-2" },
			{ ...sampleEvent(), version: 2 },
			{ ...sampleEvent(), eventType: "AccountClosed" },
			{ ...sampleEvent(), schemaVersion: 2 },
			{
				...sampleEvent(),
				payload: {
					owner: "Ada",
					balance: 999,
					tags: ["vip", "eu"],
				} as Schema.Json,
			},
			{
				...sampleEvent(),
				metadata: {
					correlationId: "corr-1",
					causationId: null,
					actor: "mallory",
				} as Schema.Json,
			},
			{
				...sampleEvent(),
				occurredAt: new Date("2026-01-15T10:30:00.124Z"),
			},
		];

		for (const mutated of mutations) {
			expect(hashStoredEvent(mutated).eventHash).not.toBe(base.eventHash);
		}
	});

	test("separates payloadHash from envelopeHash so rewrites still pin envelope fields", () => {
		const base = hashStoredEvent(sampleEvent());

		const payloadChanged = hashStoredEvent({
			...sampleEvent(),
			payload: {
				owner: "[redacted]",
				balance: 100,
				tags: ["vip", "eu"],
			} as Schema.Json,
		});

		const metadataChanged = hashStoredEvent({
			...sampleEvent(),
			metadata: {
				correlationId: "corr-1",
				causationId: null,
				actor: "other",
			} as Schema.Json,
		});

		expect(payloadChanged.envelopeHash).toBe(base.envelopeHash);
		expect(payloadChanged.payloadHash).not.toBe(base.payloadHash);
		expect(payloadChanged.eventHash).not.toBe(base.eventHash);

		expect(metadataChanged.payloadHash).toBe(base.payloadHash);
		expect(metadataChanged.envelopeHash).not.toBe(base.envelopeHash);
		expect(metadataChanged.eventHash).not.toBe(base.eventHash);
	});
});

describe("seal chain hashing", () => {
	const entryA: SealEntry = {
		kind: "event",
		position: { globalSeq: 1, transactionId: "10" },
		eventId: "e-1",
		eventHash: "1".repeat(64),
	};

	const entryB: SealEntry = {
		kind: "event",
		position: { globalSeq: 2, transactionId: "11" },
		eventId: "e-2",
		eventHash: "2".repeat(64),
	};

	test("commits to order, membership, chain link, and intent records", () => {
		const h1 = computeSealHash({
			sealSeq: 1,
			previousHash: GENESIS_SEAL_HASH,
			entries: [entryA, entryB],
		});

		expect(h1).toMatch(/^[0-9a-f]{64}$/);

		// Swapped order changes seal hash.
		const swapped = computeSealHash({
			sealSeq: 1,
			previousHash: GENESIS_SEAL_HASH,
			entries: [entryB, entryA],
		});

		expect(swapped).not.toBe(h1);

		// Missing entry changes seal hash.
		const missing = computeSealHash({
			sealSeq: 1,
			previousHash: GENESIS_SEAL_HASH,
			entries: [entryA],
		});

		expect(missing).not.toBe(h1);

		// Different previousHash breaks the chain.
		const differentPrev = computeSealHash({
			sealSeq: 1,
			previousHash: "f".repeat(64),
			entries: [entryA, entryB],
		});

		expect(differentPrev).not.toBe(h1);

		// Tombstone and rewrite entries are part of the hash.
		const withTombstone = computeSealHash({
			sealSeq: 2,
			previousHash: h1,
			entries: [
				{
					kind: "tombstone",
					aggregateType: "account",
					aggregateId: "acc-1",
					tombstonedAt: "2026-01-16T00:00:00.000Z",
				},
			],
		});

		const withRewrite = computeSealHash({
			sealSeq: 2,
			previousHash: h1,
			entries: [
				{
					kind: "rewrite",
					eventId: "e-1",
					rewrittenAt: "2026-01-16T00:00:00.000Z",
					payloadHashBefore: "a".repeat(64),
					payloadHashAfter: "b".repeat(64),
					reason: "redact note",
					actor: "dpo-1",
				},
			],
		});

		expect(withTombstone).not.toBe(withRewrite);

		// Access entries are part of the hash, in order.
		const accessA: SealEntry = {
			kind: "access",
			seq: 1,
			accessId: "a-1",
			accessHash: "3".repeat(64),
		};

		const accessB: SealEntry = {
			kind: "access",
			seq: 2,
			accessId: "a-2",
			accessHash: "4".repeat(64),
		};

		const withAccess = computeSealHash({
			sealSeq: 2,
			previousHash: h1,
			entries: [accessA, accessB],
		});

		const withSwappedAccess = computeSealHash({
			sealSeq: 2,
			previousHash: h1,
			entries: [accessB, accessA],
		});

		const withDifferentSeq = computeSealHash({
			sealSeq: 2,
			previousHash: h1,
			entries: [{ ...accessA, seq: 9 }, accessB],
		});

		expect(withAccess).not.toBe(withSwappedAccess);
		expect(withAccess).not.toBe(withDifferentSeq);
	});
});

describe("access record hashing", () => {
	const sampleAccess = () => ({
		id: "00000000-0000-4000-8000-000000000010",
		subject: "pat-1",
		actor: "dr-1",
		purpose: "treatment",
		emergency: false,
		what: {
			kind: "aggregate",
			aggregateType: "Patient",
			aggregateId: "pat-1",
		} as Schema.Json,
		at: "2026-01-15T10:30:00.123Z",
		instance: "web-1:42",
		kind: "query",
	});

	test("hashes an access record deterministically independent of JSON key order", () => {
		const a = sampleAccess();
		const b = {
			...sampleAccess(),
			what: {
				aggregateId: "pat-1",
				kind: "aggregate",
				aggregateType: "Patient",
			} as Schema.Json,
		};

		const hashA = hashAccessRecord(a);
		const hashB = hashAccessRecord(b);

		expect(hashA).toMatch(/^[0-9a-f]{64}$/);
		expect(hashA).toBe(hashB);
	});

	test("parseCanonicalJson accepts lossless numbers and rejects lossy, overflowing and duplicate-key JSON", () => {
		expect(
			parseCanonicalJson('{"a":1,"b":1.0,"c":0.1,"d":1e21,"e":-0}'),
		).toEqual({
			a: 1,
			b: 1,
			c: 0.1,
			d: 1e21,
			e: -0,
		});
		expect(parseCanonicalJson('{"big":1000000000000000000000}')).toEqual({
			big: 1e21,
		});

		for (const bad of [
			'{"n":1.00000000000000000001}',
			'{"n":9007199254740993}',
			'{"n":1e-400}',
			'{"n":1e400}',
			'{"n":-1e400}',
			'{"n":2,"n":1}',
			"{",
		]) {
			expect(() => parseCanonicalJson(bad)).toThrow();
		}
	});

	test("every access record field affects its hash", () => {
		const base = hashAccessRecord(sampleAccess());

		const mutations = [
			{ ...sampleAccess(), id: "00000000-0000-4000-8000-000000000011" },
			{ ...sampleAccess(), subject: "pat-2" },
			{ ...sampleAccess(), actor: "dr-2" },
			{ ...sampleAccess(), actor: null },
			{ ...sampleAccess(), purpose: "billing" },
			{ ...sampleAccess(), purpose: null },
			{ ...sampleAccess(), emergency: true },
			{
				...sampleAccess(),
				what: {
					kind: "aggregate",
					aggregateType: "Patient",
					aggregateId: "pat-2",
				} as Schema.Json,
			},
			{ ...sampleAccess(), at: "2026-01-15T10:30:00.124Z" },
			{ ...sampleAccess(), instance: "web-2:42" },
			{ ...sampleAccess(), kind: "dispatch" },
		];

		for (const mutated of mutations) {
			expect(hashAccessRecord(mutated)).not.toBe(base);
		}
	});
});

describe("seal signing and verification", () => {
	test("hmacSeal signs and verifies with Config.Redacted and refuses wrong keys or tampering", async () => {
		const signer = hmacSeal(Config.Redacted("LOG_SEAL_KEY"), { keyId: "k1" });
		const wrongKeySigner = hmacSeal(Redacted.make("another-secret-key"), {
			keyId: "k1",
		});

		const provider = ConfigProvider.fromEnvRecord({
			LOG_SEAL_KEY: "super-secret-seal-key",
		});

		const input = sampleSignatureInput();

		const result = await Effect.runPromise(
			Effect.gen(function* () {
				const sig = yield* signer.sign(input);
				const ok = yield* signer.verify(input, sig);
				const wrongKey = yield* wrongKeySigner.verify(input, sig);
				const tamperedHash = yield* signer.verify(
					sampleSignatureInput({ sealHash: "b".repeat(64) }),
					sig,
				);

				const tamperedSeq = yield* signer.verify(
					sampleSignatureInput({ sealSeq: 2 }),
					sig,
				);

				const wrongAlgo = yield* signer.verify(input, {
					...sig,
					algorithm: "ed25519",
				});

				return { sig, ok, wrongKey, tamperedHash, tamperedSeq, wrongAlgo };
			}).pipe(Effect.provide(ConfigProvider.layer(provider))),
		);

		expect(result.sig.algorithm).toBe("hmac-sha256");
		expect(result.sig.keyId).toBe("k1");
		expect(result.ok).toBe(true);
		expect(result.wrongKey).toBe(false);
		expect(result.tamperedHash).toBe(false);
		expect(result.tamperedSeq).toBe(false);
		expect(result.wrongAlgo).toBe(false);
	});

	test("hmacSeal fails with SealSigningError when configured key is missing or empty", async () => {
		const signer = hmacSeal(Config.Redacted("MISSING_SEAL_KEY"));
		const emptySigner = hmacSeal(Redacted.make(""));
		const input = sampleSignatureInput();

		const missingError = await Effect.runPromise(
			signer.sign(input).pipe(Effect.flip),
		);

		const emptyError = await Effect.runPromise(
			emptySigner.sign(input).pipe(Effect.flip),
		);

		expect(missingError._tag).toBe("SealSigningError");
		expect(emptyError._tag).toBe("SealSigningError");
	});

	test("ed25519Seal signs with private key and verifies with public key alone", async () => {
		const pairA = generateEd25519SealKeyPair();
		const pairB = generateEd25519SealKeyPair();

		const signer = ed25519Seal(pairA.privateKey, { keyId: "ed-1" });
		const publicVerifier = ed25519SealVerifier(pairA.publicKey, {
			keyId: "ed-1",
		});

		const wrongPublicVerifier = ed25519SealVerifier(pairB.publicKey, {
			keyId: "ed-1",
		});

		const input = sampleSignatureInput();

		const result = await Effect.runPromise(
			Effect.gen(function* () {
				const sig = yield* signer.sign(input);
				const okFromSigner = yield* signer.verify(input, sig);
				const okFromPublic = yield* publicVerifier.verify(input, sig);
				const wrongKey = yield* wrongPublicVerifier.verify(input, sig);
				const tampered = yield* publicVerifier.verify(
					sampleSignatureInput({ eventCount: 99 }),
					sig,
				);

				const badBase64 = yield* publicVerifier.verify(input, {
					...sig,
					value: "not-a-valid-signature",
				});

				return {
					sig,
					okFromSigner,
					okFromPublic,
					wrongKey,
					tampered,
					badBase64,
				};
			}),
		);

		expect(result.sig.algorithm).toBe("ed25519");
		expect(result.sig.keyId).toBe("ed-1");
		expect(result.okFromSigner).toBe(true);
		expect(result.okFromPublic).toBe(true);
		expect(result.wrongKey).toBe(false);
		expect(result.tampered).toBe(false);
		expect(result.badBase64).toBe(false);
	});
});

describe("rewrite chain, positions, and seal serialization", () => {
	test("verifyRewriteChain validates contiguous payload hash transitions", () => {
		const r1: RecordedRewrite = {
			eventId: "e-1",
			rewrittenAt: new Date("2026-01-16T00:00:00.000Z"),
			reason: "adopt encryption",
			actor: "ops-1",
			payloadHashBefore: "a".repeat(64),
			payloadHashAfter: "b".repeat(64),
		};

		const r2: RecordedRewrite = {
			eventId: "e-1",
			rewrittenAt: new Date("2026-01-17T00:00:00.000Z"),
			reason: "redact note",
			actor: "dpo-1",
			payloadHashBefore: "b".repeat(64),
			payloadHashAfter: "c".repeat(64),
		};

		expect(verifyRewriteChain("a".repeat(64), "b".repeat(64), [r1])).toBe(true);
		expect(verifyRewriteChain("a".repeat(64), "c".repeat(64), [r1, r2])).toBe(
			true,
		);
		expect(verifyRewriteChain("a".repeat(64), "c".repeat(64), [r2])).toBe(
			false,
		);
		expect(verifyRewriteChain("a".repeat(64), "d".repeat(64), [r1, r2])).toBe(
			false,
		);
		expect(verifyRewriteChain("a".repeat(64), "b".repeat(64), [])).toBe(false);
	});

	test("compareSealPositions orders transactionId numerically and falls back to globalSeq", () => {
		expect(
			compareSealPositions(
				{ transactionId: "999", globalSeq: 5 },
				{ transactionId: "1000", globalSeq: 1 },
			),
		).toBeLessThan(0);

		expect(
			compareSealPositions(
				{ transactionId: "1000", globalSeq: 1 },
				{ transactionId: "1000", globalSeq: 2 },
			),
		).toBeLessThan(0);

		expect(
			compareSealPositions({ globalSeq: 10 }, { globalSeq: 2 }),
		).toBeGreaterThan(0);

		expect(compareSealPositions({ globalSeq: 7 }, { globalSeq: 7 })).toBe(0);
	});

	test("serializeSeal and deserializeSeal round-trip cleanly through JSON", () => {
		const seal: Seal = {
			sealSeq: 3,
			previousHash: "1".repeat(64),
			sealHash: "2".repeat(64),
			eventCount: 25,
			position: { globalSeq: 75, transactionId: "1042" },
			sealedAt: new Date("2026-01-15T12:00:00.000Z"),
			signature: {
				algorithm: "hmac-sha256",
				keyId: "k1",
				value: "dGVzdA==",
			},
		};

		const roundTripped = deserializeSeal(
			JSON.parse(JSON.stringify(serializeSeal(seal))),
		);

		expect(roundTripped).toEqual(seal);
	});
});
