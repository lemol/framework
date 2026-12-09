import {
	createHmac,
	createPrivateKey,
	createPublicKey,
	generateKeyPairSync,
	sign as signBytes,
	timingSafeEqual,
	verify as verifyBytes,
} from "node:crypto";
import { Config, Effect, Redacted } from "effect";
import { sealSigningPayload } from "./hash";
import type { SealSignature, SealSignatureInput } from "./types";

/**
 * Signing or verifying a seal failed because the key is missing, unreadable,
 * or invalid. A cryptographic mismatch returns `false` from `verify` instead
 * of failing with this error.
 */
export class SealSigningError extends Error {
	readonly _tag = "SealSigningError";

	constructor(message: string, options?: { readonly cause?: unknown }) {
		super(message, options);

		this.name = "SealSigningError";
	}
}

export interface SealVerifier {
	readonly algorithm: string;
	readonly verify: (
		seal: SealSignatureInput,
		signature: SealSignature,
	) => Effect.Effect<boolean, SealSigningError>;
}

export interface SealSigner extends SealVerifier {
	readonly keyId?: string | undefined;
	readonly sign: (
		seal: SealSignatureInput,
	) => Effect.Effect<SealSignature, SealSigningError>;
}

export interface SealKeyOptions {
	/** Optional key identifier recorded on signatures for rotation tracking. */
	readonly keyId?: string | undefined;
}

export type SecretSource =
	| Config.Config<Redacted.Redacted<string>>
	| Redacted.Redacted<string>;

const readSecret = Effect.fnUntraced(function* (
	source: SecretSource,
	label: string,
): Effect.fn.Return<string, SealSigningError> {
	const redacted = Redacted.isRedacted(source)
		? source
		: yield* source.pipe(
				Effect.mapError(
					(cause) => new SealSigningError(`Failed to read ${label}`, { cause }),
				),
			);

	const value = Redacted.value(redacted);

	if (value.length === 0) {
		return yield* Effect.fail(
			new SealSigningError(`Failed to read ${label}: key must not be empty`),
		);
	}

	return value;
});

const HMAC_ALGORITHM = "hmac-sha256";
const ED25519_ALGORITHM = "ed25519";

const matchesKeyId = (
	expected: string | undefined,
	actual: string | undefined,
): boolean => expected === undefined || actual === expected;

/**
 * HMAC-SHA256 seal signer and verifier under a secret from `Config.redacted`
 * (or a `Redacted` string). Both signing and verification use the same secret,
 * with constant-time comparison.
 */
export function hmacSeal(
	key: SecretSource,
	options: SealKeyOptions = {},
): SealSigner {
	const sign = Effect.fnUntraced(function* (
		seal: SealSignatureInput,
	): Effect.fn.Return<SealSignature, SealSigningError> {
		const secret = yield* readSecret(key, "HMAC seal key");
		const payload = sealSigningPayload(seal);
		const mac = createHmac("sha256", secret).update(payload).digest("base64");

		return {
			algorithm: HMAC_ALGORITHM,
			...(options.keyId === undefined ? {} : { keyId: options.keyId }),
			value: mac,
		};
	});

	const verify = Effect.fnUntraced(function* (
		seal: SealSignatureInput,
		signature: SealSignature,
	): Effect.fn.Return<boolean, SealSigningError> {
		if (signature.algorithm !== HMAC_ALGORITHM) return false;

		if (!matchesKeyId(options.keyId, signature.keyId)) return false;

		const secret = yield* readSecret(key, "HMAC seal key");
		const payload = sealSigningPayload(seal);
		const expected = createHmac("sha256", secret).update(payload).digest();
		const actual = Buffer.from(signature.value, "base64");

		if (actual.byteLength !== expected.byteLength) return false;

		return timingSafeEqual(actual, expected);
	});

	return {
		algorithm: HMAC_ALGORITHM,
		...(options.keyId === undefined ? {} : { keyId: options.keyId }),
		sign,
		verify,
	};
}

/**
 * Ed25519 seal signer under a PEM-encoded PKCS8 private key from
 * `Config.redacted` (or a `Redacted` string). For verifiers that must not hold
 * the private key, pair this with `ed25519SealVerifier(publicKey)`.
 */
export function ed25519Seal(
	privateKey: SecretSource,
	options: SealKeyOptions = {},
): SealSigner {
	const loadKey = Effect.fnUntraced(function* () {
		const pem = yield* readSecret(privateKey, "Ed25519 seal private key");

		return yield* Effect.try({
			try: () => createPrivateKey(pem),
			catch: (cause) =>
				new SealSigningError("Invalid Ed25519 seal private key", { cause }),
		});
	});

	const sign = Effect.fnUntraced(function* (
		seal: SealSignatureInput,
	): Effect.fn.Return<SealSignature, SealSigningError> {
		const keyObject = yield* loadKey();
		const payload = sealSigningPayload(seal);

		const sig = yield* Effect.try({
			try: () => signBytes(null, payload, keyObject).toString("base64"),
			catch: (cause) =>
				new SealSigningError("Failed to sign seal with Ed25519", { cause }),
		});

		return {
			algorithm: ED25519_ALGORITHM,
			...(options.keyId === undefined ? {} : { keyId: options.keyId }),
			value: sig,
		};
	});

	const verify = Effect.fnUntraced(function* (
		seal: SealSignatureInput,
		signature: SealSignature,
	): Effect.fn.Return<boolean, SealSigningError> {
		if (signature.algorithm !== ED25519_ALGORITHM) return false;

		if (!matchesKeyId(options.keyId, signature.keyId)) return false;

		const keyObject = yield* loadKey();
		const publicKey = createPublicKey(keyObject);
		const payload = sealSigningPayload(seal);
		const sigBytes = Buffer.from(signature.value, "base64");

		if (sigBytes.byteLength !== 64) return false;

		return verifyBytes(null, payload, publicKey, sigBytes);
	});

	return {
		algorithm: ED25519_ALGORITHM,
		...(options.keyId === undefined ? {} : { keyId: options.keyId }),
		sign,
		verify,
	};
}

/**
 * Public-key-only Ed25519 seal verifier: needs no secret, so an auditor or
 * read-only verifier can validate seals without holding the signing key.
 */
export function ed25519SealVerifier(
	publicKey: string | Uint8Array,
	options: SealKeyOptions = {},
): SealVerifier {
	const verify = Effect.fnUntraced(function* (
		seal: SealSignatureInput,
		signature: SealSignature,
	): Effect.fn.Return<boolean, SealSigningError> {
		if (signature.algorithm !== ED25519_ALGORITHM) return false;

		if (!matchesKeyId(options.keyId, signature.keyId)) return false;

		const keyObject = yield* Effect.try({
			try: () =>
				createPublicKey(
					typeof publicKey === "string" ? publicKey : Buffer.from(publicKey),
				),
			catch: (cause) =>
				new SealSigningError("Invalid Ed25519 seal public key", { cause }),
		});

		const payload = sealSigningPayload(seal);
		const sigBytes = Buffer.from(signature.value, "base64");

		if (sigBytes.byteLength !== 64) return false;

		return verifyBytes(null, payload, keyObject, sigBytes);
	});

	return {
		algorithm: ED25519_ALGORITHM,
		verify,
	};
}

export interface Ed25519SealKeyPair {
	readonly privateKey: Redacted.Redacted<string>;
	readonly publicKey: string;
}

/** Generates a PEM-encoded Ed25519 key pair for seal signing and verification. */
export function generateEd25519SealKeyPair(): Ed25519SealKeyPair {
	const { privateKey, publicKey } = generateKeyPairSync("ed25519", {
		privateKeyEncoding: { type: "pkcs8", format: "pem" },
		publicKeyEncoding: { type: "spki", format: "pem" },
	});

	return {
		privateKey: Redacted.make(privateKey),
		publicKey,
	};
}
