import {
	type KeyObject,
	createCipheriv,
	createDecipheriv,
	createHash,
	createHmac,
	createPrivateKey,
	createPublicKey,
	generateKeyPairSync,
	sign,
	timingSafeEqual,
	verify,
} from "node:crypto";
import type { Ed25519Verifier, Primitives } from "./types";

export * from "./bytes";
export type * from "./types";

const TAG_BYTES = 16;

/** A `Buffer` is a view of memory it may share: what leaves here is its own. */
const owned = (bytes: Uint8Array): Uint8Array => new Uint8Array(bytes);

/** `node:crypto` reads a key of any kind; only one kind is meant here. */
const ed25519 = (key: KeyObject): KeyObject => {
	if (key.asymmetricKeyType !== "ed25519") {
		throw new Error("The key is not an Ed25519 key");
	}

	return key;
};

const verifierOf = (key: KeyObject): Ed25519Verifier => ({
	verify: (message, signature) => {
		try {
			return verify(null, message, key, signature);
		} catch {
			return false;
		}
	},
});

/**
 * The only file that imports `node:crypto`: what Bun, Node and a Worker with
 * `nodejs_compat` run.
 */
export const primitives: Primitives = {
	name: "node:crypto",
	sha256: (data) => owned(createHash("sha256").update(data).digest()),
	hmacSha256: (key, data) =>
		owned(createHmac("sha256", key).update(data).digest()),
	aes256GcmSeal: (key, nonce, plaintext, associatedData) => {
		const cipher = createCipheriv("aes-256-gcm", key, nonce);

		cipher.setAAD(associatedData);

		return owned(
			Buffer.concat([
				cipher.update(plaintext),
				cipher.final(),
				cipher.getAuthTag(),
			]),
		);
	},
	aes256GcmOpen: (key, nonce, sealed, associatedData) => {
		if (sealed.byteLength < TAG_BYTES) {
			throw new Error("The sealed bytes are shorter than their tag");
		}

		const split = sealed.byteLength - TAG_BYTES;
		const decipher = createDecipheriv("aes-256-gcm", key, nonce);

		decipher.setAAD(associatedData);
		decipher.setAuthTag(sealed.subarray(split));

		return owned(
			Buffer.concat([
				decipher.update(sealed.subarray(0, split)),
				decipher.final(),
			]),
		);
	},
	ed25519Signer: (privateKey) => {
		const key = ed25519(createPrivateKey(privateKey));

		return {
			sign: (message) => owned(sign(null, message, key)),
			...verifierOf(createPublicKey(key)),
		};
	},
	ed25519Verifier: (publicKey) =>
		verifierOf(
			ed25519(
				createPublicKey(
					typeof publicKey === "string" ? publicKey : Buffer.from(publicKey),
				),
			),
		),
	ed25519KeyPair: () =>
		generateKeyPairSync("ed25519", {
			privateKeyEncoding: { type: "pkcs8", format: "pem" },
			publicKeyEncoding: { type: "spki", format: "pem" },
		}),
	equal: (a, b) => a.byteLength === b.byteLength && timingSafeEqual(a, b),
};
