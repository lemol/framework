import { gcm } from "@noble/ciphers/aes.js";
import { ed25519 } from "@noble/curves/ed25519.js";
import { hmac } from "@noble/hashes/hmac.js";
import { sha256 } from "@noble/hashes/sha2.js";
import {
	base64OfBytes,
	bytesOfBase64,
	concatBytes,
	randomBytes,
} from "./bytes";
import type { Ed25519Verifier, Primitives } from "./types";

export * from "./bytes";
export type * from "./types";

const KEY_BYTES = 32;
const TAG_BYTES = 16;

/**
 * An Ed25519 key in DER is a fixed run of bytes and then the key (RFC 8410),
 * so reading one is comparing the run: there is no ASN.1 to parse.
 */
const PKCS8 = Uint8Array.from([
	0x30, 0x2e, 0x02, 0x01, 0x00, 0x30, 0x05, 0x06, 0x03, 0x2b, 0x65, 0x70, 0x04,
	0x22, 0x04, 0x20,
]);

/** The second version of PKCS8, which carries the public key after the private one. */
const PKCS8_WITH_PUBLIC = Uint8Array.from([
	0x30, 0x51, 0x02, 0x01, 0x01, 0x30, 0x05, 0x06, 0x03, 0x2b, 0x65, 0x70, 0x04,
	0x22, 0x04, 0x20,
]);

const PUBLIC_TAIL_BYTES = 3 + KEY_BYTES;

const SPKI = Uint8Array.from([
	0x30, 0x2a, 0x30, 0x05, 0x06, 0x03, 0x2b, 0x65, 0x70, 0x03, 0x21, 0x00,
]);

const startsWith = (bytes: Uint8Array, run: Uint8Array): boolean =>
	bytes.byteLength >= run.byteLength &&
	run.every((byte, index) => bytes[index] === byte);

const PEM = /-----BEGIN ([A-Z ]+)-----([\s\S]*?)-----END \1-----/;

const derOf = (pem: string): { readonly label: string; der: Uint8Array } => {
	const found = PEM.exec(pem);

	if (found === null) throw new Error("The key is not PEM-encoded");

	return { label: found[1] ?? "", der: bytesOfBase64(found[2] ?? "") };
};

const pemOf = (label: string, der: Uint8Array): string =>
	`-----BEGIN ${label}-----\n${base64OfBytes(der)}\n-----END ${label}-----\n`;

/** The 32 bytes a private key is, out of either version of PKCS8. */
const seedOf = (der: Uint8Array): Uint8Array => {
	const plain =
		startsWith(der, PKCS8) && der.byteLength === PKCS8.byteLength + KEY_BYTES;

	const withPublic =
		startsWith(der, PKCS8_WITH_PUBLIC) &&
		der.byteLength ===
			PKCS8_WITH_PUBLIC.byteLength + KEY_BYTES + PUBLIC_TAIL_BYTES;

	if (!plain && !withPublic) {
		throw new Error("The key is not an Ed25519 private key in PKCS8");
	}

	return der.subarray(PKCS8.byteLength, PKCS8.byteLength + KEY_BYTES);
};

const publicKeyOf = (pem: string): Uint8Array => {
	const { label, der } = derOf(pem);

	// A private key answers for its public half, as `node:crypto` lets it.
	if (label === "PRIVATE KEY") return ed25519.getPublicKey(seedOf(der));

	if (
		label !== "PUBLIC KEY" ||
		!startsWith(der, SPKI) ||
		der.byteLength !== SPKI.byteLength + KEY_BYTES
	) {
		throw new Error("The key is not an Ed25519 public key in SPKI");
	}

	return der.subarray(SPKI.byteLength);
};

const verifierOf = (publicKey: Uint8Array): Ed25519Verifier => ({
	verify: (message, signature) => {
		try {
			// RFC 8032 as OpenSSL checks it, not the looser ZIP-215.
			return ed25519.verify(signature, message, publicKey, { zip215: false });
		} catch {
			return false;
		}
	},
});

/**
 * The cryptography in JavaScript alone, from the @noble libraries: what a
 * browser runs, where there is no `node:crypto` and WebCrypto would make a
 * synchronous store wait. The only file that imports them.
 */
export const primitives: Primitives = {
	name: "noble",
	sha256: (data) => sha256(data),
	hmacSha256: (key, data) => hmac(sha256, key, data),
	aes256GcmSeal: (key, nonce, plaintext, associatedData) => {
		if (key.byteLength !== KEY_BYTES) {
			throw new Error("An AES-256 key is 32 bytes");
		}

		return gcm(key, nonce, associatedData).encrypt(plaintext);
	},
	aes256GcmOpen: (key, nonce, sealed, associatedData) => {
		if (key.byteLength !== KEY_BYTES) {
			throw new Error("An AES-256 key is 32 bytes");
		}

		if (sealed.byteLength < TAG_BYTES) {
			throw new Error("The sealed bytes are shorter than their tag");
		}

		return gcm(key, nonce, associatedData).decrypt(sealed);
	},
	ed25519Signer: (privateKey) => {
		const { label, der } = derOf(privateKey);

		if (label !== "PRIVATE KEY") {
			throw new Error("The key is not an Ed25519 private key in PKCS8");
		}

		// Its own copy: the key outlives the text it was read from.
		const seed = new Uint8Array(seedOf(der));

		return {
			sign: (message) => ed25519.sign(message, seed),
			...verifierOf(ed25519.getPublicKey(seed)),
		};
	},
	ed25519Verifier: (publicKey) =>
		verifierOf(
			new Uint8Array(
				publicKeyOf(
					typeof publicKey === "string"
						? publicKey
						: new TextDecoder().decode(publicKey),
				),
			),
		),
	ed25519KeyPair: () => {
		const seed = randomBytes(KEY_BYTES);

		return {
			privateKey: pemOf("PRIVATE KEY", concatBytes([PKCS8, seed])),
			publicKey: pemOf(
				"PUBLIC KEY",
				concatBytes([SPKI, ed25519.getPublicKey(seed)]),
			),
		};
	},
	equal: (a, b) => {
		if (a.byteLength !== b.byteLength) return false;

		let difference = 0;

		for (let index = 0; index < a.byteLength; index += 1) {
			difference |= a[index]! ^ b[index]!;
		}

		return difference === 0;
	},
};
