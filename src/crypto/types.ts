/** An Ed25519 public key, ready to check signatures. */
export interface Ed25519Verifier {
	/** Whether `signature` is this key's over `message`. Never throws. */
	readonly verify: (message: Uint8Array, signature: Uint8Array) => boolean;
}

/** An Ed25519 private key, which signs and, holding its public half, checks. */
export interface Ed25519Signer extends Ed25519Verifier {
	readonly sign: (message: Uint8Array) => Uint8Array;
}

/**
 * The cryptography the modules need, synchronous everywhere: a synchronous
 * SQLite transaction cannot wait for WebCrypto. One implementation is over
 * `node:crypto` and one is in JavaScript alone, for a browser; `#crypto` in
 * `package.json` chooses between them, and both pass the same tests, each
 * reading what the other wrote.
 */
export interface Primitives {
	/** `node:crypto` or `noble`. */
	readonly name: string;
	readonly sha256: (data: Uint8Array) => Uint8Array;
	readonly hmacSha256: (key: Uint8Array, data: Uint8Array) => Uint8Array;
	/**
	 * AES-256-GCM. Answers the ciphertext followed by its 128-bit tag, which is
	 * what WebCrypto answers too.
	 */
	readonly aes256GcmSeal: (
		key: Uint8Array,
		nonce: Uint8Array,
		plaintext: Uint8Array,
		associatedData: Uint8Array,
	) => Uint8Array;
	/** Throws when `sealed`, the ciphertext and its tag, does not authenticate. */
	readonly aes256GcmOpen: (
		key: Uint8Array,
		nonce: Uint8Array,
		sealed: Uint8Array,
		associatedData: Uint8Array,
	) => Uint8Array;
	/** A PEM-encoded PKCS8 private key. Throws when it is not one. */
	readonly ed25519Signer: (privateKey: string) => Ed25519Signer;
	/** A PEM-encoded SPKI public key, as text or as its bytes. Throws when it is not one. */
	readonly ed25519Verifier: (publicKey: string | Uint8Array) => Ed25519Verifier;
	/** A new key pair, PEM-encoded: PKCS8 and SPKI. */
	readonly ed25519KeyPair: () => {
		readonly privateKey: string;
		readonly publicKey: string;
	};
	/** In constant time. Of different lengths they are not equal. */
	readonly equal: (a: Uint8Array, b: Uint8Array) => boolean;
}
