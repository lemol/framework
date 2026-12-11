import { Effect } from "effect";
import { primitives } from "#crypto";

/**
 * Sealing or opening failed. Opening fails this way when the value does not
 * authenticate: it was altered, or moved to where its associated data no
 * longer matches. That is an error, never an erasure.
 */
export class FieldCipherError extends Error {
	readonly _tag = "FieldCipherError";

	constructor(message: string, options?: { readonly cause?: unknown }) {
		super(message, options);

		this.name = "FieldCipherError";
	}
}

/** What AES-256-GCM answers: a random 96-bit nonce, and the ciphertext with its 128-bit tag. */
export interface SealedBytes {
	readonly nonce: Uint8Array;
	readonly ciphertext: Uint8Array;
}

/**
 * AES-256-GCM with a random 96-bit nonce, the one authenticated cipher native
 * to Bun, Node and Workers. One interface, two faces: `seal` and `open` wait
 * for an `Effect` everywhere; `sealSync` and `openSync` exist where the cipher
 * is synchronous, as `node:crypto` is, for a synchronous SQLite transaction.
 */
export interface FieldCipher {
	/** `node:crypto`, `noble` or `webcrypto`. */
	readonly name: string;
	readonly seal: (
		key: Uint8Array,
		plaintext: Uint8Array,
		associatedData: Uint8Array,
	) => Effect.Effect<SealedBytes, FieldCipherError>;
	readonly open: (
		key: Uint8Array,
		sealed: SealedBytes,
		associatedData: Uint8Array,
	) => Effect.Effect<Uint8Array, FieldCipherError>;
	readonly sealSync?:
		| ((
				key: Uint8Array,
				plaintext: Uint8Array,
				associatedData: Uint8Array,
		  ) => SealedBytes)
		| undefined;
	readonly openSync?:
		| ((
				key: Uint8Array,
				sealed: SealedBytes,
				associatedData: Uint8Array,
		  ) => Uint8Array)
		| undefined;
}

const NONCE_BYTES = 12;
const TAG_BYTES = 16;

const randomNonce = (): Uint8Array =>
	crypto.getRandomValues(new Uint8Array(NONCE_BYTES));

const refuseShort = (sealed: SealedBytes): void => {
	if (
		sealed.nonce.byteLength !== NONCE_BYTES ||
		sealed.ciphertext.byteLength < TAG_BYTES
	) {
		throw new FieldCipherError("The sealed value is malformed");
	}
};

/** The part of `node:crypto` the cipher uses. */
interface NodeCrypto {
	readonly createCipheriv: (
		algorithm: "aes-256-gcm",
		key: Uint8Array,
		iv: Uint8Array,
	) => {
		setAAD: (data: Uint8Array) => unknown;
		update: (data: Uint8Array) => Uint8Array;
		final: () => Uint8Array;
		getAuthTag: () => Uint8Array;
	};
	readonly createDecipheriv: (
		algorithm: "aes-256-gcm",
		key: Uint8Array,
		iv: Uint8Array,
	) => {
		setAAD: (data: Uint8Array) => unknown;
		setAuthTag: (tag: Uint8Array) => unknown;
		update: (data: Uint8Array) => Uint8Array;
		final: () => Uint8Array;
	};
}

const concat = (parts: ReadonlyArray<Uint8Array>): Uint8Array => {
	const out = new Uint8Array(
		parts.reduce((total, part) => total + part.byteLength, 0),
	);

	let offset = 0;

	for (const part of parts) {
		out.set(part, offset);
		offset += part.byteLength;
	}

	return out;
};

const attempt = <A>(
	message: string,
	run: () => A,
): Effect.Effect<A, FieldCipherError> =>
	Effect.try({
		try: run,
		catch: (cause) =>
			cause instanceof FieldCipherError
				? cause
				: new FieldCipherError(message, { cause }),
	});

/**
 * A cipher with the synchronous face: `sealSync` and `openSync` present, as
 * `node:crypto` is. Only one of these can back a synchronous SQLite
 * transaction or projection.
 */
export type SyncFieldCipher = FieldCipher & {
	readonly sealSync: NonNullable<FieldCipher["sealSync"]>;
	readonly openSync: NonNullable<FieldCipher["openSync"]>;
};

/** Whether the cipher carries the synchronous face. */
export const isSyncFieldCipher = (
	cipher: FieldCipher,
): cipher is SyncFieldCipher =>
	cipher.sealSync !== undefined && cipher.openSync !== undefined;

/** Synchronous and asynchronous, over a `node:crypto` module. */
export const nodeFieldCipher = (nodeCrypto: NodeCrypto): SyncFieldCipher => {
	const sealSync = (
		key: Uint8Array,
		plaintext: Uint8Array,
		associatedData: Uint8Array,
	): SealedBytes => {
		try {
			const nonce = randomNonce();
			const cipher = nodeCrypto.createCipheriv("aes-256-gcm", key, nonce);

			cipher.setAAD(associatedData);

			const body = concat([cipher.update(plaintext), cipher.final()]);

			return { nonce, ciphertext: concat([body, cipher.getAuthTag()]) };
		} catch (cause) {
			throw new FieldCipherError("Failed to seal a protected field", {
				cause,
			});
		}
	};

	const openSync = (
		key: Uint8Array,
		sealed: SealedBytes,
		associatedData: Uint8Array,
	): Uint8Array => {
		refuseShort(sealed);

		const split = sealed.ciphertext.byteLength - TAG_BYTES;

		try {
			const decipher = nodeCrypto.createDecipheriv(
				"aes-256-gcm",
				key,
				sealed.nonce,
			);

			decipher.setAAD(associatedData);
			decipher.setAuthTag(sealed.ciphertext.subarray(split));

			return concat([
				decipher.update(sealed.ciphertext.subarray(0, split)),
				decipher.final(),
			]);
		} catch (cause) {
			throw new FieldCipherError("A protected field failed to authenticate", {
				cause,
			});
		}
	};

	return {
		name: "node:crypto",
		seal: (key, plaintext, associatedData) =>
			attempt("Failed to seal a protected field", () =>
				sealSync(key, plaintext, associatedData),
			),
		open: (key, sealed, associatedData) =>
			attempt("A protected field failed to authenticate", () =>
				openSync(key, sealed, associatedData),
			),
		sealSync,
		openSync,
	};
};

const toBuffer = (bytes: Uint8Array): Uint8Array<ArrayBuffer> => {
	const copy = new Uint8Array(new ArrayBuffer(bytes.byteLength));

	copy.set(bytes);

	return copy;
};

/**
 * Asynchronous only, over WebCrypto, for whoever wants the platform's own
 * cipher where `node:crypto` is not. Each raw key is imported once.
 */
export const webCryptoFieldCipher = (
	subtle: SubtleCrypto = crypto.subtle,
): FieldCipher => {
	const imported = new WeakMap<Uint8Array, Promise<CryptoKey>>();

	const importKey = (key: Uint8Array): Promise<CryptoKey> => {
		const known = imported.get(key);

		if (known !== undefined) return known;

		const made = subtle.importKey(
			"raw",
			toBuffer(key),
			{ name: "AES-GCM" },
			false,
			["encrypt", "decrypt"],
		);

		imported.set(key, made);

		return made;
	};

	return {
		name: "webcrypto",
		seal: (key, plaintext, associatedData) =>
			Effect.tryPromise({
				try: async () => {
					const nonce = randomNonce();
					const ciphertext = await subtle.encrypt(
						{
							name: "AES-GCM",
							iv: toBuffer(nonce),
							additionalData: toBuffer(associatedData),
						},
						await importKey(key),
						toBuffer(plaintext),
					);

					return { nonce, ciphertext: new Uint8Array(ciphertext) };
				},
				catch: (cause) =>
					new FieldCipherError("Failed to seal a protected field", { cause }),
			}),
		open: (key, sealed, associatedData) =>
			Effect.tryPromise({
				try: async () => {
					refuseShort(sealed);

					return new Uint8Array(
						await subtle.decrypt(
							{
								name: "AES-GCM",
								iv: toBuffer(sealed.nonce),
								additionalData: toBuffer(associatedData),
							},
							await importKey(key),
							toBuffer(sealed.ciphertext),
						),
					);
				},
				catch: (cause) =>
					cause instanceof FieldCipherError
						? cause
						: new FieldCipherError("A protected field failed to authenticate", {
								cause,
							}),
			}),
	};
};

/**
 * Synchronous and asynchronous, over the cryptography this package resolved
 * to: `node:crypto` on Bun, Node and a Worker with `nodejs_compat`, and the
 * one in JavaScript alone in a browser. Synchronous on both, so a browser can
 * back a synchronous SQLite transaction too.
 */
const primitivesFieldCipher = (): SyncFieldCipher => {
	const sealSync = (
		key: Uint8Array,
		plaintext: Uint8Array,
		associatedData: Uint8Array,
	): SealedBytes => {
		try {
			const nonce = randomNonce();

			return {
				nonce,
				ciphertext: primitives.aes256GcmSeal(
					key,
					nonce,
					plaintext,
					associatedData,
				),
			};
		} catch (cause) {
			throw new FieldCipherError("Failed to seal a protected field", {
				cause,
			});
		}
	};

	const openSync = (
		key: Uint8Array,
		sealed: SealedBytes,
		associatedData: Uint8Array,
	): Uint8Array => {
		refuseShort(sealed);

		try {
			return primitives.aes256GcmOpen(
				key,
				sealed.nonce,
				sealed.ciphertext,
				associatedData,
			);
		} catch (cause) {
			throw new FieldCipherError("A protected field failed to authenticate", {
				cause,
			});
		}
	};

	return {
		name: primitives.name,
		seal: (key, plaintext, associatedData) =>
			attempt("Failed to seal a protected field", () =>
				sealSync(key, plaintext, associatedData),
			),
		open: (key, sealed, associatedData) =>
			attempt("A protected field failed to authenticate", () =>
				openSync(key, sealed, associatedData),
			),
		sealSync,
		openSync,
	};
};

/**
 * The cipher over whichever cryptography the package resolved to, which is
 * synchronous everywhere. `webCryptoFieldCipher` is asynchronous only, and
 * is there to be asked for by name.
 */
export const defaultFieldCipher = (): FieldCipher => primitivesFieldCipher();
