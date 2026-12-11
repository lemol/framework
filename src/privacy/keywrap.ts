import { Config, Context, Effect, Layer, Redacted } from "effect";
import {
	bytesOfBase64,
	concatBytes,
	primitives,
	randomBytes,
	utf8Bytes,
} from "#crypto";

/**
 * Wrapping failed: the master key is misconfigured, or the wrapped bytes do
 * not belong to the row they name. A wrapped key copied onto another row
 * fails here, because the row's key id and version are the associated data.
 */
export class KeyWrapError extends Error {
	readonly _tag = "KeyWrapError";

	constructor(message: string, options?: { readonly cause?: unknown }) {
		super(message, options);

		this.name = "KeyWrapError";
	}
}

/**
 * The master key behind the subject keys. The bytes in the key table are
 * useless without one: a backup of the database holds wrapped keys only.
 *
 * A network master key (KMS, Vault Transit) cannot unwrap inside a synchronous
 * transaction, so `wrapSync` and `unwrapSync` stay undefined there; a
 * synchronous transaction helper refuses a `KeyWrap` without them when created. The local
 * AES wrapper below provides both.
 */
export interface KeyWrap {
	/** Names the master key in `wrappedBy`, so a rotation can find stale rows. */
	readonly masterKeyId: string;
	readonly wrap: (
		keyId: string,
		version: number,
		plaintext: Uint8Array,
	) => Effect.Effect<Uint8Array, KeyWrapError>;
	readonly unwrap: (
		keyId: string,
		version: number,
		wrapped: Uint8Array,
	) => Effect.Effect<Uint8Array, KeyWrapError>;
	readonly wrapSync?:
		| ((keyId: string, version: number, plaintext: Uint8Array) => Uint8Array)
		| undefined;
	readonly unwrapSync?:
		| ((keyId: string, version: number, wrapped: Uint8Array) => Uint8Array)
		| undefined;
}

export const KeyWrap = Context.Service<KeyWrap>(
	"@lemol/framework/privacy/KeyWrap",
);

const NONCE_BYTES = 12;
const TAG_BYTES = 16;

const additionalDataOf = (keyId: string, version: number): Uint8Array =>
	utf8Bytes(`${keyId}:v${version}`);

const failWrap = (message: string, cause: unknown): KeyWrapError =>
	new KeyWrapError(message, { cause });

/** The nonce, then the ciphertext, then its tag. */
const wrapWith = (
	master: Uint8Array,
	keyId: string,
	version: number,
	plaintext: Uint8Array,
): Uint8Array => {
	const iv = randomBytes(NONCE_BYTES);

	try {
		return concatBytes([
			iv,
			primitives.aes256GcmSeal(
				master,
				iv,
				plaintext,
				additionalDataOf(keyId, version),
			),
		]);
	} catch (cause) {
		throw failWrap(`Failed to wrap key ${keyId} v${version}`, cause);
	}
};

const unwrapWith = (
	master: Uint8Array,
	keyId: string,
	version: number,
	wrapped: Uint8Array,
): Uint8Array => {
	if (wrapped.byteLength < NONCE_BYTES + TAG_BYTES) {
		throw failWrap(`Wrapped key ${keyId} v${version} is too short`, undefined);
	}

	try {
		return primitives.aes256GcmOpen(
			master,
			wrapped.subarray(0, NONCE_BYTES),
			wrapped.subarray(NONCE_BYTES),
			additionalDataOf(keyId, version),
		);
	} catch (cause) {
		throw failWrap(`Failed to unwrap key ${keyId} v${version}`, cause);
	}
};

const readMasterKey = Effect.fnUntraced(function* (
	config: Config.Config<Redacted.Redacted<string>>,
) {
	const redacted = yield* config.pipe(
		Effect.mapError(
			(cause) => new KeyWrapError("Failed to read the master key", { cause }),
		),
	);

	const master = bytesOfBase64(Redacted.value(redacted));

	if (master.byteLength !== 32) {
		return yield* Effect.fail(
			new KeyWrapError(
				"Failed to read the master key: expected 32 base64-encoded bytes",
			),
		);
	}

	return master;
});

/**
 * AES-256-GCM under a 32-byte base64 master key from `Config.redacted`, with
 * the row's key id and version as associated data. Neither `node:crypto` nor
 * the cryptography in JavaScript a browser runs is a validated cryptographic
 * module; `KeyWrap` is where a validated one goes.
 */
export const layerLocalKeyWrap = (
	masterKey: Config.Config<Redacted.Redacted<string>>,
	masterKeyId = "master-1",
): Layer.Layer<KeyWrap, KeyWrapError> =>
	Layer.effect(
		KeyWrap,
		Effect.gen(function* () {
			const master = yield* readMasterKey(masterKey);

			const wrap: KeyWrap = {
				masterKeyId,
				wrap: (keyId, version, plaintext) =>
					Effect.try({
						try: () => wrapWith(master, keyId, version, plaintext),
						catch: (cause) =>
							cause instanceof KeyWrapError
								? cause
								: failWrap(`Failed to wrap key ${keyId} v${version}`, cause),
					}),
				unwrap: (keyId, version, wrapped) =>
					Effect.try({
						try: () => unwrapWith(master, keyId, version, wrapped),
						catch: (cause) =>
							cause instanceof KeyWrapError
								? cause
								: failWrap(`Failed to unwrap key ${keyId} v${version}`, cause),
					}),
				wrapSync: (keyId, version, plaintext) =>
					wrapWith(master, keyId, version, plaintext),
				unwrapSync: (keyId, version, wrapped) =>
					unwrapWith(master, keyId, version, wrapped),
			};

			return wrap;
		}),
	);
