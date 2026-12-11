import { Config, Context, Effect, Layer, Option, Redacted } from "effect";
import {
	base64UrlOfBytes,
	bytesOfBase64,
	primitives,
	utf8Bytes,
} from "#crypto";
import { KeyWrap, type KeyWrapError } from "./keywrap";

/**
 * A keyed hash of a value that has to stay findable without being stored: a
 * tag such as an email address a conditional append keeps unique, or an
 * idempotency key derived from a phone number.
 *
 * It is not anonymous. Whoever holds the namespace's key hashes a guessed
 * value and compares, so a pseudonym is personal data for them (EDPB
 * Guidelines 02/2025 on pseudonymisation, para 52), and a tag made from one
 * goes when its subject does: see `personalTag`. Being derived from the
 * person's data, it is not a code HIPAA's Safe Harbor accepts either (45 CFR
 * 164.514(c)).
 *
 * @module privacy/pseudonym
 */

/**
 * How a value is brought to one spelling before it is hashed, so that two
 * spellings of one address meet: `trim`, `lower-case`, `digits-only` (keeps
 * the digits and nothing else), `nfkc` (Unicode compatibility form), or a
 * function of the application's.
 */
export type PseudonymNormalizer =
	| "trim"
	| "lower-case"
	| "digits-only"
	| "nfkc"
	| ((value: string) => string);

/** One version of a namespace's key: 32 bytes no subject's key shares. */
export interface PseudonymKey {
	readonly version: number;
	readonly key: Uint8Array;
}

export interface PseudonymNamespace<K = PseudonymKey> {
	/** Applied in order; none leaves the value as it is. */
	readonly normalize?: ReadonlyArray<PseudonymNormalizer> | undefined;
	/**
	 * Every version still to be found. The newest writes; `pseudonymsOf`
	 * answers one string per version, so a value tagged under an old key
	 * still counts. A version is for good: nothing writes old tags again.
	 */
	readonly keys: ReadonlyArray<K>;
}

/** The pseudonyms of one deployment, the same on every instance given the same keys. */
export interface Pseudonyms {
	/** `<namespace>:p<version>.<22 characters>`, under the newest key. */
	readonly pseudonym: (namespace: string, value: string) => string;
	/**
	 * The value's string under every listed version, newest first: name them
	 * all in a query or a condition, as items, which are OR-ed.
	 */
	readonly pseudonymsOf: (
		namespace: string,
		value: string,
	) => ReadonlyArray<string>;
}

export const Pseudonyms = Context.Service<Pseudonyms>(
	"@lemol/framework/privacy/Pseudonyms",
);

/**
 * 128 bits: a false "already taken" for a new value comes with probability
 * about n / 2^128 for n values already tagged.
 */
const HASH_BYTES = 16;

const KEY_BYTES = 32;

const NAMESPACE = /^[A-Za-z0-9][A-Za-z0-9_-]*$/;

const normalizeWith = (
	normalizers: ReadonlyArray<PseudonymNormalizer>,
	value: string,
): string =>
	normalizers.reduce<string>((current, normalizer) => {
		switch (normalizer) {
			case "trim":
				return current.trim();
			case "lower-case":
				return current.toLowerCase();
			case "digits-only":
				return current.replaceAll(/\D/g, "");
			case "nfkc":
				return current.normalize("NFKC");
			default:
				return normalizer(current);
		}
	}, value);

const refuseNamespace = (
	namespace: string,
	keys: ReadonlyArray<PseudonymKey>,
) => {
	if (!NAMESPACE.test(namespace)) {
		throw new Error(
			`Pseudonym namespace ${JSON.stringify(namespace)} must be letters, digits, "_" and "-": it starts the tag, before ":"`,
		);
	}

	if (keys.length === 0) {
		throw new Error(`Pseudonym namespace ${namespace} lists no key`);
	}

	const seen = new Set<number>();

	for (const { version, key } of keys) {
		if (!Number.isSafeInteger(version) || version < 1) {
			throw new Error(
				`Pseudonym namespace ${namespace} has a key version ${version}: a version is a positive integer`,
			);
		}

		if (seen.has(version)) {
			throw new Error(
				`Pseudonym namespace ${namespace} lists version ${version} twice`,
			);
		}

		seen.add(version);

		if (key.byteLength !== KEY_BYTES) {
			throw new Error(
				`Pseudonym namespace ${namespace} key version ${version} must be ${KEY_BYTES} bytes, not ${key.byteLength}`,
			);
		}
	}
};

/**
 * Pseudonyms from keys at hand. HMAC-SHA-256 over the namespace, a NUL and
 * the normalized value, truncated to 128 bits: the namespace in the input
 * means one key reused across namespaces still gives another hash. Refuses a
 * namespace that could not start a tag, a key of other than 32 bytes and a
 * version listed twice.
 */
export const makePseudonyms = (
	namespaces: Readonly<Record<string, PseudonymNamespace>>,
): Pseudonyms => {
	const prepared = new Map(
		Object.entries(namespaces).map(([namespace, config]) => {
			refuseNamespace(namespace, config.keys);

			const keys = config.keys
				.map(({ version, key }) => ({ version, key: new Uint8Array(key) }))
				.toSorted((a, b) => b.version - a.version);

			return [namespace, { normalize: config.normalize ?? [], keys }] as const;
		}),
	);

	const namespaceOf = (namespace: string) => {
		const found = prepared.get(namespace);

		if (found === undefined) {
			throw new Error(
				`No pseudonym namespace ${JSON.stringify(namespace)}: declare it with its key`,
			);
		}

		return found;
	};

	const hash = (
		namespace: string,
		key: { readonly version: number; readonly key: Uint8Array },
		normalized: string,
	) => {
		const digest = base64UrlOfBytes(
			primitives
				.hmacSha256(key.key, utf8Bytes(`${namespace}\u0000${normalized}`))
				.subarray(0, HASH_BYTES),
		);

		return `${namespace}:p${key.version}.${digest}`;
	};

	return {
		pseudonym: (namespace, value) => {
			const found = namespaceOf(namespace);

			return hash(
				namespace,
				found.keys[0]!,
				normalizeWith(found.normalize, value),
			);
		},
		pseudonymsOf: (namespace, value) => {
			const found = namespaceOf(namespace);
			const normalized = normalizeWith(found.normalize, value);

			return found.keys.map((key) => hash(namespace, key, normalized));
		},
	};
};

/** A key could not be read, unwrapped or used. */
export class PseudonymKeyError extends Error {
	readonly _tag = "PseudonymKeyError";

	constructor(message: string, options?: { readonly cause?: unknown }) {
		super(message, options);

		this.name = "PseudonymKeyError";
	}
}

/**
 * Where a version of a namespace's key comes from: 32 base64-encoded bytes in
 * `Config.redacted`, or bytes wrapped by `KeyWrap` (`wrapPseudonymKey`), kept
 * wherever the application keeps configuration.
 */
export type PseudonymKeySource =
	| {
			readonly version: number;
			readonly key: Config.Config<Redacted.Redacted<string>>;
	  }
	| { readonly version: number; readonly wrapped: Uint8Array };

/** The key id a namespace's key is wrapped under, with its version beside it. */
export const pseudonymKeyId = (namespace: string): string =>
	`$pseudonym/${namespace}`;

/**
 * Wraps a namespace's key with the `KeyWrap` in context, bound to the
 * namespace and version: unwrapped under any other, it fails.
 */
export const wrapPseudonymKey = (
	namespace: string,
	version: number,
	key: Uint8Array,
): Effect.Effect<Uint8Array, KeyWrapError, KeyWrap> =>
	Effect.flatMap(Effect.service(KeyWrap), (wrap) =>
		wrap.wrap(pseudonymKeyId(namespace), version, key),
	);

const readKey = (
	namespace: string,
	source: PseudonymKeySource,
	wrap: Option.Option<KeyWrap>,
): Effect.Effect<PseudonymKey, PseudonymKeyError> => {
	const failed = (message: string) => (cause: unknown) =>
		new PseudonymKeyError(message, { cause });

	if ("wrapped" in source) {
		if (Option.isNone(wrap)) {
			return Effect.fail(
				new PseudonymKeyError(
					`Pseudonym namespace ${namespace} key version ${source.version} is wrapped, and no KeyWrap is in context`,
				),
			);
		}

		return wrap.value
			.unwrap(pseudonymKeyId(namespace), source.version, source.wrapped)
			.pipe(
				Effect.mapError(
					failed(
						`Failed to unwrap pseudonym namespace ${namespace} key version ${source.version}`,
					),
				),
				Effect.map((key) => ({ version: source.version, key })),
			);
	}

	return source.key.pipe(
		Effect.mapError(
			failed(
				`Failed to read pseudonym namespace ${namespace} key version ${source.version}`,
			),
		),
		Effect.map((redacted) => ({
			version: source.version,
			key: bytesOfBase64(Redacted.value(redacted)),
		})),
	);
};

/**
 * `Pseudonyms` with each key read once, when the layer is built: from
 * `Config.redacted`, or unwrapped by the `KeyWrap` in context. A wrapped key
 * with no `KeyWrap`, or one that does not unwrap under its namespace and
 * version, fails the layer.
 */
export const layerPseudonyms = (
	namespaces: Readonly<Record<string, PseudonymNamespace<PseudonymKeySource>>>,
): Layer.Layer<Pseudonyms, PseudonymKeyError> =>
	Layer.effect(
		Pseudonyms,
		Effect.gen(function* () {
			const wrap = yield* Effect.serviceOption(KeyWrap);
			const resolved: Record<string, PseudonymNamespace> = {};

			for (const [namespace, config] of Object.entries(namespaces)) {
				const keys = yield* Effect.forEach(config.keys, (source) =>
					readKey(namespace, source, wrap),
				);

				resolved[namespace] = { normalize: config.normalize, keys };
			}

			return yield* Effect.try({
				try: () => makePseudonyms(resolved),
				catch: (cause) =>
					new PseudonymKeyError(
						cause instanceof Error ? cause.message : String(cause),
						{ cause },
					),
			});
		}),
	);
